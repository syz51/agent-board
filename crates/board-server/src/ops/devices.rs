use std::collections::HashMap;

use board_proto::{
    AdminUpdateDevice, AgentId, AgentState, ApprovedDeviceDrain, ApprovedDeviceUpdate, BoardSlug,
    DeviceCapacity, DeviceEntry, DeviceHeartbeat, DeviceMemorySnapshot, DeviceName, DeviceRole,
    DeviceStatus, DeviceStatusSource, DeviceToken, EventType, HarnessListHold, T3ListHold, Taint,
    TaintEffect, TaskId, TaskStatus,
};
use rusqlite::{OptionalExtension, Row, params};

use crate::auth::{DeviceTokenKind, hash_token, new_token};
use crate::db::{Ctx, enum_str, parse_enum, parse_id, parse_json, ts};
use crate::error::{Result, invalid, not_found};
use crate::ops::touch_agent;
use crate::text::{check_text, normalize_repo};

pub use board_proto::DeviceInfo;

/// Most taints one device may carry.
const DEVICE_TAINTS_MAX: usize = 20;
/// Most capabilities one device heartbeat may advertise.
const DEVICE_CAPABILITIES_MAX: usize = 64;
/// Most runners one device heartbeat may advertise.
const DEVICE_RUNNERS_MAX: usize = 32;
/// Most repos one device heartbeat may advertise.
const DEVICE_REPOS_MAX: usize = 200;
/// Most protocol features one device heartbeat may advertise.
const DEVICE_FEATURES_MAX: usize = 32;
/// Most harness list-hold entries one device heartbeat may report.
const DEVICE_HARNESS_HOLDS_MAX: usize = 200;
/// Maximum characters for a harness list-hold harness name.
const DEVICE_HOLD_HARNESS_MAX: usize = 32;
/// Maximum characters for a harness list-hold project name/path.
const DEVICE_HOLD_PROJECT_MAX: usize = 512;
/// Maximum characters for a harness list-hold error message.
const DEVICE_HOLD_ERROR_MAX: usize = 1024;
/// Bounds on `DeviceCapacity::weight_units` and `free_units`.
const DEVICE_UNITS_MAX: u32 = 10_000;
/// Bounds on `DeviceEntry::preference`.
const DEVICE_PREFERENCE_RANGE: std::ops::RangeInclusive<i32> = -1000..=1000;

const DEVICE_ENTRY_COLUMNS: &str = "name, role, drain, sleepable, os, arch, capacity_json, \
     free_units, capabilities_json, runners_json, repos_json, taints_json, preference, \
     protocol_features_json, heartbeat_at, user, approver, memory_json";

/// Aggregated freshness of `host_health_snapshots` rows for one host, matching the TTL and
/// 3x-TTL offline grace logic used by `ops::health::build_host_aggregates`.
#[derive(Debug, Clone, Copy)]
struct TelemetrySummary {
    newest_reported_ms: i64,
    any_fresh: bool,
    any_within_offline_grace: bool,
}

impl TelemetrySummary {
    fn from_snapshot(reported_at: i64, ttl_secs: i64, now_ms: i64) -> Self {
        let mut s = Self {
            newest_reported_ms: reported_at,
            any_fresh: false,
            any_within_offline_grace: false,
        };
        s.update(reported_at, ttl_secs, now_ms);
        s
    }

    fn update(&mut self, reported_at: i64, ttl_secs: i64, now_ms: i64) {
        if reported_at > self.newest_reported_ms {
            self.newest_reported_ms = reported_at;
        }
        let ttl_ms = ttl_secs.saturating_mul(1_000);
        if now_ms <= reported_at.saturating_add(ttl_ms) {
            self.any_fresh = true;
            self.any_within_offline_grace = true;
        } else if now_ms <= reported_at.saturating_add(ttl_ms.saturating_mul(3)) {
            self.any_within_offline_grace = true;
        }
    }

    fn status(self) -> DeviceStatus {
        if self.any_fresh {
            DeviceStatus::Online
        } else if self.any_within_offline_grace {
            DeviceStatus::Stale
        } else {
            DeviceStatus::Offline
        }
    }
}

fn load_telemetry_summaries(
    cx: &Ctx<'_>,
    now_ms: i64,
) -> Result<HashMap<String, TelemetrySummary>> {
    let mut stmt = cx.db.prepare_cached(
        "SELECT s.host, s.reported_at, s.ttl_secs \
         FROM host_health_snapshots s \
         WHERE NOT EXISTS ( \
             SELECT 1 FROM devices d WHERE d.name = s.host AND d.revoked_at IS NOT NULL \
         )",
    )?;
    let mut rows = stmt.query([])?;
    let mut out: HashMap<String, TelemetrySummary> = HashMap::new();
    while let Some(r) = rows.next()? {
        let host: String = r.get(0)?;
        let reported_at: i64 = r.get(1)?;
        let ttl_secs: i64 = r.get(2)?;
        out.entry(host)
            .and_modify(|s| s.update(reported_at, ttl_secs, now_ms))
            .or_insert_with(|| TelemetrySummary::from_snapshot(reported_at, ttl_secs, now_ms));
    }
    Ok(out)
}

fn load_telemetry_summary_for(
    cx: &Ctx<'_>,
    name: &DeviceName,
    now_ms: i64,
) -> Result<Option<TelemetrySummary>> {
    let mut stmt = cx.db.prepare_cached(
        "SELECT reported_at, ttl_secs FROM host_health_snapshots WHERE host = ?1",
    )?;
    let mut rows = stmt.query([name.as_str()])?;
    let mut summary: Option<TelemetrySummary> = None;
    while let Some(r) = rows.next()? {
        let reported_at: i64 = r.get(0)?;
        let ttl_secs: i64 = r.get(1)?;
        match &mut summary {
            Some(s) => s.update(reported_at, ttl_secs, now_ms),
            None => {
                summary = Some(TelemetrySummary::from_snapshot(
                    reported_at,
                    ttl_secs,
                    now_ms,
                ))
            }
        }
    }
    Ok(summary)
}

fn resolve_device_status(
    role: DeviceRole,
    is_token_only_kind: bool,
    heartbeat_at: Option<i64>,
    telemetry: Option<TelemetrySummary>,
    now_ms: i64,
    stale_ms: i64,
) -> (DeviceStatus, DeviceStatusSource) {
    if let Some(at) = heartbeat_at {
        let status = if now_ms - at <= stale_ms {
            DeviceStatus::Online
        } else {
            DeviceStatus::Stale
        };
        return (status, DeviceStatusSource::Heartbeat);
    }
    if matches!(role, DeviceRole::Control | DeviceRole::ServiceHost) {
        return match telemetry {
            Some(t) => (t.status(), DeviceStatusSource::Telemetry),
            None => (DeviceStatus::Offline, DeviceStatusSource::TokenOnly),
        };
    }
    if is_token_only_kind && telemetry.is_none() {
        return (DeviceStatus::Offline, DeviceStatusSource::TokenOnly);
    }
    (DeviceStatus::Offline, DeviceStatusSource::Heartbeat)
}

fn device_entry_row(
    r: &Row<'_>,
    now_ms: i64,
    stale_ms: i64,
    telemetry: Option<TelemetrySummary>,
) -> rusqlite::Result<DeviceEntry> {
    let role: DeviceRole = parse_enum(&r.get::<_, String>(1)?)?;
    let heartbeat_at: Option<i64> = r.get(14)?;
    let is_user: bool = r.get(15)?;
    let is_approver: bool = r.get(16)?;
    let (status, status_source) = resolve_device_status(
        role,
        is_user || is_approver,
        heartbeat_at,
        telemetry,
        now_ms,
        stale_ms,
    );
    Ok(DeviceEntry {
        name: parse_id(&r.get::<_, String>(0)?)?,
        role,
        status,
        status_source,
        drain: r.get(2)?,
        sleepable: r.get(3)?,
        os: r.get(4)?,
        arch: r.get(5)?,
        capacity: r
            .get::<_, Option<String>>(6)?
            .map(|s| parse_json::<DeviceCapacity>(&s))
            .transpose()?,
        free_units: r.get(7)?,
        memory: r
            .get::<_, Option<String>>(17)?
            .map(|s| parse_json::<DeviceMemorySnapshot>(&s))
            .transpose()?,
        capabilities: parse_json(&r.get::<_, String>(8)?)?,
        runners: parse_json(&r.get::<_, String>(9)?)?,
        repos: parse_json(&r.get::<_, String>(10)?)?,
        taints: parse_json(&r.get::<_, String>(11)?)?,
        preference: r.get(12)?,
        protocol_features: parse_json(&r.get::<_, String>(13)?)?,
        heartbeat_at: heartbeat_at.map(ts),
        telemetry_at: telemetry.map(|t| ts(t.newest_reported_ms)),
    })
}

pub(crate) fn get_active_entry(cx: &Ctx<'_>, name: &DeviceName) -> Result<DeviceEntry> {
    let now_ms = cx.now_ms();
    let stale_ms = cx.s.device_stale_ms();
    let telemetry = load_telemetry_summary_for(cx, name, now_ms)?;
    cx.db
        .prepare_cached(&format!(
            "SELECT {DEVICE_ENTRY_COLUMNS} FROM devices WHERE name = ?1 AND revoked_at IS NULL"
        ))?
        .query_row([name.as_str()], |r| {
            device_entry_row(r, now_ms, stale_ms, telemetry)
        })
        .optional()?
        .ok_or_else(|| {
            not_found(
                format!("no active device named {name}"),
                "GET /v1/devices lists the active devices",
            )
        })
}

/// Loads `(role, taints)` for an active (non-revoked) registered device, if one exists.
pub(crate) fn active_device_role_and_taints(
    cx: &Ctx<'_>,
    name: &DeviceName,
) -> Result<Option<(DeviceRole, Vec<Taint>)>> {
    cx.db
        .prepare_cached(
            "SELECT role, taints_json FROM devices WHERE name = ?1 AND revoked_at IS NULL",
        )?
        .query_row([name.as_str()], |r| {
            let role: DeviceRole = parse_enum(&r.get::<_, String>(0)?)?;
            let taints: Vec<Taint> = parse_json(&r.get::<_, String>(1)?)?;
            Ok((role, taints))
        })
        .optional()
        .map_err(Into::into)
}

/// Checks a compact single-token label (no whitespace or control chars, 1..=`max` chars).
pub(crate) fn check_token(field: &str, value: &str, max: usize) -> Result<String> {
    let trimmed = value.trim();
    if trimmed.is_empty() {
        return Err(invalid(
            format!("{field} is empty"),
            format!("send a non-empty {field} token"),
        ));
    }
    if trimmed.chars().count() > max {
        return Err(invalid(
            format!("{field} is too long (limit {max} characters)"),
            format!("shorten {field} to at most {max} characters"),
        ));
    }
    if trimmed.chars().any(|c| c.is_whitespace() || c.is_control()) {
        return Err(invalid(
            format!("{field} {trimmed:?} contains whitespace or control characters"),
            format!("send {field} as a plain token without spaces or control characters"),
        ));
    }
    Ok(trimmed.to_owned())
}

pub(crate) fn check_token_list(
    field: &str,
    items: Vec<String>,
    max_items: usize,
    max_chars: usize,
) -> Result<Vec<String>> {
    if items.len() > max_items {
        return Err(invalid(
            format!(
                "{field} has {} entries; the limit is {max_items}",
                items.len()
            ),
            format!("send at most {max_items} {field} entries"),
        ));
    }
    let mut out = Vec::new();
    for item in items {
        let clean = check_token(field, &item, max_chars)?;
        if !out.contains(&clean) {
            out.push(clean);
        }
    }
    Ok(out)
}

/// Validates an admin device governance update (`PATCH /v1/admin/devices/{name}`).
pub(crate) fn validate_admin_update(mut req: AdminUpdateDevice) -> Result<AdminUpdateDevice> {
    if req.role == Some(DeviceRole::Unknown) {
        return Err(invalid(
            "unknown device role",
            "send role as control, runner or service_host",
        ));
    }
    if let Some(pref) = req.preference
        && !DEVICE_PREFERENCE_RANGE.contains(&pref)
    {
        return Err(invalid(
            format!("preference={pref} is out of range"),
            format!(
                "send preference between {} and {}",
                DEVICE_PREFERENCE_RANGE.start(),
                DEVICE_PREFERENCE_RANGE.end()
            ),
        ));
    }
    if let Some(taints) = req.taints.take() {
        if taints.len() > DEVICE_TAINTS_MAX {
            return Err(invalid(
                format!("a device may carry at most {DEVICE_TAINTS_MAX} taints"),
                format!("send at most {DEVICE_TAINTS_MAX} taints"),
            ));
        }
        let mut clean = Vec::new();
        for taint in taints {
            if taint.effect == TaintEffect::Unknown {
                return Err(invalid(
                    "unknown taint effect",
                    "send effect as no_schedule or prefer_no_schedule",
                ));
            }
            let key = check_token("taint key", &taint.key, 64)?;
            let value = taint
                .value
                .map(|v| check_token("taint value", &v, 64))
                .transpose()?;
            let entry = Taint {
                key,
                value,
                effect: taint.effect,
            };
            if !clean.contains(&entry) {
                clean.push(entry);
            }
        }
        req.taints = Some(clean);
    }
    Ok(req)
}

/// Checks a single-line non-empty text field (spaces allowed, no control chars, 1..=`max` chars).
fn check_t3_hold_text(field: &str, value: &str, max: usize) -> Result<String> {
    let trimmed = value.trim();
    if trimmed.is_empty() {
        return Err(invalid(
            format!("{field} is empty"),
            format!("send a non-empty {field}"),
        ));
    }
    if trimmed.chars().count() > max {
        return Err(invalid(
            format!("{field} is too long (limit {max} characters)"),
            format!("shorten {field} to at most {max} characters"),
        ));
    }
    if trimmed.chars().any(char::is_control) {
        return Err(invalid(
            format!("{field} contains control characters"),
            format!("send {field} on a single line without control characters"),
        ));
    }
    Ok(trimmed.to_owned())
}

/// Validates a [`DeviceMemorySnapshot`] at the API boundary (heartbeats and dispatch claims).
pub(crate) fn validate_memory_snapshot(snap: DeviceMemorySnapshot) -> Result<DeviceMemorySnapshot> {
    let check_gib = |field: &str, v: Option<f64>| -> Result<()> {
        if let Some(val) = v
            && (!val.is_finite() || !(0.0..=1_000_000.0).contains(&val))
        {
            return Err(invalid(
                format!("memory.{field} is out of range"),
                format!("send memory.{field} as a finite non-negative GiB value (0..=1000000)"),
            ));
        }
        Ok(())
    };
    let check_pct = |field: &str, v: Option<f64>| -> Result<()> {
        if let Some(val) = v
            && (!val.is_finite() || !(0.0..=100.0).contains(&val))
        {
            return Err(invalid(
                format!("memory.{field} is out of range"),
                format!("send memory.{field} as a finite percentage between 0 and 100"),
            ));
        }
        Ok(())
    };
    check_gib("total_gib", snap.total_gib)?;
    check_gib("avail_gib", snap.avail_gib)?;
    check_gib("swap_used_gib", snap.swap_used_gib)?;
    check_gib("startup_reserved_gib", snap.startup_reserved_gib)?;
    check_pct("free_pct", snap.free_pct)?;
    check_pct("psi_some_avg10", snap.psi_some_avg10)?;
    check_pct("psi_full_avg10", snap.psi_full_avg10)?;
    if let Some(level) = snap.pressure_level
        && level > 16
    {
        return Err(invalid(
            format!("memory.pressure_level={level} is out of range"),
            "send memory.pressure_level as a macOS vm_pressure_level (1=normal, 2=warn, 4=critical)",
        ));
    }
    Ok(snap)
}

/// Validates a device heartbeat (`PUT /v1/devices/{name}/heartbeat`).
pub(crate) fn validate_heartbeat(mut req: DeviceHeartbeat) -> Result<DeviceHeartbeat> {
    req.os = req.os.map(|v| check_token("os", &v, 40)).transpose()?;
    req.arch = req.arch.map(|v| check_token("arch", &v, 40)).transpose()?;
    req.memory = req.memory.map(validate_memory_snapshot).transpose()?;
    if let Some(cap) = req.capacity {
        if cap.weight_units > DEVICE_UNITS_MAX {
            return Err(invalid(
                format!("capacity.weight_units={} is out of range", cap.weight_units),
                format!("send capacity.weight_units between 0 and {DEVICE_UNITS_MAX}"),
            ));
        }
        if cap.mem_gib.is_some_and(|m| m > 1_000_000) {
            return Err(invalid(
                "capacity.mem_gib is out of range",
                "send capacity.mem_gib as a realistic GiB count",
            ));
        }
        if cap.cpu_cores.is_some_and(|c| c > DEVICE_UNITS_MAX) {
            return Err(invalid(
                "capacity.cpu_cores is out of range",
                format!("send capacity.cpu_cores between 0 and {DEVICE_UNITS_MAX}"),
            ));
        }
        if let Some(free) = req.free_units
            && free > cap.weight_units
        {
            return Err(invalid(
                format!(
                    "free_units ({free}) exceeds capacity.weight_units ({})",
                    cap.weight_units
                ),
                "send free_units <= capacity.weight_units",
            ));
        }
    } else if req.free_units.is_some_and(|f| f > DEVICE_UNITS_MAX) {
        return Err(invalid(
            "free_units is out of range",
            format!("send free_units between 0 and {DEVICE_UNITS_MAX}"),
        ));
    }
    req.capabilities = check_token_list(
        "capabilities",
        req.capabilities,
        DEVICE_CAPABILITIES_MAX,
        64,
    )?;
    req.runners = check_token_list("runners", req.runners, DEVICE_RUNNERS_MAX, 40)?;
    if req.repos.len() > DEVICE_REPOS_MAX {
        return Err(invalid(
            format!("a device may advertise at most {DEVICE_REPOS_MAX} repos"),
            format!("send at most {DEVICE_REPOS_MAX} repos"),
        ));
    }
    let mut repos = Vec::new();
    for raw in req.repos {
        let key = normalize_repo(&raw)?;
        if !repos.contains(&key) {
            repos.push(key);
        }
    }
    req.repos = repos;
    req.protocol_features = check_token_list(
        "protocol_features",
        req.protocol_features,
        DEVICE_FEATURES_MAX,
        64,
    )?;
    if let Some(holds) = req.t3_list_holds.take() {
        if holds.len() > DEVICE_HARNESS_HOLDS_MAX {
            return Err(invalid(
                format!("a device may report at most {DEVICE_HARNESS_HOLDS_MAX} t3_list_holds"),
                format!("send at most {DEVICE_HARNESS_HOLDS_MAX} t3_list_holds entries"),
            ));
        }
        let mut clean: Vec<T3ListHold> = Vec::with_capacity(holds.len());
        for hold in holds {
            let project = check_t3_hold_text(
                "t3_list_holds.project",
                &hold.project,
                DEVICE_HOLD_PROJECT_MAX,
            )?;
            let error =
                check_t3_hold_text("t3_list_holds.error", &hold.error, DEVICE_HOLD_ERROR_MAX)?;
            if let Some(existing) = clean.iter_mut().find(|h| h.project == project) {
                existing.error = error;
            } else {
                clean.push(T3ListHold { project, error });
            }
        }
        req.t3_list_holds = Some(clean);
    }
    if let Some(holds) = req.harness_list_holds.take() {
        if holds.len() > DEVICE_HARNESS_HOLDS_MAX {
            return Err(invalid(
                format!(
                    "a device may report at most {DEVICE_HARNESS_HOLDS_MAX} harness_list_holds"
                ),
                format!("send at most {DEVICE_HARNESS_HOLDS_MAX} harness_list_holds entries"),
            ));
        }
        let mut clean: Vec<HarnessListHold> = Vec::with_capacity(holds.len());
        for hold in holds {
            let harness = check_hold_harness(&hold.harness)?;
            let project = check_t3_hold_text(
                "harness_list_holds.project",
                &hold.project,
                DEVICE_HOLD_PROJECT_MAX,
            )?;
            let error = check_t3_hold_text(
                "harness_list_holds.error",
                &hold.error,
                DEVICE_HOLD_ERROR_MAX,
            )?;
            if let Some(existing) = clean
                .iter_mut()
                .find(|h| h.harness == harness && h.project == project)
            {
                existing.error = error;
            } else {
                clean.push(HarnessListHold {
                    harness,
                    project,
                    error,
                });
            }
        }
        req.harness_list_holds = Some(clean);
    }
    Ok(req)
}

fn check_hold_harness(raw: &str) -> Result<String> {
    let trimmed = raw.trim().to_ascii_lowercase();
    if trimmed.is_empty()
        || trimmed.len() > DEVICE_HOLD_HARNESS_MAX
        || !trimmed
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-' || b == b'_')
    {
        return Err(invalid(
            format!("harness_list_holds.harness {raw:?} is invalid"),
            "send a 1-32 char lowercase harness name (a-z, 0-9, -, _), such as t3, herder, or pi",
        ));
    }
    Ok(trimmed)
}

/// Creates a device and returns its token, shown once. A revoked name may be reused.
pub(crate) fn create(
    cx: &mut Ctx<'_>,
    name: &DeviceName,
    kind: DeviceTokenKind,
) -> Result<DeviceToken> {
    let revoked: Option<Option<i64>> = cx
        .db
        .query_row(
            "SELECT revoked_at FROM devices WHERE name = ?1",
            [name.as_str()],
            |r| r.get(0),
        )
        .optional()?;
    if let Some(None) = revoked {
        return Err(invalid(
            format!("device {name} already exists"),
            format!("revoke it first (DELETE /v1/admin/devices/{name}) or pick another name"),
        ));
    }
    let recreating_revoked = matches!(revoked, Some(Some(_)));
    let (user, approver, role) = match kind {
        DeviceTokenKind::Device => (false, false, "runner"),
        DeviceTokenKind::User => (true, false, "runner"),
        DeviceTokenKind::Approver => (false, true, "control"),
    };
    let token = new_token();
    cx.db.execute(
        "INSERT INTO devices (name, token_hash, user, approver, role, created_at) \
         VALUES (?1, ?2, ?3, ?4, ?5, ?6) \
         ON CONFLICT (name) DO UPDATE SET token_hash = ?2, user = ?3, approver = ?4, \
         role = ?5, created_at = ?6, revoked_at = NULL, os = NULL, arch = NULL, \
         capacity_json = NULL, free_units = NULL, capabilities_json = '[]', \
         runners_json = '[]', repos_json = '[]', taints_json = '[]', preference = 0, \
         protocol_features_json = '[]', drain = 0, sleepable = 0, heartbeat_at = NULL, \
         free_units_updated_at = NULL, memory_json = NULL",
        params![
            name.as_str(),
            hash_token(&token),
            user,
            approver,
            role,
            cx.now_ms()
        ],
    )?;
    cx.db.execute(
        "DELETE FROM telegram_harness_holds WHERE device = ?1",
        [name.as_str()],
    )?;
    if recreating_revoked {
        crate::ops::health::prune_for_revoked_device(cx, "server", name)?;
    }
    Ok(DeviceToken {
        name: name.clone(),
        token,
    })
}

pub(crate) fn list(cx: &Ctx<'_>) -> Result<Vec<DeviceInfo>> {
    Ok(cx
        .db
        .prepare_cached(
            "SELECT name, user, approver, created_at, revoked_at FROM devices ORDER BY name",
        )?
        .query_map([], |r| {
            Ok(DeviceInfo {
                name: parse_id(&r.get::<_, String>(0)?)?,
                user: r.get(1)?,
                approver: r.get(2)?,
                created_at: ts(r.get(3)?),
                revoked_at: r.get::<_, Option<i64>>(4)?.map(ts),
            })
        })?
        .collect::<rusqlite::Result<_>>()?)
}

/// Lists all non-revoked devices with live status computed from `heartbeat_at` (or host
/// telemetry snapshots for non-heartbeating `control`/`service_host` devices) against the
/// injectable clock (`GET /v1/devices`).
pub(crate) fn list_entries(cx: &Ctx<'_>) -> Result<Vec<DeviceEntry>> {
    let now_ms = cx.now_ms();
    let stale_ms = cx.s.device_stale_ms();
    let telemetry = load_telemetry_summaries(cx, now_ms)?;
    Ok(cx
        .db
        .prepare_cached(&format!(
            "SELECT {DEVICE_ENTRY_COLUMNS} FROM devices WHERE revoked_at IS NULL ORDER BY name"
        ))?
        .query_map([], |r| {
            let name: String = r.get(0)?;
            let summary = telemetry.get(&name).copied();
            device_entry_row(r, now_ms, stale_ms, summary)
        })?
        .collect::<rusqlite::Result<_>>()?)
}

/// Lists all non-revoked devices alongside each device's internal `free_units_updated_at`
/// timestamp (used by pull-dispatch load spreading to avoid double-subtracting claims).
pub(crate) fn list_entries_with_free_updated(
    cx: &Ctx<'_>,
) -> Result<Vec<(DeviceEntry, Option<i64>)>> {
    let now_ms = cx.now_ms();
    let stale_ms = cx.s.device_stale_ms();
    let telemetry = load_telemetry_summaries(cx, now_ms)?;
    Ok(cx
        .db
        .prepare_cached(&format!(
            "SELECT {DEVICE_ENTRY_COLUMNS}, free_units_updated_at \
             FROM devices WHERE revoked_at IS NULL ORDER BY name"
        ))?
        .query_map([], |r| {
            let name: String = r.get(0)?;
            let summary = telemetry.get(&name).copied();
            Ok((device_entry_row(r, now_ms, stale_ms, summary)?, r.get(18)?))
        })?
        .collect::<rusqlite::Result<_>>()?)
}

/// Updates only live heartbeat fields for `name` (`PUT /v1/devices/{name}/heartbeat`).
/// Never touches admin governance fields (`role`, `taints`, `preference`, `drain`).
/// When the device is online and not draining, automatically unparks eligible tasks waiting
/// on `name` (`wait_for_device = name`) with Trail Rule `task_updated` events.
pub(crate) fn heartbeat(
    cx: &mut Ctx<'_>,
    name: &DeviceName,
    req: DeviceHeartbeat,
) -> Result<DeviceEntry> {
    let before = get_active_entry(cx, name)?;
    let cap_json = req
        .capacity
        .map(|c| serde_json::to_string(&c).expect("capacity serializes"));
    let memory_json = req
        .memory
        .as_ref()
        .map(|m| serde_json::to_string(m).expect("memory snapshot serializes"));
    let caps_json = serde_json::to_string(&req.capabilities).expect("strings serialize");
    let runners_json = serde_json::to_string(&req.runners).expect("strings serialize");
    let repos_json = serde_json::to_string(&req.repos).expect("strings serialize");
    let features_json = serde_json::to_string(&req.protocol_features).expect("strings serialize");
    let updated = cx.db.execute(
        "UPDATE devices SET os = ?2, arch = ?3, capacity_json = ?4, free_units = ?5, \
         capabilities_json = ?6, runners_json = ?7, repos_json = ?8, \
         protocol_features_json = ?9, heartbeat_at = ?10, \
         free_units_updated_at = CASE WHEN ?5 IS NULL THEN NULL ELSE ?10 END, \
         memory_json = ?11 \
         WHERE name = ?1 AND revoked_at IS NULL",
        params![
            name.as_str(),
            req.os,
            req.arch,
            cap_json,
            req.free_units,
            caps_json,
            runners_json,
            repos_json,
            features_json,
            cx.now_ms(),
            memory_json,
        ],
    )?;
    if updated == 0 {
        return Err(not_found(
            format!("no active device named {name}"),
            "GET /v1/devices lists the active devices",
        ));
    }
    if let Some(holds) = req.harness_list_holds {
        let now = cx.now_ms();
        for hold in &holds {
            cx.db.execute(
                "INSERT INTO telegram_harness_holds \
                 (device, harness, project, error, since, last_seen, sent_at) \
                 VALUES (?1, ?2, ?3, ?4, ?5, ?5, NULL) \
                 ON CONFLICT (device, harness, project) DO UPDATE SET \
                   error = excluded.error, \
                   last_seen = excluded.last_seen",
                params![name.as_str(), hold.harness, hold.project, hold.error, now],
            )?;
        }
        let kept: Vec<(&str, &str)> = holds
            .iter()
            .map(|h| (h.harness.as_str(), h.project.as_str()))
            .collect();
        cx.db.execute(
            "DELETE FROM telegram_harness_holds WHERE device = ?1 \
             AND NOT EXISTS ( \
               SELECT 1 FROM json_each(?2) j \
               WHERE json_extract(j.value, '$[0]') = harness \
                 AND json_extract(j.value, '$[1]') = project \
             )",
            params![
                name.as_str(),
                serde_json::to_string(&kept).expect("pairs serialize")
            ],
        )?;
    } else if let Some(holds) = req.t3_list_holds {
        let now = cx.now_ms();
        for hold in &holds {
            cx.db.execute(
                "INSERT INTO telegram_harness_holds \
                 (device, harness, project, error, since, last_seen, sent_at) \
                 VALUES (?1, 't3', ?2, ?3, ?4, ?4, NULL) \
                 ON CONFLICT (device, harness, project) DO UPDATE SET \
                   error = excluded.error, \
                   last_seen = excluded.last_seen",
                params![name.as_str(), hold.project, hold.error, now],
            )?;
        }
        let kept: Vec<&str> = holds.iter().map(|h| h.project.as_str()).collect();
        cx.db.execute(
            "DELETE FROM telegram_harness_holds WHERE device = ?1 AND harness = 't3' \
             AND project NOT IN (SELECT value FROM json_each(?2))",
            params![
                name.as_str(),
                serde_json::to_string(&kept).expect("strings serialize")
            ],
        )?;
    }
    let entry = get_active_entry(cx, name)?;
    if !entry.drain && entry.status == DeviceStatus::Online {
        unpark_tasks_waiting_for_device(cx, name, before.status)?;
    }
    Ok(entry)
}

/// Automatically unparks tasks waiting on `device` (`wait_for_device = device`) when that
/// device is online and not draining:
/// - Skips tasks with an open `ask_user` or any blocker whose status is not `done`.
/// - Returns `blocked` tasks to `review` (when parked from `review` and still owned) or
///   `open` (clearing `owner`, `doing_since`, `blocked_reason`, and releasing task leases),
///   and clears `wait_for_device` on `open`/`review` tasks.
/// - Preserves `auto` as stored (never flips `auto = false` to `true` or drops `auto = true`).
/// - Emits a Trail Rule `task_updated` event naming `device` and the transition cause.
fn unpark_tasks_waiting_for_device(
    cx: &mut Ctx<'_>,
    device: &DeviceName,
    previous_device_status: DeviceStatus,
) -> Result<usize> {
    struct WaitingRow {
        id: TaskId,
        board: BoardSlug,
        status: TaskStatus,
        owner: Option<AgentId>,
        blocked_reason: Option<String>,
        auto: bool,
        is_proposal: bool,
        not_before: Option<i64>,
        cooled_at: Option<i64>,
        wait_resume_status: Option<String>,
        has_feedback: bool,
    }

    let rows: Vec<WaitingRow> = cx
        .db
        .prepare_cached(
            "SELECT t.id, t.board, t.status, t.owner, t.blocked_reason, t.auto, t.is_proposal, \
                    t.not_before, t.cooled_at, t.wait_resume_status, \
                    EXISTS (SELECT 1 FROM feedback f WHERE f.task = t.id) \
             FROM tasks t \
             WHERE t.wait_for_device = ?1 AND t.status IN ('open', 'blocked', 'review') \
             ORDER BY t.board, t.number",
        )?
        .query_map([device.as_str()], |r| {
            Ok(WaitingRow {
                id: parse_id(&r.get::<_, String>(0)?)?,
                board: parse_id(&r.get::<_, String>(1)?)?,
                status: parse_enum(&r.get::<_, String>(2)?)?,
                owner: r
                    .get::<_, Option<String>>(3)?
                    .map(|o| parse_id(&o))
                    .transpose()?,
                blocked_reason: r.get(4)?,
                auto: r.get(5)?,
                is_proposal: r.get(6)?,
                not_before: r.get(7)?,
                cooled_at: r.get(8)?,
                wait_resume_status: r.get(9)?,
                has_feedback: r.get(10)?,
            })
        })?
        .collect::<rusqlite::Result<_>>()?;

    if rows.is_empty() {
        return Ok(0);
    }

    let now = cx.now_ms();
    let prev_status_str = enum_str(&previous_device_status);
    let mut unparked = 0usize;

    for row in rows {
        // Never prematurely resume a task that waits on an open user ask.
        if crate::ops::tasks::open_ask(cx, &row.id)?.is_some() {
            continue;
        }
        // Never prematurely resume a task with any undone (or dropped) blocker.
        let has_undone_blocker: bool = cx
            .db
            .prepare_cached(
                "SELECT EXISTS ( \
                     SELECT 1 FROM task_blockers b JOIN tasks bt ON bt.id = b.blocker \
                     WHERE b.task = ?1 AND bt.status != 'done' \
                 )",
            )?
            .query_row([row.id.as_str()], |r| r.get(0))?;
        if has_undone_blocker {
            continue;
        }

        let target_status = match row.status {
            TaskStatus::Review => TaskStatus::Review,
            TaskStatus::Open => TaskStatus::Open,
            TaskStatus::Blocked => {
                if row.wait_resume_status.as_deref() == Some("review") && row.owner.is_some() {
                    TaskStatus::Review
                } else {
                    TaskStatus::Open
                }
            }
            _ => continue,
        };
        let new_owner = match target_status {
            TaskStatus::Open => None,
            TaskStatus::Review => row.owner.clone(),
            _ => unreachable!(),
        };
        let is_proposal = row.is_proposal && !row.auto && !row.has_feedback;
        let ready_at_ms =
            if target_status == TaskStatus::Open && row.cooled_at.is_none() && !is_proposal {
                Some(row.not_before.filter(|&nb| nb > now).unwrap_or(now))
            } else {
                None
            };

        let mut fields: Vec<&str> = Vec::new();
        if target_status != row.status {
            fields.push("status");
        }
        if new_owner != row.owner {
            fields.push("owner");
        }
        if row.blocked_reason.is_some() {
            fields.push("blocked_reason");
        }
        fields.push("wait_for_device");

        let updated = cx.db.execute(
            "UPDATE tasks SET \
                 status = ?2, \
                 owner = ?3, \
                 doing_since = CASE WHEN ?2 = 'open' THEN NULL ELSE doing_since END, \
                 blocked_reason = NULL, \
                 wait_for_device = NULL, \
                 wait_resume_status = NULL, \
                 ready_at = CASE WHEN ?2 = 'open' THEN ?4 ELSE ready_at END, \
                 version = version + 1, \
                 updated_at = ?5 \
             WHERE id = ?1 AND wait_for_device = ?6",
            params![
                row.id.as_str(),
                crate::ops::tasks::status_str(target_status),
                new_owner.as_ref().map(AgentId::as_str),
                ready_at_ms,
                now,
                device.as_str(),
            ],
        )?;
        if updated == 0 {
            continue;
        }

        if row.status != TaskStatus::Open && target_status == TaskStatus::Open {
            crate::ops::leases::release_for_task(cx, &row.id, &row.board, "server")?;
        }
        if new_owner != row.owner
            && let Some(ref prev_owner) = row.owner
        {
            crate::ops::runs::sync_agent_doing_task(cx, prev_owner)?;
        }

        let cause =
            format!("device {device} transitioned from {prev_status_str} to online via heartbeat");
        let mut payload = serde_json::json!({
            "fields": fields,
            "wait_for_device": null,
            "device": device,
            "previous_device_status": previous_device_status,
            "reason": "device_online",
            "cause": cause,
            "auto": row.auto,
        });
        if target_status != row.status {
            payload["from"] = serde_json::json!(row.status);
            payload["to"] = serde_json::json!(target_status);
        }
        if new_owner != row.owner {
            payload["owner"] = serde_json::json!(new_owner);
            payload["previous_owner"] = serde_json::json!(row.owner);
        }
        if let Some(ref reason) = row.blocked_reason {
            payload["cleared_blocked_reason"] = serde_json::json!(reason);
        }
        cx.emit(
            Some(&row.board),
            "server",
            EventType::TaskUpdated,
            Some(&row.id),
            payload,
        )?;
        unparked += 1;
    }

    Ok(unparked)
}

struct AppliedDeviceUpdate {
    role: DeviceRole,
    taints: Vec<Taint>,
    preference: i32,
    drain: bool,
    sleepable: bool,
    fields: Vec<&'static str>,
}

/// Computes changed fields and executes the unknown-variant-preserving `UPDATE devices` for
/// both `PATCH /v1/admin/devices/{name}` and `POST /v1/admin/devices/{name}/approved-update`.
fn apply_device_update(
    cx: &mut Ctx<'_>,
    name: &DeviceName,
    before: &DeviceEntry,
    patch: AdminUpdateDevice,
) -> Result<AppliedDeviceUpdate> {
    let write_role = patch.role.is_some();
    let write_taints = patch.taints.is_some();
    let role = patch.role.unwrap_or(before.role);
    let taints = patch.taints.unwrap_or_else(|| before.taints.clone());
    let preference = patch.preference.unwrap_or(before.preference);
    let drain = patch.drain.unwrap_or(before.drain);
    let sleepable = patch.sleepable.unwrap_or(before.sleepable);

    let mut fields: Vec<&'static str> = Vec::new();
    if write_role && role != before.role {
        fields.push("role");
    }
    if write_taints && taints != before.taints {
        fields.push("taints");
    }
    if preference != before.preference {
        fields.push("preference");
    }
    if drain != before.drain {
        fields.push("drain");
    }
    if sleepable != before.sleepable {
        fields.push("sleepable");
    }

    if !fields.is_empty() {
        let role_changed = fields.contains(&"role");
        let taints_changed = fields.contains(&"taints");
        let taints_json = serde_json::to_string(&taints).expect("taints serialize");
        cx.db.execute(
            "UPDATE devices SET \
             role = CASE WHEN ?6 THEN ?2 ELSE role END, \
             taints_json = CASE WHEN ?7 THEN ?3 ELSE taints_json END, \
             preference = ?4, drain = ?5, sleepable = ?8 \
             WHERE name = ?1 AND revoked_at IS NULL",
            params![
                name.as_str(),
                enum_str(&role),
                taints_json,
                preference,
                drain,
                role_changed,
                taints_changed,
                sleepable,
            ],
        )?;
    }

    Ok(AppliedDeviceUpdate {
        role,
        taints,
        preference,
        drain,
        sleepable,
        fields,
    })
}

/// Reloads `name` after a governance update and unparks any tasks waiting for it when an
/// online device transitions from `drain=true` to `drain=false`.
fn finish_device_update(
    cx: &mut Ctx<'_>,
    name: &DeviceName,
    was_draining: bool,
) -> Result<DeviceEntry> {
    let entry = get_active_entry(cx, name)?;
    if was_draining && !entry.drain && entry.status == DeviceStatus::Online {
        unpark_tasks_waiting_for_device(cx, name, DeviceStatus::Online)?;
    }
    Ok(entry)
}

/// User-only update of device plane metadata (`PATCH /v1/admin/devices/{name}`).
/// Emits a durable `device_updated` event recording the actor, changed fields, and values.
pub(crate) fn admin_update(
    cx: &mut Ctx<'_>,
    actor: &str,
    name: &DeviceName,
    req: AdminUpdateDevice,
) -> Result<DeviceEntry> {
    let before = get_active_entry(cx, name)?;
    let applied = apply_device_update(cx, name, &before, req)?;
    if applied.fields.is_empty() {
        return Ok(before);
    }

    let mut payload = serde_json::json!({
        "device": name,
        "fields": applied.fields,
    });
    if applied.fields.contains(&"role") {
        payload["role"] = serde_json::json!(applied.role);
    }
    if applied.fields.contains(&"taints") {
        payload["taints"] = serde_json::json!(applied.taints);
    }
    if applied.fields.contains(&"preference") {
        payload["preference"] = serde_json::json!(applied.preference);
    }
    if applied.fields.contains(&"drain") {
        payload["drain"] = serde_json::json!(applied.drain);
    }
    if applied.fields.contains(&"sleepable") {
        payload["sleepable"] = serde_json::json!(applied.sleepable);
    }
    cx.emit(None, actor, EventType::DeviceUpdated, None, payload)?;
    finish_device_update(cx, name, before.drain)
}

/// Checks the user's quoted words on an approved device drain change.
pub(crate) fn validate_approved_drain(req: &ApprovedDeviceDrain) -> Result<()> {
    if req.said.trim().is_empty() {
        return Err(invalid(
            "said is empty",
            "quote the user's words that approve draining or undraining this device",
        ));
    }
    check_text("said", &req.said, board_proto::APPROVAL_SAID_CHARS_MAX)
}

/// Validates an approved device governance update (`POST /v1/admin/devices/{name}/approved-update`).
pub(crate) fn validate_approved_update(req: ApprovedDeviceUpdate) -> Result<ApprovedDeviceUpdate> {
    if req.said.trim().is_empty() {
        return Err(invalid(
            "said is empty",
            "quote the user's words that approve updating this device",
        ));
    }
    check_text("said", &req.said, board_proto::APPROVAL_SAID_CHARS_MAX)?;
    if req.role.is_none()
        && req.taints.is_none()
        && req.preference.is_none()
        && req.drain.is_none()
        && req.sleepable.is_none()
    {
        return Err(invalid(
            "no device fields specified",
            "send at least one of role, taints, preference, drain, or sleepable",
        ));
    }
    let validated = validate_admin_update(AdminUpdateDevice {
        role: req.role,
        taints: req.taints,
        preference: req.preference,
        drain: req.drain,
        sleepable: req.sleepable,
    })?;
    Ok(ApprovedDeviceUpdate {
        said: req.said,
        role: validated.role,
        taints: validated.taints,
        preference: validated.preference,
        drain: validated.drain,
        sleepable: validated.sleepable,
    })
}

/// Updates a device's plane governance metadata for `agent` when the user explicitly approved
/// it in their own words (`POST /v1/admin/devices/{name}/approved-update`). Emits a durable
/// `device_updated` event carrying `actor = agent`, target `device`, `approver_device`,
/// `approved: "said"`, `said`, changed `fields`, and each requested field with its prior value.
pub(crate) fn approved_update(
    cx: &mut Ctx<'_>,
    name: &DeviceName,
    agent: &AgentId,
    req: ApprovedDeviceUpdate,
    approver_device: Option<&DeviceName>,
) -> Result<DeviceEntry> {
    touch_agent(cx, agent)?;
    let before = get_active_entry(cx, name)?;
    let req_role = req.role.is_some();
    let req_taints = req.taints.is_some();
    let req_preference = req.preference.is_some();
    let req_drain = req.drain.is_some();
    let req_sleepable = req.sleepable.is_some();

    let applied = apply_device_update(
        cx,
        name,
        &before,
        AdminUpdateDevice {
            role: req.role,
            taints: req.taints,
            preference: req.preference,
            drain: req.drain,
            sleepable: req.sleepable,
        },
    )?;

    let mut payload = serde_json::json!({
        "device": name,
        "fields": applied.fields,
        "approved": "said",
        "said": req.said,
    });
    if let Some(approver_device) = approver_device {
        payload["approver_device"] = approver_device.as_str().into();
    }
    if req_role {
        payload["role"] = serde_json::json!(applied.role);
        payload["role_from"] = serde_json::json!(before.role);
    }
    if req_taints {
        payload["taints"] = serde_json::json!(applied.taints);
        payload["taints_from"] = serde_json::json!(before.taints);
    }
    if req_preference {
        payload["preference"] = serde_json::json!(applied.preference);
        payload["preference_from"] = serde_json::json!(before.preference);
    }
    if req_drain {
        payload["drain"] = serde_json::json!(applied.drain);
        payload["drain_from"] = serde_json::json!(before.drain);
    }
    if req_sleepable {
        payload["sleepable"] = serde_json::json!(applied.sleepable);
        payload["sleepable_from"] = serde_json::json!(before.sleepable);
    }
    cx.emit(
        None,
        agent.as_str(),
        EventType::DeviceUpdated,
        None,
        payload,
    )?;
    finish_device_update(cx, name, before.drain)
}

/// Sets or clears `drain` on `name` for `agent` when the user explicitly approved it in
/// their own words (`POST /v1/admin/devices/{name}/approved-drain`). Emits a durable
/// `device_updated` event carrying `actor = agent`, target `device`, `approver_device`,
/// `approved: "said"`, `said`, `drain`, and `drain_from`.
pub(crate) fn approved_drain(
    cx: &mut Ctx<'_>,
    name: &DeviceName,
    agent: &AgentId,
    req: &ApprovedDeviceDrain,
    approver_device: Option<&DeviceName>,
) -> Result<DeviceEntry> {
    touch_agent(cx, agent)?;
    let before = get_active_entry(cx, name)?;
    let changed = before.drain != req.drain;
    let fields: Vec<&str> = if changed { vec!["drain"] } else { vec![] };
    if changed {
        cx.db.execute(
            "UPDATE devices SET drain = ?2 WHERE name = ?1 AND revoked_at IS NULL",
            params![name.as_str(), req.drain],
        )?;
    }
    let mut payload = serde_json::json!({
        "device": name,
        "fields": fields,
        "drain": req.drain,
        "drain_from": before.drain,
        "approved": "said",
        "said": req.said,
    });
    if let Some(approver_device) = approver_device {
        payload["approver_device"] = approver_device.as_str().into();
    }
    cx.emit(
        None,
        agent.as_str(),
        EventType::DeviceUpdated,
        None,
        payload,
    )?;
    let entry = get_active_entry(cx, name)?;
    if before.drain && !entry.drain && entry.status == DeviceStatus::Online {
        unpark_tasks_waiting_for_device(cx, name, DeviceStatus::Online)?;
    }
    Ok(entry)
}

pub(crate) fn revoke(cx: &mut Ctx<'_>, actor: &str, name: &DeviceName) -> Result<()> {
    let now = cx.now_ms();
    let updated = cx.db.execute(
        "UPDATE devices SET revoked_at = ?2 WHERE name = ?1 AND revoked_at IS NULL",
        params![name.as_str(), now],
    )?;
    if updated == 0 {
        return Err(not_found(
            format!("no active device named {name}"),
            "GET /v1/admin/devices lists the devices",
        ));
    }
    cx.db.execute(
        "DELETE FROM telegram_harness_holds WHERE device = ?1",
        [name.as_str()],
    )?;

    // 1. Release any board coordinator leases held by this device or any of its agents.
    struct CoordRow {
        slug: BoardSlug,
        coordinator_device: Option<String>,
        coordinator_expires_at: Option<i64>,
    }
    let coord_boards: Vec<CoordRow> = cx
        .db
        .prepare_cached(
            "SELECT slug, coordinator_device, coordinator_expires_at FROM boards \
             WHERE coordinator_device = ?1 \
                OR coordinator IN (SELECT id FROM agents WHERE device = ?1) \
             ORDER BY slug",
        )?
        .query_map([name.as_str()], |r| {
            Ok(CoordRow {
                slug: parse_id(&r.get::<_, String>(0)?)?,
                coordinator_device: r.get(1)?,
                coordinator_expires_at: r.get(2)?,
            })
        })?
        .collect::<rusqlite::Result<_>>()?;
    let mut released_coordinators: Vec<BoardSlug> = Vec::new();
    for row in coord_boards {
        let held = row.coordinator_expires_at.is_some_and(|e| e > now);
        cx.db.execute(
            "UPDATE boards SET coordinator = NULL, coordinator_device = NULL, \
             coordinator_expires_at = NULL, \
             updated_at = CASE WHEN ?2 THEN ?3 ELSE updated_at END \
             WHERE slug = ?1",
            params![row.slug.as_str(), held, now],
        )?;
        if held {
            cx.emit(
                Some(&row.slug),
                actor,
                EventType::BoardUpdated,
                None,
                serde_json::json!({
                    "fields": ["coordinator"],
                    "coordinator": null,
                    "device": row.coordinator_device,
                    "cause": "device_revoked",
                }),
            )?;
            released_coordinators.push(row.slug);
        }
    }

    // 2. Orphan active managed/interactive runs and expire pending sticky wakes on this device.
    let orphaned_runs = crate::ops::runs::orphan_for_revoked_device(cx, name)?;

    // 3. End every agent registered on this device, releasing its file leases and ending its
    //    judge registrations (as well as any judges registered by it or by `dispatch:<name>`).
    let agents: Vec<(AgentId, AgentState, Option<i64>)> = cx
        .db
        .prepare_cached("SELECT id, state, paused_until FROM agents WHERE device = ?1 ORDER BY id")?
        .query_map([name.as_str()], |r| {
            Ok((
                parse_id(&r.get::<_, String>(0)?)?,
                parse_enum(&r.get::<_, String>(1)?)?,
                r.get(2)?,
            ))
        })?
        .collect::<rusqlite::Result<_>>()?;
    let mut ended_agents = 0usize;
    let mut released_leases = 0usize;
    for (agent_id, prev_state, prev_paused_until) in &agents {
        let lease_count: i64 = cx.db.query_row(
            "SELECT COUNT(*) FROM leases WHERE agent = ?1",
            [agent_id.as_str()],
            |r| r.get(0),
        )?;
        released_leases += usize::try_from(lease_count).unwrap_or(0);
        crate::ops::agents::release_leases(cx, agent_id)?;
        crate::ops::judges::end_agent(cx, agent_id)?;
        crate::ops::judges::end_registered_by(cx, agent_id)?;
        if *prev_state != AgentState::Ended || prev_paused_until.is_some() {
            cx.db.execute(
                "UPDATE agents SET state = 'ended', paused_until = NULL WHERE id = ?1",
                [agent_id.as_str()],
            )?;
        }
        if *prev_state != AgentState::Ended || prev_paused_until.is_some_and(|p| p > now) {
            cx.emit(
                None,
                agent_id.as_str(),
                EventType::AgentStateChanged,
                None,
                serde_json::json!({
                    "from": prev_state,
                    "to": AgentState::Ended,
                    "paused_until": null,
                    "cause": "device_revoked",
                    "device": name,
                }),
            )?;
            ended_agents += 1;
        }
    }
    crate::ops::judges::end_registered_by(cx, &AgentId::dispatch(name))?;

    // 4. Park non-closed tasks waiting on this revoked device as `blocked` so they are never
    //    silently stranded once the device's token can no longer heartbeat.
    let (blocked_waiting_tasks, released_task_leases) =
        block_tasks_waiting_for_revoked_device(cx, actor, name)?;
    released_leases += released_task_leases;

    // 5. Prune host telemetry snapshots, samples, external alert state, and scheduled jobs.
    let telemetry_cleanup = crate::ops::health::prune_for_revoked_device(cx, actor, name)?;

    // 6. Trail Rule audit event for the revocation itself.
    cx.emit(
        None,
        actor,
        EventType::DeviceUpdated,
        None,
        serde_json::json!({
            "device": name,
            "fields": ["revoked_at"],
            "revoked_at": ts(now),
            "ended_agents": ended_agents,
            "released_leases": released_leases,
            "released_coordinators": released_coordinators,
            "orphaned_runs": orphaned_runs,
            "blocked_waiting_tasks": blocked_waiting_tasks,
            "pruned_health_snapshots": telemetry_cleanup.health_snapshots,
            "pruned_health_samples": telemetry_cleanup.health_samples,
            "pruned_external_alerts": telemetry_cleanup.external_alerts,
            "pruned_scheduled_jobs": telemetry_cleanup.scheduled_jobs,
        }),
    )?;
    Ok(())
}

/// Clears `wait_for_device` and `wait_resume_status` on every non-closed (`open`, `blocked`,
/// `review`) task waiting on a revoked `device` and parks it in `status = 'blocked'`:
/// - Clears `ready_at` and `doing_since`, bumps `version` and `updated_at`, and leaves `auto`,
///   open asks, and any existing non-empty `blocked_reason` untouched (setting
///   `blocked_reason = "waited on device <device>, which was revoked"` when empty).
/// - Releases any task file leases still held on the task and cancels waiting merge runs when
///   leaving `review`.
/// - Emits a durable Trail Rule `task_updated` event carrying `cause: "device_revoked"`,
///   `previous_wait_for_device`, and `wait_for_device: null`.
///
/// Returns `(blocked_waiting_tasks, released_task_leases)`.
fn block_tasks_waiting_for_revoked_device(
    cx: &mut Ctx<'_>,
    actor: &str,
    device: &DeviceName,
) -> Result<(usize, usize)> {
    struct WaitingRow {
        id: TaskId,
        board: BoardSlug,
        status: TaskStatus,
        blocked_reason: Option<String>,
        auto: bool,
    }

    let rows: Vec<WaitingRow> = cx
        .db
        .prepare_cached(
            "SELECT t.id, t.board, t.status, t.blocked_reason, t.auto \
             FROM tasks t \
             WHERE t.wait_for_device = ?1 AND t.status IN ('open', 'blocked', 'review') \
             ORDER BY t.board, t.number",
        )?
        .query_map([device.as_str()], |r| {
            Ok(WaitingRow {
                id: parse_id(&r.get::<_, String>(0)?)?,
                board: parse_id(&r.get::<_, String>(1)?)?,
                status: parse_enum(&r.get::<_, String>(2)?)?,
                blocked_reason: r.get(3)?,
                auto: r.get(4)?,
            })
        })?
        .collect::<rusqlite::Result<_>>()?;

    if rows.is_empty() {
        return Ok((0, 0));
    }

    let now = cx.now_ms();
    let default_reason = format!("waited on device {device}, which was revoked");
    let mut blocked_count = 0usize;
    let mut released_leases = 0usize;

    for row in rows {
        let has_existing_reason = row
            .blocked_reason
            .as_deref()
            .is_some_and(|r| !r.trim().is_empty());
        let (final_reason, set_reason) = if has_existing_reason {
            (row.blocked_reason.as_deref().unwrap_or(""), None)
        } else {
            (default_reason.as_str(), Some(default_reason.as_str()))
        };

        let mut fields: Vec<&str> = Vec::new();
        if row.status != TaskStatus::Blocked {
            fields.push("status");
        }
        if set_reason.is_some() {
            fields.push("blocked_reason");
        }
        fields.push("wait_for_device");

        let updated = cx.db.execute(
            "UPDATE tasks SET \
                 status = 'blocked', \
                 blocked_reason = ?2, \
                 wait_for_device = NULL, \
                 wait_resume_status = NULL, \
                 ready_at = NULL, \
                 doing_since = NULL, \
                 version = version + 1, \
                 updated_at = ?3 \
             WHERE id = ?1 AND wait_for_device = ?4",
            params![row.id.as_str(), final_reason, now, device.as_str()],
        )?;
        if updated == 0 {
            continue;
        }

        let lease_count: i64 = cx.db.query_row(
            "SELECT COUNT(*) FROM leases WHERE task = ?1",
            [row.id.as_str()],
            |r| r.get(0),
        )?;
        if lease_count > 0 {
            released_leases += usize::try_from(lease_count).unwrap_or(0);
            crate::ops::leases::release_for_task(cx, &row.id, &row.board, actor)?;
        }

        if row.status == TaskStatus::Review {
            crate::ops::runs::cancel_waiting_merge_runs_for_task(
                cx,
                &row.id,
                actor,
                &format!(
                    "task {} moved from review to blocked because device {device} was revoked",
                    row.id
                ),
            )?;
        }

        let mut payload = serde_json::json!({
            "fields": fields,
            "wait_for_device": null,
            "previous_wait_for_device": device,
            "cause": "device_revoked",
            "auto": row.auto,
        });
        if row.status != TaskStatus::Blocked {
            payload["from"] = serde_json::json!(row.status);
            payload["to"] = serde_json::json!(TaskStatus::Blocked);
        }
        if let Some(reason) = set_reason {
            payload["blocked_reason"] = serde_json::json!(reason);
        }
        cx.emit(
            Some(&row.board),
            actor,
            EventType::TaskUpdated,
            Some(&row.id),
            payload,
        )?;
        blocked_count += 1;
    }

    Ok((blocked_count, released_leases))
}
