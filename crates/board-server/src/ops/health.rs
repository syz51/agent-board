//! Host health telemetry, cross-machine scheduled jobs, token/cache analytics,
//! and aggregated `/v1/health/overview` computation.

use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::path::Path;

use board_proto::{
    AgentId, AlertSeverity, BackupState, Board, BoardSlug, BoardStatus, ContainerStatus,
    DailyTokenBucket, DeployTrainStatus, DeviceEntry, DeviceName, DeviceRole, DeviceStatus,
    EventType, ExpiryItem, ExternalAlert, FEEDBACK_SIGNATURE_MAX, FactoryHealthSummary,
    GoalCooldownStatus, HOST_HEALTH_SAMPLES_RETENTION_DAYS, HOST_HEALTH_TTL_SECS_MAX,
    HOST_HEALTH_TTL_SECS_MIN, HealthOverview, HealthPosture, HostBackupStatus, HostCiHealth,
    HostExpiryItem, HostExternalAlert, HostHealthAck, HostHealthReport, HostHealthSummary,
    HostResourceSample, HostSchedulesAck, HostStorageQuota, HostVaultHealth, HostVersionEntry,
    IncidentCounts, LeaseHygieneItem, LeaseHygieneSummary, PostHostSchedules, QueueCounts,
    SCHEDULE_BATCH_MAX, SCHEDULE_COMMAND_CHARS_MAX, SCHEDULE_DEEP_LINK_CHARS_MAX,
    SCHEDULE_ERROR_BYTES_MAX, SCHEDULE_HISTORY_CAP, ScheduleCategory, ScheduleHistoryResponse,
    ScheduleListResponse, ScheduleSource, ScheduleState, ScheduleSummary, ScheduledJobHistoryEntry,
    ScheduledJobSnapshot, ServerHealthSummary, ServiceState, TaskId, Timestamp,
    TokenAnalyticsSummary, TokenBreakdownRow, VersionSkew, redact_secrets, redact_tail,
};
use chrono::TimeDelta;
use rusqlite::{OptionalExtension, params};
use sha2::{Digest, Sha256};

use crate::db::{Ctx, enum_str, parse_enum, parse_id, parse_json, ts};
use crate::error::{Result, invalid, not_found};
use crate::ops::boards::{effective_goal_review_every_secs, goal_review_disabled};
use crate::ops::devices::{check_token, list_entries as list_device_entries};
use crate::ops::dispatch::latest_board_goal_review_times;
use crate::ops::feedback::file_signal;
use crate::ops::runs::{
    after_merge_ready_at, has_after_merge_checks, standing_review_pass_for_task,
};
use crate::ops::usage::list_buckets as list_usage_buckets;
use crate::store::{list_boards, load_tasks};
use crate::text::cut;

const HOUR_MS: i64 = 3_600_000;
const DAY_MS: i64 = 86_400_000;
/// Maximum allowed clock skew ahead of server time for reported timestamps.
const CLOCK_SKEW_SECS: i64 = 300;
/// Maximum containers, services, storage, backups, certs, or alerts per host report.
const REPORT_LIST_MAX: usize = 256;
/// Maximum version entries per host report.
const REPORT_VERSIONS_MAX: usize = 64;
/// Maximum recent hourly samples returned per host in `GET /v1/health/overview`.
const SAMPLES_PER_HOST_MAX: i64 = 48;
/// Minimum interval between repeated reports for the same ongoing overdue job or firing alert (1h).
const HEALTH_FEEDBACK_REPEAT_COOLDOWN_MS: i64 = 3_600_000;
/// Maximum lines of redacted `last_error` tail included in auto-filed schedule feedback.
const SCHEDULE_FEEDBACK_ERROR_LINES_MAX: usize = 15;
/// Maximum UTF-8 bytes of redacted `last_error` tail included in auto-filed schedule feedback.
const SCHEDULE_FEEDBACK_ERROR_BYTES_MAX: usize = 1_024;
/// Maximum characters for an external alert's optional `state` token.
const ALERT_STATE_CHARS_MAX: usize = 32;
/// Minimum lag behind an actively reporting host before a silent `(host, source)` schedule
/// inventory becomes eligible for automatic pruning (6 hours).
const STALE_SCHEDULE_SOURCE_AFTER_MS: i64 = 6 * HOUR_MS;
/// Continuous active-host observation grace window before pruning a lagging `(host, source)`
/// (15 minutes). Prevents sleep-wake races where one source arrives seconds before another
/// after a host wakes from a long sleep.
const STALE_SCHEDULE_SOURCE_OBSERVE_GRACE_MS: i64 = 15 * 60_000;
/// Fallback freshness window for schedule-only hosts with no primary `"host"` health
/// snapshot or device heartbeat (10 minutes).
const SCHEDULE_FALLBACK_FRESH_MS: i64 = 600_000;
/// Maximum pruned `job_keys` included in a single `schedules_updated` audit event payload.
const PRUNED_EVENT_JOB_KEYS_MAX: usize = 50;

/// Summary of one [`sweep_health_feedback`] execution (used for logging and tests).
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct HealthFeedbackSweepSummary {
    pub filed: Vec<TaskId>,
    pub updated: Vec<TaskId>,
    pub skipped_cooldown: usize,
}

fn is_watchdog_alert(alert: &ExternalAlert) -> bool {
    alert.is_watchdog || alert.name.trim().eq_ignore_ascii_case("watchdog")
}

/// Returns `true` when an external alert is actively firing.
///
/// Alerts that omit `state` default to firing for backward compatibility with Alertmanager
/// bridges that only push active alerts; explicit `"pending"`, `"suppressed"`, `"resolved"`,
/// or other non-firing states are ignored.
fn is_alert_firing(alert: &ExternalAlert) -> bool {
    match alert.state.as_deref().map(str::trim) {
        None | Some("") => true,
        Some(s) => s.eq_ignore_ascii_case("firing") || s.eq_ignore_ascii_case("active"),
    }
}

fn bounded_feedback_signature(raw: String) -> String {
    if raw.chars().count() <= FEEDBACK_SIGNATURE_MAX {
        return raw;
    }
    let digest = crate::auth::hex(&Sha256::digest(raw.as_bytes()));
    let keep = FEEDBACK_SIGNATURE_MAX.saturating_sub(13);
    let head: String = raw.chars().take(keep).collect();
    format!("{head}:{}", &digest[..12])
}

fn schedule_feedback_signature(job_key: &str) -> String {
    bounded_feedback_signature(format!("schedule:{job_key}"))
}

fn alert_feedback_signature(alert_name: &str, target_host: &str) -> String {
    bounded_feedback_signature(format!("alert:{alert_name}:{target_host}"))
}

fn alert_severity_rank(sev: AlertSeverity) -> u8 {
    match sev {
        AlertSeverity::Critical => 0,
        AlertSeverity::Warning => 1,
        AlertSeverity::Info => 2,
        AlertSeverity::Unknown => 3,
    }
}

fn alert_severity_str(sev: AlertSeverity) -> &'static str {
    match sev {
        AlertSeverity::Critical => "critical",
        AlertSeverity::Warning => "warning",
        AlertSeverity::Info => "info",
        AlertSeverity::Unknown => "unknown",
    }
}

/// Validation for `POST /v1/hosts/{host}/health`.
pub(crate) fn validate_health_report(mut req: HostHealthReport) -> Result<HostHealthReport> {
    req.collector = check_token("collector", &req.collector, 40)?;
    if !(HOST_HEALTH_TTL_SECS_MIN..=HOST_HEALTH_TTL_SECS_MAX).contains(&req.ttl_secs) {
        return Err(invalid(
            format!("ttl_secs={} is out of range", req.ttl_secs),
            format!(
                "send ttl_secs between {HOST_HEALTH_TTL_SECS_MIN} and {HOST_HEALTH_TTL_SECS_MAX}"
            ),
        ));
    }
    if req.versions.len() > REPORT_VERSIONS_MAX {
        return Err(invalid(
            format!(
                "versions has {} entries; the limit is {REPORT_VERSIONS_MAX}",
                req.versions.len()
            ),
            format!("send at most {REPORT_VERSIONS_MAX} version entries"),
        ));
    }
    for (label, len) in [
        ("containers", req.containers.len()),
        ("services", req.services.len()),
        ("storage", req.storage.len()),
        ("backups", req.backups.len()),
        ("certs", req.certs.len()),
        ("alerts", req.alerts.len()),
    ] {
        if len > REPORT_LIST_MAX {
            return Err(invalid(
                format!("{label} has {len} entries; the limit is {REPORT_LIST_MAX}"),
                format!("send at most {REPORT_LIST_MAX} {label} entries"),
            ));
        }
    }
    if let Some(res) = &req.resources {
        for (name, val) in [
            ("cpu_pct", res.cpu_pct),
            ("load_1m", res.load_1m),
            ("load_5m", res.load_5m),
            ("load_15m", res.load_15m),
            ("mem_used_gib", res.mem_used_gib),
            ("mem_total_gib", res.mem_total_gib),
            ("disk_used_gib", res.disk_used_gib),
            ("disk_total_gib", res.disk_total_gib),
            ("disk_free_gib", res.disk_free_gib),
            ("disk_days_to_full", res.disk_days_to_full),
            ("slice_cpu_cap_pct", res.slice_cpu_cap_pct),
        ] {
            if let Some(v) = val
                && (!v.is_finite() || v < 0.0)
            {
                return Err(invalid(
                    format!("resources.{name}={v} must be finite and non-negative"),
                    format!("send a non-negative finite number for resources.{name}"),
                ));
            }
        }
    }
    for s in &req.storage {
        if !s.used_gib.is_finite()
            || !s.quota_gib.is_finite()
            || s.used_gib < 0.0
            || s.quota_gib < 0.0
        {
            return Err(invalid(
                format!("storage {:?} has invalid quota numbers", s.name),
                "send finite non-negative used_gib and quota_gib values",
            ));
        }
    }
    for alert in &mut req.alerts {
        if alert.severity == AlertSeverity::Unknown {
            return Err(invalid(
                format!("alert {:?} has unknown severity", alert.name),
                "send alert severity as info, warning, or critical",
            ));
        }
        if let Some(state) = &alert.state {
            let trimmed = state.trim();
            if trimmed.is_empty() {
                alert.state = None;
            } else if trimmed.chars().count() > ALERT_STATE_CHARS_MAX
                || trimmed.chars().any(char::is_control)
            {
                return Err(invalid(
                    format!("alert {:?} state {:?} is invalid", alert.name, state),
                    format!(
                        "send alert state as a short printable token (e.g. firing or pending) \
                         of at most {ALERT_STATE_CHARS_MAX} characters"
                    ),
                ));
            } else {
                alert.state = Some(trimmed.to_owned());
            }
        }
    }
    Ok(req)
}

/// Validation for `POST /v1/hosts/{host}/schedules`.
pub(crate) fn validate_schedules_report(mut req: PostHostSchedules) -> Result<PostHostSchedules> {
    if req.source == ScheduleSource::Unknown {
        return Err(invalid(
            "unknown schedule source",
            "send source as launchd, systemd, t3, cron, github, board, or other",
        ));
    }
    if req.jobs.len() > SCHEDULE_BATCH_MAX {
        return Err(invalid(
            format!(
                "jobs has {} entries; the limit is {SCHEDULE_BATCH_MAX}",
                req.jobs.len()
            ),
            format!("send at most {SCHEDULE_BATCH_MAX} scheduled jobs per source"),
        ));
    }
    let mut seen_ids = BTreeSet::new();
    for job in &mut req.jobs {
        let id = job.id.trim().to_owned();
        if id.is_empty() || id.chars().count() > 160 || id.chars().any(char::is_control) {
            return Err(invalid(
                format!("job id {:?} is invalid", job.id),
                "send a non-empty job id of at most 160 printable characters",
            ));
        }
        if !seen_ids.insert(id.clone()) {
            return Err(invalid(
                format!("duplicate job id {id:?} in batch"),
                "send each job id once per (host, source) batch",
            ));
        }
        job.id = id;
        let name = job.name.trim().to_owned();
        if name.is_empty() || name.chars().count() > 200 {
            return Err(invalid(
                format!("job {:?} name is empty or exceeds 200 characters", job.id),
                "send a non-empty name up to 200 characters",
            ));
        }
        job.name = name;
        if job.category == ScheduleCategory::Unknown {
            return Err(invalid(
                format!("job {:?} has unknown category", job.id),
                "send a valid category such as backup, monitoring, agent_ops, sync, security, maintenance, research, app, os, or other",
            ));
        }
        if job.state == ScheduleState::Unknown {
            return Err(invalid(
                format!("job {:?} has unknown state", job.id),
                "send state as ok, running, failing, overdue, never_run, or disabled",
            ));
        }
        if job.schedule_human.trim().is_empty() || job.schedule_human.chars().count() > 120 {
            return Err(invalid(
                format!(
                    "job {:?} schedule_human is empty or exceeds 120 characters",
                    job.id
                ),
                "send a concise human cadence up to 120 characters",
            ));
        }
        if job.schedule_raw.chars().count() > 500 {
            return Err(invalid(
                format!("job {:?} schedule_raw exceeds 500 characters", job.id),
                "shorten schedule_raw to at most 500 characters",
            ));
        }
        if let Some(err) = &mut job.last_error
            && err.len() > SCHEDULE_ERROR_BYTES_MAX
        {
            *err = truncate_utf8_bytes(err, SCHEDULE_ERROR_BYTES_MAX);
        }
        if let Some(cmd) = &mut job.command_preview
            && cmd.chars().count() > SCHEDULE_COMMAND_CHARS_MAX
        {
            *cmd = cmd.chars().take(SCHEDULE_COMMAND_CHARS_MAX).collect();
        }
        if let Some(link) = &job.deep_link {
            let trimmed = link.trim();
            if trimmed.is_empty() {
                job.deep_link = None;
            } else if trimmed.chars().count() > SCHEDULE_DEEP_LINK_CHARS_MAX
                || trimmed.chars().any(|c| c.is_whitespace() || c.is_control())
                || !(trimmed.starts_with("https://")
                    || trimmed.starts_with("t3://")
                    || trimmed.starts_with("t3-thread://")
                    || (trimmed.starts_with('/') && !trimmed.starts_with("//")))
            {
                return Err(invalid(
                    format!("job {:?} deep_link {trimmed:?} is invalid", job.id),
                    "send deep_link starting with https://, t3://, t3-thread://, or / without whitespace",
                ));
            } else {
                job.deep_link = Some(trimmed.to_owned());
            }
        }
    }
    Ok(req)
}

fn truncate_utf8_bytes(s: &str, max_bytes: usize) -> String {
    if s.len() <= max_bytes {
        return s.to_owned();
    }
    let mut end = max_bytes;
    while end > 0 && !s.is_char_boundary(end) {
        end -= 1;
    }
    s[..end].to_owned()
}

fn clamp_reported_at(reported_at: Option<Timestamp>, now: Timestamp) -> Result<Timestamp> {
    match reported_at {
        Some(at) => {
            if at > now + TimeDelta::seconds(CLOCK_SKEW_SECS) {
                return Err(invalid(
                    format!("reported_at {at} is ahead of the server's clock"),
                    "send the time collected on the host and check NTP synchronization",
                ));
            }
            Ok(at)
        }
        None => Ok(now),
    }
}

/// Computes a deterministic hash of state-significant fields in a health report so steady-state
/// CPU/RAM/disk ticks do not emit noisy `host_health_updated` events, while alert/service/
/// container/backup/version/cert changes emit immediately over SSE.
fn health_summary_hash(report: &HostHealthReport) -> String {
    let mut hasher = Sha256::new();
    let digest_obj = serde_json::json!({
        "versions": report.versions,
        "containers": report.containers.iter().map(|c| (&c.name, &c.state, &c.health, c.restarts)).collect::<Vec<_>>(),
        "services": report.services.iter().map(|s| (&s.name, s.state, s.restarts)).collect::<Vec<_>>(),
        "backups": report.backups.iter().map(|b| (&b.target, b.state)).collect::<Vec<_>>(),
        "certs": report.certs.iter().map(|c| (&c.name, c.ok, c.expires_at)).collect::<Vec<_>>(),
        "alerts": report.alerts.iter().map(|a| (&a.name, a.severity, &a.state, a.is_watchdog, &a.host)).collect::<Vec<_>>(),
        "vault": report.vault.as_ref().map(|v| (v.reachable, v.sealed, v.audit_ok)),
        "ci": report.ci.as_ref().map(|c| (c.poller_fresh, c.egress_ok, c.webhook_errors)),
        "network": report.network.as_ref().map(|n| (n.tailscale_online, n.heartbeat_ok)),
    });
    hasher.update(digest_obj.to_string().as_bytes());
    crate::auth::hex(&hasher.finalize())
}

/// `POST /v1/hosts/{host}/health`: stores the latest snapshot for `(host, collector)`, updates
/// the hourly `host_health_samples` rollup, prunes samples older than 30 days, and emits a
/// `host_health_updated` event when state-significant fields changed.
pub(crate) fn upsert_host_health(
    cx: &mut Ctx<'_>,
    actor: &str,
    host: &DeviceName,
    mut report: HostHealthReport,
) -> Result<HostHealthAck> {
    let reported_at = clamp_reported_at(report.reported_at, cx.now)?;
    report.reported_at = Some(reported_at);
    let reported_ms = reported_at.timestamp_millis();
    let now_ms = cx.now_ms();
    let collector = report.collector.clone();
    let ttl_secs = report.ttl_secs;
    let summary_hash = health_summary_hash(&report);
    let report_json = serde_json::to_string(&report).expect("HostHealthReport serializes");

    let prev_hash: Option<String> = cx
        .db
        .query_row(
            "SELECT summary_hash FROM host_health_snapshots WHERE host = ?1 AND collector = ?2",
            params![host.as_str(), &collector],
            |r| r.get(0),
        )
        .optional()?;

    cx.db.execute(
        "INSERT INTO host_health_snapshots \
         (host, collector, report_json, summary_hash, reported_at, ttl_secs, updated_at) \
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7) \
         ON CONFLICT (host, collector) DO UPDATE SET \
             report_json = excluded.report_json, \
             summary_hash = excluded.summary_hash, \
             reported_at = excluded.reported_at, \
             ttl_secs = excluded.ttl_secs, \
             updated_at = excluded.updated_at",
        params![
            host.as_str(),
            &collector,
            &report_json,
            &summary_hash,
            reported_ms,
            ttl_secs as i64,
            now_ms,
        ],
    )?;

    // Keep `devices.sleepable` as the single source of truth across `/health`, `/schedules`,
    // `/fleet`, and MCP `devices`: when the primary `"host"` collector reports an explicit
    // `sleepable` flag, sync it onto the device row so admin `PATCH /v1/admin/devices/{name}`
    // can also cleanly clear or set it while the host is offline.
    if collector == "host"
        && let Some(sleepable) = report.sleepable
    {
        cx.db.execute(
            "UPDATE devices SET sleepable = ?2 WHERE name = ?1 AND revoked_at IS NULL",
            params![host.as_str(), sleepable],
        )?;
    }

    let mut recorded_sample = false;
    if let Some(res) = &report.resources {
        let mem_pct = match (res.mem_used_gib, res.mem_total_gib) {
            (Some(u), Some(t)) if t > 0.0 => Some(((u / t) * 100.0).clamp(0.0, 100.0)),
            _ => None,
        };
        let disk_pct = match (res.disk_used_gib, res.disk_total_gib) {
            (Some(u), Some(t)) if t > 0.0 => Some(((u / t) * 100.0).clamp(0.0, 100.0)),
            _ => None,
        };
        if res.cpu_pct.is_some()
            || mem_pct.is_some()
            || disk_pct.is_some()
            || res.disk_free_gib.is_some()
        {
            let hour_bucket = reported_ms.div_euclid(HOUR_MS) * HOUR_MS;
            cx.db.execute(
                "INSERT INTO host_health_samples \
                 (host, hour_bucket, cpu_pct, mem_used_pct, disk_used_pct, disk_free_gib, samples, recorded_at) \
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, 1, ?7) \
                 ON CONFLICT (host, hour_bucket) DO UPDATE SET \
                     cpu_pct = COALESCE(excluded.cpu_pct, host_health_samples.cpu_pct), \
                     mem_used_pct = COALESCE(excluded.mem_used_pct, host_health_samples.mem_used_pct), \
                     disk_used_pct = COALESCE(excluded.disk_used_pct, host_health_samples.disk_used_pct), \
                     disk_free_gib = COALESCE(excluded.disk_free_gib, host_health_samples.disk_free_gib), \
                     samples = host_health_samples.samples + 1, \
                     recorded_at = excluded.recorded_at",
                params![
                    host.as_str(),
                    hour_bucket,
                    res.cpu_pct,
                    mem_pct,
                    disk_pct,
                    res.disk_free_gib,
                    now_ms,
                ],
            )?;
            recorded_sample = true;
        }
    }

    // Keep hourly samples strictly bounded to 30 days.
    prune_samples(cx)?;

    // Track continuous firing duration for external alerts and auto-file deduplicated
    // feedback when `defaults.health_feedback_enabled` is on.
    reconcile_host_alerts(cx, host, &collector, &report.alerts, reported_ms)?;

    if prev_hash.as_deref() != Some(summary_hash.as_str()) {
        cx.emit(
            None,
            actor,
            EventType::HostHealthUpdated,
            None,
            serde_json::json!({
                "host": host,
                "collector": collector,
            }),
        )?;
    }

    Ok(HostHealthAck {
        host: host.clone(),
        collector,
        reported_at,
        ttl_secs,
        recorded_sample,
    })
}

/// Deletes `host_health_samples` older than 30 days (called on sample write and in the minute sweeper).
pub(crate) fn prune_samples(cx: &Ctx<'_>) -> Result<usize> {
    let cutoff = cx
        .now_ms()
        .saturating_sub(HOST_HEALTH_SAMPLES_RETENTION_DAYS * DAY_MS);
    Ok(cx.db.execute(
        "DELETE FROM host_health_samples WHERE recorded_at < ?1",
        [cutoff],
    )?)
}

/// Counts of telemetry and schedule rows removed when a device is revoked.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(crate) struct RevokedTelemetryCleanup {
    pub health_snapshots: usize,
    pub health_samples: usize,
    pub external_alerts: usize,
    pub scheduled_jobs: usize,
}

fn prune_schedule_source_for_revoked_device(
    cx: &mut Ctx<'_>,
    actor: &str,
    host: &str,
    source: &str,
    source_reported_ms: i64,
) -> Result<usize> {
    let job_keys: Vec<String> = cx
        .db
        .prepare_cached(
            "SELECT job_key FROM scheduled_jobs \
             WHERE host = ?1 AND source = ?2 ORDER BY job_key ASC",
        )?
        .query_map(params![host, source], |r| r.get(0))?
        .collect::<rusqlite::Result<_>>()?;
    let pruned = cx.db.execute(
        "DELETE FROM scheduled_jobs WHERE host = ?1 AND source = ?2",
        params![host, source],
    )?;
    if pruned > 0 {
        let sample_keys: Vec<&str> = job_keys
            .iter()
            .take(PRUNED_EVENT_JOB_KEYS_MAX)
            .map(String::as_str)
            .collect();
        cx.emit(
            None,
            actor,
            EventType::SchedulesUpdated,
            None,
            serde_json::json!({
                "host": host,
                "source": source,
                "upserted": 0,
                "pruned": pruned,
                "history_recorded": 0,
                "reason": "device_revoked",
                "last_reported_at": ts(source_reported_ms),
                "job_keys": sample_keys,
                "job_keys_truncated": job_keys.len() > PRUNED_EVENT_JOB_KEYS_MAX,
            }),
        )?;
    }
    Ok(pruned)
}

/// Prunes all host telemetry snapshots, hourly samples, external alert state, and scheduled
/// jobs (cascading `scheduled_job_history` and `telegram_schedule_alerts`) owned by a revoked
/// device. Emits one `schedules_updated` (`reason: "device_revoked"`) event per pruned source.
pub(crate) fn prune_for_revoked_device(
    cx: &mut Ctx<'_>,
    actor: &str,
    host: &DeviceName,
) -> Result<RevokedTelemetryCleanup> {
    let health_snapshots = cx.db.execute(
        "DELETE FROM host_health_snapshots WHERE host = ?1",
        [host.as_str()],
    )?;
    let health_samples = cx.db.execute(
        "DELETE FROM host_health_samples WHERE host = ?1",
        [host.as_str()],
    )?;
    let external_alerts = cx.db.execute(
        "DELETE FROM external_alert_state WHERE reporter_host = ?1",
        [host.as_str()],
    )?;

    let schedule_sources: Vec<(String, i64)> = cx
        .db
        .prepare_cached(
            "SELECT source, MAX(reported_at) FROM scheduled_jobs \
             WHERE host = ?1 GROUP BY source ORDER BY source",
        )?
        .query_map([host.as_str()], |r| Ok((r.get(0)?, r.get(1)?)))?
        .collect::<rusqlite::Result<_>>()?;
    let mut scheduled_jobs = 0usize;
    for (source, source_reported_ms) in schedule_sources {
        scheduled_jobs += prune_schedule_source_for_revoked_device(
            cx,
            actor,
            host.as_str(),
            &source,
            source_reported_ms,
        )?;
    }

    Ok(RevokedTelemetryCleanup {
        health_snapshots,
        health_samples,
        external_alerts,
        scheduled_jobs,
    })
}

/// Automatically prunes stale `(host, source)` rows from `scheduled_jobs` when:
/// 1. The owning device has been revoked (`devices.revoked_at IS NOT NULL`), or
/// 2. The host is actively online/reporting (via another schedule source, its primary `"host"`
///    health collector, or a fresh device heartbeat) while this `(host, source)` has lagged
///    behind for at least [`STALE_SCHEDULE_SOURCE_AFTER_MS`] (6 hours) and remained absent
///    across [`STALE_SCHEDULE_SOURCE_OBSERVE_GRACE_MS`] (15 minutes) of continuous active-host
///    observation.
///
/// Offline and sleeping hosts never have their schedules pruned, and going offline resets
/// `stale_since` so sleep-wake cycles never lose live sources or their run history. Every
/// pruned `(host, source)` records a durable `schedules_updated` event with cause and counts.
pub(crate) fn prune_stale_schedules(cx: &mut Ctx<'_>) -> Result<usize> {
    struct SourceGroup {
        host: String,
        source: String,
        source_reported_ms: i64,
        min_stale_since: Option<i64>,
        stale_marked_rows: i64,
    }

    let groups: Vec<SourceGroup> = cx
        .db
        .prepare_cached(
            "SELECT host, source, MAX(reported_at), MIN(stale_since), \
                    SUM(CASE WHEN stale_since IS NOT NULL THEN 1 ELSE 0 END) \
             FROM scheduled_jobs \
             GROUP BY host, source \
             ORDER BY host, source",
        )?
        .query_map([], |r| {
            Ok(SourceGroup {
                host: r.get(0)?,
                source: r.get(1)?,
                source_reported_ms: r.get(2)?,
                min_stale_since: r.get(3)?,
                stale_marked_rows: r.get(4)?,
            })
        })?
        .collect::<rusqlite::Result<_>>()?;
    if groups.is_empty() {
        return Ok(0);
    }

    let now_ms = cx.now_ms();
    let device_stale_ms = cx.s.device_stale_ms();

    let revoked_devices: HashSet<String> = cx
        .db
        .prepare_cached("SELECT name FROM devices WHERE revoked_at IS NOT NULL")?
        .query_map([], |r| r.get(0))?
        .collect::<rusqlite::Result<_>>()?;

    let device_heartbeats: HashMap<String, i64> = cx
        .db
        .prepare_cached(
            "SELECT name, heartbeat_at FROM devices \
             WHERE revoked_at IS NULL AND heartbeat_at IS NOT NULL",
        )?
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?
        .collect::<rusqlite::Result<_>>()?;

    let host_health_primary: HashMap<String, (i64, i64)> = cx
        .db
        .prepare_cached(
            "SELECT host, reported_at, ttl_secs \
             FROM host_health_snapshots \
             WHERE collector = 'host'",
        )?
        .query_map([], |r| {
            let reported_at: i64 = r.get(1)?;
            let ttl_secs: i64 = r.get(2)?;
            let expiry = reported_at.saturating_add(ttl_secs.saturating_mul(1_000));
            Ok((r.get(0)?, (reported_at, expiry)))
        })?
        .collect::<rusqlite::Result<_>>()?;

    let mut schedules_by_host: HashMap<&str, Vec<(&str, i64)>> = HashMap::new();
    for g in &groups {
        schedules_by_host
            .entry(g.host.as_str())
            .or_default()
            .push((g.source.as_str(), g.source_reported_ms));
    }

    let mut total_pruned: usize = 0;

    for g in &groups {
        if revoked_devices.contains(&g.host) {
            total_pruned += prune_schedule_source_for_revoked_device(
                cx,
                "server",
                &g.host,
                &g.source,
                g.source_reported_ms,
            )?;
            continue;
        }

        let other_schedule_reported_ms = schedules_by_host
            .get(g.host.as_str())
            .into_iter()
            .flatten()
            .filter(|&&(src, _)| src != g.source.as_str())
            .map(|&(_, rep)| rep)
            .max();
        let host_health = host_health_primary.get(&g.host).copied();
        let heartbeat_ms = device_heartbeats.get(&g.host).copied();

        let heartbeat_stale =
            heartbeat_ms.is_some_and(|hb| now_ms.saturating_sub(hb) > device_stale_ms);
        let health_fresh = host_health.is_some_and(|(_, exp)| now_ms <= exp);
        let other_schedule_fresh = other_schedule_reported_ms
            .is_some_and(|rep| now_ms <= rep.saturating_add(SCHEDULE_FALLBACK_FRESH_MS));
        let heartbeat_fresh =
            heartbeat_ms.is_some_and(|hb| now_ms.saturating_sub(hb) <= device_stale_ms);

        let host_online =
            !heartbeat_stale && (health_fresh || other_schedule_fresh || heartbeat_fresh);

        let mut host_active_ms: Option<i64> = None;
        if health_fresh && let Some((rep, _)) = host_health {
            host_active_ms = Some(host_active_ms.map_or(rep, |prev| prev.max(rep)));
        }
        if other_schedule_fresh && let Some(rep) = other_schedule_reported_ms {
            host_active_ms = Some(host_active_ms.map_or(rep, |prev| prev.max(rep)));
        }
        if heartbeat_fresh && let Some(hb) = heartbeat_ms {
            host_active_ms = Some(host_active_ms.map_or(hb, |prev| prev.max(hb)));
        }

        let lagging = host_online
            && host_active_ms.is_some_and(|active_ms| {
                active_ms.saturating_sub(g.source_reported_ms) >= STALE_SCHEDULE_SOURCE_AFTER_MS
                    && now_ms.saturating_sub(g.source_reported_ms) >= STALE_SCHEDULE_SOURCE_AFTER_MS
            });

        if !lagging {
            if g.stale_marked_rows > 0 {
                cx.db.execute(
                    "UPDATE scheduled_jobs SET stale_since = NULL \
                     WHERE host = ?1 AND source = ?2",
                    params![&g.host, &g.source],
                )?;
            }
            continue;
        }

        match g.min_stale_since {
            None => {
                cx.db.execute(
                    "UPDATE scheduled_jobs SET stale_since = ?3 \
                     WHERE host = ?1 AND source = ?2",
                    params![&g.host, &g.source, now_ms],
                )?;
            }
            Some(since) if now_ms < since => {
                cx.db.execute(
                    "UPDATE scheduled_jobs SET stale_since = ?3 \
                     WHERE host = ?1 AND source = ?2",
                    params![&g.host, &g.source, now_ms],
                )?;
            }
            Some(since)
                if now_ms.saturating_sub(since) >= STALE_SCHEDULE_SOURCE_OBSERVE_GRACE_MS =>
            {
                let job_keys: Vec<String> = cx
                    .db
                    .prepare_cached(
                        "SELECT job_key FROM scheduled_jobs \
                         WHERE host = ?1 AND source = ?2 ORDER BY job_key ASC",
                    )?
                    .query_map(params![&g.host, &g.source], |r| r.get(0))?
                    .collect::<rusqlite::Result<_>>()?;
                let pruned = cx.db.execute(
                    "DELETE FROM scheduled_jobs WHERE host = ?1 AND source = ?2",
                    params![&g.host, &g.source],
                )?;
                if pruned > 0 {
                    let stale_secs = now_ms.saturating_sub(g.source_reported_ms).max(0) / 1_000;
                    let observed_missing_secs = now_ms.saturating_sub(since).max(0) / 1_000;
                    let sample_keys: Vec<&str> = job_keys
                        .iter()
                        .take(PRUNED_EVENT_JOB_KEYS_MAX)
                        .map(String::as_str)
                        .collect();
                    cx.emit(
                        None,
                        "server",
                        EventType::SchedulesUpdated,
                        None,
                        serde_json::json!({
                            "host": &g.host,
                            "source": &g.source,
                            "upserted": 0,
                            "pruned": pruned,
                            "history_recorded": 0,
                            "reason": "stale_source",
                            "stale_secs": stale_secs,
                            "observed_missing_secs": observed_missing_secs,
                            "last_reported_at": ts(g.source_reported_ms),
                            "job_keys": sample_keys,
                            "job_keys_truncated": job_keys.len() > PRUNED_EVENT_JOB_KEYS_MAX,
                        }),
                    )?;
                    total_pruned += pruned;
                }
            }
            Some(_) => {}
        }
    }

    Ok(total_pruned)
}

struct PrevScheduledJob {
    state: String,
    enabled: bool,
    schedule_human: String,
    schedule_raw: String,
    last_run_at: Option<i64>,
    next_run_at: Option<i64>,
    expected_interval_secs: Option<i64>,
    last_exit_code: Option<i32>,
    run_count: Option<i64>,
    run_count_observed_at: Option<i64>,
    last_error: Option<String>,
    reported_at: i64,
    consecutive_failures: u32,
    failure_filed_streak: u32,
    overdue_filed_at: Option<i64>,
    unhealthy_reports: u32,
    unhealthy_since: Option<i64>,
}

struct ResolvedScheduleTimes {
    last_run_ms: Option<i64>,
    next_run_ms: Option<i64>,
    run_count_observed_at: Option<i64>,
    run_observed: bool,
    incoming_explains_run: bool,
}

fn earlier_opt(a: Option<i64>, b: Option<i64>) -> Option<i64> {
    match (a, b) {
        (Some(x), Some(y)) => Some(x.min(y)),
        (Some(x), None) | (None, Some(x)) => Some(x),
        (None, None) => None,
    }
}

fn is_pure_launchd_calendar(schedule_raw: &str) -> bool {
    schedule_raw.contains("StartCalendarInterval=") && !schedule_raw.contains("StartInterval=")
}

fn is_single_slot_pure_launchd_calendar(schedule_raw: &str) -> bool {
    is_pure_launchd_calendar(schedule_raw)
        && !schedule_raw.contains("StartCalendarInterval=[")
        && (!schedule_raw.contains("StartCalendarInterval={") || schedule_raw.contains("\"Hour\""))
}

fn is_pure_launchd_interval(schedule_raw: &str) -> bool {
    schedule_raw.contains("StartInterval=") && !schedule_raw.contains("StartCalendarInterval=")
}

/// Resolves the next launchd run candidate. Pure `StartCalendarInterval` jobs fire only on
/// explicit calendar slots (never on an `observed + expected_interval_secs` timer), so clamping
/// them by `interval_next` falsely flags 31-day monthly, multi-slot, and DST-spanning schedules
/// overdue; `StartInterval` and combined jobs clamp by `interval_next` to catch stalls.
fn bound_launchd_next_run(
    pure_calendar: bool,
    candidate: Option<i64>,
    interval_next: Option<i64>,
    fallback: Option<i64>,
) -> Option<i64> {
    if pure_calendar {
        candidate.or(interval_next).or(fallback)
    } else {
        earlier_opt(candidate, interval_next).or(fallback)
    }
}

/// Resolves effective `(last_run_at, next_run_at, run_count_observed_at)` for a reported job.
///
/// For `launchd`, `launchctl print` exposes a monotonic `runs` counter and `last exit code`, but
/// no last-run timestamp, so host collectors infer `last_run_at` from stdout/stderr log mtime.
/// Clean silent jobs (`last_exit_code == 0`) increment `runs` without updating log mtime. This
/// tracks `run_count` deltas (and resets after reboot/reload) so silent runs advance `last_run_at`,
/// `next_run_at`, and history timestamps, while still flagging jobs `overdue` if `runs` stops
/// advancing for longer than `expected_interval_secs + grace`.
///
/// Non-`launchd` sources (`systemd`, `t3`, etc.) provide authoritative timestamps and normally
/// pass through unchanged, except when a sleepable host resumes across a healthy job's deadline
/// without a future `next_run_at` (e.g. a `systemd` timer reporting `next_run_at: None` or
/// `<= reported_ms` on wake): in that case `next_run_at` is re-anchored to
/// `reported_ms + expected_interval_secs` (tracked via `run_count_observed_at`) and preserved
/// across subsequent polls until a new run, a real post-wake `next_run_at`, a schedule edit, or
/// a non-healthy state arrives.
#[allow(clippy::too_many_arguments)]
fn resolve_schedule_timestamps(
    source: ScheduleSource,
    state: ScheduleState,
    enabled: bool,
    schedule_raw: &str,
    incoming_last_run_ms: Option<i64>,
    incoming_next_run_ms: Option<i64>,
    expected_secs: Option<i64>,
    last_exit_code: Option<i32>,
    run_count: Option<i64>,
    reported_ms: i64,
    prev: Option<&PrevScheduledJob>,
    wake_after_sleep: bool,
) -> ResolvedScheduleTimes {
    if source != ScheduleSource::Launchd {
        let count_increased = match (prev.and_then(|p| p.run_count), run_count) {
            (Some(old), Some(new)) => new > old,
            (None, Some(new)) => new > 0,
            _ => false,
        };
        let incoming_explains_run = match (prev.and_then(|p| p.last_run_at), incoming_last_run_ms) {
            (Some(old), Some(new)) => new > old,
            (None, Some(_)) => true,
            _ => false,
        };
        let interval_ms = expected_secs
            .filter(|&s| s > 0)
            .map(|s| s.saturating_mul(1_000));
        let (next_run_ms, run_count_observed_at) = if enabled
            && wake_after_sleep
            && let Some(iv) = interval_ms
            && incoming_next_run_ms.is_none_or(|n| n <= reported_ms)
            && ((!count_increased && !incoming_explains_run)
                || incoming_last_run_ms.is_some_and(|l| l.saturating_add(iv) <= reported_ms))
        {
            (Some(reported_ms.saturating_add(iv)), Some(reported_ms))
        } else if enabled
            && !count_increased
            && !incoming_explains_run
            && matches!(
                state,
                ScheduleState::Ok | ScheduleState::NeverRun | ScheduleState::Running
            )
            && let Some(p) = prev
            && p.enabled
            && let (Some(obs), Some(prev_next)) = (p.run_count_observed_at, p.next_run_at)
            && p.expected_interval_secs == expected_secs
            && normalize_schedule_raw(&p.schedule_raw) == normalize_schedule_raw(schedule_raw)
            && incoming_next_run_ms.is_none_or(|n| n <= obs)
        {
            (Some(prev_next), Some(obs))
        } else {
            (incoming_next_run_ms, None)
        };
        return ResolvedScheduleTimes {
            last_run_ms: incoming_last_run_ms,
            next_run_ms,
            run_count_observed_at,
            run_observed: count_increased,
            incoming_explains_run,
        };
    }

    let Some(new_rc) = run_count else {
        let incoming_explains_run = match (prev.and_then(|p| p.last_run_at), incoming_last_run_ms) {
            (Some(old), Some(new)) => new > old,
            (None, Some(_)) => true,
            _ => false,
        };
        return ResolvedScheduleTimes {
            last_run_ms: incoming_last_run_ms,
            next_run_ms: incoming_next_run_ms,
            run_count_observed_at: None,
            run_observed: false,
            incoming_explains_run,
        };
    };

    // Disabled launchd jobs have no upcoming run: never fabricate or retain a next_run_at, and
    // clear `run_count_observed_at` so re-enabling later starts a fresh observation window rather
    // than immediately flagging overdue against a pre-disable deadline.
    if !enabled {
        let last_run_ms = match (prev.and_then(|p| p.last_run_at), incoming_last_run_ms) {
            (Some(old), Some(inc)) => Some(old.max(inc)),
            (Some(old), None) => Some(old),
            (None, Some(inc)) => Some(inc),
            (None, None) => None,
        };
        return ResolvedScheduleTimes {
            last_run_ms,
            next_run_ms: None,
            run_count_observed_at: None,
            run_observed: false,
            incoming_explains_run: false,
        };
    }

    let interval_ms = expected_secs
        .filter(|&s| s > 0)
        .map(|s| s.saturating_mul(1_000));
    let pure_calendar = is_pure_launchd_calendar(schedule_raw);
    let pure_interval = is_pure_launchd_interval(schedule_raw);
    // For single-slot pure `StartCalendarInterval` jobs with daily-or-longer cadence, reject an
    // `incoming_next_run_ms` less than half an interval after `last_run_ms`. Older host binaries
    // compute a duplicate local slot ~1h after a clean run when launchd and `chrono::Local`
    // disagree on timezone offset (travel or DST fallback); falling back to `last_run_ms +
    // interval_ms` prevents false overdue alerts without affecting multi-slot arrays.
    let premature_calendar_min_gap_ms = if is_single_slot_pure_launchd_calendar(schedule_raw) {
        expected_secs
            .filter(|&s| s >= 86_400)
            .map(|s| s.saturating_mul(1_000) / 2)
    } else {
        None
    };
    let is_premature_calendar_next = |next_ms: i64, anchor_last_run_ms: Option<i64>| -> bool {
        let (Some(min_gap_ms), Some(last_ms)) = (premature_calendar_min_gap_ms, anchor_last_run_ms)
        else {
            return false;
        };
        next_ms < last_ms.saturating_add(min_gap_ms)
    };

    // A job that has never run (or was reloaded/rebooted back to runs=0).
    // When `prev` already recorded a prior run (or a persisted log proves one), preserve
    // `last_run_at`, and bound `next_run_at` to a fresh post-boot observation window (anchored at
    // `observed`) so a host rebooted after being off/asleep is not falsely flagged `overdue`
    // before its post-boot interval elapses.
    if new_rc == 0 {
        let schedule_unchanged = prev.is_some_and(|p| {
            p.expected_interval_secs == expected_secs && p.schedule_raw == schedule_raw
        });
        let observed = if wake_after_sleep {
            reported_ms
        } else {
            prev.filter(|p| p.enabled && p.run_count == Some(0) && schedule_unchanged)
                .and_then(|p| p.run_count_observed_at)
                .unwrap_or(reported_ms)
        };
        let last_run_ms = match (prev.and_then(|p| p.last_run_at), incoming_last_run_ms) {
            (Some(old), Some(inc)) => Some(old.max(inc)),
            (Some(old), None) => Some(old),
            (None, Some(inc)) => Some(inc),
            (None, None) => None,
        };
        let had_prior_run = last_run_ms.is_some()
            || matches!(state, ScheduleState::Ok | ScheduleState::Failing)
            || prev.is_some_and(|p| {
                p.enabled
                    && (p.last_run_at.is_some()
                        || p.run_count.unwrap_or(0) > 0
                        || matches!(p.state.as_str(), "ok" | "failing"))
            });
        let next_run_ms = if had_prior_run {
            let interval_next = interval_ms.map(|iv| {
                let anchor = if wake_after_sleep {
                    observed
                } else {
                    last_run_ms
                        .filter(|&l| {
                            incoming_next_run_ms
                                .is_some_and(|n| is_premature_calendar_next(n, Some(l)))
                        })
                        .unwrap_or(observed)
                };
                anchor.saturating_add(iv)
            });
            if pure_interval {
                // Pure `StartInterval` timers restart from boot/load when `runs == 0`: anchor to
                // the post-boot observation window instead of any pre-reboot deadline still carried
                // by `prev.next_run_at` or an older collector's `log_mtime + StartInterval`.
                interval_next.or(incoming_next_run_ms)
            } else {
                let incoming_future = incoming_next_run_ms
                    .filter(|&n| n > observed && !is_premature_calendar_next(n, last_run_ms));
                if wake_after_sleep {
                    if pure_calendar {
                        incoming_future.or(interval_next).or(incoming_next_run_ms)
                    } else {
                        interval_next.or(incoming_future).or(incoming_next_run_ms)
                    }
                } else {
                    let prev_reboot_reset = prev.is_some_and(|p| p.run_count.unwrap_or(0) > 0);
                    let prev_future = if schedule_unchanged && (pure_calendar || !prev_reboot_reset)
                    {
                        prev.filter(|p| p.enabled)
                            .and_then(|p| p.next_run_at)
                            .filter(|&n| {
                                n > observed && !is_premature_calendar_next(n, last_run_ms)
                            })
                    } else {
                        None
                    };
                    bound_launchd_next_run(
                        pure_calendar,
                        incoming_future.or(prev_future),
                        interval_next,
                        incoming_next_run_ms,
                    )
                }
            }
        } else {
            incoming_next_run_ms
        };
        return ResolvedScheduleTimes {
            last_run_ms,
            next_run_ms,
            run_count_observed_at: Some(observed),
            run_observed: false,
            incoming_explains_run: false,
        };
    }

    const MTIME_SLOP_MS: i64 = 5_000;

    let Some(p) = prev else {
        // First time the server sees this launchd job. If it is healthy (ok + exit 0) with a
        // StartInterval cadence and missing/stale next_run_at (or a far-future calendar slot on
        // a combined StartInterval + StartCalendarInterval job), bound next_run_at by a single
        // interval observation window instead of falsely marking it overdue immediately.
        let healthy_ok = state == ScheduleState::Ok && last_exit_code == Some(0);
        let next_run_ms = if healthy_ok {
            let incoming_future = incoming_next_run_ms.filter(|&n| {
                n > reported_ms && !is_premature_calendar_next(n, incoming_last_run_ms)
            });
            let interval_next = interval_ms.map(|iv| {
                let anchor = incoming_last_run_ms
                    .filter(|&l| {
                        incoming_next_run_ms.is_some_and(|n| is_premature_calendar_next(n, Some(l)))
                    })
                    .unwrap_or(reported_ms);
                anchor.saturating_add(iv)
            });
            bound_launchd_next_run(
                pure_calendar,
                incoming_future,
                interval_next,
                incoming_next_run_ms,
            )
        } else {
            incoming_next_run_ms
        };
        return ResolvedScheduleTimes {
            last_run_ms: incoming_last_run_ms,
            next_run_ms,
            run_count_observed_at: Some(reported_ms),
            run_observed: false,
            incoming_explains_run: incoming_last_run_ms.is_some(),
        };
    };

    let count_increased = match p.run_count {
        Some(old) => new_rc > old,
        None => new_rc > 0,
    };
    // Reboot or launchctl bootout+bootstrap resets `runs` to a smaller positive number once it
    // executes again.
    let count_reset_with_run = matches!(p.run_count, Some(old) if new_rc < old && new_rc > 0);
    let runs_delta = match p.run_count {
        Some(old) if new_rc > old => new_rc - old,
        Some(old) if new_rc < old && new_rc > 0 => new_rc,
        None if new_rc > 0 => new_rc,
        _ => 0,
    };
    let incoming_fresh_mtime = incoming_last_run_ms.is_some_and(|m| {
        let newer_than_prev = m >= p.reported_at.saturating_sub(MTIME_SLOP_MS)
            && p.last_run_at.is_none_or(|old| m > old);
        // If multiple runs occurred since the last poll and `m + interval <= reported_ms`, at
        // least one later run in that burst was silent, so `m` is not the latest run's timestamp.
        let stale_after_multi_run =
            runs_delta > 1 && interval_ms.is_some_and(|iv| m.saturating_add(iv) <= reported_ms);
        newer_than_prev && !stale_after_multi_run
    });

    let wake_reanchored_next = |anchor_last_run_ms: Option<i64>| -> Option<i64> {
        let incoming_future = incoming_next_run_ms
            .filter(|&n| n > reported_ms && !is_premature_calendar_next(n, anchor_last_run_ms));
        let wake_interval_next = interval_ms.map(|iv| reported_ms.saturating_add(iv));
        if pure_calendar {
            incoming_future
                .or(wake_interval_next)
                .or(incoming_next_run_ms)
        } else {
            wake_interval_next
                .or(incoming_future)
                .or(incoming_next_run_ms)
        }
    };

    if count_increased || count_reset_with_run {
        let last_run_ms = if incoming_fresh_mtime {
            incoming_last_run_ms
        } else {
            Some(reported_ms)
        };
        let next_run_ms = if incoming_fresh_mtime {
            let incoming_after_last = incoming_next_run_ms.filter(|&n| {
                last_run_ms.is_none_or(|l| n > l) && !is_premature_calendar_next(n, last_run_ms)
            });
            let interval_next = last_run_ms
                .zip(interval_ms)
                .map(|(l, iv)| l.saturating_add(iv));
            let resolved = bound_launchd_next_run(
                pure_calendar,
                incoming_after_last,
                interval_next,
                incoming_next_run_ms,
            );
            // If the job ran between the last pre-sleep schedule poll and sleep, its
            // pre-sleep `last_run_ms + interval` is already in the past on wake; re-anchor
            // `next_run_ms` to the post-wake window while preserving `last_run_ms` and
            // `run_observed` / `incoming_explains_run`.
            if wake_after_sleep && resolved.is_none_or(|n| n <= reported_ms) {
                wake_reanchored_next(last_run_ms)
            } else {
                resolved
            }
        } else {
            let incoming_future = incoming_next_run_ms
                .filter(|&n| n > reported_ms && !is_premature_calendar_next(n, last_run_ms));
            let interval_next = interval_ms.map(|iv| reported_ms.saturating_add(iv));
            bound_launchd_next_run(
                pure_calendar,
                incoming_future,
                interval_next,
                incoming_next_run_ms,
            )
        };
        return ResolvedScheduleTimes {
            last_run_ms,
            next_run_ms,
            run_count_observed_at: Some(reported_ms),
            run_observed: true,
            incoming_explains_run: incoming_fresh_mtime,
        };
    }

    // `runs` is unchanged since the previous report.
    if incoming_fresh_mtime {
        // Log output arrived for a run whose `runs` counter already incremented on an earlier poll
        // (e.g. a long-running job that printed after starting).
        let last_run_ms = incoming_last_run_ms;
        let incoming_after_last = incoming_next_run_ms.filter(|&n| {
            last_run_ms.is_none_or(|l| n > l) && !is_premature_calendar_next(n, last_run_ms)
        });
        let interval_next = last_run_ms
            .zip(interval_ms)
            .map(|(l, iv)| l.saturating_add(iv));
        let resolved = bound_launchd_next_run(
            pure_calendar,
            incoming_after_last,
            interval_next,
            incoming_next_run_ms,
        );
        let next_run_ms = if wake_after_sleep && resolved.is_none_or(|n| n <= reported_ms) {
            wake_reanchored_next(last_run_ms)
        } else {
            resolved
        };
        return ResolvedScheduleTimes {
            last_run_ms,
            next_run_ms,
            run_count_observed_at: Some(reported_ms),
            run_observed: false,
            incoming_explains_run: true,
        };
    }

    // Preserve the server's newer observed `last_run_at` so stale stdout/stderr mtime never
    // moves it backwards.
    let last_run_ms = match (p.last_run_at, incoming_last_run_ms) {
        (Some(old), Some(inc)) => Some(old.max(inc)),
        (Some(old), None) => Some(old),
        (None, Some(inc)) => Some(inc),
        (None, None) => None,
    };

    // If `run_count_observed_at` is NULL (pre-migration 0039 row) or the job was just re-enabled,
    // initialize a single observation baseline at `reported_ms` once. Subsequent polls see
    // `Some(obs)` while enabled and never slide the deadline forward.
    let Some(obs) = p.run_count_observed_at.filter(|_| p.enabled) else {
        let healthy_ok = state == ScheduleState::Ok && last_exit_code == Some(0);
        if healthy_ok {
            let incoming_future = incoming_next_run_ms
                .filter(|&n| n > reported_ms && !is_premature_calendar_next(n, last_run_ms));
            let interval_next = interval_ms.map(|iv| {
                let anchor = last_run_ms
                    .filter(|&l| {
                        incoming_next_run_ms.is_some_and(|n| is_premature_calendar_next(n, Some(l)))
                    })
                    .unwrap_or(reported_ms);
                anchor.saturating_add(iv)
            });
            let next_run_ms = bound_launchd_next_run(
                pure_calendar,
                incoming_future,
                interval_next,
                incoming_next_run_ms,
            );
            return ResolvedScheduleTimes {
                last_run_ms,
                next_run_ms,
                run_count_observed_at: Some(reported_ms),
                run_observed: false,
                incoming_explains_run: false,
            };
        }
        return ResolvedScheduleTimes {
            last_run_ms,
            next_run_ms: incoming_next_run_ms.or(p.next_run_at),
            run_count_observed_at: Some(p.last_run_at.unwrap_or(p.reported_at)),
            run_observed: false,
            incoming_explains_run: false,
        };
    };

    // When a sleepable host resumes from a sleep gap that crossed a previously healthy (not
    // already overdue) job's `next_run_at`, re-anchor `next_run_at` and `run_count_observed_at`
    // to a fresh post-wake window because macOS `launchd` does not run missed `StartInterval`
    // timers during sleep and may not have fired yet on wake or brief Dark Wake.
    if wake_after_sleep {
        return ResolvedScheduleTimes {
            last_run_ms,
            next_run_ms: wake_reanchored_next(last_run_ms),
            run_count_observed_at: Some(reported_ms),
            run_observed: false,
            incoming_explains_run: false,
        };
    }

    // Keep the pinned due deadline from when `runs` was last observed so a genuinely stalled job
    // (including combined StartInterval + StartCalendarInterval jobs whose past interval candidate
    // was dropped by the collector) cannot slide its deadline forward to a far-future calendar
    // slot while `runs` stays stuck.
    let schedule_unchanged =
        p.expected_interval_secs == expected_secs && p.schedule_raw == schedule_raw;
    let obs = if schedule_unchanged { obs } else { reported_ms };
    let valid_prev_next = p
        .next_run_at
        .filter(|&pn| !is_premature_calendar_next(pn, last_run_ms));
    let next_run_ms = if schedule_unchanged && let Some(prev_next) = valid_prev_next {
        match incoming_next_run_ms {
            Some(n)
                if n > reported_ms
                    && n < prev_next
                    && !is_premature_calendar_next(n, last_run_ms) =>
            {
                Some(n)
            }
            _ => Some(prev_next),
        }
    } else {
        let incoming_future = incoming_next_run_ms
            .filter(|&n| n > reported_ms && !is_premature_calendar_next(n, last_run_ms));
        let interval_next = interval_ms.map(|iv| {
            let anchor = last_run_ms
                .filter(|&l| l >= obs.saturating_sub(iv))
                .unwrap_or(obs);
            anchor.saturating_add(iv)
        });
        bound_launchd_next_run(
            pure_calendar,
            incoming_future,
            interval_next,
            incoming_next_run_ms,
        )
    };

    ResolvedScheduleTimes {
        last_run_ms,
        next_run_ms,
        run_count_observed_at: Some(obs),
        run_observed: false,
        incoming_explains_run: false,
    }
}

/// Strips ephemeral systemd `; next_elapse=...` clauses from `schedule_raw` before comparing
/// for real schedule edits, preserving the underlying timer specification(s).
fn normalize_schedule_raw(raw: &str) -> Cow<'_, str> {
    if !raw.contains("next_elapse=") {
        return Cow::Borrowed(raw);
    }
    let mut out = String::with_capacity(raw.len());
    let mut rest = raw;
    while let Some(idx) = rest.find("next_elapse=") {
        let prefix = &rest[..idx];
        let trimmed_ws = prefix.trim_end();
        let kept = if let Some(before_semi) = trimmed_ws.strip_suffix(';') {
            before_semi.trim_end()
        } else {
            trimmed_ws
        };
        out.push_str(kept);
        let after_key = &rest[idx + "next_elapse=".len()..];
        let end = after_key
            .char_indices()
            .find_map(|(pos, ch)| matches!(ch, '}' | ';').then_some(pos))
            .unwrap_or(after_key.len());
        rest = &after_key[end..];
        if rest.starts_with('}') && !kept.is_empty() && !kept.ends_with('{') {
            out.push(' ');
        }
    }
    out.push_str(rest);
    Cow::Owned(out)
}

/// `POST /v1/hosts/{host}/schedules`: upserts the full job list for `(host, source)`, diffs
/// against existing rows to record ring-buffered run-history transitions (capped at 30/job),
/// prunes removed jobs, and emits `schedules_updated` when state-significant fields change
/// (non-routine state transitions, exit-code/error changes, enabled/schedule edits, or
/// added/removed jobs). Routine `ok <-> running` flips, ephemeral systemd `; next_elapse=...`
/// timestamps, and `expected_interval_secs` jitter update quietly.
pub(crate) fn upsert_host_schedules(
    cx: &mut Ctx<'_>,
    actor: &str,
    host: &DeviceName,
    req: PostHostSchedules,
) -> Result<HostSchedulesAck> {
    let reported_at = clamp_reported_at(req.reported_at, cx.now)?;
    let reported_ms = reported_at.timestamp_millis();
    let now_ms = cx.now_ms();
    let source_str = req.source.as_str();

    let mut existing: HashMap<String, PrevScheduledJob> = cx
        .db
        .prepare_cached(
            "SELECT job_key, state, enabled, schedule_human, schedule_raw, last_run_at, \
                    next_run_at, expected_interval_secs, last_exit_code, run_count, \
                    run_count_observed_at, last_error, reported_at, \
                    consecutive_failures, failure_filed_streak, overdue_filed_at, \
                    unhealthy_reports, unhealthy_since \
             FROM scheduled_jobs WHERE host = ?1 AND source = ?2",
        )?
        .query_map(params![host.as_str(), source_str], |r| {
            Ok((
                r.get::<_, String>(0)?,
                PrevScheduledJob {
                    state: r.get(1)?,
                    enabled: r.get::<_, i64>(2)? != 0,
                    schedule_human: r.get(3)?,
                    schedule_raw: r.get(4)?,
                    last_run_at: r.get(5)?,
                    next_run_at: r.get(6)?,
                    expected_interval_secs: r.get(7)?,
                    last_exit_code: r.get(8)?,
                    run_count: r.get(9)?,
                    run_count_observed_at: r.get(10)?,
                    last_error: r.get(11)?,
                    reported_at: r.get(12)?,
                    consecutive_failures: r.get::<_, i64>(13)?.max(0) as u32,
                    failure_filed_streak: r.get::<_, i64>(14)?.max(0) as u32,
                    overdue_filed_at: r.get(15)?,
                    unhealthy_reports: r.get::<_, i64>(16)?.max(0) as u32,
                    unhealthy_since: r.get(17)?,
                },
            ))
        })?
        .collect::<rusqlite::Result<_>>()?;

    let host_freshness = load_host_freshness(cx)?;
    let device_stale_ms = cx.s.device_stale_ms();
    let sleepable_hosts = load_sleepable_hosts(cx)?;
    let is_sleepable_host = sleepable_hosts.contains(host);
    let mut incoming_keys: BTreeSet<String> = BTreeSet::new();
    let mut history_recorded: u32 = 0;
    let mut changed = false;

    for job in &req.jobs {
        let job_key = format!("{}:{}:{}", host.as_str(), source_str, job.id);
        incoming_keys.insert(job_key.clone());

        let category_str = enum_str(&job.category);
        let incoming_last_run_ms = job.last_run_at.map(|t| t.timestamp_millis());
        let incoming_next_run_ms = job.next_run_at.map(|t| t.timestamp_millis());
        let duration_ms = job.last_duration_ms.map(|v| v as i64);
        let run_count = job.run_count.map(|v| v as i64);
        let expected_secs = job.expected_interval_secs.map(|v| v as i64);

        let prev = existing.remove(&job_key);
        // After a macOS reboot or `launchctl bootout+bootstrap`, `launchctl print` resets `runs`
        // to 0 and reports `never_run` with no exit code until the job fires again. If the server
        // already recorded a prior run for this launchd job, preserve its prior state (`ok` or
        // `failing`), exit code, and error instead of regressing to `never_run` or clearing a
        // prior failure before the job succeeds again.
        let reboot_reset_never_run = req.source == ScheduleSource::Launchd
            && job.state == ScheduleState::NeverRun
            && run_count == Some(0)
            && prev.as_ref().is_some_and(|p| {
                p.last_run_at.is_some()
                    || p.run_count.unwrap_or(0) > 0
                    || matches!(p.state.as_str(), "ok" | "failing")
            });
        let effective_job_state = if reboot_reset_never_run {
            if prev.as_ref().is_some_and(|p| p.state == "failing") {
                ScheduleState::Failing
            } else {
                ScheduleState::Ok
            }
        } else {
            job.state
        };
        let state_str = enum_str(&effective_job_state);
        let effective_last_exit_code = if reboot_reset_never_run {
            job.last_exit_code
                .or_else(|| prev.as_ref().and_then(|p| p.last_exit_code))
        } else {
            job.last_exit_code
        };
        let effective_last_error: Option<&str> = if reboot_reset_never_run
            && effective_job_state == ScheduleState::Failing
            && job.last_error.is_none()
        {
            prev.as_ref().and_then(|p| p.last_error.as_deref())
        } else {
            job.last_error.as_deref()
        };
        let prev_stored_state = match prev.as_ref() {
            Some(p) => Some(parse_enum::<ScheduleState>(&p.state)?),
            None => None,
        };
        let wake_after_sleep = if is_sleepable_host
            && let (Some(p), Some(prev_stored)) = (prev.as_ref(), prev_stored_state)
        {
            let host_was_stale = match host_freshness.get(host) {
                Some(f) => f.is_stale(now_ms, device_stale_ms, p.reported_at),
                None => now_ms > p.reported_at.saturating_add(600_000),
            };
            let sleep_gap =
                host_was_stale || reported_ms.saturating_sub(p.reported_at) > device_stale_ms;
            let prev_effective_at_report = effective_schedule_state(
                prev_stored,
                p.enabled,
                p.last_run_at,
                p.next_run_at,
                p.expected_interval_secs.map(|v| v.max(0) as u64),
                p.reported_at,
            );
            let prev_healthy_and_not_overdue = matches!(
                prev_effective_at_report,
                ScheduleState::Ok | ScheduleState::NeverRun
            );
            let job_healthy = matches!(
                effective_job_state,
                ScheduleState::Ok | ScheduleState::NeverRun
            ) && effective_last_exit_code.is_none_or(|c| c == 0);
            let prev_due_crossed = p
                .next_run_at
                .or_else(|| {
                    p.last_run_at
                        .zip(p.expected_interval_secs.filter(|&s| s > 0))
                        .map(|(l, s)| l.saturating_add(s.saturating_mul(1_000)))
                })
                .is_some_and(|due| due <= reported_ms);
            sleep_gap
                && p.enabled
                && prev_healthy_and_not_overdue
                && job_healthy
                && prev_due_crossed
        } else {
            false
        };
        let resolved = resolve_schedule_timestamps(
            req.source,
            effective_job_state,
            job.enabled,
            &job.schedule_raw,
            incoming_last_run_ms,
            incoming_next_run_ms,
            expected_secs,
            effective_last_exit_code,
            run_count,
            reported_ms,
            prev.as_ref(),
            wake_after_sleep,
        );
        let last_run_ms = resolved.last_run_ms;
        let next_run_ms = resolved.next_run_ms;

        let prev_raw_norm = prev
            .as_ref()
            .map(|p| normalize_schedule_raw(&p.schedule_raw));
        let next_raw_norm = normalize_schedule_raw(&job.schedule_raw);
        let raw_changed = prev_raw_norm
            .as_ref()
            .is_some_and(|p_norm| p_norm != &next_raw_norm);
        // Older systemd CLI reporters fall back to `"Systemd timer"` when `next_run_at` is
        // transiently `None`; preserve the prior resolved `schedule_human` and treat the flap as
        // quiet whenever normalized `schedule_raw` is non-empty and unchanged.
        let systemd_fallback_to_generic = req.source == ScheduleSource::Systemd
            && !raw_changed
            && !next_raw_norm.is_empty()
            && job.schedule_human == "Systemd timer"
            && prev
                .as_ref()
                .is_some_and(|p| p.schedule_human != "Systemd timer");
        let effective_schedule_human: &str = if systemd_fallback_to_generic {
            prev.as_ref()
                .map(|p| p.schedule_human.as_str())
                .unwrap_or(job.schedule_human.as_str())
        } else {
            job.schedule_human.as_str()
        };

        let (should_record_history, state_changed, run_advanced, job_changed) = match &prev {
            None => (
                last_run_ms.is_some()
                    || effective_job_state == ScheduleState::Failing
                    || job.run_count.unwrap_or(0) > 0,
                false,
                false,
                true,
            ),
            Some(p) => {
                let state_changed = p.state != state_str;
                let prev_stored_state = prev_stored_state.unwrap_or(ScheduleState::Unknown);
                let prev_effective = effective_schedule_state(
                    prev_stored_state,
                    p.enabled,
                    p.last_run_at,
                    p.next_run_at,
                    p.expected_interval_secs.map(|v| v.max(0) as u64),
                    now_ms,
                );
                let next_effective = effective_schedule_state(
                    effective_job_state,
                    job.enabled,
                    last_run_ms,
                    next_run_ms,
                    job.expected_interval_secs,
                    now_ms,
                );
                let routine_ok_running = match (prev_effective, next_effective) {
                    (ScheduleState::Ok, ScheduleState::Ok)
                    | (ScheduleState::Ok, ScheduleState::Running)
                    | (ScheduleState::Running, ScheduleState::Running) => true,
                    (ScheduleState::Running, ScheduleState::Ok) => {
                        // Only suppress `running -> ok` when the job was already `ok` before
                        // starting; recovery after `failing` or `never_run -> running` emits.
                        let last_non_running: Option<String> = cx
                            .db
                            .prepare_cached(
                                "SELECT state FROM scheduled_job_history \
                                 WHERE job_key = ?1 AND state != 'running' \
                                 ORDER BY at DESC, id DESC LIMIT 1",
                            )?
                            .query_row([&job_key], |r| r.get(0))
                            .optional()?;
                        last_non_running.as_deref() == Some("ok")
                    }
                    _ => false,
                };
                let state_transition_meaningful =
                    (state_changed || prev_effective != next_effective) && !routine_ok_running;
                let exit_code_changed = p.last_exit_code != effective_last_exit_code
                    && !(routine_ok_running
                        && matches!(p.last_exit_code, None | Some(0))
                        && matches!(effective_last_exit_code, None | Some(0)));
                let run_advanced = match (p.last_run_at, last_run_ms) {
                    (Some(old), Some(new)) => new > old,
                    (None, Some(_)) => true,
                    _ => false,
                };
                let systemd_fallback_recovery = req.source == ScheduleSource::Systemd
                    && !raw_changed
                    && !next_raw_norm.is_empty()
                    && p.schedule_human == "Systemd timer";
                let schedule_changed = raw_changed
                    || (p.schedule_human != effective_schedule_human && !systemd_fallback_recovery);
                let meaningful_change = state_transition_meaningful
                    || p.enabled != job.enabled
                    || exit_code_changed
                    || p.last_error.as_deref() != effective_last_error
                    || schedule_changed;
                (
                    state_changed || run_advanced || resolved.run_observed,
                    state_changed,
                    run_advanced,
                    meaningful_change,
                )
            }
        };
        if job_changed {
            changed = true;
        }

        let prev_failures = prev.as_ref().map_or(0, |p| p.consecutive_failures);
        let prev_filed_streak = prev.as_ref().map_or(0, |p| p.failure_filed_streak);
        let prev_overdue_filed_at = prev.as_ref().and_then(|p| p.overdue_filed_at);
        let new_failure = effective_job_state == ScheduleState::Failing
            && (prev.is_none() || state_changed || run_advanced || resolved.run_observed);
        let (consecutive_failures, mut failure_filed_streak, mut overdue_filed_at) = if !job.enabled
            || effective_job_state == ScheduleState::Disabled
            || job.category == ScheduleCategory::Os
        {
            (0, 0, None)
        } else if effective_job_state == ScheduleState::Ok {
            // Reset failure streak on `ok`, but keep `overdue_filed_at` until
            // `effective_schedule_state` below checks whether the job is still dynamically
            // overdue (otherwise every poll wipes the 1h repeat cooldown).
            (0, 0, prev_overdue_filed_at)
        } else if effective_job_state == ScheduleState::Failing {
            let next_failures = if new_failure {
                prev_failures.saturating_add(1)
            } else {
                prev_failures.max(1)
            };
            (next_failures, prev_filed_streak.min(next_failures), None)
        } else if effective_job_state == ScheduleState::Running {
            // Keep failure streak across `failing -> running -> failing`, while clearing
            // overdue filing state because the job is actively running.
            (prev_failures, prev_filed_streak, None)
        } else {
            (prev_failures, prev_filed_streak, prev_overdue_filed_at)
        };

        let host_stale = match host_freshness.get(host) {
            Some(f) => f.is_stale(now_ms, device_stale_ms, reported_ms),
            None => now_ms > reported_ms.saturating_add(600_000),
        };
        let host_asleep = host_stale && sleepable_hosts.contains(host);
        let effective_now = if host_asleep {
            if !job.enabled {
                ScheduleState::Disabled
            } else {
                effective_job_state
            }
        } else {
            effective_schedule_state(
                effective_job_state,
                job.enabled,
                last_run_ms,
                next_run_ms,
                job.expected_interval_secs,
                now_ms,
            )
        };
        if effective_now != ScheduleState::Overdue {
            overdue_filed_at = None;
        }

        let prev_unhealthy_reports = prev.as_ref().map_or(0, |p| p.unhealthy_reports);
        let prev_unhealthy_since = prev.as_ref().and_then(|p| p.unhealthy_since);
        let (unhealthy_reports, unhealthy_since) = if !job.enabled
            || matches!(
                effective_now,
                ScheduleState::Disabled | ScheduleState::Ok | ScheduleState::NeverRun
            ) {
            (0, None)
        } else if effective_now == ScheduleState::Failing {
            (
                prev_unhealthy_reports.saturating_add(1),
                Some(prev_unhealthy_since.unwrap_or(now_ms)),
            )
        } else if effective_now == ScheduleState::Overdue {
            if !host_stale && !host_asleep {
                (
                    prev_unhealthy_reports.saturating_add(1),
                    Some(prev_unhealthy_since.unwrap_or(now_ms)),
                )
            } else {
                // Do not accumulate overdue reports while the host is stale or asleep.
                (0, None)
            }
        } else if effective_now == ScheduleState::Running {
            // Preserve the current unhealthy streak across `failing -> running -> failing`
            // without counting `running` as another unhealthy report.
            (prev_unhealthy_reports, prev_unhealthy_since)
        } else {
            (0, None)
        };

        cx.db.execute(
            "INSERT INTO scheduled_jobs ( \
                 job_key, host, source, job_id, name, category, enabled, \
                 schedule_human, schedule_raw, expected_interval_secs, state, \
                 last_run_at, next_run_at, last_duration_ms, last_exit_code, \
                 run_count, run_count_observed_at, last_error, command_preview, \
                 deep_link, reported_at, updated_at, \
                 consecutive_failures, failure_filed_streak, overdue_filed_at, \
                 unhealthy_reports, unhealthy_since \
             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17, ?18, ?19, ?20, ?21, ?22, ?23, ?24, ?25, ?26, ?27) \
             ON CONFLICT (job_key) DO UPDATE SET \
                 name = excluded.name, \
                 category = excluded.category, \
                 enabled = excluded.enabled, \
                 schedule_human = excluded.schedule_human, \
                 schedule_raw = excluded.schedule_raw, \
                 expected_interval_secs = excluded.expected_interval_secs, \
                 state = excluded.state, \
                 last_run_at = excluded.last_run_at, \
                 next_run_at = excluded.next_run_at, \
                 last_duration_ms = excluded.last_duration_ms, \
                 last_exit_code = excluded.last_exit_code, \
                 run_count = excluded.run_count, \
                 run_count_observed_at = excluded.run_count_observed_at, \
                 last_error = excluded.last_error, \
                 command_preview = excluded.command_preview, \
                 deep_link = excluded.deep_link, \
                 reported_at = excluded.reported_at, \
                 updated_at = excluded.updated_at, \
                 consecutive_failures = excluded.consecutive_failures, \
                 failure_filed_streak = excluded.failure_filed_streak, \
                 overdue_filed_at = excluded.overdue_filed_at, \
                 unhealthy_reports = excluded.unhealthy_reports, \
                 unhealthy_since = excluded.unhealthy_since, \
                 stale_since = NULL",
            params![
                &job_key,
                host.as_str(),
                source_str,
                &job.id,
                &job.name,
                &category_str,
                i64::from(job.enabled),
                effective_schedule_human,
                &job.schedule_raw,
                expected_secs,
                &state_str,
                last_run_ms,
                next_run_ms,
                duration_ms,
                effective_last_exit_code,
                run_count,
                resolved.run_count_observed_at,
                effective_last_error,
                job.command_preview.as_deref(),
                job.deep_link.as_deref(),
                reported_ms,
                now_ms,
                i64::from(consecutive_failures),
                i64::from(failure_filed_streak),
                overdue_filed_at,
                i64::from(unhealthy_reports),
                unhealthy_since,
            ],
        )?;
        if prev_unhealthy_since.is_some() && unhealthy_since.is_none() {
            cx.db.execute(
                "DELETE FROM telegram_schedule_alerts WHERE job_key = ?1",
                [&job_key],
            )?;
        }

        if cx.s.health_feedback_enabled && job.enabled && job.category != ScheduleCategory::Os {
            if effective_job_state == ScheduleState::Failing
                && consecutive_failures >= cx.s.schedule_failure_threshold
                && consecutive_failures > failure_filed_streak
            {
                file_schedule_failure_feedback(
                    cx,
                    &ScheduleFeedbackContext {
                        job_key: &job_key,
                        host,
                        source: req.source,
                        job_id: &job.id,
                        name: &job.name,
                        category: job.category,
                        schedule_human: effective_schedule_human,
                        expected_interval_secs: job.expected_interval_secs,
                        last_run_ms,
                        next_run_ms,
                        last_exit_code: effective_last_exit_code,
                        last_error: effective_last_error,
                        consecutive_failures,
                    },
                )?;
                failure_filed_streak = consecutive_failures;
                cx.db.execute(
                    "UPDATE scheduled_jobs SET failure_filed_streak = ?2 WHERE job_key = ?1",
                    params![&job_key, i64::from(failure_filed_streak)],
                )?;
            } else if cx.s.schedule_overdue_feedback
                && effective_now == ScheduleState::Overdue
                && !host_stale
                && !host_asleep
                && overdue_filed_at.is_none_or(|at| {
                    now_ms.saturating_sub(at) >= HEALTH_FEEDBACK_REPEAT_COOLDOWN_MS
                })
            {
                file_schedule_overdue_feedback(
                    cx,
                    &ScheduleFeedbackContext {
                        job_key: &job_key,
                        host,
                        source: req.source,
                        job_id: &job.id,
                        name: &job.name,
                        category: job.category,
                        schedule_human: effective_schedule_human,
                        expected_interval_secs: job.expected_interval_secs,
                        last_run_ms,
                        next_run_ms,
                        last_exit_code: effective_last_exit_code,
                        last_error: effective_last_error,
                        consecutive_failures,
                    },
                )?;
                overdue_filed_at = Some(now_ms);
                cx.db.execute(
                    "UPDATE scheduled_jobs SET overdue_filed_at = ?2 WHERE job_key = ?1",
                    params![&job_key, overdue_filed_at],
                )?;
            }
        }

        if should_record_history {
            let entry_at = if state_changed && !resolved.incoming_explains_run {
                reported_ms
            } else {
                last_run_ms.unwrap_or(reported_ms)
            };
            let error_summary = effective_last_error.map(|e| truncate_utf8_bytes(e, 512));
            cx.db.execute(
                "INSERT INTO scheduled_job_history \
                 (job_key, at, state, exit_code, duration_ms, error_summary, run_count) \
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
                params![
                    &job_key,
                    entry_at,
                    &state_str,
                    effective_last_exit_code,
                    duration_ms,
                    error_summary.as_deref(),
                    run_count,
                ],
            )?;
            // Enforce ring-buffer cap of 30 entries per job_key.
            cx.db.execute(
                "DELETE FROM scheduled_job_history \
                 WHERE job_key = ?1 \
                   AND id NOT IN ( \
                       SELECT id FROM scheduled_job_history \
                       WHERE job_key = ?1 ORDER BY at DESC, id DESC LIMIT ?2 \
                   )",
                params![&job_key, SCHEDULE_HISTORY_CAP as i64],
            )?;
            history_recorded += 1;
        }
    }

    // Prune jobs removed from this (host, source).
    let mut pruned: u32 = 0;
    for stale_key in existing.keys() {
        if !incoming_keys.contains(stale_key) {
            cx.db
                .execute("DELETE FROM scheduled_jobs WHERE job_key = ?1", [stale_key])?;
            pruned += 1;
            changed = true;
        }
    }

    if changed {
        cx.emit(
            None,
            actor,
            EventType::SchedulesUpdated,
            None,
            serde_json::json!({
                "host": host,
                "source": req.source,
                "upserted": req.jobs.len(),
                "pruned": pruned,
                "history_recorded": history_recorded,
            }),
        )?;
    }

    Ok(HostSchedulesAck {
        host: host.clone(),
        source: req.source,
        upserted: req.jobs.len() as u32,
        pruned,
        history_recorded,
        reported_at,
    })
}

/// Computes the effective state of a scheduled job against `now_ms`.
/// Upgrades enabled `ok` / `never_run` jobs to `overdue` once past their schedule + grace.
pub(crate) fn effective_schedule_state(
    stored: ScheduleState,
    enabled: bool,
    last_run_at: Option<i64>,
    next_run_at: Option<i64>,
    expected_interval_secs: Option<u64>,
    now_ms: i64,
) -> ScheduleState {
    if !enabled {
        return ScheduleState::Disabled;
    }
    if !matches!(stored, ScheduleState::Ok | ScheduleState::NeverRun) {
        return stored;
    }
    let grace_secs = expected_interval_secs
        .map(|i| (i / 4).clamp(120, 3_600))
        .unwrap_or(600);
    let grace_ms = (grace_secs as i64).saturating_mul(1_000);
    if let Some(next_ms) = next_run_at {
        if now_ms > next_ms.saturating_add(grace_ms) {
            return ScheduleState::Overdue;
        }
    } else if let (Some(last_ms), Some(interval)) = (last_run_at, expected_interval_secs)
        && interval > 0
    {
        let due_ms = last_ms
            .saturating_add((interval as i64).saturating_mul(1_000))
            .saturating_add(grace_ms);
        if now_ms > due_ms {
            return ScheduleState::Overdue;
        }
    }
    stored
}

/// Filter options for `GET /v1/schedules`.
#[derive(Debug, Default)]
pub(crate) struct ScheduleFilter {
    pub host: Option<DeviceName>,
    pub source: Option<ScheduleSource>,
    pub category: Option<ScheduleCategory>,
    pub status: Option<ScheduleState>,
    pub include_os: bool,
    pub q: Option<String>,
}

#[derive(Debug, Default)]
struct HostFreshness {
    /// Newest `reported_at` across `host_health_snapshots` for this host, if any.
    health_reported_at: Option<i64>,
    /// Newest `reported_at + ttl_secs * 1000` across `host_health_snapshots`, if any.
    health_expiry: Option<i64>,
    /// Latest `devices.heartbeat_at` for this non-revoked device, if any.
    heartbeat_at: Option<i64>,
}

impl HostFreshness {
    /// Returns true if the host's telemetry snapshot has expired (or fallback 10m window
    /// elapsed when no health snapshot exists) OR if a heartbeating device's heartbeat is
    /// already past `device_stale_ms`. Telemetry-only hosts (`heartbeat_at: None`) use
    /// health/schedule freshness alone.
    fn is_stale(&self, now_ms: i64, device_stale_ms: i64, fallback_reported_ms: i64) -> bool {
        let snapshot_stale = match self.health_expiry {
            Some(exp) => now_ms > exp,
            None => now_ms > fallback_reported_ms.saturating_add(600_000),
        };
        let heartbeat_stale = self
            .heartbeat_at
            .is_some_and(|hb| now_ms.saturating_sub(hb) > device_stale_ms);
        snapshot_stale || heartbeat_stale
    }

    /// Latest timestamp at which the host made any contact (schedule report, health snapshot,
    /// or device heartbeat).
    fn latest_contact_ms(&self, schedule_reported_ms: i64) -> i64 {
        let mut latest = schedule_reported_ms;
        if let Some(h) = self.health_reported_at {
            latest = latest.max(h);
        }
        if let Some(hb) = self.heartbeat_at {
            latest = latest.max(hb);
        }
        latest
    }
}

fn load_host_freshness(cx: &Ctx<'_>) -> Result<HashMap<DeviceName, HostFreshness>> {
    let mut map: HashMap<DeviceName, HostFreshness> = HashMap::new();
    let rows: Vec<(String, i64, i64)> = cx
        .db
        .prepare_cached(
            "SELECT s.host, s.reported_at, s.ttl_secs \
             FROM host_health_snapshots s \
             WHERE NOT EXISTS ( \
                 SELECT 1 FROM devices d WHERE d.name = s.host AND d.revoked_at IS NOT NULL \
             )",
        )?
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?
        .collect::<rusqlite::Result<_>>()?;
    for (host, reported_at, ttl_secs) in rows {
        let host: DeviceName = parse_id(&host)?;
        let expiry = reported_at.saturating_add(ttl_secs.saturating_mul(1_000));
        let entry = map.entry(host).or_default();
        if entry
            .health_reported_at
            .is_none_or(|prev| reported_at > prev)
        {
            entry.health_reported_at = Some(reported_at);
        }
        if entry.health_expiry.is_none_or(|prev| expiry > prev) {
            entry.health_expiry = Some(expiry);
        }
    }
    let hb_rows: Vec<(String, i64)> = cx
        .db
        .prepare_cached(
            "SELECT name, heartbeat_at FROM devices \
             WHERE revoked_at IS NULL AND heartbeat_at IS NOT NULL",
        )?
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?
        .collect::<rusqlite::Result<_>>()?;
    for (name, heartbeat_at) in hb_rows {
        let host: DeviceName = parse_id(&name)?;
        map.entry(host).or_default().heartbeat_at = Some(heartbeat_at);
    }
    Ok(map)
}

fn load_sleepable_hosts(cx: &Ctx<'_>) -> Result<HashSet<DeviceName>> {
    let mut set = HashSet::new();
    let dev_rows: Vec<String> = cx
        .db
        .prepare_cached("SELECT name FROM devices WHERE revoked_at IS NULL AND sleepable != 0")?
        .query_map([], |r| r.get(0))?
        .collect::<rusqlite::Result<_>>()?;
    for name in dev_rows {
        set.insert(parse_id(&name)?);
    }
    Ok(set)
}

pub(crate) fn load_all_schedules(cx: &Ctx<'_>) -> Result<Vec<ScheduledJobSnapshot>> {
    let freshness = load_host_freshness(cx)?;
    let sleepable_hosts = load_sleepable_hosts(cx)?;
    load_all_schedules_with_freshness(cx, &freshness, &sleepable_hosts)
}

fn load_all_schedules_with_freshness(
    cx: &Ctx<'_>,
    freshness: &HashMap<DeviceName, HostFreshness>,
    sleepable_hosts: &HashSet<DeviceName>,
) -> Result<Vec<ScheduledJobSnapshot>> {
    let now_ms = cx.now_ms();
    let device_stale_ms = cx.s.device_stale_ms();
    let rows: Vec<ScheduledJobSnapshot> = cx
        .db
        .prepare_cached(
            "SELECT j.job_key, j.host, j.source, j.job_id, j.name, j.category, j.enabled, \
                    j.schedule_human, j.schedule_raw, j.expected_interval_secs, j.state, \
                    j.last_run_at, j.next_run_at, j.last_duration_ms, j.last_exit_code, \
                    j.run_count, j.last_error, j.command_preview, j.deep_link, j.reported_at, \
                    j.updated_at \
             FROM scheduled_jobs j \
             WHERE NOT EXISTS ( \
                 SELECT 1 FROM devices d WHERE d.name = j.host AND d.revoked_at IS NOT NULL \
             ) \
             ORDER BY j.host, j.source, j.name",
        )?
        .query_map([], |r| {
            let host: DeviceName = parse_id(&r.get::<_, String>(1)?)?;
            let source: ScheduleSource = parse_enum(&r.get::<_, String>(2)?)?;
            let category: ScheduleCategory = parse_enum(&r.get::<_, String>(5)?)?;
            let enabled = r.get::<_, i64>(6)? != 0;
            let expected_interval_secs = r.get::<_, Option<i64>>(9)?.map(|v| v.max(0) as u64);
            let stored_state: ScheduleState = parse_enum(&r.get::<_, String>(10)?)?;
            let last_run_ms: Option<i64> = r.get(11)?;
            let next_run_ms: Option<i64> = r.get(12)?;
            let reported_ms: i64 = r.get(19)?;
            let updated_ms: i64 = r.get(20)?;
            let host_stale = match freshness.get(&host) {
                Some(f) => f.is_stale(now_ms, device_stale_ms, reported_ms),
                None => now_ms > reported_ms.saturating_add(600_000),
            };
            let host_asleep = host_stale && sleepable_hosts.contains(&host);
            // Jobs on a sleeping intermittent host cannot run until the host wakes; do not
            // upgrade healthy/never-run jobs to `overdue` while the host is asleep (real
            // failures reported before sleep remain `failing`).
            let state = if host_asleep {
                if !enabled {
                    ScheduleState::Disabled
                } else {
                    stored_state
                }
            } else {
                effective_schedule_state(
                    stored_state,
                    enabled,
                    last_run_ms,
                    next_run_ms,
                    expected_interval_secs,
                    now_ms,
                )
            };
            Ok(ScheduledJobSnapshot {
                job_key: r.get(0)?,
                host,
                source,
                id: r.get(3)?,
                name: r.get(4)?,
                category,
                enabled,
                schedule_human: r.get(7)?,
                schedule_raw: r.get(8)?,
                expected_interval_secs,
                state,
                last_run_at: last_run_ms.map(ts),
                next_run_at: next_run_ms.map(ts),
                last_duration_ms: r.get::<_, Option<i64>>(13)?.map(|v| v.max(0) as u64),
                last_exit_code: r.get(14)?,
                run_count: r.get::<_, Option<i64>>(15)?.map(|v| v.max(0) as u64),
                last_error: r.get(16)?,
                command_preview: r.get(17)?,
                deep_link: r.get(18)?,
                host_stale,
                host_asleep,
                reported_at: ts(reported_ms),
                updated_at: ts(updated_ms),
            })
        })?
        .collect::<rusqlite::Result<_>>()?;
    Ok(rows)
}

/// `GET /v1/schedules`: returns filtered scheduled jobs plus summary counts across the visible
/// (non-OS unless `include_os`) set.
pub(crate) fn list_schedules(
    cx: &Ctx<'_>,
    filter: &ScheduleFilter,
) -> Result<ScheduleListResponse> {
    let all = load_all_schedules(cx)?;
    let mut hosts_set: BTreeSet<DeviceName> = BTreeSet::new();
    let mut summary = ScheduleSummary::default();
    let mut visible_after_os = Vec::with_capacity(all.len());

    for job in all {
        hosts_set.insert(job.host.clone());
        if !filter.include_os && job.category == ScheduleCategory::Os {
            summary.os_hidden += 1;
            continue;
        }
        summary.total += 1;
        match job.state {
            ScheduleState::Failing => summary.failing += 1,
            ScheduleState::Overdue => summary.overdue += 1,
            ScheduleState::Running => summary.running += 1,
            ScheduleState::Ok => summary.ok += 1,
            ScheduleState::NeverRun => summary.never_run += 1,
            ScheduleState::Disabled => summary.disabled += 1,
            ScheduleState::Unknown => {}
        }
        visible_after_os.push(job);
    }

    let q_lower = filter
        .q
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_ascii_lowercase);

    let mut jobs: Vec<ScheduledJobSnapshot> = visible_after_os
        .into_iter()
        .filter(|j| filter.host.as_ref().is_none_or(|h| &j.host == h))
        .filter(|j| filter.source.is_none_or(|s| j.source == s))
        .filter(|j| filter.category.is_none_or(|c| j.category == c))
        .filter(|j| filter.status.is_none_or(|st| j.state == st))
        .filter(|j| {
            q_lower.as_ref().is_none_or(|q| {
                j.name.to_ascii_lowercase().contains(q)
                    || j.job_key.to_ascii_lowercase().contains(q)
                    || j.id.to_ascii_lowercase().contains(q)
                    || j.host.as_str().to_ascii_lowercase().contains(q)
                    || j.schedule_human.to_ascii_lowercase().contains(q)
                    || j.last_error
                        .as_deref()
                        .is_some_and(|e| e.to_ascii_lowercase().contains(q))
            })
        })
        .collect();

    // Problems-first default ordering: Failing -> Overdue -> Running -> Ok -> NeverRun -> Disabled.
    jobs.sort_by(|a, b| {
        state_rank(a.state)
            .cmp(&state_rank(b.state))
            .then_with(|| a.host.cmp(&b.host))
            .then_with(|| {
                a.name
                    .to_ascii_lowercase()
                    .cmp(&b.name.to_ascii_lowercase())
            })
    });

    Ok(ScheduleListResponse {
        generated_at: cx.now,
        summary,
        hosts: hosts_set.into_iter().collect(),
        jobs,
    })
}

fn state_rank(state: ScheduleState) -> u8 {
    match state {
        ScheduleState::Failing => 0,
        ScheduleState::Overdue => 1,
        ScheduleState::Running => 2,
        ScheduleState::Ok => 3,
        ScheduleState::NeverRun => 4,
        ScheduleState::Disabled => 5,
        ScheduleState::Unknown => 6,
    }
}

/// `GET /v1/schedules/{job_key}/history`: returns newest-first ring-buffered history entries.
pub(crate) fn schedule_history(cx: &Ctx<'_>, job_key: &str) -> Result<ScheduleHistoryResponse> {
    let exists: bool = cx.exists("SELECT 1 FROM scheduled_jobs WHERE job_key = ?1", [job_key])?;
    if !exists {
        return Err(not_found(
            format!("no scheduled job {job_key:?}"),
            "GET /v1/schedules lists the current scheduled jobs and their job_key values",
        ));
    }
    let entries: Vec<ScheduledJobHistoryEntry> = cx
        .db
        .prepare_cached(
            "SELECT id, at, state, exit_code, duration_ms, error_summary, run_count \
             FROM scheduled_job_history \
             WHERE job_key = ?1 ORDER BY at DESC, id DESC LIMIT ?2",
        )?
        .query_map(params![job_key, SCHEDULE_HISTORY_CAP as i64], |r| {
            Ok(ScheduledJobHistoryEntry {
                id: r.get(0)?,
                at: ts(r.get(1)?),
                state: parse_enum(&r.get::<_, String>(2)?)?,
                exit_code: r.get(3)?,
                duration_ms: r.get::<_, Option<i64>>(4)?.map(|v| v.max(0) as u64),
                error_summary: r.get(5)?,
                run_count: r.get::<_, Option<i64>>(6)?.map(|v| v.max(0) as u64),
            })
        })?
        .collect::<rusqlite::Result<_>>()?;
    Ok(ScheduleHistoryResponse {
        job_key: job_key.to_owned(),
        entries,
    })
}

/// `GET /v1/health/overview?days=7`: aggregates all 7 pillars into one bounded snapshot.
pub(crate) fn health_overview(
    cx: &Ctx<'_>,
    days: u32,
    server_commit: &str,
    started_at: Timestamp,
    db_path: &Path,
) -> Result<HealthOverview> {
    let now_ms = cx.now_ms();
    let schema_version: i64 = cx
        .db
        .pragma_query_value(None, "user_version", |r| r.get(0))?;
    let (db_bytes, wal_bytes) = db_file_sizes(db_path);
    let server = ServerHealthSummary {
        version: board_proto::VERSION.to_owned(),
        commit: server_commit.to_owned(),
        schema_version,
        uptime_secs: cx
            .now
            .signed_duration_since(started_at)
            .num_seconds()
            .max(0) as u64,
        db_bytes,
        wal_bytes,
        features: board_proto::SERVER_FEATURES
            .split(',')
            .map(str::to_owned)
            .collect(),
    };

    let devices = list_device_entries(cx)?;
    let usage_buckets = list_usage_buckets(cx)?;
    let boards = list_boards(cx)?;

    // 1. Factory, deploy train, lease hygiene, goal cooldowns.
    let factory = build_factory_health(cx, days, &boards)?;

    // 2. Token & cache efficiency analytics.
    let tokens = build_token_analytics(cx, days)?;

    // 3. Hosts & collectors merged across `host_health_snapshots` + `devices`.
    let (hosts, storage, backups, mut certs, alerts, vault, ci) =
        build_host_aggregates(cx, &devices, now_ms)?;

    // Append upcoming `not_before` tasks as generic expiry/deadline items so credential-rotation
    // or scheduled future tasks surface alongside TLS certs.
    append_upcoming_not_before_tasks(cx, now_ms, &mut certs)?;
    certs.sort_by(|a, b| match (a.item.expires_at, b.item.expires_at) {
        (Some(ta), Some(tb)) => ta.cmp(&tb),
        (Some(_), None) => std::cmp::Ordering::Less,
        (None, Some(_)) => std::cmp::Ordering::Greater,
        (None, None) => a.item.name.cmp(&b.item.name),
    });

    // 4. Version skew detection across hosts and server commit.
    let version_skews = detect_version_skews(server_commit, &hosts);

    // 5. Scheduled job incident counts (excluding `os` category).
    let schedules = load_all_schedules(cx)?;
    let mut failing_jobs = 0u32;
    let mut overdue_jobs = 0u32;
    for job in &schedules {
        if job.category == ScheduleCategory::Os {
            continue;
        }
        match job.state {
            ScheduleState::Failing => failing_jobs += 1,
            ScheduleState::Overdue => overdue_jobs += 1,
            _ => {}
        }
    }

    // 6. Open asks count.
    let open_asks: u32 =
        cx.db
            .query_row("SELECT COUNT(*) FROM asks WHERE status = 'open'", [], |r| {
                r.get(0)
            })?;

    // 7. Alerts separation (`Watchdog` vs real firing alerts) & global posture.
    let mut firing_alerts = 0u32;
    let mut watchdog_seen = false;
    let mut incident_reasons = Vec::new();
    let mut degraded_reasons = Vec::new();
    for alert in &alerts {
        if is_watchdog_alert(&alert.alert) {
            if is_alert_firing(&alert.alert) {
                watchdog_seen = true;
            }
            continue;
        }
        if !is_alert_firing(&alert.alert) {
            continue;
        }
        firing_alerts += 1;
        if alert.alert.severity == AlertSeverity::Critical {
            incident_reasons.push(format!("Critical alert: {}", alert.alert.name));
        }
    }
    let watchdog_ok = if alerts.is_empty() {
        None
    } else {
        Some(watchdog_seen)
    };

    for v in &vault {
        if !v.vault.reachable {
            incident_reasons.push(format!("Vault unreachable on {}", v.host));
        } else if v.vault.sealed {
            incident_reasons.push(format!("Vault sealed on {}", v.host));
        }
    }

    let telemetry_hosts: HashSet<&DeviceName> = hosts.iter().map(|h| &h.host).collect();
    for h in &hosts {
        if h.status == DeviceStatus::Offline
            && matches!(
                h.device_role,
                Some(DeviceRole::Control | DeviceRole::ServiceHost)
            )
        {
            incident_reasons.push(format!("Control host offline: {}", h.host));
        }
    }
    // Only heartbeating control/service_host devices (not token-only identities like
    // `mcp-http` or `*-user` that never run a daemon) count as offline control hosts.
    // Note: `list_device_entries` maps stale heartbeats to `DeviceStatus::Stale` (never
    // `Offline`), so any non-online heartbeating control/service_host device is down.
    for d in &devices {
        if d.status != DeviceStatus::Online
            && d.heartbeat_at.is_some()
            && !telemetry_hosts.contains(&d.name)
            && matches!(d.role, DeviceRole::Control | DeviceRole::ServiceHost)
        {
            incident_reasons.push(format!("Control host offline: {}", d.name));
        }
    }

    let asleep_hosts = hosts.iter().filter(|h| h.asleep).count() as u32;
    let stale_hosts = hosts
        .iter()
        .filter(|h| h.status != DeviceStatus::Online && !h.asleep)
        .count() as u32;
    if firing_alerts > 0 {
        degraded_reasons.push(format!(
            "{firing_alerts} firing {}",
            if firing_alerts == 1 {
                "alert"
            } else {
                "alerts"
            }
        ));
    }
    if failing_jobs > 0 {
        degraded_reasons.push(format!(
            "{failing_jobs} failing {}",
            if failing_jobs == 1 { "job" } else { "jobs" }
        ));
    }
    if overdue_jobs > 0 {
        degraded_reasons.push(format!(
            "{overdue_jobs} overdue {}",
            if overdue_jobs == 1 { "job" } else { "jobs" }
        ));
    }
    if stale_hosts > 0 {
        degraded_reasons.push(format!(
            "{stale_hosts} stale {}",
            if stale_hosts == 1 { "host" } else { "hosts" }
        ));
    }
    for skew in &version_skews {
        degraded_reasons.push(format!("Version skew on {}", skew.component));
    }
    for b in &backups {
        if b.backup.state == BackupState::Failed {
            degraded_reasons.push(format!("Backup failed on {}: {}", b.host, b.backup.target));
        }
    }
    for h in &hosts {
        for s in &h.services {
            if matches!(s.state, ServiceState::Failed) {
                degraded_reasons.push(format!("Failed service on {}: {}", h.host, s.name));
            }
        }
        for c in &h.containers {
            if is_container_unhealthy(c) {
                degraded_reasons.push(format!("Unhealthy container on {}: {}", h.host, c.name));
            }
        }
    }
    if factory.leases.stale_holder_count > 0 {
        let n = factory.leases.stale_holder_count;
        degraded_reasons.push(format!(
            "{n} stale file {}",
            if n == 1 { "lease" } else { "leases" }
        ));
    }

    let (posture, posture_reasons) = if !incident_reasons.is_empty() {
        incident_reasons.extend(degraded_reasons);
        (HealthPosture::Incident, incident_reasons)
    } else if !degraded_reasons.is_empty() {
        (HealthPosture::Degraded, degraded_reasons)
    } else {
        (HealthPosture::Healthy, Vec::new())
    };

    let incidents = IncidentCounts {
        firing_alerts,
        watchdog_ok,
        failing_jobs,
        overdue_jobs,
        stale_hosts,
        asleep_hosts,
        version_skews: version_skews.len() as u32,
        open_asks,
        stale_leases: factory.leases.stale_holder_count,
        open_feedback: factory.open_feedback,
    };

    Ok(HealthOverview {
        generated_at: cx.now,
        days,
        posture,
        posture_reasons,
        incidents,
        server,
        factory,
        tokens,
        hosts,
        storage,
        backups,
        certs,
        alerts,
        vault,
        ci,
        version_skews,
        devices,
        usage_buckets,
    })
}

/// Only active (`running` / `restarting`) containers carrying `health == "unhealthy"` degrade
/// posture; stopped/exited historical containers (such as old Swarm tasks) retain Docker's last
/// health string and must not keep posture degraded.
fn is_container_unhealthy(c: &ContainerStatus) -> bool {
    let active = matches!(
        c.state.to_ascii_lowercase().as_str(),
        "running" | "restarting"
    );
    active
        && c.health
            .as_deref()
            .is_some_and(|hc| hc.eq_ignore_ascii_case("unhealthy"))
}

fn db_file_sizes(db_path: &Path) -> (Option<u64>, Option<u64>) {
    let db_bytes = std::fs::metadata(db_path).ok().map(|m| m.len());
    let mut wal_os = db_path.as_os_str().to_os_string();
    wal_os.push("-wal");
    let wal_bytes = std::fs::metadata(Path::new(&wal_os)).ok().map(|m| m.len());
    (db_bytes, wal_bytes)
}

fn build_factory_health(cx: &Ctx<'_>, days: u32, boards: &[Board]) -> Result<FactoryHealthSummary> {
    let now_ms = cx.now_ms();
    let from_ms = now_ms.saturating_sub(i64::from(days) * DAY_MS);

    // Count actively executing runs; parked interactive chat threads in `waiting_external`
    // are idle awaiting user input and should not inflate active factory run counts.
    let active_runs: u32 = cx.db.query_row(
        "SELECT COUNT(*) FROM runs \
         WHERE state IN ('queued', 'leased', 'starting', 'running') \
            OR (state = 'waiting_external' AND origin = 'managed')",
        [],
        |r| r.get(0),
    )?;

    let mut queue = QueueCounts::default();
    let active_boards: Vec<&Board> = boards
        .iter()
        .filter(|b| b.status == BoardStatus::Active)
        .collect();
    for b in &active_boards {
        let ready_auto = b.counts.ready_auto.unwrap_or(0);
        queue.ready_auto += ready_auto;
        queue.ready_manual += b.counts.ready.saturating_sub(ready_auto);
        queue.doing += b.counts.doing;
        queue.review += b.counts.review;
        queue.blocked += b.counts.blocked;
    }

    let (runs_total, runs_succeeded, runs_failed, runs_orphaned, fpm_yes, fpm_n, rr_sum, rr_n): (
        u32,
        u32,
        u32,
        u32,
        u32,
        u32,
        f64,
        u32,
    ) = cx.db.query_row(
        "SELECT COUNT(*), \
                COALESCE(SUM(CASE WHEN terminal_state = 'succeeded' THEN 1 ELSE 0 END), 0), \
                COALESCE(SUM(CASE WHEN terminal_state = 'failed' THEN 1 ELSE 0 END), 0), \
                COALESCE(SUM(CASE WHEN terminal_state = 'orphaned' THEN 1 ELSE 0 END), 0), \
                COALESCE(SUM(CASE WHEN first_pass_merge IS NOT NULL AND first_pass_merge != 0 THEN 1 ELSE 0 END), 0), \
                COALESCE(SUM(CASE WHEN first_pass_merge IS NOT NULL THEN 1 ELSE 0 END), 0), \
                COALESCE(SUM(CASE WHEN review_rounds IS NOT NULL THEN CAST(review_rounds AS REAL) ELSE 0.0 END), 0.0), \
                COALESCE(SUM(CASE WHEN review_rounds IS NOT NULL THEN 1 ELSE 0 END), 0) \
         FROM run_outcomes WHERE recorded_at >= ?1",
        [from_ms],
        |r| {
            Ok((
                r.get(0)?,
                r.get(1)?,
                r.get(2)?,
                r.get(3)?,
                r.get(4)?,
                r.get(5)?,
                r.get(6)?,
                r.get(7)?,
            ))
        },
    )?;

    let first_pass_merge_rate = (fpm_n > 0).then(|| f64::from(fpm_yes) / f64::from(fpm_n));
    let avg_review_rounds = (rr_n > 0).then(|| rr_sum / f64::from(rr_n));

    let deploy_trains = build_deploy_trains(cx, &active_boards)?;
    let leases = build_lease_hygiene(cx, now_ms)?;
    let goal_cooldowns = build_goal_cooldowns(cx, &active_boards, now_ms)?;

    let open_feedback: u32 = cx.db.query_row(
        "SELECT COUNT(*) FROM feedback f JOIN tasks t ON t.id = f.task \
         WHERE t.status NOT IN ('done', 'dropped') AND f.resolution IS NULL",
        [],
        |r| r.get(0),
    )?;

    Ok(FactoryHealthSummary {
        active_runs,
        queue,
        runs_total,
        runs_succeeded,
        runs_failed,
        runs_orphaned,
        first_pass_merge_rate,
        avg_review_rounds,
        deploy_trains,
        leases,
        goal_cooldowns,
        open_feedback,
    })
}

fn build_deploy_trains(cx: &Ctx<'_>, active_boards: &[&Board]) -> Result<Vec<DeployTrainStatus>> {
    let review_tasks = load_tasks(cx, "t.status = 'review'", &Vec::new())?;
    let boards_map: HashMap<&BoardSlug, &Board> =
        active_boards.iter().map(|b| (&b.slug, *b)).collect();

    // Active `repo:<r>:deploy` conflict locks.
    let deploy_locks: HashMap<String, String> = cx
        .db
        .prepare_cached("SELECT key, run_id FROM conflict_locks WHERE key LIKE 'repo:%:deploy'")?
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?
        .collect::<rusqlite::Result<_>>()?;

    type DeployGroupKey = (BoardSlug, Option<String>);
    let mut groups: BTreeMap<DeployGroupKey, Vec<(TaskId, i64)>> = BTreeMap::new();
    for task in &review_tasks {
        let Some(board) = boards_map.get(&task.board) else {
            continue;
        };
        if board.deploy_mode == board_proto::DeployMode::Manual {
            continue;
        }
        let Some(pass_note) = standing_review_pass_for_task(cx, task)? else {
            continue;
        };
        if !has_after_merge_checks(&pass_note.text) {
            continue;
        }
        let Some(ready_at_ms) = after_merge_ready_at(cx, &task.id, pass_note.id)? else {
            continue;
        };
        let lease_repos = if task.repo.is_none() && board.repos.len() > 1 {
            crate::ops::dispatch::load_single_task_lease_repos(cx, &task.id)?
        } else {
            Vec::new()
        };
        let repo = crate::ops::dispatch::effective_task_repo(task, board, &lease_repos);
        groups
            .entry((task.board.clone(), repo))
            .or_default()
            .push((task.id.clone(), ready_at_ms));
    }

    // Also include any active `repo:<r>:deploy` lock holder even if its tasks already closed.
    for lock_key in deploy_locks.keys() {
        if let Some(repo) = lock_key
            .strip_prefix("repo:")
            .and_then(|s| s.strip_suffix(":deploy"))
        {
            let matched = groups.keys().any(|(_, r)| r.as_deref() == Some(repo));
            if !matched
                && let Some(board) = active_boards
                    .iter()
                    .find(|b| b.repos.iter().any(|r| r == repo))
            {
                groups
                    .entry((board.slug.clone(), Some(repo.to_owned())))
                    .or_default();
            }
        }
    }

    let debounce_ms = cx.s.deploy_batch_debounce_ms();
    let max_wait_ms = cx.s.deploy_batch_max_wait_ms();

    let mut out = Vec::with_capacity(groups.len());
    for ((board, repo), mut entries) in groups {
        entries.sort_by_key(|(_, ms)| *ms);
        let oldest_ready_ms = entries.first().map(|(_, ms)| *ms);
        let newest_ready_ms = entries.last().map(|(_, ms)| *ms);
        let flush_ms = match (oldest_ready_ms, newest_ready_ms) {
            (Some(oldest), Some(newest)) if debounce_ms > 0 => {
                let quiet_at = newest.saturating_add(debounce_ms);
                let cap_at = oldest.saturating_add(max_wait_ms);
                Some(quiet_at.min(cap_at))
            }
            (Some(oldest), _) => Some(oldest),
            _ => None,
        };
        let lock_holder = repo
            .as_deref()
            .and_then(|r| deploy_locks.get(&format!("repo:{r}:deploy")))
            .cloned();

        // Latest completed deploy run on this board.
        let last_deploy: Option<(i64, String, Option<String>)> = cx
            .db
            .prepare_cached(
                "SELECT COALESCE(ended_at, updated_at), state, \
                        CASE WHEN json_valid(outcome_json) THEN \
                            COALESCE( \
                                CASE WHEN json_type(outcome_json, '$.merge_commit') = 'text' \
                                     THEN NULLIF(json_extract(outcome_json, '$.merge_commit'), '') END, \
                                CASE WHEN json_type(outcome_json, '$.commit') = 'text' \
                                     THEN NULLIF(json_extract(outcome_json, '$.commit'), '') END \
                            ) \
                        END \
                 FROM runs \
                 WHERE board = ?1 AND kind = 'merge' \
                   AND title LIKE 'after-merge-deploy %' \
                   AND state IN ('succeeded', 'failed', 'cancelled', 'orphaned') \
                 ORDER BY COALESCE(ended_at, updated_at) DESC LIMIT 1",
            )?
            .query_row([board.as_str()], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
            .optional()?;

        out.push(DeployTrainStatus {
            board,
            repo,
            pending_tasks: entries.into_iter().map(|(id, _)| id).collect(),
            oldest_ready_at: oldest_ready_ms.map(ts),
            flush_at: flush_ms.map(ts),
            active_lock_holder: lock_holder,
            last_deploy_at: last_deploy.as_ref().map(|(t, _, _)| ts(*t)),
            last_deploy_state: last_deploy.as_ref().map(|(_, s, _)| s.clone()),
            last_deploy_sha: last_deploy.and_then(|(_, _, sha)| sha),
        });
    }
    Ok(out)
}

fn build_lease_hygiene(cx: &Ctx<'_>, now_ms: i64) -> Result<LeaseHygieneSummary> {
    struct LeaseRow {
        id: i64,
        agent: String,
        task: Option<String>,
        repo: String,
        glob: String,
        expires_at: i64,
        agent_state: Option<String>,
        finished_managed: bool,
    }
    let rows: Vec<LeaseRow> = cx
        .db
        .prepare_cached(
            "SELECT l.id, l.agent, l.task, l.repo, l.glob, l.expires_at, a.state, \
                    EXISTS ( \
                        SELECT 1 FROM runs r \
                        WHERE r.agent_id = l.agent AND r.origin = 'managed' \
                          AND r.state IN ('succeeded', 'failed', 'preempted', 'cancelled', 'orphaned') \
                    ) AND NOT EXISTS ( \
                        SELECT 1 FROM runs r \
                        WHERE r.agent_id = l.agent \
                          AND r.state IN ('queued', 'leased', 'starting', 'running', 'waiting_external') \
                    ) AS finished_managed \
             FROM leases l \
             LEFT JOIN agents a ON a.id = l.agent \
             WHERE l.expires_at > ?1 \
             ORDER BY l.expires_at ASC",
        )?
        .query_map([now_ms], |r| {
            Ok(LeaseRow {
                id: r.get(0)?,
                agent: r.get(1)?,
                task: r.get(2)?,
                repo: r.get(3)?,
                glob: r.get(4)?,
                expires_at: r.get(5)?,
                agent_state: r.get(6)?,
                finished_managed: r.get(7)?,
            })
        })?
        .collect::<rusqlite::Result<_>>()?;

    let active_count = rows.len() as u32;
    let mut stale_holder_count = 0u32;
    let mut items = Vec::new();
    for row in rows {
        let stale_holder = row.finished_managed || row.agent_state.as_deref() == Some("ended");
        if stale_holder {
            stale_holder_count += 1;
        }
        if items.len() < 20 {
            items.push(LeaseHygieneItem {
                id: row.id,
                agent: row.agent,
                task: row.task.as_deref().map(parse_id).transpose()?,
                repo: row.repo,
                glob: row.glob,
                expires_at: ts(row.expires_at),
                stale_holder,
            });
        }
    }
    Ok(LeaseHygieneSummary {
        active_count,
        stale_holder_count,
        items,
    })
}

fn build_goal_cooldowns(
    cx: &Ctx<'_>,
    active_boards: &[&Board],
    now_ms: i64,
) -> Result<Vec<GoalCooldownStatus>> {
    let mut out = Vec::new();
    for b in active_boards {
        if goal_review_disabled(b, cx.s.default_goal_review_every_secs)
            || (!b.autopilot && b.goal_review_every_secs.is_none())
        {
            continue;
        }
        let every_secs = effective_goal_review_every_secs(
            b,
            &cx.s.feedback_board,
            cx.s.default_goal_review_every_secs,
        );
        let (_last_succeeded_started_ms, last_goal_ms) =
            latest_board_goal_review_times(cx, &b.slug)?;
        let (next_eligible_at, cooldown_remaining_secs) = match (last_goal_ms, every_secs) {
            (Some(last), Some(every)) => {
                let interval_ms = i64::try_from(every.saturating_mul(1_000)).unwrap_or(i64::MAX);
                let next_ms = last.saturating_add(interval_ms);
                let rem_secs = (next_ms.saturating_sub(now_ms).max(0) as u64).div_ceil(1_000);
                (Some(ts(next_ms)), Some(rem_secs))
            }
            _ => (None, None),
        };
        out.push(GoalCooldownStatus {
            board: b.slug.clone(),
            autopilot: b.autopilot,
            every_secs,
            last_goal_at: last_goal_ms.map(ts),
            next_eligible_at,
            cooldown_remaining_secs,
        });
    }
    Ok(out)
}

fn build_token_analytics(cx: &Ctx<'_>, days: u32) -> Result<TokenAnalyticsSummary> {
    let from_ms = cx.now_ms().saturating_sub(i64::from(days) * DAY_MS);

    #[derive(Default)]
    struct Agg {
        runs: u32,
        tokens_in: u64,
        cached_tokens: u64,
        tokens_out: u64,
        cache_num: u64,
        cache_den: u64,
    }
    impl Agg {
        fn add(&mut self, ti: u64, ct: u64, to: u64, has_cached: bool) {
            self.runs += 1;
            self.tokens_in = self.tokens_in.saturating_add(ti);
            self.cached_tokens = self.cached_tokens.saturating_add(ct);
            self.tokens_out = self.tokens_out.saturating_add(to);
            if ti > 0 && has_cached {
                self.cache_num = self.cache_num.saturating_add(ct.min(ti));
                self.cache_den = self.cache_den.saturating_add(ti);
            }
        }
        fn billable(&self) -> u64 {
            self.tokens_in
                .saturating_sub(self.cached_tokens.min(self.tokens_in))
        }
        fn cache_hit_rate(&self) -> Option<f64> {
            (self.cache_den > 0)
                .then(|| (self.cache_num as f64 / self.cache_den as f64).clamp(0.0, 1.0))
        }
    }

    struct TokenRow {
        rec_ms: i64,
        board: Option<String>,
        kind: String,
        device: Option<String>,
        model: Option<String>,
        ti: Option<i64>,
        ct: Option<i64>,
        to: Option<i64>,
        rt: Option<i64>,
    }

    let rows: Vec<TokenRow> = cx
        .db
        .prepare_cached(
            "SELECT ro.recorded_at, ro.board, ro.kind, ro.device, \
                    COALESCE( \
                        CASE WHEN json_valid(r.outcome_json) THEN \
                            CASE WHEN json_type(r.outcome_json, '$.model') = 'text' \
                                 THEN NULLIF(json_extract(r.outcome_json, '$.model'), '') END \
                        END, \
                        r.runner \
                    ) AS model, \
                    ro.tokens_in, ro.cached_tokens, ro.tokens_out, ro.reasoning_tokens \
             FROM run_outcomes ro \
             LEFT JOIN runs r ON r.id = ro.run_id \
             WHERE ro.recorded_at >= ?1 \
               AND (ro.tokens_in IS NOT NULL OR ro.cached_tokens IS NOT NULL \
                    OR ro.tokens_out IS NOT NULL OR ro.reasoning_tokens IS NOT NULL)",
        )?
        .query_map([from_ms], |r| {
            Ok(TokenRow {
                rec_ms: r.get(0)?,
                board: r.get(1)?,
                kind: r.get(2)?,
                device: r.get(3)?,
                model: r.get(4)?,
                ti: r.get(5)?,
                ct: r.get(6)?,
                to: r.get(7)?,
                rt: r.get(8)?,
            })
        })?
        .collect::<rusqlite::Result<_>>()?;

    let mut total = Agg::default();
    let mut reasoning_tokens: u64 = 0;
    let mut by_day: BTreeMap<String, Agg> = BTreeMap::new();
    let mut by_board: BTreeMap<String, Agg> = BTreeMap::new();
    let mut by_kind: BTreeMap<String, Agg> = BTreeMap::new();
    let mut by_device: BTreeMap<String, Agg> = BTreeMap::new();
    let mut by_model: BTreeMap<String, Agg> = BTreeMap::new();

    for row in rows {
        let has_cached = row.ct.is_some();
        let ti = row.ti.and_then(|v| u64::try_from(v).ok()).unwrap_or(0);
        let ct = row.ct.and_then(|v| u64::try_from(v).ok()).unwrap_or(0);
        let to = row.to.and_then(|v| u64::try_from(v).ok()).unwrap_or(0);
        let rt = row.rt.and_then(|v| u64::try_from(v).ok()).unwrap_or(0);
        reasoning_tokens = reasoning_tokens.saturating_add(rt);

        total.add(ti, ct, to, has_cached);
        let day_key = ts(row.rec_ms).format("%Y-%m-%d").to_string();
        by_day
            .entry(day_key)
            .or_default()
            .add(ti, ct, to, has_cached);
        by_board
            .entry(row.board.unwrap_or_else(|| "unassigned".to_owned()))
            .or_default()
            .add(ti, ct, to, has_cached);
        by_kind
            .entry(row.kind)
            .or_default()
            .add(ti, ct, to, has_cached);
        by_device
            .entry(row.device.unwrap_or_else(|| "unknown".to_owned()))
            .or_default()
            .add(ti, ct, to, has_cached);
        by_model
            .entry(row.model.unwrap_or_else(|| "unknown".to_owned()))
            .or_default()
            .add(ti, ct, to, has_cached);
    }

    let to_rows = |map: BTreeMap<String, Agg>| -> Vec<TokenBreakdownRow> {
        let mut list: Vec<TokenBreakdownRow> = map
            .into_iter()
            .map(|(key, agg)| {
                let billable_in = agg.billable();
                let avg_billable_per_run = if agg.runs > 0 {
                    billable_in / u64::from(agg.runs)
                } else {
                    0
                };
                TokenBreakdownRow {
                    key,
                    runs: agg.runs,
                    tokens_in: agg.tokens_in,
                    billable_in,
                    cached_tokens: agg.cached_tokens,
                    tokens_out: agg.tokens_out,
                    cache_hit_rate: agg.cache_hit_rate(),
                    avg_billable_per_run,
                }
            })
            .collect();
        list.sort_by(|a, b| {
            b.billable_in
                .cmp(&a.billable_in)
                .then_with(|| b.tokens_in.cmp(&a.tokens_in))
                .then_with(|| a.key.cmp(&b.key))
        });
        list
    };

    let daily: Vec<DailyTokenBucket> = by_day
        .into_iter()
        .map(|(day, agg)| DailyTokenBucket {
            day,
            runs: agg.runs,
            tokens_in: agg.tokens_in,
            billable_in: agg.billable(),
            cached_tokens: agg.cached_tokens,
            tokens_out: agg.tokens_out,
            cache_hit_rate: agg.cache_hit_rate(),
        })
        .collect();

    Ok(TokenAnalyticsSummary {
        days,
        runs_with_tokens: total.runs,
        tokens_in: total.tokens_in,
        billable_in: total.billable(),
        cached_tokens: total.cached_tokens,
        tokens_out: total.tokens_out,
        reasoning_tokens,
        cache_hit_rate: total.cache_hit_rate(),
        daily,
        by_board: to_rows(by_board),
        by_kind: to_rows(by_kind),
        by_device: to_rows(by_device),
        by_model: to_rows(by_model),
    })
}

type HostAggregates = (
    Vec<HostHealthSummary>,
    Vec<HostStorageQuota>,
    Vec<HostBackupStatus>,
    Vec<HostExpiryItem>,
    Vec<HostExternalAlert>,
    Vec<HostVaultHealth>,
    Vec<HostCiHealth>,
);

fn build_host_aggregates(
    cx: &Ctx<'_>,
    devices: &[DeviceEntry],
    now_ms: i64,
) -> Result<HostAggregates> {
    let device_map: HashMap<&DeviceName, &DeviceEntry> =
        devices.iter().map(|d| (&d.name, d)).collect();

    struct SnapRow {
        host: DeviceName,
        collector: String,
        report: HostHealthReport,
        reported_at: i64,
        ttl_secs: i64,
    }

    let snaps: Vec<SnapRow> = cx
        .db
        .prepare_cached(
            "SELECT s.host, s.collector, s.report_json, s.reported_at, s.ttl_secs \
             FROM host_health_snapshots s \
             WHERE NOT EXISTS ( \
                 SELECT 1 FROM devices d WHERE d.name = s.host AND d.revoked_at IS NOT NULL \
             ) \
             ORDER BY s.host, s.collector",
        )?
        .query_map([], |r| {
            Ok(SnapRow {
                host: parse_id(&r.get::<_, String>(0)?)?,
                collector: r.get(1)?,
                report: parse_json(&r.get::<_, String>(2)?)?,
                reported_at: r.get(3)?,
                ttl_secs: r.get(4)?,
            })
        })?
        .collect::<rusqlite::Result<_>>()?;

    let mut by_host: BTreeMap<DeviceName, Vec<SnapRow>> = BTreeMap::new();
    for snap in snaps {
        by_host.entry(snap.host.clone()).or_default().push(snap);
    }

    // Load recent hourly resource samples for all hosts in one pass.
    let mut samples_by_host: HashMap<DeviceName, Vec<HostResourceSample>> = HashMap::new();
    let sample_cutoff = now_ms.saturating_sub(SAMPLES_PER_HOST_MAX * HOUR_MS);
    let sample_rows: Vec<(DeviceName, HostResourceSample)> = cx
        .db
        .prepare_cached(
            "SELECT s.host, s.hour_bucket, s.cpu_pct, s.mem_used_pct, s.disk_used_pct, \
                    s.disk_free_gib \
             FROM host_health_samples s \
             WHERE s.hour_bucket >= ?1 \
               AND NOT EXISTS ( \
                   SELECT 1 FROM devices d WHERE d.name = s.host AND d.revoked_at IS NOT NULL \
               ) \
             ORDER BY s.host, s.hour_bucket ASC",
        )?
        .query_map([sample_cutoff], |r| {
            Ok((
                parse_id(&r.get::<_, String>(0)?)?,
                HostResourceSample {
                    hour_bucket: ts(r.get(1)?),
                    cpu_pct: r.get(2)?,
                    mem_used_pct: r.get(3)?,
                    disk_used_pct: r.get(4)?,
                    disk_free_gib: r.get(5)?,
                },
            ))
        })?
        .collect::<rusqlite::Result<_>>()?;
    for (host, sample) in sample_rows {
        samples_by_host.entry(host).or_default().push(sample);
    }

    let mut hosts = Vec::new();
    let mut storage = Vec::new();
    let mut backups = Vec::new();
    let mut certs = Vec::new();
    let mut alerts = Vec::new();
    let mut vault = Vec::new();
    let mut ci = Vec::new();

    for (host, mut group) in by_host {
        // Put the primary `"host"` collector first so its resources/os/uptime take precedence.
        group.sort_by(|a, b| {
            let ap = a.collector != "host";
            let bp = b.collector != "host";
            ap.cmp(&bp).then_with(|| a.collector.cmp(&b.collector))
        });

        let dev = device_map.get(&host).copied();
        let sleepable = dev.is_some_and(|d| d.sleepable);
        let mut os: Option<String> = None;
        let mut arch: Option<String> = None;
        let mut uptime_secs = None;
        let mut newest_reported_ms: Option<i64> = None;
        let mut any_fresh = false;
        let mut any_within_offline_grace = false;
        let mut collectors = Vec::new();
        let mut resources = None;
        let mut network = None;
        let mut versions = BTreeMap::new();
        let mut containers = Vec::new();
        let mut services = Vec::new();

        for snap in group {
            collectors.push(snap.collector);
            if newest_reported_ms.is_none_or(|prev| snap.reported_at > prev) {
                newest_reported_ms = Some(snap.reported_at);
            }
            let ttl_ms = snap.ttl_secs.saturating_mul(1_000);
            if now_ms <= snap.reported_at.saturating_add(ttl_ms) {
                any_fresh = true;
                any_within_offline_grace = true;
            } else if now_ms <= snap.reported_at.saturating_add(ttl_ms.saturating_mul(3)) {
                any_within_offline_grace = true;
            }
            // Primary `"host"` collector is sorted first; secondary collectors only fill gaps.
            if os.is_none() && snap.report.os.is_some() {
                os = snap.report.os;
            }
            if arch.is_none() && snap.report.arch.is_some() {
                arch = snap.report.arch;
            }
            if uptime_secs.is_none() && snap.report.uptime_secs.is_some() {
                uptime_secs = snap.report.uptime_secs;
            }
            if resources.is_none() && snap.report.resources.is_some() {
                resources = snap.report.resources;
            }
            if let Some(net) = snap.report.network {
                match &mut network {
                    None => network = Some(net),
                    Some(existing) => {
                        if existing.tailscale_online.is_none() && net.tailscale_online.is_some() {
                            existing.tailscale_online = net.tailscale_online;
                        }
                        if existing.tailscale_mode.is_none() && net.tailscale_mode.is_some() {
                            existing.tailscale_mode = net.tailscale_mode;
                        }
                        if existing.tailscale_latency_ms.is_none()
                            && net.tailscale_latency_ms.is_some()
                        {
                            existing.tailscale_latency_ms = net.tailscale_latency_ms;
                        }
                        if existing.heartbeat_ok.is_none() && net.heartbeat_ok.is_some() {
                            existing.heartbeat_ok = net.heartbeat_ok;
                        }
                        if existing.heartbeat_checked_at.is_none()
                            && net.heartbeat_checked_at.is_some()
                        {
                            existing.heartbeat_checked_at = net.heartbeat_checked_at;
                        }
                        if existing.heartbeat_label.is_none() && net.heartbeat_label.is_some() {
                            existing.heartbeat_label = net.heartbeat_label;
                        }
                    }
                }
            }
            for (k, v) in snap.report.versions {
                versions.entry(k).or_insert(v);
            }
            containers.extend(snap.report.containers);
            services.extend(snap.report.services);
            for q in snap.report.storage {
                storage.push(HostStorageQuota {
                    host: host.clone(),
                    quota: q,
                });
            }
            for b in snap.report.backups {
                backups.push(HostBackupStatus {
                    host: host.clone(),
                    backup: b,
                });
            }
            for c in snap.report.certs {
                certs.push(HostExpiryItem {
                    host: host.clone(),
                    item: c,
                });
            }
            for a in snap.report.alerts {
                alerts.push(HostExternalAlert {
                    host_reporter: host.clone(),
                    alert: a,
                });
            }
            if let Some(v) = snap.report.vault {
                vault.push(HostVaultHealth {
                    host: host.clone(),
                    vault: v,
                });
            }
            if let Some(c) = snap.report.ci {
                ci.push(HostCiHealth {
                    host: host.clone(),
                    ci: c,
                });
            }
        }

        if os.is_none() {
            os = dev.and_then(|d| d.os.clone());
        }
        if arch.is_none() {
            arch = dev.and_then(|d| d.arch.clone());
        }

        // A heartbeating device whose heartbeat has gone stale (> device_stale_secs) is
        // already Stale even if its longer-lived health snapshot TTL has not yet expired.
        let heartbeat_stale =
            dev.is_some_and(|d| d.heartbeat_at.is_some() && d.status != DeviceStatus::Online);
        let status = if any_fresh && !heartbeat_stale {
            DeviceStatus::Online
        } else if any_fresh || any_within_offline_grace {
            DeviceStatus::Stale
        } else if newest_reported_ms.is_some() {
            DeviceStatus::Offline
        } else {
            dev.map_or(DeviceStatus::Offline, |d| d.status)
        };

        let asleep = sleepable && status != DeviceStatus::Online;
        let samples = samples_by_host.remove(&host).unwrap_or_default();
        hosts.push(HostHealthSummary {
            host,
            device_role: dev.map(|d| d.role),
            status,
            sleepable,
            asleep,
            os,
            arch,
            uptime_secs,
            reported_at: newest_reported_ms.map(ts),
            collectors,
            resources,
            network,
            versions,
            containers,
            services,
            samples,
        });
    }

    // Sort alerts: non-watchdog critical first, warning next, info next, watchdog last.
    alerts.sort_by(|a, b| {
        let rank = |x: &HostExternalAlert| -> u8 {
            if is_watchdog_alert(&x.alert) {
                return 9;
            }
            alert_severity_rank(x.alert.severity)
        };
        rank(a)
            .cmp(&rank(b))
            .then_with(|| a.alert.name.cmp(&b.alert.name))
    });

    Ok((hosts, storage, backups, certs, alerts, vault, ci))
}

fn append_upcoming_not_before_tasks(
    cx: &Ctx<'_>,
    now_ms: i64,
    certs: &mut Vec<HostExpiryItem>,
) -> Result<()> {
    let rows: Vec<(String, String, String, i64)> = cx
        .db
        .prepare_cached(
            "SELECT id, board, title, not_before FROM tasks \
             WHERE status = 'open' AND not_before IS NOT NULL AND not_before > ?1 \
             ORDER BY not_before ASC LIMIT 20",
        )?
        .query_map([now_ms], |r| {
            Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?))
        })?
        .collect::<rusqlite::Result<_>>()?;
    let board_host: DeviceName = "board".parse().expect("valid slug");
    for (id, board, title, not_before_ms) in rows {
        certs.push(HostExpiryItem {
            host: board_host.clone(),
            item: ExpiryItem {
                name: format!("{id}: {title}"),
                kind: "task_not_before".to_owned(),
                expires_at: Some(ts(not_before_ms)),
                warn_days: Some(14),
                ok: true,
                detail: Some(format!("board {board}")),
            },
        });
    }
    Ok(())
}

fn detect_version_skews(server_commit: &str, hosts: &[HostHealthSummary]) -> Vec<VersionSkew> {
    let mut by_component: BTreeMap<String, Vec<HostVersionEntry>> = BTreeMap::new();
    for h in hosts {
        // An asleep intermittent host cannot upgrade until it wakes; re-check once online.
        if h.asleep {
            continue;
        }
        for (comp, ver) in &h.versions {
            by_component
                .entry(comp.clone())
                .or_default()
                .push(HostVersionEntry {
                    host: h.host.clone(),
                    version: ver.clone(),
                });
        }
    }
    let mut skews = Vec::new();
    for (component, entries) in by_component {
        let expected = if (component == "board" || component == "board-mcp")
            && !server_commit.is_empty()
            && server_commit != "unknown"
        {
            server_commit.to_owned()
        } else {
            // Expected is the highest/majority version reported across hosts.
            let mut counts: BTreeMap<&str, usize> = BTreeMap::new();
            for e in &entries {
                *counts.entry(e.version.as_str()).or_insert(0) += 1;
            }
            match counts
                .into_iter()
                .max_by(|(va, ca), (vb, cb)| ca.cmp(cb).then_with(|| va.cmp(vb)))
            {
                Some((v, _)) => v.to_owned(),
                None => continue,
            }
        };
        let mismatched: Vec<HostVersionEntry> = entries
            .into_iter()
            .filter(|e| e.version != expected)
            .collect();
        if !mismatched.is_empty() {
            skews.push(VersionSkew {
                component,
                expected,
                mismatched,
            });
        }
    }
    skews
}

// ---------------------------------------------------------------------------
// Opt-in auto-filing of deduplicated board-feedback on repeated schedule
// failures / online overdue jobs and continuously firing external alerts
// ---------------------------------------------------------------------------

struct ScheduleFeedbackContext<'a> {
    job_key: &'a str,
    host: &'a DeviceName,
    source: ScheduleSource,
    job_id: &'a str,
    name: &'a str,
    category: ScheduleCategory,
    schedule_human: &'a str,
    expected_interval_secs: Option<u64>,
    last_run_ms: Option<i64>,
    next_run_ms: Option<i64>,
    last_exit_code: Option<i32>,
    last_error: Option<&'a str>,
    consecutive_failures: u32,
}

fn redacted_error_tail(last_error: Option<&str>) -> Option<String> {
    last_error.and_then(|err| {
        redact_tail(
            err,
            SCHEDULE_FEEDBACK_ERROR_LINES_MAX,
            SCHEDULE_FEEDBACK_ERROR_BYTES_MAX,
        )
    })
}

fn file_schedule_failure_feedback(
    cx: &mut Ctx<'_>,
    job: &ScheduleFeedbackContext<'_>,
) -> Result<(TaskId, bool)> {
    let signature = schedule_feedback_signature(job.job_key);
    let exit_str = job
        .last_exit_code
        .map_or_else(|| "unknown".to_owned(), |c| c.to_string());
    let category_str = enum_str(&job.category);
    let last_run_str = job
        .last_run_ms
        .map_or_else(|| "unknown".to_owned(), |m| ts(m).to_rfc3339());
    let redacted_tail = redacted_error_tail(job.last_error);
    let title = format!(
        "Scheduled job failing ({}x): {} on {}",
        job.consecutive_failures, job.name, job.host
    );
    let mut body = format!(
        "{title}\n\n\
         Signature: {signature}\n\
         Host: {}\n\
         Source: {}\n\
         Job: {} ({})\n\
         Job key: {}\n\
         Category: {category_str}\n\
         Schedule: {}\n\
         Consecutive failures: {} (threshold: {})\n\
         Exit code: {exit_str}\n\
         Last run: {last_run_str}",
        job.host,
        job.source.as_str(),
        job.name,
        job.job_id,
        job.job_key,
        job.schedule_human,
        job.consecutive_failures,
        cx.s.schedule_failure_threshold,
    );
    if let Some(tail) = &redacted_tail {
        body.push_str("\n\nLast error (redacted tail):\n```\n");
        body.push_str(tail);
        body.push_str("\n```");
    }
    let summary_tail = redacted_tail
        .as_deref()
        .and_then(|t| t.lines().last())
        .map(|l| cut(l.trim(), 200))
        .unwrap_or_else(|| "no error output".to_owned());
    let summary = format!(
        "{} on {} ({}) failed ({} consecutive, exit {exit_str}): {summary_tail}",
        job.name,
        job.host,
        job.source.as_str(),
        job.consecutive_failures,
    );
    let reporter = AgentId::dispatch(job.host);
    file_signal(
        cx,
        "schedules",
        &signature,
        &title,
        &body,
        &summary,
        &reporter,
    )
}

fn file_schedule_overdue_feedback(
    cx: &mut Ctx<'_>,
    job: &ScheduleFeedbackContext<'_>,
) -> Result<(TaskId, bool)> {
    let signature = schedule_feedback_signature(job.job_key);
    let exit_str = job
        .last_exit_code
        .map_or_else(|| "none".to_owned(), |c| c.to_string());
    let category_str = enum_str(&job.category);
    let last_run_str = job
        .last_run_ms
        .map_or_else(|| "never".to_owned(), |m| ts(m).to_rfc3339());
    let next_run_str = job
        .next_run_ms
        .map_or_else(|| "unknown".to_owned(), |m| ts(m).to_rfc3339());
    let interval_str = job
        .expected_interval_secs
        .map_or_else(|| "unknown".to_owned(), |s| format!("{s}s"));
    let redacted_tail = redacted_error_tail(job.last_error);
    let title = format!("Scheduled job overdue: {} on {}", job.name, job.host);
    let mut body = format!(
        "{title}\n\n\
         Signature: {signature}\n\
         Host: {} (online/reporting)\n\
         Source: {}\n\
         Job: {} ({})\n\
         Job key: {}\n\
         Category: {category_str}\n\
         Schedule: {}\n\
         Expected interval: {interval_str}\n\
         Last run: {last_run_str}\n\
         Next run due: {next_run_str}\n\
         Last exit code: {exit_str}",
        job.host,
        job.source.as_str(),
        job.name,
        job.job_id,
        job.job_key,
        job.schedule_human,
    );
    if let Some(tail) = &redacted_tail {
        body.push_str("\n\nLast error (redacted tail):\n```\n");
        body.push_str(tail);
        body.push_str("\n```");
    }
    let summary = format!(
        "{} on {} ({}) overdue while host is online (due {next_run_str})",
        job.name,
        job.host,
        job.source.as_str(),
    );
    let reporter = AgentId::dispatch(job.host);
    file_signal(
        cx,
        "schedules",
        &signature,
        &title,
        &body,
        &summary,
        &reporter,
    )
}

#[allow(clippy::too_many_arguments)]
fn file_alert_feedback(
    cx: &mut Ctx<'_>,
    reporter_host: &DeviceName,
    collector: &str,
    signature: &str,
    alert_name: &str,
    target_host: &str,
    severity_str: &str,
    summary_text: &str,
    source: Option<&str>,
    first_firing_at: i64,
) -> Result<(TaskId, bool)> {
    let now_ms = cx.now_ms();
    let elapsed_secs = now_ms.saturating_sub(first_firing_at).max(0) / 1_000;
    let elapsed_mins = elapsed_secs / 60;
    let redacted_summary = redact_secrets(summary_text);
    let redacted_summary = redacted_summary.trim();
    let summary_display = if redacted_summary.is_empty() {
        "no summary provided"
    } else {
        redacted_summary
    };
    let title = format!("Alert firing [{severity_str}]: {alert_name} on {target_host}");
    let body = format!(
        "{title}\n\n\
         Signature: {signature}\n\
         Alert: {alert_name}\n\
         Severity: {severity_str}\n\
         Host: {target_host}\n\
         Reported by: {reporter_host}/{collector}\n\
         Source: {}\n\
         Continuously firing for: {elapsed_secs}s (threshold: {}s, since {})\n\n\
         Summary:\n{summary_display}",
        source.unwrap_or("unknown"),
        cx.s.alert_firing_after_secs,
        ts(first_firing_at).to_rfc3339(),
    );
    let short_summary = cut(
        summary_display.lines().next().unwrap_or(summary_display),
        200,
    );
    let repeat_summary = format!(
        "[{severity_str}] {alert_name} on {target_host} firing for {elapsed_mins}m: {short_summary}"
    );
    let reporter = AgentId::dispatch(reporter_host);
    file_signal(
        cx,
        "alerts",
        signature,
        &title,
        &body,
        &repeat_summary,
        &reporter,
    )
}

/// Reconciles `external_alert_state` for one `(reporter_host, collector)` report, clearing
/// resolved or `pending` alerts, preserving `first_firing_at` across continuous `'firing'`
/// scrapes, and auto-filing deduplicated `alert:<alertname>:<host>` feedback when
/// `defaults.health_feedback_enabled` is on and continuous firing reaches `alert_firing_after_secs`.
fn reconcile_host_alerts(
    cx: &mut Ctx<'_>,
    reporter_host: &DeviceName,
    collector: &str,
    alerts: &[ExternalAlert],
    reported_ms: i64,
) -> Result<()> {
    let now_ms = cx.now_ms();
    let observed_ms = reported_ms.min(now_ms);

    // Deduplicate active non-Watchdog firing alerts within the same batch by signature,
    // preferring the highest severity if a collector emits duplicates.
    let mut active: BTreeMap<String, (&ExternalAlert, String, String)> = BTreeMap::new();
    for alert in alerts {
        let alert_name = alert.name.trim();
        if alert_name.is_empty() || is_watchdog_alert(alert) || !is_alert_firing(alert) {
            continue;
        }
        let target_host = alert
            .host
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or(reporter_host.as_str())
            .to_owned();
        let sig = alert_feedback_signature(alert_name, &target_host);
        let replace = active.get(&sig).is_none_or(|(prev, _, _)| {
            alert_severity_rank(alert.severity) < alert_severity_rank(prev.severity)
        });
        if replace {
            active.insert(sig, (alert, alert_name.to_owned(), target_host));
        }
    }

    let existing: HashMap<String, (i64, Option<i64>)> = cx
        .db
        .prepare_cached(
            "SELECT signature, first_firing_at, last_filed_at \
             FROM external_alert_state \
             WHERE reporter_host = ?1 AND collector = ?2",
        )?
        .query_map(params![reporter_host.as_str(), collector], |r| {
            Ok((r.get(0)?, (r.get(1)?, r.get(2)?)))
        })?
        .collect::<rusqlite::Result<_>>()?;

    // Reset state for any alert that resolved or transitioned out of `'firing'` (e.g. `'pending'`).
    for old_sig in existing.keys() {
        if !active.contains_key(old_sig) {
            cx.db.execute(
                "DELETE FROM external_alert_state \
                 WHERE reporter_host = ?1 AND collector = ?2 AND signature = ?3",
                params![reporter_host.as_str(), collector, old_sig],
            )?;
        }
    }

    let threshold_ms = cx.s.alert_firing_after_ms();
    for (sig, (alert, alert_name, target_host)) in active {
        let (first_firing_at, last_filed_at) = match existing.get(&sig) {
            Some(&(first, filed)) => (first, filed),
            None => (observed_ms, None),
        };
        let severity_str = alert_severity_str(alert.severity);
        cx.db.execute(
            "INSERT INTO external_alert_state ( \
                 reporter_host, collector, signature, alert_name, target_host, \
                 severity, summary, source, first_firing_at, last_seen_at, last_filed_at \
             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11) \
             ON CONFLICT (reporter_host, collector, signature) DO UPDATE SET \
                 alert_name = excluded.alert_name, \
                 target_host = excluded.target_host, \
                 severity = excluded.severity, \
                 summary = excluded.summary, \
                 source = excluded.source, \
                 last_seen_at = excluded.last_seen_at",
            params![
                reporter_host.as_str(),
                collector,
                &sig,
                &alert_name,
                &target_host,
                severity_str,
                &alert.summary,
                alert.source.as_deref(),
                first_firing_at,
                now_ms,
                last_filed_at,
            ],
        )?;

        if cx.s.health_feedback_enabled && now_ms.saturating_sub(first_firing_at) >= threshold_ms {
            let in_cooldown = last_filed_at
                .is_some_and(|lf| now_ms.saturating_sub(lf) < HEALTH_FEEDBACK_REPEAT_COOLDOWN_MS);
            if !in_cooldown {
                file_alert_feedback(
                    cx,
                    reporter_host,
                    collector,
                    &sig,
                    &alert_name,
                    &target_host,
                    severity_str,
                    &alert.summary,
                    alert.source.as_deref(),
                    first_firing_at,
                )?;
                cx.db.execute(
                    "UPDATE external_alert_state SET last_filed_at = ?4 \
                     WHERE reporter_host = ?1 AND collector = ?2 AND signature = ?3",
                    params![reporter_host.as_str(), collector, &sig, now_ms],
                )?;
            }
        }
    }

    Ok(())
}

/// Minute-sweeper pass for opt-in health and schedule auto-feedback (`defaults.health_feedback_enabled`).
///
/// Evaluates:
/// 1. Non-OS enabled scheduled jobs that are `overdue` while their host is online/reporting
///    (never while asleep or stale), plus any failing job already at or above
///    `schedule_failure_threshold` whose current streak has not yet been reported.
/// 2. Continuously `'firing'` non-Watchdog external alerts on fresh collector snapshots whose
///    persistence window has reached `alert_firing_after_secs`.
pub(crate) fn sweep_health_feedback(cx: &mut Ctx<'_>) -> Result<HealthFeedbackSweepSummary> {
    let mut out = HealthFeedbackSweepSummary::default();
    if !cx.s.health_feedback_enabled {
        return Ok(out);
    }

    let now_ms = cx.now_ms();

    // 1. Scheduled jobs (overdue while online/reporting + unfiled failure streaks).
    let tracked: HashMap<String, (ScheduleState, u32, u32, Option<i64>)> = cx
        .db
        .prepare_cached(
            "SELECT j.job_key, j.state, j.consecutive_failures, j.failure_filed_streak, \
                    j.overdue_filed_at \
             FROM scheduled_jobs j \
             WHERE NOT EXISTS ( \
                 SELECT 1 FROM devices d WHERE d.name = j.host AND d.revoked_at IS NOT NULL \
             )",
        )?
        .query_map([], |r| {
            Ok((
                r.get::<_, String>(0)?,
                (
                    parse_enum(&r.get::<_, String>(1)?)?,
                    r.get::<_, i64>(2)?.max(0) as u32,
                    r.get::<_, i64>(3)?.max(0) as u32,
                    r.get::<_, Option<i64>>(4)?,
                ),
            ))
        })?
        .collect::<rusqlite::Result<_>>()?;

    let freshness = load_host_freshness(cx)?;
    let sleepable_hosts = load_sleepable_hosts(cx)?;
    let schedules = load_all_schedules_with_freshness(cx, &freshness, &sleepable_hosts)?;
    let mut host_schedule_reported: HashMap<DeviceName, i64> = HashMap::new();
    for job in &schedules {
        let rep = job.reported_at.timestamp_millis();
        host_schedule_reported
            .entry(job.host.clone())
            .and_modify(|prev| *prev = (*prev).max(rep))
            .or_insert(rep);
    }

    for job in schedules {
        if !job.enabled || job.category == ScheduleCategory::Os {
            continue;
        }
        let (stored_state, consecutive_failures, failure_filed_streak, overdue_filed_at) = tracked
            .get(&job.job_key)
            .copied()
            .unwrap_or((job.state, 0, 0, None));
        let last_run_ms = job.last_run_at.map(|t| t.timestamp_millis());
        let next_run_ms = job.next_run_at.map(|t| t.timestamp_millis());
        let job_rep_ms = job.reported_at.timestamp_millis();
        let sched_rep_ms = host_schedule_reported
            .get(&job.host)
            .copied()
            .unwrap_or(job_rep_ms);
        let confirm_contact_ms = if sleepable_hosts.contains(&job.host) {
            // Sleepable hosts send wake heartbeats, health snapshots, and other schedule sources
            // before a given source's post-wake `POST /v1/hosts/{host}/schedules` arrives (and
            // re-anchors pre-sleep `next_run_at`). Require this job's own schedule report past the
            // overdue threshold before filing overdue feedback.
            job_rep_ms
        } else {
            freshness
                .get(&job.host)
                .map_or(sched_rep_ms, |f| f.latest_contact_ms(sched_rep_ms))
        };
        let overdue_confirmed_by_contact = effective_schedule_state(
            stored_state,
            job.enabled,
            last_run_ms,
            next_run_ms,
            job.expected_interval_secs,
            confirm_contact_ms,
        ) == ScheduleState::Overdue;

        if job.state == ScheduleState::Failing
            && consecutive_failures >= cx.s.schedule_failure_threshold
            && consecutive_failures > failure_filed_streak
        {
            let (task_id, created) = file_schedule_failure_feedback(
                cx,
                &ScheduleFeedbackContext {
                    job_key: &job.job_key,
                    host: &job.host,
                    source: job.source,
                    job_id: &job.id,
                    name: &job.name,
                    category: job.category,
                    schedule_human: &job.schedule_human,
                    expected_interval_secs: job.expected_interval_secs,
                    last_run_ms,
                    next_run_ms,
                    last_exit_code: job.last_exit_code,
                    last_error: job.last_error.as_deref(),
                    consecutive_failures,
                },
            )?;
            if created {
                out.filed.push(task_id);
            } else {
                out.updated.push(task_id);
            }
            cx.db.execute(
                "UPDATE scheduled_jobs SET failure_filed_streak = ?2 WHERE job_key = ?1",
                params![&job.job_key, i64::from(consecutive_failures)],
            )?;
        } else if cx.s.schedule_overdue_feedback
            && job.state == ScheduleState::Overdue
            && !job.host_stale
            && !job.host_asleep
            && overdue_confirmed_by_contact
        {
            let in_cooldown = overdue_filed_at
                .is_some_and(|at| now_ms.saturating_sub(at) < HEALTH_FEEDBACK_REPEAT_COOLDOWN_MS);
            if in_cooldown {
                out.skipped_cooldown += 1;
            } else {
                let (task_id, created) = file_schedule_overdue_feedback(
                    cx,
                    &ScheduleFeedbackContext {
                        job_key: &job.job_key,
                        host: &job.host,
                        source: job.source,
                        job_id: &job.id,
                        name: &job.name,
                        category: job.category,
                        schedule_human: &job.schedule_human,
                        expected_interval_secs: job.expected_interval_secs,
                        last_run_ms,
                        next_run_ms,
                        last_exit_code: job.last_exit_code,
                        last_error: job.last_error.as_deref(),
                        consecutive_failures,
                    },
                )?;
                if created {
                    out.filed.push(task_id);
                } else {
                    out.updated.push(task_id);
                }
                cx.db.execute(
                    "UPDATE scheduled_jobs SET overdue_filed_at = ?2 WHERE job_key = ?1",
                    params![&job.job_key, now_ms],
                )?;
            }
        } else if job.state != ScheduleState::Overdue && overdue_filed_at.is_some() {
            cx.db.execute(
                "UPDATE scheduled_jobs SET overdue_filed_at = NULL WHERE job_key = ?1",
                [&job.job_key],
            )?;
        }
    }

    // 2. Continuously firing external alerts on fresh snapshots.
    struct AlertStateRow {
        reporter_host: DeviceName,
        collector: String,
        signature: String,
        alert_name: String,
        target_host: String,
        severity: String,
        summary: String,
        source: Option<String>,
        first_firing_at: i64,
        last_filed_at: Option<i64>,
        snap_reported_at: i64,
        snap_ttl_secs: i64,
    }
    let alert_rows: Vec<AlertStateRow> = cx
        .db
        .prepare_cached(
            "SELECT a.reporter_host, a.collector, a.signature, a.alert_name, a.target_host, \
                    a.severity, a.summary, a.source, a.first_firing_at, a.last_filed_at, \
                    s.reported_at, s.ttl_secs \
             FROM external_alert_state a \
             JOIN host_health_snapshots s \
               ON s.host = a.reporter_host AND s.collector = a.collector \
             WHERE NOT EXISTS ( \
                 SELECT 1 FROM devices d \
                 WHERE d.name = a.reporter_host AND d.revoked_at IS NOT NULL \
             ) \
             ORDER BY a.first_firing_at ASC, a.signature ASC",
        )?
        .query_map([], |r| {
            Ok(AlertStateRow {
                reporter_host: parse_id(&r.get::<_, String>(0)?)?,
                collector: r.get(1)?,
                signature: r.get(2)?,
                alert_name: r.get(3)?,
                target_host: r.get(4)?,
                severity: r.get(5)?,
                summary: r.get(6)?,
                source: r.get(7)?,
                first_firing_at: r.get(8)?,
                last_filed_at: r.get(9)?,
                snap_reported_at: r.get(10)?,
                snap_ttl_secs: r.get(11)?,
            })
        })?
        .collect::<rusqlite::Result<_>>()?;

    let threshold_ms = cx.s.alert_firing_after_ms();
    for row in alert_rows {
        let snap_expiry = row
            .snap_reported_at
            .saturating_add(row.snap_ttl_secs.saturating_mul(1_000));
        if now_ms > snap_expiry {
            continue;
        }
        if now_ms.saturating_sub(row.first_firing_at) < threshold_ms {
            continue;
        }
        if row
            .last_filed_at
            .is_some_and(|lf| now_ms.saturating_sub(lf) < HEALTH_FEEDBACK_REPEAT_COOLDOWN_MS)
        {
            out.skipped_cooldown += 1;
            continue;
        }
        let (task_id, created) = file_alert_feedback(
            cx,
            &row.reporter_host,
            &row.collector,
            &row.signature,
            &row.alert_name,
            &row.target_host,
            &row.severity,
            &row.summary,
            row.source.as_deref(),
            row.first_firing_at,
        )?;
        if created {
            out.filed.push(task_id);
        } else {
            out.updated.push(task_id);
        }
        cx.db.execute(
            "UPDATE external_alert_state SET last_filed_at = ?4 \
             WHERE reporter_host = ?1 AND collector = ?2 AND signature = ?3",
            params![
                row.reporter_host.as_str(),
                &row.collector,
                &row.signature,
                now_ms
            ],
        )?;
    }

    Ok(out)
}
