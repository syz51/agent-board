//! Live OS memory probing, hard pressure gate (with hysteresis + dwell), and in-flight
//! startup memory reservation for `board watch` (`agent-board-1212`).

use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;
#[cfg(any(target_os = "macos", target_os = "linux"))]
use std::time::Duration;

use board_proto::{DeviceMemorySnapshot, RunId, Timestamp};

use crate::config::MemoryGateConfig;
use crate::daemon::watch_state::ManagedRun;
use crate::deterministic_runner::DETERMINISTIC_RUNNER_KIND;

const BYTES_PER_GIB: f64 = 1024.0 * 1024.0 * 1024.0;
const KIB_PER_GIB: f64 = 1024.0 * 1024.0;

/// Maximum time allowed for a single OS memory probe subprocess or `/proc` read so a stalled
/// kernel call can never stall the daemon reconcile or heartbeat loop.
#[cfg(any(target_os = "macos", target_os = "linux"))]
const OS_PROBE_TIMEOUT: Duration = Duration::from_millis(500);

/// Default minimum dwell (seconds) all clear thresholds must hold continuously before a
/// tripped memory gate clears.
pub const DEFAULT_CLEAR_DWELL_SECS: u64 = 30;
/// Default macOS `kern.memorystatus_vm_pressure_level` trip threshold (`2` = warn, `4` = critical).
pub const DEFAULT_MACOS_TRIP_PRESSURE_LEVEL: u8 = 2;
/// Default macOS `kern.memorystatus_level` trip threshold (percent).
pub const DEFAULT_MACOS_TRIP_FREE_PCT: f64 = 20.0;
/// Default macOS `kern.memorystatus_level` clear threshold (percent).
pub const DEFAULT_MACOS_CLEAR_FREE_PCT: f64 = 28.0;
/// Default macOS reclaim-aware available RAM trip threshold (GiB).
pub const DEFAULT_MACOS_TRIP_AVAIL_GIB: f64 = 2.5;
/// Default macOS reclaim-aware available RAM clear threshold (GiB).
pub const DEFAULT_MACOS_CLEAR_AVAIL_GIB: f64 = 3.5;

/// Default Linux `MemAvailable` trip threshold (GiB).
pub const DEFAULT_LINUX_TRIP_AVAIL_GIB: f64 = 2.0;
/// Default Linux `MemAvailable` clear threshold (GiB).
pub const DEFAULT_LINUX_CLEAR_AVAIL_GIB: f64 = 3.0;
/// Default Linux `/proc/pressure/memory` `some avg10` trip threshold (percent).
pub const DEFAULT_LINUX_TRIP_PSI_SOME_AVG10: f64 = 25.0;
/// Default Linux `/proc/pressure/memory` `full avg10` trip threshold (percent).
pub const DEFAULT_LINUX_TRIP_PSI_FULL_AVG10: f64 = 5.0;
/// Default Linux `/proc/pressure/memory` `some avg10` clear threshold (percent).
pub const DEFAULT_LINUX_CLEAR_PSI_SOME_AVG10: f64 = 5.0;

/// Default startup ramp-up reservation window (seconds) for newly started managed runs.
pub const DEFAULT_STARTUP_RESERVE_SECS: u64 = 90;
/// Default GiB reserved per `cost_unit` during the startup window and divisor for
/// `mem_free_units`.
pub const DEFAULT_GIB_PER_UNIT: f64 = 1.0;

/// OS platform semantics used for memory probing and gate thresholds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MemoryGatePlatform {
    MacOs,
    Linux,
}

impl MemoryGatePlatform {
    pub fn current() -> Self {
        #[cfg(target_os = "macos")]
        {
            Self::MacOs
        }
        #[cfg(not(target_os = "macos"))]
        {
            Self::Linux
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::MacOs => "macos",
            Self::Linux => "linux",
        }
    }
}

/// Effective memory gate & startup reservation settings after merging per-host `config.toml`
/// overrides onto platform defaults.
#[derive(Debug, Clone, PartialEq)]
pub struct ResolvedMemoryGateConfig {
    pub enabled: bool,
    pub platform: MemoryGatePlatform,
    pub clear_dwell_secs: u64,
    pub trip_pressure_level: u8,
    pub trip_free_pct: f64,
    pub clear_free_pct: f64,
    pub trip_avail_gib: f64,
    pub clear_avail_gib: f64,
    pub trip_psi_some_avg10: f64,
    pub trip_psi_full_avg10: f64,
    pub clear_psi_some_avg10: f64,
    pub startup_reserve_secs: u64,
    pub gib_per_unit: f64,
    pub floor_gib: f64,
}

impl ResolvedMemoryGateConfig {
    pub fn resolve(cfg: Option<&MemoryGateConfig>, platform: MemoryGatePlatform) -> Self {
        let default_trip_avail = match platform {
            MemoryGatePlatform::MacOs => DEFAULT_MACOS_TRIP_AVAIL_GIB,
            MemoryGatePlatform::Linux => DEFAULT_LINUX_TRIP_AVAIL_GIB,
        };
        let default_clear_avail = match platform {
            MemoryGatePlatform::MacOs => DEFAULT_MACOS_CLEAR_AVAIL_GIB,
            MemoryGatePlatform::Linux => DEFAULT_LINUX_CLEAR_AVAIL_GIB,
        };
        let sanitize_non_neg = |v: Option<f64>, fallback: f64| -> f64 {
            v.filter(|x| x.is_finite() && *x >= 0.0).unwrap_or(fallback)
        };
        let sanitize_pos = |v: Option<f64>, fallback: f64| -> f64 {
            v.filter(|x| x.is_finite() && *x > 0.0).unwrap_or(fallback)
        };

        let enabled = cfg.and_then(|c| c.enabled).unwrap_or(true);
        let clear_dwell_secs = cfg
            .and_then(|c| c.clear_dwell_secs)
            .unwrap_or(DEFAULT_CLEAR_DWELL_SECS);
        let trip_pressure_level = cfg
            .and_then(|c| c.trip_pressure_level)
            .filter(|&p| p >= 1)
            .unwrap_or(DEFAULT_MACOS_TRIP_PRESSURE_LEVEL);
        let trip_free_pct = sanitize_non_neg(
            cfg.and_then(|c| c.trip_free_pct),
            DEFAULT_MACOS_TRIP_FREE_PCT,
        );
        let clear_free_pct = sanitize_non_neg(
            cfg.and_then(|c| c.clear_free_pct),
            DEFAULT_MACOS_CLEAR_FREE_PCT,
        );
        let trip_avail_gib =
            sanitize_non_neg(cfg.and_then(|c| c.trip_avail_gib), default_trip_avail);
        let clear_avail_gib =
            sanitize_non_neg(cfg.and_then(|c| c.clear_avail_gib), default_clear_avail);
        let trip_psi_some_avg10 = sanitize_non_neg(
            cfg.and_then(|c| c.trip_psi_some_avg10),
            DEFAULT_LINUX_TRIP_PSI_SOME_AVG10,
        );
        let trip_psi_full_avg10 = sanitize_non_neg(
            cfg.and_then(|c| c.trip_psi_full_avg10),
            DEFAULT_LINUX_TRIP_PSI_FULL_AVG10,
        );
        let clear_psi_some_avg10 = sanitize_non_neg(
            cfg.and_then(|c| c.clear_psi_some_avg10),
            DEFAULT_LINUX_CLEAR_PSI_SOME_AVG10,
        );
        let startup_reserve_secs = cfg
            .and_then(|c| c.startup_reserve_secs)
            .unwrap_or(DEFAULT_STARTUP_RESERVE_SECS);
        let gib_per_unit = sanitize_pos(cfg.and_then(|c| c.gib_per_unit), DEFAULT_GIB_PER_UNIT);
        let floor_gib = sanitize_non_neg(cfg.and_then(|c| c.floor_gib), trip_avail_gib);

        Self {
            enabled,
            platform,
            clear_dwell_secs,
            trip_pressure_level,
            trip_free_pct,
            clear_free_pct,
            trip_avail_gib,
            clear_avail_gib,
            trip_psi_some_avg10,
            trip_psi_full_avg10,
            clear_psi_some_avg10,
            startup_reserve_secs,
            gib_per_unit,
            floor_gib,
        }
    }

    pub fn thresholds_json(&self) -> serde_json::Value {
        match self.platform {
            MemoryGatePlatform::MacOs => serde_json::json!({
                "platform": "macos",
                "trip_pressure_level": self.trip_pressure_level,
                "trip_free_pct": self.trip_free_pct,
                "trip_avail_gib": self.trip_avail_gib,
                "clear_pressure_level": 1,
                "clear_free_pct": self.clear_free_pct,
                "clear_avail_gib": self.clear_avail_gib,
                "clear_dwell_secs": self.clear_dwell_secs,
                "floor_gib": self.floor_gib,
                "startup_reserve_secs": self.startup_reserve_secs,
                "gib_per_unit": self.gib_per_unit,
            }),
            MemoryGatePlatform::Linux => serde_json::json!({
                "platform": "linux",
                "trip_avail_gib": self.trip_avail_gib,
                "trip_psi_some_avg10": self.trip_psi_some_avg10,
                "trip_psi_full_avg10": self.trip_psi_full_avg10,
                "clear_avail_gib": self.clear_avail_gib,
                "clear_psi_some_avg10": self.clear_psi_some_avg10,
                "clear_dwell_secs": self.clear_dwell_secs,
                "floor_gib": self.floor_gib,
                "startup_reserve_secs": self.startup_reserve_secs,
                "gib_per_unit": self.gib_per_unit,
            }),
        }
    }

    pub fn thresholds_summary(&self) -> String {
        match self.platform {
            MemoryGatePlatform::MacOs => format!(
                "trip(pressure>={}, free_pct<{}%, avail<{} GiB) clear(pressure==1, free_pct>={}%, avail>={} GiB, dwell>={}s)",
                self.trip_pressure_level,
                self.trip_free_pct,
                self.trip_avail_gib,
                self.clear_free_pct,
                self.clear_avail_gib,
                self.clear_dwell_secs,
            ),
            MemoryGatePlatform::Linux => format!(
                "trip(avail<{} GiB, psi_some>{}%, psi_full>{}%) clear(avail>={} GiB, psi_some<{}%, dwell>={}s)",
                self.trip_avail_gib,
                self.trip_psi_some_avg10,
                self.trip_psi_full_avg10,
                self.clear_avail_gib,
                self.clear_psi_some_avg10,
                self.clear_dwell_secs,
            ),
        }
    }
}

/// Raw OS memory telemetry returned by a [`MemoryProbe`].
#[derive(Debug, Clone, PartialEq)]
pub struct OsMemoryReading {
    pub platform: MemoryGatePlatform,
    pub total_gib: Option<f64>,
    pub avail_gib: Option<f64>,
    pub free_pct: Option<f64>,
    pub pressure_level: Option<u8>,
    pub swap_used_gib: Option<f64>,
    pub psi_some_avg10: Option<f64>,
    pub psi_full_avg10: Option<f64>,
}

impl OsMemoryReading {
    pub fn summary(&self) -> String {
        let mut parts = Vec::new();
        if let Some(avail) = self.avail_gib {
            if let Some(total) = self.total_gib {
                parts.push(format!("avail={avail:.2}/{total:.2} GiB"));
            } else {
                parts.push(format!("avail={avail:.2} GiB"));
            }
        }
        if let Some(pct) = self.free_pct {
            parts.push(format!("free_pct={pct:.1}%"));
        }
        if let Some(p) = self.pressure_level {
            parts.push(format!("pressure_level={p}"));
        }
        if let Some(swap) = self.swap_used_gib {
            parts.push(format!("swap_used={swap:.2} GiB"));
        }
        if let Some(some) = self.psi_some_avg10 {
            parts.push(format!("psi_some_avg10={some:.1}%"));
        }
        if let Some(full) = self.psi_full_avg10 {
            parts.push(format!("psi_full_avg10={full:.1}%"));
        }
        parts.join(", ")
    }
}

/// Async injectable OS memory probe so production `board watch` samples live kernel metrics
/// without blocking the async loop, while unit tests inject deterministic readings.
pub trait MemoryProbe: Send + Sync {
    fn probe(&self) -> Pin<Box<dyn Future<Output = Option<OsMemoryReading>> + Send + '_>>;
}

/// Default production OS memory probe (macOS `sysctl` + `vm_stat`; Linux `/proc/meminfo` +
/// `/proc/pressure/memory`).
#[derive(Debug, Default)]
pub struct OsMemoryProbe;

impl MemoryProbe for OsMemoryProbe {
    fn probe(&self) -> Pin<Box<dyn Future<Output = Option<OsMemoryReading>> + Send + '_>> {
        Box::pin(async { probe_os_memory().await })
    }
}

async fn probe_os_memory() -> Option<OsMemoryReading> {
    #[cfg(target_os = "macos")]
    {
        probe_macos_memory().await
    }
    #[cfg(target_os = "linux")]
    {
        probe_linux_memory().await
    }
    #[cfg(not(any(target_os = "macos", target_os = "linux")))]
    {
        None
    }
}

#[cfg(target_os = "macos")]
async fn run_cmd_bounded(bin: &str, args: &[&str]) -> Option<String> {
    let mut cmd = tokio::process::Command::new(bin);
    cmd.args(args)
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::null())
        .kill_on_drop(true);
    let out = tokio::time::timeout(OS_PROBE_TIMEOUT, cmd.output())
        .await
        .ok()?
        .ok()?;
    if !out.status.success() {
        return None;
    }
    Some(String::from_utf8_lossy(&out.stdout).into_owned())
}

#[cfg(target_os = "macos")]
async fn probe_macos_memory() -> Option<OsMemoryReading> {
    let (sysctl_out, vm_stat_out) = tokio::join!(
        run_cmd_bounded(
            "/usr/sbin/sysctl",
            &[
                "kern.memorystatus_level",
                "kern.memorystatus_vm_pressure_level",
                "hw.memsize",
                "vm.swapusage",
            ],
        ),
        run_cmd_bounded("/usr/bin/vm_stat", &[]),
    );
    let sysctl_raw = sysctl_out?;
    parse_macos_reading(&sysctl_raw, vm_stat_out.as_deref())
}

#[cfg(target_os = "linux")]
async fn probe_linux_memory() -> Option<OsMemoryReading> {
    let (meminfo, psi) = tokio::join!(
        tokio::time::timeout(OS_PROBE_TIMEOUT, tokio::fs::read_to_string("/proc/meminfo")),
        tokio::time::timeout(
            OS_PROBE_TIMEOUT,
            tokio::fs::read_to_string("/proc/pressure/memory"),
        ),
    );
    let meminfo_raw = meminfo.ok()?.ok()?;
    let psi_raw = psi.ok().and_then(Result::ok);
    parse_linux_reading(&meminfo_raw, psi_raw.as_deref())
}

fn round2(v: f64) -> f64 {
    (v * 100.0).round() / 100.0
}

fn parse_size_to_gib(token: &str) -> Option<f64> {
    let s = token.trim().trim_end_matches(',');
    if s.is_empty() {
        return None;
    }
    let last = s.chars().last()?;
    let (num_str, div_to_gib) = match last.to_ascii_uppercase() {
        'T' => (&s[..s.len() - 1], 1.0 / 1024.0),
        'G' => (&s[..s.len() - 1], 1.0),
        'M' => (&s[..s.len() - 1], 1024.0),
        'K' => (&s[..s.len() - 1], 1024.0 * 1024.0),
        'B' => (&s[..s.len() - 1], BYTES_PER_GIB),
        _ => (s, BYTES_PER_GIB),
    };
    let val: f64 = num_str.trim().parse().ok()?;
    if !val.is_finite() || val < 0.0 {
        return None;
    }
    Some(round2(val / div_to_gib))
}

/// Parses `vm.swapusage` output such as
/// `total = 1024.00M  used = 50.62M  free = 973.38M  (encrypted)` into used GiB.
pub fn parse_macos_swap_used_gib(raw: &str) -> Option<f64> {
    let after_used = raw.split("used").nth(1)?;
    let after_eq = after_used.split('=').nth(1)?;
    let token = after_eq.split_whitespace().next()?;
    parse_size_to_gib(token)
}

/// Parses macOS `/usr/bin/vm_stat` output together with `hw.memsize` into reclaim-aware
/// available memory in GiB: `hw.memsize - (anon + wired + compressed)`.
pub fn parse_macos_vm_stat_avail_gib(vm_stat_raw: &str, total_bytes: u64) -> Option<f64> {
    let mut page_size: u64 = 16_384;
    if let Some(first) = vm_stat_raw.lines().next()
        && let Some(after) = first.split("page size of ").nth(1)
        && let Some(num) = after.split_whitespace().next()
        && let Ok(parsed) = num.parse::<u64>()
        && parsed > 0
    {
        page_size = parsed;
    }
    let mut anon: Option<u64> = None;
    let mut active: Option<u64> = None;
    let mut wired: Option<u64> = None;
    let mut compressed: Option<u64> = None;
    for line in vm_stat_raw.lines() {
        let Some((k, v)) = line.split_once(':') else {
            continue;
        };
        let Ok(pages) = v.trim().trim_end_matches('.').parse::<u64>() else {
            continue;
        };
        match k.trim() {
            "Anonymous pages" => anon = Some(pages),
            "Pages active" => active = Some(pages),
            "Pages wired down" => wired = Some(pages),
            "Pages occupied by compressor" => compressed = Some(pages),
            _ => {}
        }
    }
    let anon_pages = anon.or(active)?;
    let wired_pages = wired?;
    let compressed_pages = compressed.unwrap_or(0);
    let used_bytes = anon_pages
        .saturating_add(wired_pages)
        .saturating_add(compressed_pages)
        .saturating_mul(page_size);
    let avail_bytes = total_bytes.saturating_sub(used_bytes);
    Some(round2(avail_bytes as f64 / BYTES_PER_GIB))
}

/// Parses combined macOS `sysctl` (`key: value` lines) and optional `vm_stat` output into an
/// [`OsMemoryReading`].
pub fn parse_macos_reading(sysctl_raw: &str, vm_stat_raw: Option<&str>) -> Option<OsMemoryReading> {
    let mut free_pct: Option<f64> = None;
    let mut pressure_level: Option<u8> = None;
    let mut total_bytes: Option<u64> = None;
    let mut swap_used_gib: Option<f64> = None;

    for line in sysctl_raw.lines() {
        let Some((k, v)) = line.split_once(':') else {
            continue;
        };
        let val = v.trim();
        match k.trim() {
            "kern.memorystatus_level" => {
                if let Ok(pct) = val.parse::<f64>()
                    && pct.is_finite()
                {
                    free_pct = Some(pct.clamp(0.0, 100.0));
                }
            }
            "kern.memorystatus_vm_pressure_level" => {
                if let Ok(level) = val.parse::<u8>() {
                    pressure_level = Some(level);
                }
            }
            "hw.memsize" => {
                if let Ok(bytes) = val.parse::<u64>()
                    && bytes > 0
                {
                    total_bytes = Some(bytes);
                }
            }
            "vm.swapusage" => {
                swap_used_gib = parse_macos_swap_used_gib(val);
            }
            _ => {}
        }
    }

    let total_gib = total_bytes.map(|b| round2(b as f64 / BYTES_PER_GIB));
    let avail_gib = match (total_bytes, vm_stat_raw) {
        (Some(bytes), Some(vm)) => parse_macos_vm_stat_avail_gib(vm, bytes),
        _ => None,
    };

    if total_gib.is_none() && avail_gib.is_none() && free_pct.is_none() && pressure_level.is_none()
    {
        return None;
    }

    Some(OsMemoryReading {
        platform: MemoryGatePlatform::MacOs,
        total_gib,
        avail_gib,
        free_pct,
        pressure_level,
        swap_used_gib,
        psi_some_avg10: None,
        psi_full_avg10: None,
    })
}

/// Parses Linux `/proc/pressure/memory` into `(some_avg10, full_avg10)`.
pub fn parse_linux_psi(psi_raw: &str) -> (Option<f64>, Option<f64>) {
    let mut some_avg10 = None;
    let mut full_avg10 = None;
    for line in psi_raw.lines() {
        let mut parts = line.split_whitespace();
        let Some(kind) = parts.next() else {
            continue;
        };
        let avg10 = parts.find_map(|tok| {
            let val = tok.strip_prefix("avg10=")?;
            val.parse::<f64>()
                .ok()
                .filter(|v| v.is_finite() && *v >= 0.0)
                .map(|v| round2(v.clamp(0.0, 100.0)))
        });
        match kind {
            "some" => some_avg10 = avg10,
            "full" => full_avg10 = avg10,
            _ => {}
        }
    }
    (some_avg10, full_avg10)
}

/// Parses Linux `/proc/meminfo` and optional `/proc/pressure/memory` into an [`OsMemoryReading`].
pub fn parse_linux_reading(meminfo_raw: &str, psi_raw: Option<&str>) -> Option<OsMemoryReading> {
    let mut total_kib: Option<f64> = None;
    let mut avail_kib: Option<f64> = None;
    let mut swap_total_kib: Option<f64> = None;
    let mut swap_free_kib: Option<f64> = None;

    for line in meminfo_raw.lines() {
        let parse_kib = |rest: &str| -> Option<f64> {
            rest.split_whitespace()
                .next()?
                .parse::<f64>()
                .ok()
                .filter(|v| v.is_finite() && *v >= 0.0)
        };
        if let Some(rest) = line.strip_prefix("MemTotal:") {
            total_kib = parse_kib(rest);
        } else if let Some(rest) = line.strip_prefix("MemAvailable:") {
            avail_kib = parse_kib(rest);
        } else if let Some(rest) = line.strip_prefix("SwapTotal:") {
            swap_total_kib = parse_kib(rest);
        } else if let Some(rest) = line.strip_prefix("SwapFree:") {
            swap_free_kib = parse_kib(rest);
        }
    }

    let total_gib = total_kib.map(|k| round2(k / KIB_PER_GIB));
    let avail_gib = avail_kib.map(|k| round2(k / KIB_PER_GIB));
    let free_pct = match (total_kib, avail_kib) {
        (Some(t), Some(a)) if t > 0.0 => Some(round2(((a / t) * 100.0).clamp(0.0, 100.0))),
        _ => None,
    };
    let swap_used_gib = match (swap_total_kib, swap_free_kib) {
        (Some(t), Some(f)) => Some(round2((t - f).max(0.0) / KIB_PER_GIB)),
        _ => None,
    };
    let (psi_some_avg10, psi_full_avg10) = psi_raw.map(parse_linux_psi).unwrap_or((None, None));

    if total_gib.is_none()
        && avail_gib.is_none()
        && psi_some_avg10.is_none()
        && psi_full_avg10.is_none()
    {
        return None;
    }

    Some(OsMemoryReading {
        platform: MemoryGatePlatform::Linux,
        total_gib,
        avail_gib,
        free_pct,
        pressure_level: None,
        swap_used_gib,
        psi_some_avg10,
        psi_full_avg10,
    })
}

/// Durable Trail Rule transition emitted whenever the hard OS memory gate trips or clears.
#[derive(Debug, Clone, PartialEq)]
pub enum MemoryGateTransition {
    Tripped {
        reasons: Vec<String>,
        reading: OsMemoryReading,
        thresholds: ResolvedMemoryGateConfig,
    },
    Cleared {
        dwell_secs: u64,
        tripped_duration_secs: u64,
        reading: OsMemoryReading,
        thresholds: ResolvedMemoryGateConfig,
    },
}

impl MemoryGateTransition {
    pub fn kind(&self) -> &'static str {
        match self {
            Self::Tripped { .. } => "memory_gate_tripped",
            Self::Cleared { .. } => "memory_gate_cleared",
        }
    }

    pub fn cause(&self, device: &str) -> String {
        match self {
            Self::Tripped {
                reasons,
                reading,
                thresholds,
            } => format!(
                "memory gate tripped on {device} ({}): {}; thresholds: {}",
                reasons.join("; "),
                reading.summary(),
                thresholds.thresholds_summary(),
            ),
            Self::Cleared {
                dwell_secs,
                tripped_duration_secs,
                reading,
                thresholds,
            } => format!(
                "memory gate cleared on {device} after {dwell_secs}s clear dwell (tripped for {tripped_duration_secs}s): {}; thresholds: {}",
                reading.summary(),
                thresholds.thresholds_summary(),
            ),
        }
    }

    pub fn subject_json(&self) -> serde_json::Value {
        match self {
            Self::Tripped {
                reasons,
                reading,
                thresholds,
            } => serde_json::json!({
                "state": "tripped",
                "reasons": reasons,
                "dwell_secs": 0,
                "total_gib": reading.total_gib,
                "avail_gib": reading.avail_gib,
                "free_pct": reading.free_pct,
                "pressure_level": reading.pressure_level,
                "swap_used_gib": reading.swap_used_gib,
                "psi_some_avg10": reading.psi_some_avg10,
                "psi_full_avg10": reading.psi_full_avg10,
                "thresholds": thresholds.thresholds_json(),
            }),
            Self::Cleared {
                dwell_secs,
                tripped_duration_secs,
                reading,
                thresholds,
            } => serde_json::json!({
                "state": "cleared",
                "dwell_secs": dwell_secs,
                "tripped_duration_secs": tripped_duration_secs,
                "total_gib": reading.total_gib,
                "avail_gib": reading.avail_gib,
                "free_pct": reading.free_pct,
                "pressure_level": reading.pressure_level,
                "swap_used_gib": reading.swap_used_gib,
                "psi_some_avg10": reading.psi_some_avg10,
                "psi_full_avg10": reading.psi_full_avg10,
                "thresholds": thresholds.thresholds_json(),
            }),
        }
    }
}

/// Stateful hysteresis + dwell controller for the node-side hard OS memory gate.
#[derive(Debug, Default)]
pub struct MemoryGate {
    tripped: bool,
    tripped_at: Option<Timestamp>,
    clear_candidate_since: Option<Timestamp>,
    last_reading: Option<OsMemoryReading>,
}

impl MemoryGate {
    pub fn is_tripped(&self) -> bool {
        self.tripped
    }

    pub fn last_reading(&self) -> Option<&OsMemoryReading> {
        self.last_reading.as_ref()
    }

    /// Evaluates one fresh [`OsMemoryReading`] against `cfg` at timestamp `now`, updating
    /// hysteresis/dwell state and returning a [`MemoryGateTransition`] only when the gate
    /// changes state (tripped or cleared).
    pub fn evaluate(
        &mut self,
        reading: OsMemoryReading,
        cfg: &ResolvedMemoryGateConfig,
        now: Timestamp,
    ) -> Option<MemoryGateTransition> {
        self.last_reading = Some(reading.clone());
        if !cfg.enabled {
            if self.tripped {
                let tripped_duration_secs = self
                    .tripped_at
                    .map(|t| now.signed_duration_since(t).num_seconds().max(0) as u64)
                    .unwrap_or(0);
                self.tripped = false;
                self.tripped_at = None;
                self.clear_candidate_since = None;
                return Some(MemoryGateTransition::Cleared {
                    dwell_secs: 0,
                    tripped_duration_secs,
                    reading,
                    thresholds: cfg.clone(),
                });
            }
            self.clear_candidate_since = None;
            return None;
        }

        let (trip_reasons, meets_clear) = match reading.platform {
            MemoryGatePlatform::MacOs => {
                let mut reasons = Vec::new();
                if let Some(p) = reading.pressure_level
                    && p >= cfg.trip_pressure_level
                {
                    reasons.push(format!("pressure_level={p} >= {}", cfg.trip_pressure_level));
                }
                if let Some(pct) = reading.free_pct
                    && pct < cfg.trip_free_pct
                {
                    reasons.push(format!("free_pct={pct:.1}% < {}%", cfg.trip_free_pct));
                }
                if let Some(avail) = reading.avail_gib
                    && avail < cfg.trip_avail_gib
                {
                    reasons.push(format!("avail_gib={avail:.2} < {}", cfg.trip_avail_gib));
                }
                let clear = reading.pressure_level == Some(1)
                    && reading
                        .free_pct
                        .is_some_and(|pct| pct >= cfg.clear_free_pct)
                    && reading
                        .avail_gib
                        .is_some_and(|avail| avail >= cfg.clear_avail_gib);
                (reasons, clear)
            }
            MemoryGatePlatform::Linux => {
                let mut reasons = Vec::new();
                if let Some(avail) = reading.avail_gib
                    && avail < cfg.trip_avail_gib
                {
                    reasons.push(format!("avail_gib={avail:.2} < {}", cfg.trip_avail_gib));
                }
                if let Some(some) = reading.psi_some_avg10
                    && some > cfg.trip_psi_some_avg10
                {
                    reasons.push(format!(
                        "psi_some_avg10={some:.1}% > {}%",
                        cfg.trip_psi_some_avg10
                    ));
                }
                if let Some(full) = reading.psi_full_avg10
                    && full > cfg.trip_psi_full_avg10
                {
                    reasons.push(format!(
                        "psi_full_avg10={full:.1}% > {}%",
                        cfg.trip_psi_full_avg10
                    ));
                }
                let clear = reading
                    .avail_gib
                    .is_some_and(|avail| avail >= cfg.clear_avail_gib)
                    && reading
                        .psi_some_avg10
                        .is_none_or(|some| some < cfg.clear_psi_some_avg10)
                    && reading
                        .psi_full_avg10
                        .is_none_or(|full| full <= cfg.trip_psi_full_avg10);
                (reasons, clear)
            }
        };

        if !self.tripped {
            if !trip_reasons.is_empty() {
                self.tripped = true;
                self.tripped_at = Some(now);
                self.clear_candidate_since = None;
                return Some(MemoryGateTransition::Tripped {
                    reasons: trip_reasons,
                    reading,
                    thresholds: cfg.clone(),
                });
            }
            return None;
        }

        // Gate is currently tripped: require continuous `meets_clear` for `clear_dwell_secs`.
        if meets_clear {
            let since = *self.clear_candidate_since.get_or_insert(now);
            let dwell_ms = now.signed_duration_since(since).num_milliseconds().max(0);
            let required_ms = i64::try_from(cfg.clear_dwell_secs)
                .unwrap_or(i64::MAX / 1000)
                .saturating_mul(1000);
            if dwell_ms >= required_ms {
                let tripped_duration_secs = self
                    .tripped_at
                    .map(|t| now.signed_duration_since(t).num_seconds().max(0) as u64)
                    .unwrap_or(0);
                self.tripped = false;
                self.tripped_at = None;
                self.clear_candidate_since = None;
                return Some(MemoryGateTransition::Cleared {
                    dwell_secs: (dwell_ms / 1000) as u64,
                    tripped_duration_secs,
                    reading,
                    thresholds: cfg.clone(),
                });
            }
        } else {
            self.clear_candidate_since = None;
        }
        None
    }

    /// Builds the additive `/v1` [`DeviceMemorySnapshot`] from the latest OS reading,
    /// current gate state, and active startup memory reservation.
    pub fn snapshot(
        &self,
        startup_reserved_gib: f64,
        enabled: bool,
    ) -> Option<DeviceMemorySnapshot> {
        let reading = self.last_reading.as_ref()?;
        Some(DeviceMemorySnapshot {
            total_gib: reading.total_gib,
            avail_gib: reading.avail_gib,
            free_pct: reading.free_pct,
            pressure_level: reading.pressure_level,
            swap_used_gib: reading.swap_used_gib,
            psi_some_avg10: reading.psi_some_avg10,
            psi_full_avg10: reading.psi_full_avg10,
            gate_tripped: enabled && self.tripped,
            startup_reserved_gib: Some(round2(startup_reserved_gib.max(0.0))),
        })
    }
}

/// Computes in-flight startup memory reservation (GiB) across managed runs started within
/// `cfg.startup_reserve_secs` (default 90s): `sum(cost_units) * cfg.gib_per_unit`.
/// Deterministic control runs (`runner == "deterministic"`) are excluded.
pub fn startup_reserved_gib(
    managed_runs: &BTreeMap<RunId, ManagedRun>,
    cfg: &ResolvedMemoryGateConfig,
    now: Timestamp,
) -> f64 {
    if !cfg.enabled || cfg.startup_reserve_secs == 0 {
        return 0.0;
    }
    let window_ms = i64::try_from(cfg.startup_reserve_secs)
        .unwrap_or(i64::MAX / 1000)
        .saturating_mul(1000);
    let reserved_units: u32 = managed_runs
        .values()
        .filter(|run| {
            run.runner != DETERMINISTIC_RUNNER_KIND && run.cost_units > 0 && {
                let age_ms = now.signed_duration_since(run.started_at).num_milliseconds();
                age_ms >= 0 && age_ms < window_ms
            }
        })
        .fold(0u32, |acc, run| acc.saturating_add(run.cost_units));
    round2(f64::from(reserved_units) * cfg.gib_per_unit)
}

/// Combines unit-ledger headroom (`compute_free_units(...)`) with live OS memory headroom:
/// - When the hard memory gate is tripped, returns `(0, Some(0))`.
/// - Otherwise, when `avail_gib` is known, computes
///   `mem_free_units = floor((avail_gib - floor_gib - startup_reserved_gib) / gib_per_unit)`
///   and returns `(min(compute_free, mem_free_units), Some(mem_free_units))`.
/// - When disabled or no OS memory reading is available, returns `(compute_free, None)`.
pub fn compute_effective_free_units(
    compute_free: u32,
    gate_tripped: bool,
    avail_gib: Option<f64>,
    startup_reserved_gib: f64,
    cfg: &ResolvedMemoryGateConfig,
) -> (u32, Option<u32>) {
    if !cfg.enabled {
        return (compute_free, None);
    }
    if gate_tripped {
        return (0, Some(0));
    }
    let Some(avail) = avail_gib else {
        return (compute_free, None);
    };
    let headroom_gib = (avail - cfg.floor_gib - startup_reserved_gib).max(0.0);
    let raw_units = (headroom_gib / cfg.gib_per_unit).floor();
    let mem_free_units = if !raw_units.is_finite() || raw_units <= 0.0 {
        0
    } else if raw_units >= f64::from(u32::MAX) {
        u32::MAX
    } else {
        raw_units as u32
    };
    (compute_free.min(mem_free_units), Some(mem_free_units))
}

#[cfg(test)]
mod tests {
    use super::*;
    use board_proto::{BoardSlug, RunKind};
    use chrono::TimeZone;

    fn ts_sec(sec: i64) -> Timestamp {
        chrono::Utc.timestamp_opt(1_767_225_600 + sec, 0).unwrap()
    }

    fn mac_reading(avail_gib: f64, free_pct: f64, pressure_level: u8) -> OsMemoryReading {
        OsMemoryReading {
            platform: MemoryGatePlatform::MacOs,
            total_gib: Some(16.0),
            avail_gib: Some(avail_gib),
            free_pct: Some(free_pct),
            pressure_level: Some(pressure_level),
            swap_used_gib: Some(0.5),
            psi_some_avg10: None,
            psi_full_avg10: None,
        }
    }

    fn linux_reading(
        avail_gib: f64,
        psi_some: Option<f64>,
        psi_full: Option<f64>,
    ) -> OsMemoryReading {
        OsMemoryReading {
            platform: MemoryGatePlatform::Linux,
            total_gib: Some(16.0),
            avail_gib: Some(avail_gib),
            free_pct: Some(round2((avail_gib / 16.0) * 100.0)),
            pressure_level: None,
            swap_used_gib: Some(0.25),
            psi_some_avg10: psi_some,
            psi_full_avg10: psi_full,
        }
    }

    fn managed_run(id: &str, runner: &str, cost_units: u32, started_at: Timestamp) -> ManagedRun {
        ManagedRun {
            run_id: id.parse().unwrap(),
            board: "app".parse::<BoardSlug>().unwrap(),
            kind: RunKind::Worker,
            task_id: None,
            tasks: Vec::new(),
            runner: runner.to_owned(),
            native_id: None,
            agent_id: None,
            repo: None,
            project: None,
            worktree_id: None,
            worktree_path: None,
            branch: None,
            cost_units,
            title: "worker".to_owned(),
            started_at,
            last_renewed_at: None,
            lease_expires_at: None,
            noted: false,
            waiting_external: false,
            last_event_seq: 0,
        }
    }

    #[test]
    fn parses_macos_sysctl_and_vm_stat_reclaim_aware_avail() {
        let sysctl = "\
kern.memorystatus_level: 72
kern.memorystatus_vm_pressure_level: 1
hw.memsize: 17179869184
vm.swapusage: total = 2048.00M  used = 512.00M  free = 1536.00M  (encrypted)
";
        // 16 GiB total = 1_048_576 pages at 16384 bytes/page.
        // anon (393216 = 6 GiB) + wired (131072 = 2 GiB) + compressed (65536 = 1 GiB) = 9 GiB used
        // => reclaim-aware avail = 16 - 9 = 7.0 GiB.
        let vm_stat = "\
Mach Virtual Memory Statistics: (page size of 16384 bytes)
Pages free:                                    50000.
Pages active:                                 400000.
Pages inactive:                               300000.
Pages wired down:                             131072.
File-backed pages:                            250000.
Anonymous pages:                              393216.
Pages occupied by compressor:                  65536.
";
        let reading = parse_macos_reading(sysctl, Some(vm_stat)).expect("parsed macOS reading");
        assert_eq!(reading.platform, MemoryGatePlatform::MacOs);
        assert_eq!(reading.total_gib, Some(16.0));
        assert_eq!(reading.avail_gib, Some(7.0));
        assert_eq!(reading.free_pct, Some(72.0));
        assert_eq!(reading.pressure_level, Some(1));
        assert_eq!(reading.swap_used_gib, Some(0.5));
        assert_eq!(reading.psi_some_avg10, None);
        assert_eq!(reading.psi_full_avg10, None);
    }

    #[test]
    fn parses_macos_swap_units_and_handles_gb_and_zero() {
        assert_eq!(
            parse_macos_swap_used_gib("total = 4.00G  used = 1.50G  free = 2.50G  (encrypted)"),
            Some(1.5)
        );
        assert_eq!(
            parse_macos_swap_used_gib("total = 0.00M  used = 0.00M  free = 0.00M"),
            Some(0.0)
        );
    }

    #[test]
    fn parses_linux_meminfo_and_psi() {
        let meminfo = "\
MemTotal:       16777216 kB
MemFree:          524288 kB
MemAvailable:    4194304 kB
SwapTotal:       4194304 kB
SwapFree:        3145728 kB
";
        let psi = "\
some avg10=12.50 avg60=4.20 avg300=1.10 total=123456
full avg10=1.75 avg60=0.50 avg300=0.10 total=9876
";
        let reading = parse_linux_reading(meminfo, Some(psi)).expect("parsed Linux reading");
        assert_eq!(reading.platform, MemoryGatePlatform::Linux);
        assert_eq!(reading.total_gib, Some(16.0));
        assert_eq!(reading.avail_gib, Some(4.0));
        assert_eq!(reading.free_pct, Some(25.0));
        assert_eq!(reading.pressure_level, None);
        assert_eq!(reading.swap_used_gib, Some(1.0));
        assert_eq!(reading.psi_some_avg10, Some(12.5));
        assert_eq!(reading.psi_full_avg10, Some(1.75));
    }

    #[test]
    fn macos_gate_hysteresis_and_30s_dwell() {
        let cfg = ResolvedMemoryGateConfig::resolve(None, MemoryGatePlatform::MacOs);
        let mut gate = MemoryGate::default();

        // Healthy reading stays clear.
        assert_eq!(
            gate.evaluate(mac_reading(5.0, 45.0, 1), &cfg, ts_sec(0)),
            None
        );
        assert!(!gate.is_tripped());

        // Trip on pressure_level >= 2.
        let t = gate.evaluate(mac_reading(4.0, 35.0, 2), &cfg, ts_sec(10));
        assert!(matches!(t, Some(MemoryGateTransition::Tripped { .. })));
        assert!(gate.is_tripped());

        // In hysteresis band (avail=3.0 < 3.5, free_pct=25 < 28): stays tripped, dwell doesn't start.
        assert_eq!(
            gate.evaluate(mac_reading(3.0, 25.0, 1), &cfg, ts_sec(20)),
            None
        );
        assert!(gate.is_tripped());

        // Meets clear thresholds at t=30: dwell begins, still tripped.
        assert_eq!(
            gate.evaluate(mac_reading(3.6, 29.0, 1), &cfg, ts_sec(30)),
            None
        );
        assert!(gate.is_tripped());

        // 29s elapsed (t=59): still tripped.
        assert_eq!(
            gate.evaluate(mac_reading(3.8, 30.0, 1), &cfg, ts_sec(59)),
            None
        );
        assert!(gate.is_tripped());

        // Dip at t=60 resets dwell!
        assert_eq!(
            gate.evaluate(mac_reading(3.4, 30.0, 1), &cfg, ts_sec(60)),
            None
        );
        assert!(gate.is_tripped());

        // Re-enters clear band at t=70 -> must wait full 30s until t=100.
        assert_eq!(
            gate.evaluate(mac_reading(4.0, 35.0, 1), &cfg, ts_sec(70)),
            None
        );
        assert_eq!(
            gate.evaluate(mac_reading(4.0, 35.0, 1), &cfg, ts_sec(99)),
            None
        );
        assert!(gate.is_tripped());

        let cleared = gate.evaluate(mac_reading(4.0, 35.0, 1), &cfg, ts_sec(100));
        match cleared {
            Some(MemoryGateTransition::Cleared {
                dwell_secs,
                tripped_duration_secs,
                ..
            }) => {
                assert_eq!(dwell_secs, 30);
                assert_eq!(tripped_duration_secs, 90);
            }
            other => panic!("expected Cleared transition, got {other:?}"),
        }
        assert!(!gate.is_tripped());
    }

    #[test]
    fn macos_gate_trips_on_free_pct_or_avail_gib_thresholds() {
        let cfg = ResolvedMemoryGateConfig::resolve(None, MemoryGatePlatform::MacOs);
        let mut gate_pct = MemoryGate::default();
        assert!(matches!(
            gate_pct.evaluate(mac_reading(4.0, 19.9, 1), &cfg, ts_sec(0)),
            Some(MemoryGateTransition::Tripped { .. })
        ));
        let mut gate_avail = MemoryGate::default();
        assert!(matches!(
            gate_avail.evaluate(mac_reading(2.49, 40.0, 1), &cfg, ts_sec(0)),
            Some(MemoryGateTransition::Tripped { .. })
        ));
    }

    #[test]
    fn linux_gate_trips_on_avail_or_psi_and_clears_after_dwell() {
        let cfg = ResolvedMemoryGateConfig::resolve(None, MemoryGatePlatform::Linux);
        let mut gate = MemoryGate::default();

        // Trip on PSI full avg10 > 5.0.
        assert!(matches!(
            gate.evaluate(linux_reading(5.0, Some(10.0), Some(5.5)), &cfg, ts_sec(0)),
            Some(MemoryGateTransition::Tripped { .. })
        ));
        assert!(gate.is_tripped());

        // Clear blocked while PSI some >= 5.0.
        assert_eq!(
            gate.evaluate(linux_reading(5.0, Some(5.0), Some(0.0)), &cfg, ts_sec(10)),
            None
        );
        // Clear starts once avail >= 3.0 and PSI some < 5.0.
        assert_eq!(
            gate.evaluate(linux_reading(3.0, Some(4.9), Some(0.0)), &cfg, ts_sec(20)),
            None
        );
        assert!(matches!(
            gate.evaluate(linux_reading(3.2, Some(2.0), Some(0.0)), &cfg, ts_sec(50)),
            Some(MemoryGateTransition::Cleared { dwell_secs: 30, .. })
        ));
        assert!(!gate.is_tripped());

        // Also trips on PSI some avg10 > 25.0 or avail < 2.0.
        let mut gate_some = MemoryGate::default();
        assert!(matches!(
            gate_some.evaluate(linux_reading(6.0, Some(25.1), Some(0.0)), &cfg, ts_sec(0)),
            Some(MemoryGateTransition::Tripped { .. })
        ));
        let mut gate_avail = MemoryGate::default();
        assert!(matches!(
            gate_avail.evaluate(linux_reading(1.9, None, None), &cfg, ts_sec(0)),
            Some(MemoryGateTransition::Tripped { .. })
        ));
    }

    #[test]
    fn config_overrides_and_startup_reservation_math() {
        let custom = MemoryGateConfig {
            trip_avail_gib: Some(3.0),
            clear_avail_gib: Some(4.5),
            clear_dwell_secs: Some(45),
            startup_reserve_secs: Some(90),
            gib_per_unit: Some(1.5),
            floor_gib: Some(3.0),
            ..MemoryGateConfig::default()
        };
        let cfg = ResolvedMemoryGateConfig::resolve(Some(&custom), MemoryGatePlatform::MacOs);
        assert_eq!(cfg.trip_avail_gib, 3.0);
        assert_eq!(cfg.clear_dwell_secs, 45);
        assert_eq!(cfg.gib_per_unit, 1.5);

        let now = ts_sec(200);
        let mut runs = BTreeMap::new();
        // Started 30s ago, 2 units (acp): counts -> 2 * 1.5 = 3.0 GiB.
        runs.insert(
            "run-000000000000000000000001".parse().unwrap(),
            managed_run("run-000000000000000000000001", "acp", 2, ts_sec(170)),
        );
        // Started 89s ago, 1 unit (t3): counts -> 1 * 1.5 = 1.5 GiB.
        runs.insert(
            "run-000000000000000000000002".parse().unwrap(),
            managed_run("run-000000000000000000000002", "t3", 1, ts_sec(111)),
        );
        // Started 90s ago, 2 units: expired (age == 90s) -> 0 GiB.
        runs.insert(
            "run-000000000000000000000003".parse().unwrap(),
            managed_run("run-000000000000000000000003", "acp", 2, ts_sec(110)),
        );
        // Deterministic control run started 5s ago -> excluded -> 0 GiB.
        runs.insert(
            "run-000000000000000000000004".parse().unwrap(),
            managed_run(
                "run-000000000000000000000004",
                DETERMINISTIC_RUNNER_KIND,
                1,
                ts_sec(195),
            ),
        );

        let reserved = startup_reserved_gib(&runs, &cfg, now);
        assert_eq!(reserved, 4.5);

        // avail=10.5, floor=3.0, reserved=4.5 => headroom=3.0 => floor(3.0 / 1.5) = 2 units.
        // min(compute_free=6, mem_free=2) = 2.
        assert_eq!(
            compute_effective_free_units(6, false, Some(10.5), reserved, &cfg),
            (2, Some(2))
        );
        // If compute_free=1 < mem_free=2 => 1.
        assert_eq!(
            compute_effective_free_units(1, false, Some(10.5), reserved, &cfg),
            (1, Some(2))
        );
        // When gate_tripped=true => always 0.
        assert_eq!(
            compute_effective_free_units(6, true, Some(10.5), 0.0, &cfg),
            (0, Some(0))
        );
    }
}
