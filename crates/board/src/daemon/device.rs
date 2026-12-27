//! The device-wide limit on the runs the dispatcher has at once (`docs/DESIGN.md`, "Daemon
//! dispatch", Device limit).
//!
//! A board's own limits (`parallel_tasks` workers, [`super::judges::JUDGES_AT_ONCE`]
//! judges) say nothing of the device: each run is an agent session of some hundred MiB,
//! and its builds take more, so the boards a device dispatches together must share one
//! limit. Workers and judges count alike. One slot is kept for judges, since a judge ends
//! work already in progress, and a board that was refused a slot gets the next free one
//! before a board that asked later ([`Turns`]).
//!
//! The device's memory is taken by every agent turn that runs on it, not only by the
//! dispatcher's runs, so the turns of the other threads count too ([`running_threads`]).
//! The dispatcher yields to them: it never stops a thread, and it starts none of its own
//! while the device is full.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::path::{Path, PathBuf};
use std::time::Duration;

use board_proto::{
    BoardSlug, DeviceCapacity, GIT_CLONE_CAPABILITY, GIT_CLONE_ON_DEMAND_FEATURE, JudgeKind,
    ResourceWeight, Task, Timestamp, normalize_repo,
};
use serde::Serialize;
use tokio::time::Instant;

use crate::config::{Config, Home};
use crate::identity::T3_THREAD_ENV;
use crate::local_db::{self, LocalActiveRuns};
use crate::t3::{T3, T3Cli};
use crate::t3_mcp;

/// Default weighted resource units for a light run (verdict/triage/goal/merge/housekeeping).
pub const LIGHT_RUN_UNITS: u32 = 1;
/// Default weighted resource units for a standard run (ordinary worker, review, interactive).
pub const STANDARD_RUN_UNITS: u32 = 2;
/// Default weighted resource units for a heavy run (heavy workspace build, ML/data crunching).
pub const HEAVY_RUN_UNITS: u32 = 4;
/// Default protocol features advertised in device heartbeats when not overridden in config.
pub const DEFAULT_PROTOCOL_FEATURES: &[&str] =
    &["v1-json", "sse-v1", "run-events-v1", "device-rpc-v1"];

/// Environment variable T3 Code sets to its own `t3` CLI binary.
pub const T3_CLI_ENV: &str = "T3CODE_CLI_PATH";

/// Host memory that allows one run, when `runs_at_once` is not set.
pub const MEMORY_PER_RUN: u64 = 4 << 30;

/// The least default limit: one worker and one judge.
pub const MIN_RUNS: usize = 2;

/// The limit of a device whose memory could not be read.
pub const FALLBACK_RUNS: usize = 4;

/// Device turns the daemon leaves free by default for threads it did not start.
pub const DEFAULT_RESERVE: usize = 1;

/// How many of the other threads' ids a record of a hold names; the rest are counted.
pub const THREADS_SHOWN: usize = 6;

/// How long T3 has to list the running threads for one check.
pub const COUNT_BUDGET: Duration = Duration::from_millis(4500);

/// Minimum remaining wait budget required before starting another T3 probe once an
/// observation already exists; shorter final slices cannot realistically run the T3 CLI
/// and would only overwrite the last count with a sub-second probe timeout.
const MIN_WAIT_PROBE_BUDGET: Duration = Duration::from_millis(200);

/// Deadline-truncated final probe timeout below which an existing observation is preserved
/// instead of reporting T3 as unresponsive (a probe that exhausts the full `count_budget`
/// or waits at least this long still reports T3 as unresponsive).
const TRUNCATED_PROBE_PRESERVE_CUTOFF: Duration = Duration::from_secs(1);

/// Default timeout for `board device wait`.
pub const DEFAULT_WAIT_TIMEOUT: Duration = Duration::from_secs(300);

/// Maximum timeout accepted by `board device wait` (24 hours).
pub const MAX_WAIT_TIMEOUT: Duration = Duration::from_secs(24 * 60 * 60);

/// Default polling interval for `board device wait`.
pub const DEFAULT_WAIT_POLL: Duration = Duration::from_secs(5);

/// Debug builds only: overrides [`DEFAULT_WAIT_POLL`] in milliseconds so integration tests
/// do not sleep for seconds. Release builds ignore it.
pub const WAIT_POLL_ENV: &str = "BOARD_DEVICE_WAIT_POLL_MS";

/// The limit a device with `host_memory` bytes gets when `runs_at_once` is not set. The
/// memory is rounded to the nearest run: a host reports somewhat less than it has.
pub fn default_run_limit(host_memory: Option<u64>) -> usize {
    host_memory.map_or(FALLBACK_RUNS, |bytes| {
        usize::try_from(bytes.saturating_add(MEMORY_PER_RUN / 2) / MEMORY_PER_RUN)
            .unwrap_or(usize::MAX)
            .max(MIN_RUNS)
    })
}

/// Device turns the daemon leaves free for launches from threads it did not start:
/// `reserve_runs` (or alias `reserve`) of `config`, else [`DEFAULT_RESERVE`].
pub fn reserve(config: &Config) -> usize {
    config.reserve_runs.map_or(DEFAULT_RESERVE, |n| n as usize)
}

/// How many of `limit` device runs the daemon may take, leaving `reserve` turns free for
/// threads it did not start. An unlimited device (`usize::MAX`) stays unlimited.
pub fn daemon_limit(limit: usize, reserve: usize) -> usize {
    if limit == usize::MAX {
        usize::MAX
    } else {
        limit.saturating_sub(reserve)
    }
}

/// How many of `limit` daemon runs workers may take: all but the judges' slot, or 0 when
/// the daemon has no runs to start.
pub fn worker_limit(limit: usize) -> usize {
    if limit == 0 {
        0
    } else {
        limit.saturating_sub(1).max(1)
    }
}

/// The memory of this host in bytes, when it can be read.
pub fn host_memory() -> Option<u64> {
    #[cfg(target_os = "macos")]
    {
        let out = std::process::Command::new("/usr/sbin/sysctl")
            .args(["-n", "hw.memsize"])
            .output()
            .ok()?;
        String::from_utf8(out.stdout).ok()?.trim().parse().ok()
    }
    #[cfg(not(target_os = "macos"))]
    {
        mem_total(&std::fs::read_to_string("/proc/meminfo").ok()?)
    }
}

/// The `MemTotal` of a `/proc/meminfo` text, in bytes.
#[cfg_attr(target_os = "macos", allow(dead_code))]
fn mem_total(meminfo: &str) -> Option<u64> {
    let line = meminfo.lines().find_map(|l| l.strip_prefix("MemTotal:"))?;
    let kib: u64 = line.trim().strip_suffix("kB")?.trim().parse().ok()?;
    kib.checked_mul(1024)
}

/// The limit of this device: `runs_at_once` of `config`, else `default`, else none.
pub fn run_limit(config: &Config, default: Option<usize>) -> usize {
    config
        .runs_at_once
        .map_or_else(|| default.unwrap_or(usize::MAX), |n| n.get() as usize)
}

/// The effective agent-turn limit of this device: `runs_at_once` of `config`, else the
/// host memory default ([`default_run_limit`]). Shared by the launch hook and
/// `board device wait`.
pub fn effective_run_limit(config: &Config) -> usize {
    if config.runs_at_once.is_some() {
        run_limit(config, None)
    } else {
        run_limit(config, Some(default_run_limit(host_memory())))
    }
}

/// Whether `asked` additional agent turns fit under `limit` alongside `running` turns.
pub fn fits(running: usize, asked: usize, limit: usize) -> bool {
    running.saturating_add(asked) <= limit
}

/// Weighted resource units consumed by a task's worker run: explicit `resource_units`
/// (when positive), else `weight` (`light=1`, `standard=2`, `heavy=4`), else
/// [`STANDARD_RUN_UNITS`] (`2`).
pub fn cost_units_for_task(task: &Task) -> u32 {
    if let Some(units) = task.resource_units.filter(|&u| u > 0) {
        return units;
    }
    task.weight
        .and_then(ResourceWeight::default_units)
        .unwrap_or(STANDARD_RUN_UNITS)
}

/// Weighted resource units consumed by a judge run: `review` is standard (`2`), while
/// `verdict`, `triage`, and `goal` are light (`1`).
pub fn cost_units_for_judge(kind: JudgeKind) -> u32 {
    match kind {
        JudgeKind::Review => STANDARD_RUN_UNITS,
        JudgeKind::Verdict | JudgeKind::Triage | JudgeKind::Goal => LIGHT_RUN_UNITS,
    }
}

/// Default weighted capacity units derived from host memory: `default_run_limit(mem) * 2`
/// (so each 4 GiB run slot equals one standard 2-unit run, minimum 4 units).
pub fn default_weight_units(host_memory: Option<u64>) -> u32 {
    u32::try_from(default_run_limit(host_memory))
        .unwrap_or(u32::MAX)
        .saturating_mul(STANDARD_RUN_UNITS)
}

/// Effective total weighted capacity units of this device:
/// 1. explicit `config.weight_units`, else
/// 2. `config.runs_at_once * STANDARD_RUN_UNITS`, else
/// 3. `default_run_limit * STANDARD_RUN_UNITS` (when finite), else
/// 4. [`default_weight_units`] from `host_memory`.
pub fn effective_weight_units(
    config: &Config,
    default_limit: Option<usize>,
    host_memory: Option<u64>,
) -> u32 {
    if let Some(units) = config.weight_units {
        return units;
    }
    if let Some(runs) = config.runs_at_once {
        return runs.get().saturating_mul(STANDARD_RUN_UNITS);
    }
    if let Some(limit) = default_limit.filter(|&l| l != usize::MAX) {
        return u32::try_from(limit)
            .unwrap_or(u32::MAX)
            .saturating_mul(STANDARD_RUN_UNITS);
    }
    default_weight_units(host_memory)
}

/// Weighted units reserved for interactive / non-daemon turns (`reserve(config) * 2`).
pub fn reserve_units(config: &Config) -> u32 {
    u32::try_from(reserve(config))
        .unwrap_or(u32::MAX)
        .saturating_mul(STANDARD_RUN_UNITS)
}

/// Normalized host operating system tag (`macos`, `linux`, ...).
pub fn host_os() -> &'static str {
    std::env::consts::OS
}

/// Normalized host CPU architecture tag (`arm64`, `x86_64`, ...).
pub fn host_arch() -> &'static str {
    match std::env::consts::ARCH {
        "aarch64" => "arm64",
        other => other,
    }
}

/// Host memory rounded to the nearest GiB (at least 1 GiB when readable).
pub fn host_mem_gib(host_memory: Option<u64>) -> Option<u32> {
    host_memory.map(|bytes| {
        let gib = bytes.saturating_add(1 << 29) >> 30;
        u32::try_from(gib).unwrap_or(u32::MAX).max(1)
    })
}

/// Logical CPU core count when readable from the OS.
pub fn host_cpu_cores() -> Option<u32> {
    std::thread::available_parallelism()
        .ok()
        .and_then(|n| u32::try_from(n.get()).ok())
}

/// Hardware and weighted scheduling capacity for `PUT /v1/devices/{name}/heartbeat`.
pub fn device_capacity(
    config: &Config,
    default_limit: Option<usize>,
    host_memory: Option<u64>,
) -> DeviceCapacity {
    DeviceCapacity {
        weight_units: effective_weight_units(config, default_limit, host_memory),
        mem_gib: host_mem_gib(host_memory),
        cpu_cores: host_cpu_cores(),
    }
}

/// Auto-detected device capability tag advertised when `${XDG_CONFIG_HOME:-$HOME/.config}/agent-board/upgrade.conf`
/// exists as a regular file, allowing deterministic `deploy/upgrade.sh --yes` after-merge runs
/// to route only to hosts with `upgrade.conf` custody.
pub const UPGRADE_CONF_CAPABILITY: &str = "deploy:upgrade-conf";

/// Resolves the `deploy/upgrade.sh` host-list path from `XDG_CONFIG_HOME` and `HOME`,
/// matching `deploy/upgrade.sh` (`${XDG_CONFIG_HOME:-$HOME/.config}/agent-board/upgrade.conf`).
pub fn upgrade_conf_path_from(
    xdg_config_home: Option<&std::ffi::OsStr>,
    home: Option<&std::ffi::OsStr>,
) -> Option<PathBuf> {
    let base = xdg_config_home
        .filter(|v| !v.is_empty())
        .map(PathBuf::from)
        .or_else(|| {
            home.filter(|v| !v.is_empty())
                .map(|h| PathBuf::from(h).join(".config"))
        })?;
    Some(base.join("agent-board").join("upgrade.conf"))
}

/// Path of `deploy/upgrade.sh`'s default host list on this host.
pub fn upgrade_conf_path() -> Option<PathBuf> {
    let xdg = std::env::var_os("XDG_CONFIG_HOME");
    let home = std::env::var_os("HOME");
    upgrade_conf_path_from(xdg.as_deref(), home.as_deref())
}

/// Whether this host holds a readable regular file at `deploy/upgrade.sh`'s default host-list
/// location (`${XDG_CONFIG_HOME:-$HOME/.config}/agent-board/upgrade.conf`).
pub fn has_upgrade_conf() -> bool {
    upgrade_conf_path().is_some_and(|p| p.is_file())
}

/// Advertised device capability tags: auto-detected `os:<os>`, `arch:<arch>`, and
/// `device:<name>` (when `config.device` is set) plus any non-empty user-configured
/// `config.capabilities` (deduplicated preserving order).
pub fn effective_capabilities(config: &Config) -> Vec<String> {
    effective_capabilities_with_upgrade_conf(config, false)
}

/// Like [`effective_capabilities`], also appending [`UPGRADE_CONF_CAPABILITY`] when
/// `has_upgrade_conf` is `true` (deduplicated preserving order).
///
/// Strips [`GIT_CLONE_CAPABILITY`] (`"git:cloneable"`) because `board watch` does not
/// implement on-demand repository cloning (`agent-board-889`); withholding it from
/// heartbeats and `dispatch/claim` also protects upgraded daemons talking to older servers.
/// Also strips foreign `device:*` tags so a device only ever advertises its own
/// `device:<name>` identity capability.
pub fn effective_capabilities_with_upgrade_conf(
    config: &Config,
    has_upgrade_conf: bool,
) -> Vec<String> {
    let mut out = vec![format!("os:{}", host_os()), format!("arch:{}", host_arch())];
    if let Some(ref dev) = config.device {
        out.push(board_proto::device_capability(dev));
    }
    for cap in &config.capabilities {
        let trimmed = cap.trim();
        if trimmed.is_empty()
            || trimmed == GIT_CLONE_CAPABILITY
            || trimmed.starts_with(board_proto::DEVICE_CAPABILITY_PREFIX)
            || out.iter().any(|existing| existing == trimmed)
        {
            continue;
        }
        out.push(trimmed.to_owned());
    }
    if has_upgrade_conf
        && !out
            .iter()
            .any(|existing| existing == UPGRADE_CONF_CAPABILITY)
    {
        out.push(UPGRADE_CONF_CAPABILITY.to_owned());
    }
    out
}

/// Advertised runner kinds: configured `config.runners` when non-empty, else `[active_runner]`.
pub fn effective_runners(config: &Config, active_runner: &str) -> Vec<String> {
    let mut out = Vec::new();
    for runner in &config.runners {
        let trimmed = runner.trim();
        if !trimmed.is_empty() && !out.iter().any(|existing| existing == trimmed) {
            out.push(trimmed.to_owned());
        }
    }
    if out.is_empty() {
        out.push(active_runner.to_owned());
    }
    out
}

/// Advertised runner kinds for device heartbeats: intersects explicit `config.runners`
/// with runners actually registered in the daemon's `RunnerRegistry` plus the built-in
/// `"deterministic"` runner (falling back to all `registered` runners when none of
/// `config.runners` are runnable), and always ensures `"deterministic"` is present.
pub fn advertised_runners(config: &Config, registered: &[String]) -> Vec<String> {
    let mut out = Vec::new();
    for runner in &config.runners {
        let trimmed = runner.trim();
        if trimmed.is_empty() {
            continue;
        }
        let is_runnable =
            trimmed == "deterministic" || registered.iter().any(|r| r.trim() == trimmed);
        if is_runnable && !out.iter().any(|existing| existing == trimmed) {
            out.push(trimmed.to_owned());
        }
    }
    if out.is_empty() {
        for runner in registered {
            let trimmed = runner.trim();
            if !trimmed.is_empty() && !out.iter().any(|existing| existing == trimmed) {
                out.push(trimmed.to_owned());
            }
        }
    }
    if !out.iter().any(|existing| existing == "deterministic") {
        out.push("deterministic".to_owned());
    }
    out
}

/// Runner kinds sent in `POST /v1/dispatch/claim`: matches [`advertised_runners`] so
/// device heartbeats and claim polls always advertise the exact same runnable runner set.
pub fn claim_runners(config: &Config, registered: &[String]) -> Vec<String> {
    advertised_runners(config, registered)
}

/// Configured `config.runners` entries that are neither `"deterministic"` nor present in
/// `registered`, trimmed and deduplicated preserving order.
pub fn unregistered_runners(config: &Config, registered: &[String]) -> Vec<String> {
    let mut out = Vec::new();
    for runner in &config.runners {
        let trimmed = runner.trim();
        if trimmed.is_empty() || trimmed == "deterministic" {
            continue;
        }
        if !registered.iter().any(|r| r.trim() == trimmed)
            && !out.iter().any(|existing| existing == trimmed)
        {
            out.push(trimmed.to_owned());
        }
    }
    out
}

/// Advertised protocol features: configured `config.protocol_features` when non-empty, else
/// [`DEFAULT_PROTOCOL_FEATURES`]. Strips [`GIT_CLONE_ON_DEMAND_FEATURE`] because `board watch`
/// does not implement on-demand repository cloning (`agent-board-889`).
pub fn effective_protocol_features(config: &Config) -> Vec<String> {
    let mut out = Vec::new();
    for feat in &config.protocol_features {
        let trimmed = feat.trim();
        if trimmed.is_empty()
            || trimmed == GIT_CLONE_ON_DEMAND_FEATURE
            || out.iter().any(|existing| existing == trimmed)
        {
            continue;
        }
        out.push(trimmed.to_owned());
    }
    if out.is_empty() {
        out.extend(DEFAULT_PROTOCOL_FEATURES.iter().map(|s| (*s).to_owned()));
    }
    out
}

/// Normalized, deduplicated repository keys configured under `[projects]` in `config.toml`.
/// Keys that cannot be normalized by [`board_proto::normalize_repo`] are skipped so
/// `PUT /v1/devices/{name}/heartbeat` is never rejected with HTTP 400.
pub fn configured_repos(config: &Config) -> Vec<String> {
    let mut repos = BTreeSet::new();
    for key in config.projects.keys() {
        if let Some(norm) = normalize_repo(key) {
            repos.insert(norm);
        } else {
            tracing::debug!(
                "skipping non-normalizable [projects] key {key:?} in device heartbeat repos"
            );
        }
    }
    repos.into_iter().collect()
}

/// The `t3` binary this thread's T3 names (`T3CODE_CLI_PATH`), else `config.t3_bin`, else
/// the default location.
pub fn t3_cli(config: &Config) -> T3Cli {
    let bin = std::env::var_os(T3_CLI_ENV)
        .filter(|v| !v.is_empty())
        .map(PathBuf::from)
        .or_else(|| config.t3_bin.clone());
    T3Cli::locate(bin.as_deref())
}

/// Where [`active_runs`] obtained this device's active-run count.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub enum LoadSource {
    /// Read directly from local `$BOARD_HOME/state/daemon.db`.
    #[default]
    LocalDb,
    /// Enumerated via optional T3 CLI / MCP fallback.
    T3,
    /// Neither `daemon.db` nor an active T3 installation is present (0 active runs).
    None,
}

/// Active concurrency observation on this device, shared by `hook/launch.rs` and
/// `board device wait`.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct DeviceLoad {
    /// Identifiers of currently active turns/runs on this device.
    pub running: BTreeSet<String>,
    /// Why the count is incomplete or unavailable (`None` when whole).
    pub unknown: Option<String>,
    /// Source that answered (or failed) this probe.
    pub source: LoadSource,
}

/// Whether T3 thread enumeration should be attempted as a fallback when local
/// `$BOARD_HOME/state/daemon.db` is absent.
///
/// Returns `false` when `[interactive_host] kind = "none"`, when `config.runners` explicitly
/// excludes `"t3"`, or when no T3 binary, session, or running local server is configured or
/// active, guaranteeing zero `t3` subprocess calls on ACP-only / headless hosts.
pub fn t3_fallback_active(config: &Config) -> bool {
    let cli_env = std::env::var_os(T3_CLI_ENV);
    let thread_env = std::env::var_os(T3_THREAD_ENV);
    let base_dir = t3_mcp::default_t3_base_dir();
    t3_fallback_active_with(
        config,
        cli_env.as_deref(),
        thread_env.as_deref(),
        base_dir.as_deref(),
        &t3_mcp::is_process_alive,
    )
}

fn t3_fallback_active_with(
    config: &Config,
    t3_cli_env: Option<&std::ffi::OsStr>,
    t3_thread_env: Option<&std::ffi::OsStr>,
    t3_base_dir: Option<&Path>,
    pid_alive: &(dyn Fn(u32) -> bool + Send + Sync),
) -> bool {
    if !matches!(
        config.interactive_host_kind(),
        crate::config::InteractiveHostKind::Auto | crate::config::InteractiveHostKind::T3
    ) {
        return false;
    }
    let explicit_excludes_t3 =
        !config.runners.is_empty() && !config.runners.iter().any(|r| r.trim() == "t3");
    if explicit_excludes_t3 {
        return false;
    }
    if config.t3_bin.is_some()
        || t3_cli_env.is_some_and(|v| !v.is_empty())
        || t3_thread_env.is_some_and(|v| !v.is_empty())
    {
        return true;
    }
    t3_base_dir.is_some_and(|base| {
        t3_mcp::read_live_runtime_state(&t3_mcp::runtime_state_path_for(base), pid_alive).is_ok()
    })
}

/// Reads active runs on this device from local `$BOARD_HOME/state/daemon.db`
/// (`resource_ledger` + active `local_runs`) directly, falling back to optional T3 thread
/// enumeration only when `daemon.db` is absent and T3 is configured and active.
pub async fn active_runs(home: &Home, config: &Config, now: Timestamp) -> DeviceLoad {
    active_runs_inner(home, config, now, || async {
        let t3 = t3_cli(config);
        running_threads(&t3, config).await
    })
    .await
}

/// Like [`active_runs`], with an injectable [`T3`] implementation for tests.
pub async fn active_runs_with_t3<T: T3>(
    home: &Home,
    t3: &T,
    config: &Config,
    now: Timestamp,
) -> DeviceLoad {
    active_runs_inner(home, config, now, || running_threads(t3, config)).await
}

async fn active_runs_inner<F, Fut>(
    home: &Home,
    config: &Config,
    now: Timestamp,
    t3_probe: F,
) -> DeviceLoad
where
    F: FnOnce() -> Fut,
    Fut: std::future::Future<Output = Running>,
{
    let db_path = local_db::LocalDb::path_for(home);
    let local =
        tokio::task::spawn_blocking(move || local_db::read_active_runs_from_path(&db_path, now))
            .await;
    match local {
        Ok(LocalActiveRuns::Present(running)) => DeviceLoad {
            running,
            unknown: None,
            source: LoadSource::LocalDb,
        },
        Ok(LocalActiveRuns::Unavailable(err)) => DeviceLoad {
            running: BTreeSet::new(),
            unknown: Some(format!("could not read local daemon.db: {err}")),
            source: LoadSource::LocalDb,
        },
        Err(err) => DeviceLoad {
            running: BTreeSet::new(),
            unknown: Some(format!("could not read local daemon.db: {err}")),
            source: LoadSource::LocalDb,
        },
        Ok(LocalActiveRuns::Missing) => {
            if !t3_fallback_active(config) {
                return DeviceLoad {
                    running: BTreeSet::new(),
                    unknown: None,
                    source: LoadSource::None,
                };
            }
            let running = t3_probe().await;
            let unknown = running.unknown();
            DeviceLoad {
                running: running.threads,
                unknown,
                source: LoadSource::T3,
            }
        }
    }
}

/// Options for [`wait_for_slot`].
#[derive(Debug, Clone, Copy)]
pub struct WaitOptions {
    pub slots: usize,
    pub timeout: Duration,
    pub poll: Duration,
    pub count_budget: Duration,
}

/// Snapshot reported when [`wait_for_slot`] observes enough free agent-turn slots.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct WaitReady {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub device: Option<String>,
    pub running: usize,
    pub limit: usize,
    pub slots: usize,
    pub free: usize,
    pub waited_secs: u64,
}

impl WaitReady {
    /// Human-readable summary of the available device capacity.
    pub fn summary(&self) -> String {
        let where_ = self
            .device
            .as_deref()
            .map_or_else(|| "this device".to_owned(), |d| format!("device {d}"));
        let noun = if self.free == 1 { "slot" } else { "slots" };
        format!(
            "{where_} has {} free agent-turn {noun} ({} of {} running; waited {}s)",
            self.free, self.running, self.limit, self.waited_secs
        )
    }
}

/// Why [`wait_for_slot`] exited without finding enough free slots.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WaitError {
    /// `slots` is 0 or exceeds the device's `limit`, so it can never fit.
    Impossible { slots: usize, limit: usize },
    /// The timeout elapsed before `slots` free agent-turn slots were observed.
    TimedOut {
        device: Option<String>,
        timeout: Duration,
        slots: usize,
        running: usize,
        limit: usize,
        unknown: Option<String>,
    },
}

impl fmt::Display for WaitError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Impossible { slots, limit } => {
                let noun = if *slots == 1 { "slot" } else { "slots" };
                if *slots > *limit && *limit > 0 {
                    write!(
                        f,
                        "asked for {slots} {noun}, which exceeds this device's limit of {limit} \
                         agent turns; pass --slots {limit} or fewer, or do the work in this thread"
                    )
                } else {
                    write!(
                        f,
                        "asked for {slots} {noun} on a device with a limit of {limit} agent \
                         turns; pass --slots 1 or more, or do the work in this thread"
                    )
                }
            }
            Self::TimedOut {
                device,
                timeout,
                slots,
                running,
                limit,
                unknown,
            } => {
                let where_ = device
                    .as_deref()
                    .map_or_else(|| "this device".to_owned(), |d| format!("device {d}"));
                let noun = if *slots == 1 { "slot" } else { "slots" };
                let secs = timeout.as_secs();
                match unknown {
                    Some(cause) if *running == 0 => {
                        let hint = if cause.contains("daemon.db") {
                            "check that board watch is running and daemon.db is readable"
                        } else {
                            "check that T3 is running"
                        };
                        write!(
                            f,
                            "timed out after {secs}s waiting for {slots} free agent-turn {noun}: \
                             could not count agent turns on {where_}: {cause}; {hint}, or do the \
                             work in this thread"
                        )
                    }
                    Some(cause) => {
                        let hint = if cause.contains("daemon.db") {
                            "check that board watch is running and daemon.db is readable"
                        } else {
                            "check that T3 is running"
                        };
                        write!(
                            f,
                            "timed out after {secs}s waiting for {slots} free agent-turn {noun}: \
                             {where_} has at least {running} of {limit} agent turns running; \
                             {cause}; {hint}, run `board device wait` again with a longer \
                             --timeout, or do the work in this thread"
                        )
                    }
                    None => write!(
                        f,
                        "timed out after {secs}s waiting for {slots} free agent-turn {noun}: \
                         {where_} still has {running} of {limit} agent turns running; run \
                         `board device wait` again with a longer --timeout, or do the work in \
                         this thread"
                    ),
                }
            }
        }
    }
}

impl std::error::Error for WaitError {}

/// Polls T3 until the device has at least `options.slots` free agent-turn slots (counted
/// the same way as the launch hook: `running + slots <= limit` with every configured
/// project listed), or returns [`WaitError::TimedOut`] at `options.timeout`.
pub async fn wait_for_slot<T: T3>(
    t3: &T,
    config: &Config,
    limit: usize,
    options: WaitOptions,
) -> Result<WaitReady, WaitError> {
    wait_for_slot_with_probe(
        config,
        limit,
        options,
        || async {
            let running = running_threads(t3, config).await;
            let unknown = running.unknown();
            DeviceLoad {
                running: running.threads,
                unknown,
                source: LoadSource::T3,
            }
        },
        |budget| format!("T3 listed no threads within {budget:?}"),
    )
    .await
}

/// Polls local `$BOARD_HOME/state/daemon.db` (falling back to optional T3 enumeration only
/// when `daemon.db` is absent and T3 is configured and active) until the device has at least
/// `options.slots` free agent-turn slots (`running + slots <= limit`), or returns
/// [`WaitError::TimedOut`] at `options.timeout`.
pub async fn wait_for_slot_in_home(
    home: &Home,
    config: &Config,
    limit: usize,
    options: WaitOptions,
    now: impl Fn() -> Timestamp,
) -> Result<WaitReady, WaitError> {
    wait_for_slot_with_probe(
        config,
        limit,
        options,
        || active_runs(home, config, now()),
        |budget| {
            if local_db::LocalDb::path_for(home).exists() {
                format!("reading local daemon.db timed out within {budget:?}")
            } else {
                format!("T3 listed no threads within {budget:?}")
            }
        },
    )
    .await
}

/// Like [`wait_for_slot_in_home`], with an injectable [`T3`] implementation for tests.
pub async fn wait_for_slot_in_home_with_t3<T: T3>(
    home: &Home,
    t3: &T,
    config: &Config,
    limit: usize,
    options: WaitOptions,
    now: impl Fn() -> Timestamp,
) -> Result<WaitReady, WaitError> {
    wait_for_slot_with_probe(
        config,
        limit,
        options,
        || active_runs_with_t3(home, t3, config, now()),
        |budget| {
            if local_db::LocalDb::path_for(home).exists() {
                format!("reading local daemon.db timed out within {budget:?}")
            } else {
                format!("T3 listed no threads within {budget:?}")
            }
        },
    )
    .await
}

async fn wait_for_slot_with_probe<F, Fut, Tmo>(
    config: &Config,
    limit: usize,
    options: WaitOptions,
    mut probe: F,
    timeout_cause: Tmo,
) -> Result<WaitReady, WaitError>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = DeviceLoad>,
    Tmo: Fn(Duration) -> String,
{
    if options.slots == 0 || options.slots > limit {
        return Err(WaitError::Impossible {
            slots: options.slots,
            limit,
        });
    }
    let started = Instant::now();
    let deadline = started.checked_add(options.timeout);
    let poll = if options.timeout.is_zero() {
        options.poll
    } else {
        options.poll.min(options.timeout / 2)
    }
    .max(Duration::from_millis(1));
    let min_probe_budget = MIN_WAIT_PROBE_BUDGET.min(options.count_budget);
    let device = config.device.as_ref().map(|d| d.as_str().to_owned());
    let mut last_running: usize = 0;
    let mut last_unknown: Option<String> = None;
    let mut have_observation = false;

    loop {
        let budget = if options.timeout.is_zero() {
            options.count_budget
        } else {
            let remaining = deadline.map(|d| d.saturating_duration_since(Instant::now()));
            if let Some(remaining) = remaining {
                if remaining.is_zero() {
                    return Err(WaitError::TimedOut {
                        device,
                        timeout: options.timeout,
                        slots: options.slots,
                        running: last_running,
                        limit,
                        unknown: last_unknown,
                    });
                }
                if have_observation && remaining < min_probe_budget {
                    tokio::time::sleep(remaining).await;
                    return Err(WaitError::TimedOut {
                        device,
                        timeout: options.timeout,
                        slots: options.slots,
                        running: last_running,
                        limit,
                        unknown: last_unknown,
                    });
                }
            }
            remaining.map_or(options.count_budget, |r| options.count_budget.min(r))
        };
        match tokio::time::timeout(budget, probe()).await {
            Ok(load) => {
                let count = load.running.len();
                last_running = count;
                last_unknown = load.unknown;
                have_observation = true;
                if last_unknown.is_none() && fits(count, options.slots, limit) {
                    return Ok(WaitReady {
                        device,
                        running: count,
                        limit,
                        slots: options.slots,
                        free: limit.saturating_sub(count),
                        waited_secs: started.elapsed().as_secs(),
                    });
                }
            }
            Err(_) => {
                let truncated_final = have_observation
                    && budget < options.count_budget
                    && budget < TRUNCATED_PROBE_PRESERVE_CUTOFF;
                if !truncated_final {
                    last_running = 0;
                    last_unknown = Some(timeout_cause(budget));
                    have_observation = true;
                }
            }
        }
        if options.timeout.is_zero() {
            return Err(WaitError::TimedOut {
                device,
                timeout: options.timeout,
                slots: options.slots,
                running: last_running,
                limit,
                unknown: last_unknown,
            });
        }
        let remaining = deadline.map(|d| d.saturating_duration_since(Instant::now()));
        if remaining == Some(Duration::ZERO) {
            return Err(WaitError::TimedOut {
                device,
                timeout: options.timeout,
                slots: options.slots,
                running: last_running,
                limit,
                unknown: last_unknown,
            });
        }
        let sleep_for = remaining.map_or(poll, |r| poll.min(r));
        tokio::time::sleep(sleep_for).await;
    }
}

/// What T3 said of the turns that run on the device.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct Running {
    /// The threads with a run in progress, in the projects T3 listed.
    pub threads: BTreeSet<String>,
    /// The projects T3 could not list, each with the error. While one is here the count
    /// is a lower bound, and the device's load is unknown.
    pub unread: Vec<String>,
    /// Structured `(project, error)` hold entries corresponding to [`Self::unread`].
    pub holds: Vec<board_proto::T3ListHold>,
}

/// How much of the first unlisted project and its error [`Running::unknown`] quotes; a
/// record's `unread` list has every project in full.
pub const UNREAD_CHARS: usize = 240;
/// Maximum characters for a heartbeat `T3ListHold::project` field.
const HEARTBEAT_HOLD_PROJECT_CHARS: usize = 512;
/// Maximum characters for a heartbeat `T3ListHold::error` field.
const HEARTBEAT_HOLD_ERROR_CHARS: usize = 512;
/// Maximum number of T3 list holds sent on one heartbeat.
const HEARTBEAT_HOLDS_MAX: usize = 200;

fn sanitize_hold_field(raw: &str, max_chars: usize, fallback: &str) -> String {
    let single_line: String = raw
        .chars()
        .map(|c| if c.is_control() { ' ' } else { c })
        .collect();
    let trimmed = single_line.trim();
    if trimmed.is_empty() {
        return fallback.to_owned();
    }
    if trimmed.chars().count() <= max_chars {
        return trimmed.to_owned();
    }
    let mut cut: String = trimmed.chars().take(max_chars.saturating_sub(1)).collect();
    cut.push('…');
    cut
}

fn truncate_right(s: &str, max_chars: usize) -> String {
    if s.chars().count() <= max_chars {
        return s.to_owned();
    }
    if max_chars == 0 {
        return String::new();
    }
    let mut out: String = s.chars().take(max_chars - 1).collect();
    out.push('…');
    out
}

fn truncate_middle(s: &str, max_chars: usize) -> String {
    let len = s.chars().count();
    if len <= max_chars {
        return s.to_owned();
    }
    if max_chars == 0 {
        return String::new();
    }
    if max_chars == 1 {
        return "…".to_owned();
    }
    let kept = max_chars - 1;
    let head = kept / 2;
    let tail = kept - head;
    let mut out = String::with_capacity(max_chars);
    out.extend(s.chars().take(head));
    out.push('…');
    out.extend(s.chars().skip(len - tail));
    out
}

fn split_unread_entry<'a>(
    first: &'a str,
    first_hold: Option<&'a board_proto::T3ListHold>,
) -> Option<(&'a str, &'a str)> {
    if let Some(hold) = first_hold
        && first.len() == hold.project.len() + 3 + hold.error.len()
        && first.starts_with(hold.project.as_str())
        && first.as_bytes()[hold.project.len()..].starts_with(b" (")
        && first.ends_with(')')
        && &first[hold.project.len() + 2..first.len() - 1] == hold.error.as_str()
    {
        return Some((hold.project.as_str(), hold.error.as_str()));
    }
    let (project, rest) = first.split_once(" (")?;
    let error = rest.strip_suffix(')')?;
    Some((project, error))
}

fn format_unread_entry(first: &str, first_hold: Option<&board_proto::T3ListHold>) -> String {
    if first.chars().count() <= UNREAD_CHARS {
        return first.to_owned();
    }
    let Some((project, error)) = split_unread_entry(first, first_hold) else {
        return truncate_right(first, UNREAD_CHARS);
    };
    let content_budget = UNREAD_CHARS.saturating_sub(3); // " (" and ")"
    let proj_floor = UNREAD_CHARS / 3;
    let err_floor = content_budget.saturating_sub(proj_floor);
    let proj_len = project.chars().count();
    let err_len = error.chars().count();
    let (proj_budget, err_budget) = if err_len <= err_floor {
        (content_budget.saturating_sub(err_len), err_len)
    } else if proj_len <= proj_floor {
        (proj_len, content_budget.saturating_sub(proj_len))
    } else {
        (proj_floor, err_floor)
    };
    format!(
        "{} ({})",
        truncate_middle(project, proj_budget),
        truncate_right(error, err_budget),
    )
}

impl Running {
    /// Why the count is not whole, in words short enough for a note; `None` when T3 listed
    /// every project. It names the first project with its error, counts the rest, and says
    /// what ends it.
    pub fn unknown(&self) -> Option<String> {
        let first = self.unread.first()?;
        let mut text = String::from("T3 could not list the running threads of ");
        text.push_str(&format_unread_entry(first, self.holds.first()));
        match self.unread.len() - 1 {
            0 => {}
            more => text.push_str(&format!(" and of {more} more projects")),
        }
        text.push_str(
            " (start T3, or take the project T3 fails for out of config.toml, to end this)",
        );
        Some(text)
    }

    /// Structured, bounded, single-line T3 list holds safe to report on `DeviceHeartbeat`.
    pub fn t3_list_holds(&self) -> Vec<board_proto::T3ListHold> {
        let raw_holds: Vec<board_proto::T3ListHold> = if !self.holds.is_empty() {
            self.holds.clone()
        } else {
            self.unread
                .iter()
                .map(|entry| {
                    if let Some((proj, rest)) = entry.split_once(" (")
                        && let Some(err) = rest.strip_suffix(')')
                    {
                        board_proto::T3ListHold {
                            project: proj.to_owned(),
                            error: err.to_owned(),
                        }
                    } else {
                        board_proto::T3ListHold {
                            project: "T3 server".to_owned(),
                            error: entry.clone(),
                        }
                    }
                })
                .collect()
        };
        let mut out: Vec<board_proto::T3ListHold> = Vec::with_capacity(raw_holds.len());
        for hold in raw_holds {
            let project =
                sanitize_hold_field(&hold.project, HEARTBEAT_HOLD_PROJECT_CHARS, "T3 server");
            let error = sanitize_hold_field(
                &hold.error,
                HEARTBEAT_HOLD_ERROR_CHARS,
                "T3 thread list failed",
            );
            if let Some(existing) = out.iter_mut().find(|h| h.project == project) {
                existing.error = error;
            } else if out.len() < HEARTBEAT_HOLDS_MAX {
                out.push(board_proto::T3ListHold { project, error });
            }
        }
        out
    }
}

/// Active interactive sessions in the configured projects of `config`, queried through
/// an [`crate::interactive_host::InteractiveHost`] plugin.
pub async fn running_sessions(
    host: &dyn crate::interactive_host::InteractiveHost,
    config: &Config,
) -> Running {
    let projects: BTreeSet<&Path> = config
        .projects
        .values()
        .chain(config.board_projects.values())
        .map(std::path::PathBuf::as_path)
        .collect();
    if projects.is_empty() {
        return Running::default();
    }
    let project_slice: Vec<&Path> = projects.iter().copied().collect();
    if let Some(batch) = host.running_sessions_batch(&project_slice).await {
        return Running {
            threads: batch.sessions,
            unread: batch.unread,
            holds: batch.holds,
        };
    }
    let lists = projects
        .iter()
        .map(|project| host.running_sessions(project));
    let lists = futures_util::future::join_all(lists).await;
    let mut running = Running::default();
    for (project, list) in projects.iter().zip(lists) {
        match list {
            Ok(threads) => running.threads.extend(threads),
            Err(err) => {
                let proj = project.display().to_string();
                let msg = format!("{err:#}");
                running.unread.push(format!("{proj} ({msg})"));
                running.holds.push(board_proto::T3ListHold {
                    project: proj,
                    error: msg,
                });
            }
        }
    }
    running
}

/// The threads with a run in progress in the T3 projects of `config`, whoever started
/// them: the user, an agent or the dispatcher. These are the turns that take the device's
/// memory now. A project T3 cannot list adds no thread and is named in
/// [`Running::unread`]: its caller decides what an unknown load means.
pub async fn running_threads<T: T3>(t3: &T, config: &Config) -> Running {
    let projects: BTreeSet<&Path> = config
        .projects
        .values()
        .chain(config.board_projects.values())
        .map(std::path::PathBuf::as_path)
        .collect();
    if projects.is_empty() {
        return Running::default();
    }
    let project_slice: Vec<&Path> = projects.iter().copied().collect();
    if let Some(batch) = t3.running_threads_batch(&project_slice).await {
        return Running {
            threads: batch.threads,
            unread: batch.unread,
            holds: batch.holds,
        };
    }
    let lists = projects.iter().map(|project| t3.running_threads(project));
    let lists = futures_util::future::join_all(lists).await;
    let mut running = Running::default();
    for (project, list) in projects.iter().zip(lists) {
        match list {
            Ok(threads) => running.threads.extend(threads),
            Err(err) => {
                let proj = project.display().to_string();
                let msg = format!("{err:#}");
                running.unread.push(format!("{proj} ({msg})"));
                running.holds.push(board_proto::T3ListHold {
                    project: proj,
                    error: msg,
                });
            }
        }
    }
    running
}

/// The boards that were refused a slot of one kind, oldest first served. Kept in memory:
/// after a restart the boards ask again in the order they are read.
#[derive(Debug, Default)]
pub struct Turns {
    waiting: BTreeMap<BoardSlug, Waiting>,
}

#[derive(Debug, Clone, Copy)]
struct Waiting {
    since: Timestamp,
    asked: Timestamp,
}

impl Turns {
    /// Takes `slug` out of the queue and gives the time it has waited since, if it
    /// waited. A board that still wants a slot and gets none goes back with [`Self::wait`].
    pub fn take(&mut self, slug: &BoardSlug) -> Option<Timestamp> {
        self.waiting.remove(slug).map(|w| w.since)
    }

    /// Whether a board other than `slug` has waited for a slot since before `since`,
    /// `slug`'s own wait, if it waited.
    pub fn another_first(&self, slug: &BoardSlug, since: Option<Timestamp>) -> bool {
        self.waiting
            .iter()
            .any(|(other, w)| other != slug && since.is_none_or(|mine| w.since < mine))
    }

    /// Drops the boards that have not asked since `last`, the reconcile before this one:
    /// a board that no longer wants a slot, or that the device no longer dispatches, must
    /// not hold the others back.
    pub fn keep_asked_since(&mut self, last: Timestamp) {
        self.waiting.retain(|_, w| w.asked >= last);
    }

    /// Records that `slug` was refused a slot at `now`, having waited since `since` if it
    /// waited before. True when its wait starts now.
    pub fn wait(&mut self, slug: &BoardSlug, since: Option<Timestamp>, now: Timestamp) -> bool {
        self.waiting.insert(
            slug.clone(),
            Waiting {
                since: since.unwrap_or(now),
                asked: now,
            },
        );
        since.is_none()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn slug(s: &str) -> BoardSlug {
        s.parse().unwrap()
    }

    fn at(minute: i64) -> Timestamp {
        Timestamp::from_timestamp(1_800_000_000 + minute * 60, 0).unwrap()
    }

    #[test]
    fn the_default_limit_is_one_run_per_four_gib_and_at_least_two() {
        assert_eq!(default_run_limit(Some(16 << 30)), 4);
        // A 16 GiB Linux host reports about 15.5 GiB.
        assert_eq!(default_run_limit(Some(16_303_412 * 1024)), 4);
        assert_eq!(default_run_limit(Some(36 << 30)), 9);
        assert_eq!(default_run_limit(Some(4 << 30)), MIN_RUNS);
        assert_eq!(default_run_limit(Some(0)), MIN_RUNS);
        assert_eq!(default_run_limit(None), FALLBACK_RUNS);
    }

    #[test]
    fn an_unknown_load_names_one_project_and_stays_short() {
        assert_eq!(Running::default().unknown(), None);
        let unread = (0..15).map(|n| format!("/projects/{n} ({})", "e".repeat(400)));
        let running = Running {
            threads: BTreeSet::new(),
            unread: unread.collect(),
            holds: Vec::new(),
        };
        let text = running.unknown().unwrap();
        assert!(text.contains("/projects/0 (eee"), "{text}");
        assert!(text.contains("and of 14 more projects"), "{text}");
        assert!(text.contains("config.toml"), "{text}");
        assert!(text.chars().count() < 450, "{text}");
    }

    #[test]
    fn unknown_preserves_error_suffix_for_long_project_paths() {
        let deep_project = format!(
            "/Users/dev/{}/worktrees/my-deep-project",
            "nested/".repeat(40)
        );
        assert!(deep_project.chars().count() > UNREAD_CHARS);
        let error = "t3 thread list failed: server not running";

        // Both structured `holds` and fallback `unread`-only entries preserve the error suffix.
        let with_holds = Running {
            threads: BTreeSet::new(),
            unread: vec![format!("{deep_project} ({error})")],
            holds: vec![board_proto::T3ListHold {
                project: deep_project.clone(),
                error: error.to_owned(),
            }],
        };
        let without_holds = Running {
            threads: BTreeSet::new(),
            unread: vec![format!("{deep_project} ({error})")],
            holds: Vec::new(),
        };
        for running in [&with_holds, &without_holds] {
            let text = running.unknown().unwrap();
            assert!(text.contains(&format!("({error})")), "{text}");
            assert!(text.contains("my-deep-project"), "{text}");
            assert!(text.contains('…'), "{text}");
            let quoted = text
                .strip_prefix("T3 could not list the running threads of ")
                .unwrap()
                .strip_suffix(
                    " (start T3, or take the project T3 fails for out of config.toml, to end this)",
                )
                .unwrap();
            assert!(quoted.chars().count() <= UNREAD_CHARS, "{quoted}");
        }

        // Project path containing " (" still preserves the error when `holds` is present.
        let paren_project = format!("/Users/dev/{} (v2)/leaf-repo", "sub/".repeat(65));
        assert!(paren_project.chars().count() > UNREAD_CHARS);
        let with_parens = Running {
            threads: BTreeSet::new(),
            unread: vec![format!("{paren_project} ({error})")],
            holds: vec![board_proto::T3ListHold {
                project: paren_project,
                error: error.to_owned(),
            }],
        };
        let text = with_parens.unknown().unwrap();
        assert!(text.contains(&format!("({error})")), "{text}");
        assert!(text.contains("leaf-repo"), "{text}");

        // Multi-byte UTF-8 paths and simultaneous long path + long error stay bounded without panic.
        let unicode_project = format!("/工作区/{}/项目终叶", "目录/".repeat(85));
        assert!(unicode_project.chars().count() > UNREAD_CHARS);
        let long_error = format!("server not running: {}", "x".repeat(300));
        let both_long = Running {
            threads: BTreeSet::new(),
            unread: vec![format!("{unicode_project} ({long_error})")],
            holds: Vec::new(),
        };
        let text = both_long.unknown().unwrap();
        assert!(text.contains("项目终叶"), "{text}");
        assert!(text.contains("(server not running: "), "{text}");
        assert!(text.contains("…)"), "{text}");
        let quoted = text
            .strip_prefix("T3 could not list the running threads of ")
            .unwrap()
            .strip_suffix(
                " (start T3, or take the project T3 fails for out of config.toml, to end this)",
            )
            .unwrap();
        assert!(quoted.chars().count() <= UNREAD_CHARS, "{quoted}");
    }

    #[test]
    fn t3_list_holds_sanitizes_control_chars_caps_length_and_deduplicates() {
        let running = Running {
            threads: BTreeSet::new(),
            unread: Vec::new(),
            holds: vec![
                board_proto::T3ListHold {
                    project: "/work/my app\n".into(),
                    error: "line1\nline2\tboom".into(),
                },
                board_proto::T3ListHold {
                    project: "/work/my app".into(),
                    error: format!("updated\r\n{}", "x".repeat(600)),
                },
            ],
        };
        let holds = running.t3_list_holds();
        assert_eq!(holds.len(), 1);
        assert_eq!(holds[0].project, "/work/my app");
        assert!(!holds[0].error.chars().any(char::is_control));
        assert!(
            holds[0].error.starts_with("updated  xxx"),
            "{}",
            holds[0].error
        );
        assert!(holds[0].error.ends_with('…'));
        assert!(holds[0].error.chars().count() <= HEARTBEAT_HOLD_ERROR_CHARS);

        // Fallback parsing when only `unread` was populated.
        let fallback = Running {
            threads: BTreeSet::new(),
            unread: vec!["/work/legacy (connection refused)".into()],
            holds: Vec::new(),
        };
        assert_eq!(
            fallback.t3_list_holds(),
            vec![board_proto::T3ListHold {
                project: "/work/legacy".into(),
                error: "connection refused".into(),
            }]
        );
    }

    #[test]
    fn workers_leave_one_slot_to_the_judges() {
        assert_eq!(worker_limit(4), 3);
        assert_eq!(worker_limit(2), 1);
        assert_eq!(worker_limit(1), 1);
        assert_eq!(worker_limit(0), 0);
    }

    #[test]
    fn reserve_defaults_to_one_and_lowers_only_bounded_daemon_limits() {
        let mut config = Config::default();
        assert_eq!(reserve(&config), DEFAULT_RESERVE);
        assert_eq!(daemon_limit(4, reserve(&config)), 3);
        assert_eq!(daemon_limit(2, reserve(&config)), 1);
        assert_eq!(daemon_limit(1, reserve(&config)), 0);
        assert_eq!(daemon_limit(usize::MAX, reserve(&config)), usize::MAX);

        config.reserve_runs = Some(0);
        assert_eq!(reserve(&config), 0);
        assert_eq!(daemon_limit(4, reserve(&config)), 4);

        let parsed: Config = toml::from_str("reserve = 2\n").unwrap();
        assert_eq!(parsed.reserve_runs, Some(2));
        assert_eq!(daemon_limit(4, reserve(&parsed)), 2);
    }

    #[test]
    fn mem_total_reads_proc_meminfo() {
        let text = "MemTotal:       16303412 kB\nMemFree:          812340 kB\n";
        assert_eq!(mem_total(text), Some(16_303_412 * 1024));
        assert_eq!(mem_total("MemFree: 1 kB\n"), None);
    }

    #[test]
    fn the_board_that_waited_longest_goes_first() {
        let (a, b) = (slug("alpha"), slug("beta"));
        let mut turns = Turns::default();
        assert!(!turns.another_first(&a, None));
        assert!(turns.wait(&b, None, at(0)));
        // `a` never waited, so `b` goes first; `b` itself is held back by nobody.
        assert!(turns.another_first(&a, None));
        assert!(turns.wait(&a, None, at(1)));
        let since = turns.take(&b);
        assert_eq!(since, Some(at(0)));
        assert!(!turns.another_first(&b, since));
        // Refused again without a start, `b` keeps its place.
        assert!(!turns.wait(&b, since, at(2)));
        let since = turns.take(&a);
        assert!(turns.another_first(&a, since));
        // Once `b` is served, `a` is next.
        turns.take(&b);
        assert!(!turns.another_first(&a, since));
    }

    #[test]
    fn a_board_that_was_served_waits_behind_the_boards_that_asked() {
        let (a, b) = (slug("alpha"), slug("beta"));
        let mut turns = Turns::default();
        turns.wait(&a, None, at(0));
        turns.wait(&b, None, at(1));
        // `a` gets a slot, then is refused for its next task: its wait starts anew.
        assert!(turns.take(&a).is_some());
        assert!(turns.wait(&a, None, at(2)));
        let since = turns.take(&b);
        assert!(!turns.another_first(&b, since));
        turns.wait(&b, since, at(3));
        let since = turns.take(&a);
        assert!(turns.another_first(&a, since));
    }

    #[test]
    fn a_board_that_stopped_asking_loses_its_place() {
        let (a, b) = (slug("alpha"), slug("beta"));
        let mut turns = Turns::default();
        turns.wait(&b, None, at(0));
        // It asked in the last pass: kept.
        turns.keep_asked_since(at(0));
        assert!(turns.another_first(&a, None));
        // It did not ask in the pass after: dropped, with its place.
        turns.keep_asked_since(at(1));
        assert!(!turns.another_first(&a, None));
        assert_eq!(turns.take(&b), None);
    }

    use std::collections::VecDeque;
    use std::sync::Mutex;

    use crate::t3::{ListedThread, NewWorktree, RecentMessages, ThreadInfo};

    type PollAnswer = Box<dyn Fn(&Path) -> Result<Vec<String>, String> + Send + Sync>;

    struct ScriptedT3 {
        answers: Mutex<VecDeque<(Duration, PollAnswer)>>,
        calls: Mutex<usize>,
    }

    impl ScriptedT3 {
        fn new(steps: Vec<(Duration, Result<Vec<&'static str>, &'static str>)>) -> Self {
            let answers = steps
                .into_iter()
                .map(|(delay, res)| {
                    let f: PollAnswer = Box::new(move |_| {
                        res.as_ref()
                            .map(|ids| ids.iter().map(|s| (*s).to_owned()).collect())
                            .map_err(|e| (*e).to_owned())
                    });
                    (delay, f)
                })
                .collect();
            Self {
                answers: Mutex::new(answers),
                calls: Mutex::new(0),
            }
        }

        fn calls(&self) -> usize {
            *self.calls.lock().unwrap()
        }
    }

    impl T3 for ScriptedT3 {
        async fn start_thread(
            &self,
            _: &Path,
            _: &str,
            _: &str,
            _: Option<&NewWorktree>,
            _: Option<&crate::config::ThreadModel>,
        ) -> anyhow::Result<String> {
            unimplemented!()
        }

        async fn send(&self, _: &str, _: &str) -> anyhow::Result<()> {
            unimplemented!()
        }

        async fn interrupt(&self, _: &str) -> anyhow::Result<()> {
            unimplemented!()
        }

        async fn thread_info(&self, _: &str) -> anyhow::Result<Option<ThreadInfo>> {
            unimplemented!()
        }

        async fn recent_messages(&self, _: &str) -> anyhow::Result<Option<RecentMessages>> {
            unimplemented!()
        }

        async fn thread_link(&self, _: &str) -> anyhow::Result<Option<String>> {
            unimplemented!()
        }

        async fn threads_titled(&self, _: &Path, _: &str) -> anyhow::Result<Vec<ListedThread>> {
            unimplemented!()
        }

        async fn running_threads(&self, project: &Path) -> anyhow::Result<Vec<String>> {
            *self.calls.lock().unwrap() += 1;
            let next = self.answers.lock().unwrap().pop_front();
            let Some((delay, f)) = next else {
                return Ok(Vec::new());
            };
            if !delay.is_zero() {
                tokio::time::sleep(delay).await;
            }
            f(project).map_err(|msg| anyhow::anyhow!("{msg}"))
        }
    }

    fn config_with_project() -> Config {
        Config {
            device: Some("air".parse().unwrap()),
            projects: BTreeMap::from([(
                "github.com/syz51/agent-board".into(),
                PathBuf::from("/p/a"),
            )]),
            ..Default::default()
        }
    }

    #[tokio::test(start_paused = true)]
    async fn wait_for_slot_succeeds_immediately_including_at_daemon_reserved_ceiling() {
        let config = config_with_project();
        // Device limit 4 with default reserve 1 -> daemon caps itself at 3, leaving the 4th
        // slot free for an owner launch (agent-board-636). wait_for_slot must return ready
        // immediately at 3 running turns, matching hook/launch.rs.
        assert_eq!(daemon_limit(4, reserve(&config)), 3);
        let t3 = ScriptedT3::new(vec![(Duration::ZERO, Ok(vec!["t1", "t2", "t3"]))]);
        let ready = wait_for_slot(
            &t3,
            &config,
            4,
            WaitOptions {
                slots: 1,
                timeout: Duration::from_secs(30),
                poll: Duration::from_secs(5),
                count_budget: COUNT_BUDGET,
            },
        )
        .await
        .unwrap();
        assert_eq!(
            ready,
            WaitReady {
                device: Some("air".into()),
                running: 3,
                limit: 4,
                slots: 1,
                free: 1,
                waited_secs: 0,
            }
        );
        assert_eq!(t3.calls(), 1);
        assert!(
            ready
                .summary()
                .contains("device air has 1 free agent-turn slot")
        );
    }

    #[tokio::test(start_paused = true)]
    async fn wait_for_slot_polls_until_enough_slots_free() {
        let config = config_with_project();
        let t3 = ScriptedT3::new(vec![
            (Duration::ZERO, Ok(vec!["t1", "t2", "t3", "t4"])),
            (Duration::ZERO, Ok(vec!["t1", "t2", "t3"])), // only 1 free, need 2
            (Duration::ZERO, Ok(vec!["t1", "t2"])),       // 2 free -> ready
        ]);
        let ready = wait_for_slot(
            &t3,
            &config,
            4,
            WaitOptions {
                slots: 2,
                timeout: Duration::from_secs(30),
                poll: Duration::from_secs(5),
                count_budget: COUNT_BUDGET,
            },
        )
        .await
        .unwrap();
        assert_eq!(ready.running, 2);
        assert_eq!(ready.free, 2);
        assert_eq!(ready.slots, 2);
        assert_eq!(ready.waited_secs, 10);
        assert_eq!(t3.calls(), 3);
    }

    #[tokio::test(start_paused = true)]
    async fn wait_for_slot_times_out_when_device_stays_full_or_timeout_is_zero() {
        let config = config_with_project();
        // Zero timeout checks once without sleeping and fails when full.
        let t3 = ScriptedT3::new(vec![(Duration::ZERO, Ok(vec!["t1", "t2"]))]);
        let err = wait_for_slot(
            &t3,
            &config,
            2,
            WaitOptions {
                slots: 1,
                timeout: Duration::ZERO,
                poll: Duration::from_secs(5),
                count_budget: COUNT_BUDGET,
            },
        )
        .await
        .unwrap_err();
        assert_eq!(t3.calls(), 1);
        let msg = err.to_string();
        assert!(msg.contains("timed out after 0s"), "{msg}");
        assert!(
            msg.contains("still has 2 of 2 agent turns running"),
            "{msg}"
        );

        // Nonzero timeout polls until deadline and fails when still full without overshooting.
        let started = Instant::now();
        let t3 = ScriptedT3::new(vec![
            (Duration::ZERO, Ok(vec!["t1", "t2"])),
            (Duration::ZERO, Ok(vec!["t1", "t2"])),
        ]);
        let err = wait_for_slot(
            &t3,
            &config,
            2,
            WaitOptions {
                slots: 1,
                timeout: Duration::from_secs(10),
                poll: Duration::from_secs(5),
                count_budget: COUNT_BUDGET,
            },
        )
        .await
        .unwrap_err();
        assert_eq!(t3.calls(), 2);
        assert_eq!(started.elapsed(), Duration::from_secs(10));
        let msg = err.to_string();
        assert!(msg.contains("timed out after 10s"), "{msg}");
        assert!(
            msg.contains("still has 2 of 2 agent turns running"),
            "{msg}"
        );
        assert!(msg.contains("do the work in this thread"), "{msg}");
    }

    #[tokio::test(start_paused = true)]
    async fn wait_for_slot_never_overshoots_timeout_or_panics_on_huge_timeout() {
        let config = config_with_project();
        // Poll 1 finishes fast while full (2/2); poll 2 hangs forever. Wait must exit right at
        // the 3s deadline with last_running reset to 0 (no stale "at least 2 of 2" claim).
        let started = Instant::now();
        let t3 = ScriptedT3::new(vec![
            (Duration::from_millis(50), Ok(vec!["t1", "t2"])),
            (Duration::from_secs(60), Ok(vec![])),
        ]);
        let err = wait_for_slot(
            &t3,
            &config,
            2,
            WaitOptions {
                slots: 1,
                timeout: Duration::from_secs(3),
                poll: Duration::from_secs(5),
                count_budget: COUNT_BUDGET,
            },
        )
        .await
        .unwrap_err();
        assert_eq!(started.elapsed(), Duration::from_secs(3));
        let msg = err.to_string();
        assert!(msg.contains("could not count agent turns"), "{msg}");
        assert!(!msg.contains("at least 2"), "{msg}");
        assert!(msg.contains("check that T3 is running"), "{msg}");

        // Huge Duration::MAX timeout does not panic on Instant addition.
        let t3 = ScriptedT3::new(vec![(Duration::ZERO, Ok(vec!["t1"]))]);
        let ready = wait_for_slot(
            &t3,
            &config,
            2,
            WaitOptions {
                slots: 1,
                timeout: Duration::MAX,
                poll: Duration::from_secs(5),
                count_budget: COUNT_BUDGET,
            },
        )
        .await
        .unwrap();
        assert_eq!(ready.free, 1);
    }

    #[tokio::test(start_paused = true)]
    async fn wait_for_slot_rejects_impossible_slot_count_without_polling() {
        let config = config_with_project();
        let t3 = ScriptedT3::new(vec![]);
        let err = wait_for_slot(
            &t3,
            &config,
            2,
            WaitOptions {
                slots: 3,
                timeout: Duration::from_secs(30),
                poll: Duration::from_secs(5),
                count_budget: COUNT_BUDGET,
            },
        )
        .await
        .unwrap_err();
        assert_eq!(t3.calls(), 0);
        assert_eq!(err, WaitError::Impossible { slots: 3, limit: 2 });
        assert!(err.to_string().contains("exceeds this device's limit of 2"));
    }

    #[tokio::test(start_paused = true)]
    async fn wait_for_slot_waits_through_transient_t3_error_and_reports_persistent_failure() {
        let config = config_with_project();
        // Transient T3 error on poll 1 does not falsely succeed as 0 running; poll 2 succeeds.
        let t3 = ScriptedT3::new(vec![
            (Duration::ZERO, Err("server restarting")),
            (Duration::ZERO, Ok(vec!["t1"])),
        ]);
        let ready = wait_for_slot(
            &t3,
            &config,
            2,
            WaitOptions {
                slots: 1,
                timeout: Duration::from_secs(10),
                poll: Duration::from_secs(5),
                count_budget: COUNT_BUDGET,
            },
        )
        .await
        .unwrap();
        assert_eq!(ready.running, 1);
        assert_eq!(t3.calls(), 2);

        // Persistent T3 hang times out at the deadline with the unknown cause.
        let t3 = ScriptedT3::new(vec![(Duration::from_secs(60), Ok(vec![]))]);
        let err = wait_for_slot(
            &t3,
            &config,
            2,
            WaitOptions {
                slots: 1,
                timeout: Duration::from_secs(3),
                poll: Duration::from_secs(5),
                count_budget: COUNT_BUDGET,
            },
        )
        .await
        .unwrap_err();
        let msg = err.to_string();
        assert!(msg.contains("timed out after 3s"), "{msg}");
        assert!(msg.contains("T3 listed no threads within"), "{msg}");
    }

    #[tokio::test(start_paused = true)]
    async fn wait_for_slot_preserves_last_observation_on_near_deadline_polls() {
        let config = config_with_project();

        // Sub-floor remaining budget (5ms, matching the CI near-deadline flake): after poll 1
        // reports 2/2 and the poll sleep leaves only 5ms, wait_for_slot skips starting a doomed
        // final probe, sleeps until the deadline, and preserves the 2/2 full-capacity error.
        let started = Instant::now();
        let t3 = ScriptedT3::new(vec![
            (Duration::from_millis(495), Ok(vec!["t1", "t2"])),
            (Duration::from_millis(10), Ok(vec!["t1", "t2"])),
        ]);
        let err = wait_for_slot(
            &t3,
            &config,
            2,
            WaitOptions {
                slots: 1,
                timeout: Duration::from_secs(1),
                poll: Duration::from_millis(500),
                count_budget: COUNT_BUDGET,
            },
        )
        .await
        .unwrap_err();
        assert_eq!(t3.calls(), 1);
        assert_eq!(started.elapsed(), Duration::from_secs(1));
        let msg = err.to_string();
        assert!(msg.contains("timed out after 1s"), "{msg}");
        assert!(
            msg.contains("still has 2 of 2 agent turns running"),
            "{msg}"
        );
        assert!(!msg.contains("T3 listed no threads within"), "{msg}");

        // Deadline-truncated final probe above the skip floor (300ms remaining, < 1s and <
        // count_budget): poll 2 starts, hits the overall 1s deadline while T3 is slow, and
        // preserves poll 1's valid 2/2 count instead of blaming T3.
        let started = Instant::now();
        let t3 = ScriptedT3::new(vec![
            (Duration::from_millis(200), Ok(vec!["t1", "t2"])),
            (Duration::from_millis(400), Ok(vec!["t1", "t2"])),
        ]);
        let err = wait_for_slot(
            &t3,
            &config,
            2,
            WaitOptions {
                slots: 1,
                timeout: Duration::from_secs(1),
                poll: Duration::from_millis(500),
                count_budget: COUNT_BUDGET,
            },
        )
        .await
        .unwrap_err();
        assert_eq!(t3.calls(), 2);
        assert_eq!(started.elapsed(), Duration::from_secs(1));
        let msg = err.to_string();
        assert!(msg.contains("timed out after 1s"), "{msg}");
        assert!(
            msg.contains("still has 2 of 2 agent turns running"),
            "{msg}"
        );
        assert!(!msg.contains("T3 listed no threads within"), "{msg}");

        // A near-deadline probe above the skip floor still runs and succeeds if a slot frees.
        let t3 = ScriptedT3::new(vec![
            (Duration::from_millis(200), Ok(vec!["t1", "t2"])),
            (Duration::from_millis(50), Ok(vec!["t1"])),
        ]);
        let ready = wait_for_slot(
            &t3,
            &config,
            2,
            WaitOptions {
                slots: 1,
                timeout: Duration::from_secs(1),
                poll: Duration::from_millis(500),
                count_budget: COUNT_BUDGET,
            },
        )
        .await
        .unwrap();
        assert_eq!(t3.calls(), 2);
        assert_eq!(ready.free, 1);

        // Exhausting a full custom count_budget (< 1s) still reports a T3 timeout.
        let t3 = ScriptedT3::new(vec![
            (Duration::from_millis(10), Ok(vec!["t1", "t2"])),
            (Duration::from_secs(10), Ok(vec![])),
            (Duration::from_secs(10), Ok(vec![])),
        ]);
        let err = wait_for_slot(
            &t3,
            &config,
            2,
            WaitOptions {
                slots: 1,
                timeout: Duration::from_secs(2),
                poll: Duration::from_millis(500),
                count_budget: Duration::from_millis(250),
            },
        )
        .await
        .unwrap_err();
        let msg = err.to_string();
        assert!(msg.contains("could not count agent turns"), "{msg}");
        assert!(msg.contains("T3 listed no threads within 250ms"), "{msg}");
    }

    #[test]
    fn weighted_capacity_capabilities_runners_and_repos_defaults_and_overrides() {
        let mut config = Config::default();
        assert_eq!(default_weight_units(Some(16 << 30)), 8);
        assert_eq!(default_weight_units(Some(48 << 30)), 24);
        assert_eq!(default_weight_units(None), 8);
        assert_eq!(effective_weight_units(&config, Some(4), None), 8);
        assert_eq!(reserve_units(&config), 2);
        assert_eq!(host_mem_gib(Some(16_303_412 * 1024)), Some(16));
        assert_eq!(host_mem_gib(Some(48 << 30)), Some(48));

        // runs_at_once derives weight_units = runs_at_once * 2 when weight_units is unset.
        config.runs_at_once = std::num::NonZeroU32::new(6);
        assert_eq!(effective_weight_units(&config, Some(4), None), 12);
        // Explicit weight_units wins over runs_at_once.
        config.weight_units = Some(10);
        assert_eq!(effective_weight_units(&config, Some(4), None), 10);

        // Capabilities include auto-detected os/arch plus deduped configured tags,
        // stripping unimplemented `git:cloneable` (`agent-board-889`) and foreign `device:*`.
        config.capabilities = vec![
            "git:cloneable".into(),
            "tool:xcode".into(),
            "git:cloneable".into(),
            "device:other-host".into(),
            format!("os:{}", host_os()),
        ];
        let caps = effective_capabilities(&config);
        assert_eq!(caps[0], format!("os:{}", host_os()));
        assert_eq!(caps[1], format!("arch:{}", host_arch()));
        assert_eq!(caps.len(), 3);
        assert!(!caps.contains(&"git:cloneable".to_owned()));
        assert!(!caps.contains(&"device:other-host".to_owned()));
        assert!(caps.contains(&"tool:xcode".to_owned()));

        // When `config.device` is configured, `device:<name>` is automatically advertised
        // and deduplicated, while foreign `device:*` tags remain stripped.
        config.device = Some("laptop-pro".parse().unwrap());
        config.capabilities.push("device:laptop-pro".into());
        let with_device = effective_capabilities(&config);
        assert_eq!(with_device[0], format!("os:{}", host_os()));
        assert_eq!(with_device[1], format!("arch:{}", host_arch()));
        assert_eq!(with_device[2], "device:laptop-pro");
        assert_eq!(
            with_device
                .iter()
                .filter(|c| c.as_str() == "device:laptop-pro")
                .count(),
            1
        );
        assert!(!with_device.contains(&"device:other-host".to_owned()));
        config.device = None;

        // Runners and protocol features default cleanly and honor overrides while
        // intersecting `config.runners` with registered runners + `"deterministic"`.
        assert_eq!(effective_runners(&config, "t3"), vec!["t3"]);
        assert_eq!(
            advertised_runners(&config, &["acp".into(), "t3".into()]),
            vec!["acp", "t3", "deterministic"]
        );
        assert_eq!(
            claim_runners(&config, &["t3".into()]),
            vec!["t3", "deterministic"]
        );
        config.runners = vec!["acp".into(), "t3".into(), "acp".into()];
        assert_eq!(effective_runners(&config, "t3"), vec!["acp", "t3"]);
        assert_eq!(
            advertised_runners(&config, &["t3".into()]),
            vec!["t3", "deterministic"]
        );
        assert_eq!(
            claim_runners(&config, &["t3".into()]),
            vec!["t3", "deterministic"]
        );
        assert_eq!(
            advertised_runners(&config, &["acp".into(), "t3".into()]),
            vec!["acp", "t3", "deterministic"]
        );
        assert_eq!(
            claim_runners(&config, &["acp".into(), "t3".into()]),
            vec!["acp", "t3", "deterministic"]
        );
        config.runners = vec!["t3".into(), "acp".into(), "deterministic".into()];
        assert_eq!(
            advertised_runners(&config, &["acp".into(), "t3".into()]),
            vec!["t3", "acp", "deterministic"]
        );
        assert_eq!(
            claim_runners(&config, &["acp".into(), "t3".into()]),
            vec!["t3", "acp", "deterministic"]
        );

        assert_eq!(
            effective_protocol_features(&config),
            vec!["v1-json", "sse-v1", "run-events-v1", "device-rpc-v1"]
        );
        config.protocol_features = vec![
            "v1-json".into(),
            GIT_CLONE_ON_DEMAND_FEATURE.into(),
            "run-events-v1".into(),
        ];
        assert_eq!(
            effective_protocol_features(&config),
            vec!["v1-json", "run-events-v1"]
        );

        // Repos normalize keys from [projects].
        config.projects.insert(
            "https://github.com/Org/Agent-Board.git".into(),
            PathBuf::from("/src/ab"),
        );
        config.projects.insert(
            "github.com/org/agent-board".into(),
            PathBuf::from("/src/ab2"),
        );
        config
            .projects
            .insert("local-alias-without-host".into(), PathBuf::from("/src/loc"));
        assert_eq!(
            configured_repos(&config),
            vec!["github.com/org/agent-board"]
        );

        // Judge weights: review=2, verdict/triage/goal=1.
        assert_eq!(cost_units_for_judge(JudgeKind::Review), 2);
        assert_eq!(cost_units_for_judge(JudgeKind::Verdict), 1);
        assert_eq!(cost_units_for_judge(JudgeKind::Triage), 1);
        assert_eq!(cost_units_for_judge(JudgeKind::Goal), 1);
    }

    #[test]
    fn advertised_and_claim_runners_align_filter_unregistered_and_emit_no_warns() {
        use crate::daemon::reachability::test_capture::LogCapture;
        use tracing::Level;

        let (capture, subscriber) = LogCapture::new();
        tracing::subscriber::with_default(subscriber, || {
            // Partial overlap: unregistered "t3" is omitted from both heartbeat and claim.
            let cfg = Config {
                runners: vec!["acp".into(), " t3 ".into(), "t3".into(), String::new()],
                ..Default::default()
            };
            let registered = vec!["acp".to_owned()];
            assert_eq!(
                advertised_runners(&cfg, &registered),
                vec!["acp", "deterministic"]
            );
            assert_eq!(
                claim_runners(&cfg, &registered),
                vec!["acp", "deterministic"]
            );
            assert_eq!(unregistered_runners(&cfg, &registered), vec!["t3"]);

            // No overlap: falls back to registered + "deterministic" on both paths.
            let all_unregistered = Config {
                runners: vec!["t3".into(), "bogus".into()],
                ..Default::default()
            };
            assert_eq!(
                advertised_runners(&all_unregistered, &registered),
                vec!["acp", "deterministic"]
            );
            assert_eq!(
                claim_runners(&all_unregistered, &registered),
                vec!["acp", "deterministic"]
            );
            assert_eq!(
                unregistered_runners(&all_unregistered, &registered),
                vec!["t3", "bogus"]
            );

            // No overlap and empty registry: still advertises and claims "deterministic".
            assert_eq!(
                advertised_runners(&all_unregistered, &[]),
                vec!["deterministic"]
            );
            assert_eq!(claim_runners(&all_unregistered, &[]), vec!["deterministic"]);

            // Explicit deterministic-only config does not re-add registered LLM runners.
            let det_only = Config {
                runners: vec!["deterministic".into()],
                ..Default::default()
            };
            assert_eq!(
                advertised_runners(&det_only, &registered),
                vec!["deterministic"]
            );
            assert_eq!(claim_runners(&det_only, &registered), vec!["deterministic"]);
            assert!(unregistered_runners(&det_only, &registered).is_empty());

            // Repeated calls remain pure and emit zero WARN logs.
            for _ in 0..5 {
                let _ = advertised_runners(&cfg, &registered);
                let _ = claim_runners(&cfg, &registered);
            }
        });
        assert_eq!(
            capture.count_level(Level::WARN),
            0,
            "pure runner helpers must not emit per-call WARNs: {:?}",
            capture.messages_at(Level::WARN)
        );
    }

    #[test]
    fn upgrade_conf_capability_matches_deploy_script_path_and_deduplicates() {
        use std::ffi::OsStr;

        assert_eq!(
            upgrade_conf_path_from(Some(OsStr::new("/xdg/cfg")), Some(OsStr::new("/home/u"))),
            Some(PathBuf::from("/xdg/cfg/agent-board/upgrade.conf"))
        );
        assert_eq!(
            upgrade_conf_path_from(Some(OsStr::new("")), Some(OsStr::new("/home/u"))),
            Some(PathBuf::from("/home/u/.config/agent-board/upgrade.conf"))
        );
        assert_eq!(
            upgrade_conf_path_from(None, Some(OsStr::new("/home/u"))),
            Some(PathBuf::from("/home/u/.config/agent-board/upgrade.conf"))
        );
        assert_eq!(upgrade_conf_path_from(None, None), None);

        let mut cfg = Config {
            capabilities: vec!["git:cloneable".into()],
            ..Default::default()
        };
        let without = effective_capabilities_with_upgrade_conf(&cfg, false);
        assert!(!without.contains(&UPGRADE_CONF_CAPABILITY.to_owned()));

        let with = effective_capabilities_with_upgrade_conf(&cfg, true);
        assert!(with.contains(&UPGRADE_CONF_CAPABILITY.to_owned()));

        // Deduplicates when already explicitly listed in config.capabilities.
        cfg.capabilities.push(UPGRADE_CONF_CAPABILITY.into());
        let deduped = effective_capabilities_with_upgrade_conf(&cfg, true);
        assert_eq!(
            deduped
                .iter()
                .filter(|c| c.as_str() == UPGRADE_CONF_CAPABILITY)
                .count(),
            1
        );
    }

    #[test]
    fn t3_fallback_active_respects_acp_only_and_live_server_state() {
        use std::ffi::OsStr;

        let dir = tempfile::tempdir().unwrap();
        let base = dir.path();
        let live_pid = |pid: u32| pid == 4242;
        let dead_pid = |_: u32| false;

        // Default config without t3_bin, env, or live server -> false (zero T3 subprocesses).
        let cfg = Config::default();
        assert!(!t3_fallback_active_with(
            &cfg,
            None,
            None,
            Some(base),
            &live_pid
        ));

        // Live server-runtime.json enables fallback on default config.
        let runtime_path = t3_mcp::runtime_state_path_for(base);
        std::fs::create_dir_all(runtime_path.parent().unwrap()).unwrap();
        std::fs::write(
            &runtime_path,
            r#"{"version":1,"pid":4242,"port":3773,"origin":"http://127.0.0.1:3773"}"#,
        )
        .unwrap();
        assert!(t3_fallback_active_with(
            &cfg,
            None,
            None,
            Some(base),
            &live_pid
        ));
        // Dead server PID -> false.
        assert!(!t3_fallback_active_with(
            &cfg,
            None,
            None,
            Some(base),
            &dead_pid
        ));

        // Explicit [interactive_host] kind = "none" disables T3 fallback even when runners is
        // default and server/t3_bin/env all exist.
        let interactive_none = Config {
            interactive_host: Some(crate::config::InteractiveHostConfig {
                kind: crate::config::InteractiveHostKind::None,
                ..Default::default()
            }),
            t3_bin: Some(PathBuf::from("/usr/local/bin/t3")),
            ..Default::default()
        };
        assert!(!t3_fallback_active_with(
            &interactive_none,
            Some(OsStr::new("/usr/local/bin/t3")),
            Some(OsStr::new("thr-1")),
            Some(base),
            &live_pid
        ));

        // Explicit ACP-only runners = ["acp"] disables T3 fallback even when server/t3_bin/env exist.
        let acp_only = Config {
            runners: vec!["acp".into()],
            t3_bin: Some(PathBuf::from("/usr/local/bin/t3")),
            ..Default::default()
        };
        assert!(!t3_fallback_active_with(
            &acp_only,
            Some(OsStr::new("/usr/local/bin/t3")),
            Some(OsStr::new("thr-1")),
            Some(base),
            &live_pid
        ));

        // Explicit t3_bin, T3CODE_CLI_PATH, or T3CODE_THREAD_ID enables fallback when runners permit t3.
        let with_t3_bin = Config {
            t3_bin: Some(PathBuf::from("/custom/t3")),
            ..Default::default()
        };
        assert!(t3_fallback_active_with(
            &with_t3_bin,
            None,
            None,
            None,
            &dead_pid
        ));
        assert!(t3_fallback_active_with(
            &cfg,
            Some(OsStr::new("/env/t3")),
            None,
            None,
            &dead_pid
        ));
        assert!(t3_fallback_active_with(
            &cfg,
            None,
            Some(OsStr::new("thr-1")),
            None,
            &dead_pid
        ));
    }

    #[tokio::test(start_paused = true)]
    async fn wait_for_slot_in_home_reads_daemon_db_without_calling_t3_and_handles_corrupt_and_fallback()
     {
        use crate::local_db::{LocalDb, ResourceEntry, ResourceOrigin};

        let dir = tempfile::tempdir().unwrap();
        let home = Home::at(dir.path().to_path_buf());
        let now = at(100);

        // 1. With daemon.db present (even when t3_bin is set), wait_for_slot_in_home reads
        //    daemon.db directly with ZERO t3 calls.
        let db = LocalDb::open_for_home(&home).unwrap();
        for i in 1..=2 {
            db.upsert_resource(&ResourceEntry {
                entry_id: format!("worker:factory-{i}"),
                origin: ResourceOrigin::Managed,
                agent_id: Some(format!("antigravity:run-{i}")),
                run_id: Some(format!("run-{i}")),
                cost_units: STANDARD_RUN_UNITS,
                updated_at: now,
            })
            .unwrap();
        }
        let mut config = config_with_project();
        config.t3_bin = Some(PathBuf::from("/nonexistent/t3"));
        let t3 = ScriptedT3::new(vec![(Duration::ZERO, Err("t3 must not be called"))]);

        // Full (2 of 2): times out without calling t3.
        let err = wait_for_slot_in_home_with_t3(
            &home,
            &t3,
            &config,
            2,
            WaitOptions {
                slots: 1,
                timeout: Duration::ZERO,
                poll: Duration::from_secs(5),
                count_budget: COUNT_BUDGET,
            },
            || now,
        )
        .await
        .unwrap_err();
        assert_eq!(t3.calls(), 0, "daemon.db present must never invoke t3");
        assert!(
            err.to_string()
                .contains("still has 2 of 2 agent turns running"),
            "{err}"
        );

        // Remove one run -> ready immediately with 0 t3 calls.
        db.remove_resource("worker:factory-2").unwrap();
        let ready = wait_for_slot_in_home_with_t3(
            &home,
            &t3,
            &config,
            2,
            WaitOptions {
                slots: 1,
                timeout: Duration::from_secs(10),
                poll: Duration::from_secs(5),
                count_budget: COUNT_BUDGET,
            },
            || now,
        )
        .await
        .unwrap();
        assert_eq!(t3.calls(), 0);
        assert_eq!(ready.running, 1);
        assert_eq!(ready.free, 1);

        // 2. Corrupt daemon.db fails closed with daemon.db hint (not blaming T3) and 0 t3 calls.
        drop(db);
        std::fs::write(LocalDb::path_for(&home), b"corrupt-db").unwrap();
        let err = wait_for_slot_in_home_with_t3(
            &home,
            &t3,
            &config,
            2,
            WaitOptions {
                slots: 1,
                timeout: Duration::ZERO,
                poll: Duration::from_secs(5),
                count_budget: COUNT_BUDGET,
            },
            || now,
        )
        .await
        .unwrap_err();
        assert_eq!(t3.calls(), 0, "corrupt daemon.db must not silently run t3");
        let msg = err.to_string();
        assert!(msg.contains("daemon.db"), "{msg}");
        assert!(msg.contains("board watch"), "{msg}");
        assert!(!msg.contains("check that T3 is running"), "{msg}");

        // 3. Missing daemon.db on ACP-only config -> ready with 0 running and 0 t3 calls.
        std::fs::remove_file(LocalDb::path_for(&home)).unwrap();
        let mut acp_cfg = config_with_project();
        acp_cfg.runners = vec!["acp".into()];
        acp_cfg.t3_bin = Some(PathBuf::from("/nonexistent/t3"));
        let ready = wait_for_slot_in_home_with_t3(
            &home,
            &t3,
            &acp_cfg,
            2,
            WaitOptions {
                slots: 1,
                timeout: Duration::ZERO,
                poll: Duration::from_secs(5),
                count_budget: COUNT_BUDGET,
            },
            || now,
        )
        .await
        .unwrap();
        assert_eq!(t3.calls(), 0);
        assert_eq!(ready.running, 0);
        assert_eq!(ready.free, 2);

        // 4. Missing daemon.db with T3 explicitly configured -> falls back to T3.
        let t3_fallback = ScriptedT3::new(vec![(Duration::ZERO, Ok(vec!["thr-1"]))]);
        let ready = wait_for_slot_in_home_with_t3(
            &home,
            &t3_fallback,
            &config,
            2,
            WaitOptions {
                slots: 1,
                timeout: Duration::ZERO,
                poll: Duration::from_secs(5),
                count_budget: COUNT_BUDGET,
            },
            || now,
        )
        .await
        .unwrap();
        assert_eq!(t3_fallback.calls(), 1);
        assert_eq!(ready.running, 1);
        assert_eq!(ready.free, 1);
    }
}
