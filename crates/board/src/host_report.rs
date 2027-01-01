//! Opt-in host health and scheduled-job collectors (`board report-host` and periodic
//! `board watch` background reporting).
//!
//! Everything here is generic and config-driven (`[telemetry]` and `[schedules]` in
//! `config.toml` or a standalone `--config` TOML file). Secrets are redacted at the
//! collector edge before any snippet leaves the host.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use board_proto::{
    ContainerStatus, DeviceName, HostHealthReport, HostNetworkStatus, HostResources,
    PostHostSchedules, SCHEDULE_COMMAND_CHARS_MAX, SCHEDULE_ERROR_BYTES_MAX, ScheduleCategory,
    ScheduleSource, ScheduleState, ScheduledJobReport, ServiceState, ServiceStatus, Timestamp,
};
use chrono::{DateTime, Datelike as _, Local, TimeDelta, TimeZone, Timelike as _, Utc};
use futures_util::stream::{self, StreamExt as _};
use rusqlite::{Connection, OpenFlags};
use serde::{Deserialize, Serialize};
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tracing::instrument::WithSubscriber as _;

use crate::client::{Client, is_endpoint_unsupported, is_transient_unavailable};
use crate::config::{Config, Home, SchedulesConfig, TelemetryConfig};
use crate::daemon::Shutdown;
use crate::daemon::reachability::{ReachabilityLoop, ServerReachability, format_compact_duration};
use crate::runner::Clock;

/// Default per-command timeout for external host probes (`docker`, `tailscale`, `systemctl`,
/// `launchctl`, `plutil`, `df`, `sysctl`, `vm_stat`, `crontab`, `journalctl`, and
/// user-configured `version_probes`). Leaves comfortable headroom inside the 8s
/// `host.report_now` (`POST /v1/health/refresh`) RPC deadline.
const PROBE_CMD_TIMEOUT: Duration = Duration::from_secs(4);

/// Default initial backoff after the first periodic `tailscale status --json` timeout (1 minute).
const TAILSCALE_TIMEOUT_INITIAL_BACKOFF: Duration = Duration::from_secs(60);

/// Default maximum backoff for consecutive periodic `tailscale status --json` timeouts (15 minutes).
const TAILSCALE_TIMEOUT_MAX_BACKOFF: Duration = Duration::from_secs(15 * 60);

/// Default minimum interval between periodic `tailscale status --json` timeout summary `WARN` logs
/// (15 minutes), matching `UNREACHABLE_SUMMARY_EVERY`.
const TAILSCALE_TIMEOUT_SUMMARY_EVERY: Duration = Duration::from_secs(15 * 60);

const TAILSCALE_PROBE_ARGS: &[&str] = &["status", "--json"];
const TAILSCALE_MACOS_APP_BIN: &str = "/Applications/Tailscale.app/Contents/MacOS/Tailscale";
const DEFAULT_TAILSCALE_CANDIDATES: &[(&str, &[&str])] = &[
    ("tailscale", TAILSCALE_PROBE_ARGS),
    (TAILSCALE_MACOS_APP_BIN, TAILSCALE_PROBE_ARGS),
];

/// Maximum time to wait for a `SIGKILL`'d probe child to be reaped before falling back to
/// Tokio's background `kill_on_drop` reaper.
const PROBE_REAP_GRACE: Duration = Duration::from_secs(1);

/// Maximum concurrent subprocess probes inside a single collector (e.g. `version_probes`,
/// LaunchAgent plists, launchd services, or failing systemd unit journal tails).
const PROBE_CONCURRENCY: usize = 8;

/// Built-in Linux OS maintenance timer prefixes classified as [`ScheduleCategory::Os`].
const DEFAULT_OS_TIMER_PREFIXES: &[&str] = &[
    "apt-daily",
    "dpkg-db-backup",
    "e2scrub_all",
    "fstrim",
    "fwupd",
    "logrotate",
    "man-db",
    "motd-news",
    "phpsessionclean",
    "plocate-updatedb",
    "shadow",
    "sysstat",
    "systemd-tmpfiles",
    "ua-timer",
    "ubuntu-advantage",
    "unattended-upgrades",
    "update-notifier",
];

/// Standalone TOML config file accepted by `board report-host --config <path>`.
/// Inherits `server`, `device`, and token from `$BOARD_HOME` when omitted.
#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HostReportFileConfig {
    pub server: Option<String>,
    pub device: Option<DeviceName>,
    pub token_file: Option<PathBuf>,
    #[serde(default)]
    pub telemetry: Option<TelemetryConfig>,
    #[serde(default)]
    pub schedules: Option<SchedulesConfig>,
}

/// Collected payload from one host inspection pass.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CollectedHostReport {
    pub health: HostHealthReport,
    pub schedules: Vec<PostHostSchedules>,
}

/// Result of pushing a collected report to the board server.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReportPushSummary {
    pub host: DeviceName,
    pub collector: String,
    pub health_pushed: bool,
    pub schedule_sources: Vec<String>,
    pub total_jobs: usize,
}

/// Whether periodic reporting is enabled in `config`.
pub fn is_enabled(config: &Config) -> bool {
    config.telemetry.as_ref().is_some_and(|t| t.enabled)
        || config.schedules.as_ref().is_some_and(|s| s.enabled)
}

/// Loads a standalone `--config` TOML file.
pub fn load_file_config(path: &Path) -> Result<HostReportFileConfig> {
    let text = std::fs::read_to_string(path)
        .with_context(|| format!("reading host-report config {}", path.display()))?;
    toml::from_str(&text).with_context(|| format!("parsing host-report config {}", path.display()))
}

/// Collects host health and schedules according to `telemetry` and `schedules` configs.
/// Independent subprocess probes run concurrently via async [`tokio::process::Command`]
/// tasks with bounded per-command timeouts and `kill_on_drop(true)`.
pub async fn collect(
    telemetry: Option<&TelemetryConfig>,
    schedules: Option<&SchedulesConfig>,
    now: Timestamp,
) -> CollectedHostReport {
    collect_with_timeout(telemetry, schedules, now, PROBE_CMD_TIMEOUT).await
}

async fn collect_with_timeout(
    telemetry: Option<&TelemetryConfig>,
    schedules: Option<&SchedulesConfig>,
    now: Timestamp,
    cmd_timeout: Duration,
) -> CollectedHostReport {
    collect_with_options(telemetry, schedules, now, cmd_timeout, None).await
}

async fn collect_with_options(
    telemetry: Option<&TelemetryConfig>,
    schedules: Option<&SchedulesConfig>,
    now: Timestamp,
    cmd_timeout: Duration,
    tailscale_runtime: Option<TailscaleProbeRuntime<'_>>,
) -> CollectedHostReport {
    let tel = telemetry.cloned().unwrap_or_default();
    let active_schedules = schedules.filter(|sc| sc.enabled);

    let uptime_fut = collect_uptime_secs(now, cmd_timeout);
    let resources_fut = async {
        if tel.resources {
            collect_host_resources(tel.cpu_cap_slice.as_deref(), cmd_timeout).await
        } else {
            None
        }
    };
    let network_fut = async {
        if tel.tailscale {
            collect_tailscale_status_with_runtime(cmd_timeout, tailscale_runtime).await
        } else {
            None
        }
    };
    let versions_fut = collect_versions(&tel.version_probes, cmd_timeout);
    let containers_fut = async {
        if tel.docker {
            collect_docker_containers(cmd_timeout).await
        } else {
            Vec::new()
        }
    };
    let services_fut = collect_services(&tel, now, cmd_timeout);

    let launchd_fut = async {
        match active_schedules.filter(|sc| sc.launchd) {
            Some(sc) => Some(collect_launchd_schedules(sc, now, cmd_timeout).await),
            None => None,
        }
    };
    let systemd_fut = async {
        match active_schedules {
            Some(sc) => {
                collect_systemd_schedule_jobs_with_bins("systemctl", "journalctl", sc, cmd_timeout)
                    .await
            }
            None => None,
        }
    };
    let cron_fut = async {
        match active_schedules.filter(|sc| sc.crontab) {
            Some(sc) => Some(collect_crontab_schedules(sc, cmd_timeout).await),
            None => None,
        }
    };
    let t3_fut = async {
        let sc = active_schedules?;
        let db_path = sc.t3_state_db.clone()?;
        let sc_owned = sc.clone();
        match tokio::task::spawn_blocking(move || collect_t3_schedules(&db_path, &sc_owned)).await {
            Ok(Ok(jobs)) => Some(jobs),
            Ok(Err(err)) => {
                tracing::debug!(
                    "reading T3 scheduled_tasks {}: {err:#}",
                    sc.t3_state_db
                        .as_deref()
                        .map(|p| p.display().to_string())
                        .unwrap_or_default()
                );
                None
            }
            Err(err) => {
                tracing::debug!("T3 scheduled_tasks collector task failed: {err}");
                None
            }
        }
    };

    let (
        uptime_secs,
        resources,
        network,
        versions,
        containers,
        services,
        launchd_jobs,
        systemd_jobs,
        cron_jobs,
        t3_jobs,
    ) = tokio::join!(
        uptime_fut,
        resources_fut,
        network_fut,
        versions_fut,
        containers_fut,
        services_fut,
        launchd_fut,
        systemd_fut,
        cron_fut,
        t3_fut,
    );

    let mut health = HostHealthReport {
        collector: if tel.collector.trim().is_empty() {
            "host".to_owned()
        } else {
            tel.collector.clone()
        },
        ttl_secs: tel.ttl_secs.clamp(
            board_proto::HOST_HEALTH_TTL_SECS_MIN,
            board_proto::HOST_HEALTH_TTL_SECS_MAX,
        ),
        reported_at: Some(now),
        os: Some(crate::daemon::device::host_os().to_owned()),
        arch: Some(crate::daemon::device::host_arch().to_owned()),
        sleepable: tel.sleepable.then_some(true),
        uptime_secs,
        resources,
        network,
        versions,
        containers,
        services,
        ..HostHealthReport::default()
    };
    if health.versions.is_empty() && crate::COMMIT != "unknown" {
        health
            .versions
            .insert("board".to_owned(), crate::COMMIT.to_owned());
    }

    let mut schedule_batches = Vec::new();
    if let Some(jobs) = launchd_jobs {
        schedule_batches.push(PostHostSchedules {
            source: ScheduleSource::Launchd,
            reported_at: Some(now),
            jobs,
        });
    }
    if let Some(jobs) = systemd_jobs {
        schedule_batches.push(PostHostSchedules {
            source: ScheduleSource::Systemd,
            reported_at: Some(now),
            jobs,
        });
    }
    if let Some(jobs) = cron_jobs {
        schedule_batches.push(PostHostSchedules {
            source: ScheduleSource::Cron,
            reported_at: Some(now),
            jobs,
        });
    }
    if let Some(jobs) = t3_jobs {
        schedule_batches.push(PostHostSchedules {
            source: ScheduleSource::T3,
            reported_at: Some(now),
            jobs,
        });
    }

    CollectedHostReport {
        health,
        schedules: schedule_batches,
    }
}

/// Collects and pushes health + schedule batches to the server concurrently.
#[allow(clippy::disallowed_methods)] // host collector wall-clock boundary
pub async fn collect_and_push(
    client: &Client,
    host: &DeviceName,
    telemetry: Option<&TelemetryConfig>,
    schedules: Option<&SchedulesConfig>,
) -> Result<ReportPushSummary> {
    let collected = collect(telemetry, schedules, Utc::now()).await;
    push_collected_report(client, host, telemetry, schedules, collected).await
}

async fn push_collected_report(
    client: &Client,
    host: &DeviceName,
    telemetry: Option<&TelemetryConfig>,
    schedules: Option<&SchedulesConfig>,
    collected: CollectedHostReport,
) -> Result<ReportPushSummary> {
    let push_health = telemetry.is_some_and(|t| t.enabled) || schedules.is_none_or(|s| !s.enabled);
    let health_fut = async {
        if push_health {
            client.post_host_health(host, &collected.health).await?;
        }
        Ok::<bool, anyhow::Error>(push_health)
    };
    let schedules_fut =
        futures_util::future::try_join_all(collected.schedules.iter().map(|batch| async move {
            client.post_host_schedules(host, batch).await?;
            Ok::<(String, usize), anyhow::Error>((
                batch.source.as_str().to_owned(),
                batch.jobs.len(),
            ))
        }));
    let (health_pushed, pushed_batches) =
        futures_util::future::try_join(health_fut, schedules_fut).await?;

    let mut schedule_sources = Vec::with_capacity(pushed_batches.len());
    let mut total_jobs = 0usize;
    for (source, jobs) in pushed_batches {
        schedule_sources.push(source);
        total_jobs += jobs;
    }

    Ok(ReportPushSummary {
        host: host.clone(),
        collector: collected.health.collector,
        health_pushed,
        schedule_sources,
        total_jobs,
    })
}

/// Configurable timing parameters for periodic `tailscale status --json` timeout backoff.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct TailscaleBackoffPolicy {
    initial_backoff: Duration,
    max_backoff: Duration,
    summary_every: Duration,
}

impl Default for TailscaleBackoffPolicy {
    fn default() -> Self {
        Self {
            initial_backoff: TAILSCALE_TIMEOUT_INITIAL_BACKOFF,
            max_backoff: TAILSCALE_TIMEOUT_MAX_BACKOFF,
            summary_every: TAILSCALE_TIMEOUT_SUMMARY_EVERY,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum TailscaleTimeoutLogAction {
    /// First consecutive timeout: emit the initial `WARN`.
    InitialWarn,
    /// Periodic summary window elapsed while still timing out: emit a summary `WARN`.
    SummaryWarn {
        outage_for: Duration,
        consecutive_timeouts: u64,
        suppressed_since_last_warn: u64,
        total_suppressed: u64,
        skipped_ticks: u64,
    },
    /// Suppressed repeat timeout: emit `DEBUG` only.
    SuppressedDebug {
        consecutive_timeouts: u64,
        suppressed_since_last_warn: u64,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct TailscaleTimeoutDecision {
    action: TailscaleTimeoutLogAction,
    wait: Duration,
}

#[derive(Debug, Clone)]
struct TailscaleTimeoutState {
    since: Timestamp,
    last_warn_at: Timestamp,
    recorded_at: Timestamp,
    next_attempt_at: Timestamp,
    delay: Duration,
    consecutive_timeouts: u64,
    suppressed_since_last_warn: u64,
    total_suppressed: u64,
    skipped_ticks: u64,
}

/// Per-loop backoff and WARN-rate-limit state for periodic `tailscale status --json` probes.
#[derive(Debug, Clone)]
struct TailscaleProbeBackoff {
    policy: TailscaleBackoffPolicy,
    state: Option<TailscaleTimeoutState>,
}

impl TailscaleProbeBackoff {
    fn new(policy: TailscaleBackoffPolicy) -> Self {
        Self {
            policy,
            state: None,
        }
    }

    fn should_attempt(&self, now: Timestamp) -> bool {
        match &self.state {
            None => true,
            // If the clock steps backward before `recorded_at`, do not stall probing.
            Some(st) => now >= st.next_attempt_at || now < st.recorded_at,
        }
    }

    fn record_skipped(&mut self) -> (u64, u64) {
        if let Some(st) = self.state.as_mut() {
            st.skipped_ticks = st.skipped_ticks.saturating_add(1);
            (st.skipped_ticks, st.consecutive_timeouts)
        } else {
            (0, 0)
        }
    }

    fn clear(&mut self) {
        self.state = None;
    }

    fn record_timeout(&mut self, now: Timestamp) -> TailscaleTimeoutDecision {
        let max = self.policy.max_backoff.max(self.policy.initial_backoff);
        let summary_delta = TimeDelta::from_std(self.policy.summary_every)
            .unwrap_or_else(|_| TimeDelta::minutes(15));

        match self.state.as_mut() {
            None => {
                let wait = self.policy.initial_backoff.min(max);
                let wait_delta =
                    TimeDelta::from_std(wait).unwrap_or_else(|_| TimeDelta::seconds(60));
                self.state = Some(TailscaleTimeoutState {
                    since: now,
                    last_warn_at: now,
                    recorded_at: now,
                    next_attempt_at: now + wait_delta,
                    delay: wait,
                    consecutive_timeouts: 1,
                    suppressed_since_last_warn: 0,
                    total_suppressed: 0,
                    skipped_ticks: 0,
                });
                TailscaleTimeoutDecision {
                    action: TailscaleTimeoutLogAction::InitialWarn,
                    wait,
                }
            }
            Some(st) => {
                if now < st.since {
                    st.since = now;
                }
                let wait = st.delay.saturating_mul(2).min(max);
                let wait_delta =
                    TimeDelta::from_std(wait).unwrap_or_else(|_| TimeDelta::minutes(15));
                st.delay = wait;
                st.recorded_at = now;
                st.next_attempt_at = now + wait_delta;
                st.consecutive_timeouts = st.consecutive_timeouts.saturating_add(1);

                let summary_due = now >= st.last_warn_at + summary_delta || now < st.last_warn_at;
                let action = if summary_due {
                    let outage_for = (now - st.since).to_std().unwrap_or(Duration::ZERO);
                    let suppressed_since_last_warn = st.suppressed_since_last_warn;
                    let total_suppressed = st.total_suppressed;
                    let consecutive_timeouts = st.consecutive_timeouts;
                    let skipped_ticks = st.skipped_ticks;
                    st.suppressed_since_last_warn = 0;
                    st.last_warn_at = now;
                    TailscaleTimeoutLogAction::SummaryWarn {
                        outage_for,
                        consecutive_timeouts,
                        suppressed_since_last_warn,
                        total_suppressed,
                        skipped_ticks,
                    }
                } else {
                    st.suppressed_since_last_warn = st.suppressed_since_last_warn.saturating_add(1);
                    st.total_suppressed = st.total_suppressed.saturating_add(1);
                    TailscaleTimeoutLogAction::SuppressedDebug {
                        consecutive_timeouts: st.consecutive_timeouts,
                        suppressed_since_last_warn: st.suppressed_since_last_warn,
                    }
                };
                TailscaleTimeoutDecision { action, wait }
            }
        }
    }

    fn record_timeout_and_log(
        &mut self,
        bin: &str,
        args: &[&str],
        timeout: Duration,
        now: Timestamp,
    ) -> TailscaleTimeoutDecision {
        let decision = self.record_timeout(now);
        let redacted_args = redact_secrets(&args.join(" "));
        let timeout_ms = timeout.as_millis() as u64;
        match &decision.action {
            TailscaleTimeoutLogAction::InitialWarn => {
                tracing::warn!(
                    bin,
                    args = %redacted_args,
                    timeout_ms,
                    "host probe subprocess timed out; killing and reaping process (backing off periodic tailscale probes for {}; suppressing repeated timeout warnings with {} periodic summaries)",
                    format_compact_duration(decision.wait),
                    format_compact_duration(self.policy.summary_every),
                );
            }
            TailscaleTimeoutLogAction::SummaryWarn {
                outage_for,
                consecutive_timeouts,
                suppressed_since_last_warn,
                total_suppressed,
                skipped_ticks,
            } => {
                tracing::warn!(
                    bin,
                    args = %redacted_args,
                    timeout_ms,
                    "periodic tailscale probe still timing out for {} ({consecutive_timeouts} consecutive timeouts, {suppressed_since_last_warn} warnings suppressed since last summary, {total_suppressed} total suppressed, {skipped_ticks} ticks skipped; next retry in {})",
                    format_compact_duration(*outage_for),
                    format_compact_duration(decision.wait),
                );
            }
            TailscaleTimeoutLogAction::SuppressedDebug {
                consecutive_timeouts,
                suppressed_since_last_warn,
            } => {
                tracing::debug!(
                    bin,
                    args = %redacted_args,
                    timeout_ms,
                    "host probe subprocess timed out; killing and reaping process (tailscale timeout warning suppressed #{suppressed_since_last_warn}, consecutive={consecutive_timeouts}; next retry in {})",
                    format_compact_duration(decision.wait),
                );
            }
        }
        decision
    }

    fn record_success_and_log(&mut self, now: Timestamp) -> bool {
        let Some(prev) = self.state.take() else {
            return false;
        };
        let outage_for = (now - prev.since).to_std().unwrap_or(Duration::ZERO);
        tracing::info!(
            "periodic tailscale probe recovered after {} ({} consecutive timeouts, {} warnings suppressed, {} ticks skipped); resetting timeout backoff",
            format_compact_duration(outage_for),
            prev.consecutive_timeouts,
            prev.total_suppressed,
            prev.skipped_ticks,
        );
        true
    }

    fn record_non_timeout_and_log(&mut self, now: Timestamp) -> bool {
        let Some(prev) = self.state.take() else {
            return false;
        };
        let outage_for = (now - prev.since).to_std().unwrap_or(Duration::ZERO);
        tracing::debug!(
            "periodic tailscale probe exited without timing out after {} ({} consecutive timeouts, {} warnings suppressed, {} ticks skipped); clearing timeout backoff",
            format_compact_duration(outage_for),
            prev.consecutive_timeouts,
            prev.total_suppressed,
            prev.skipped_ticks,
        );
        true
    }
}

#[derive(Debug, Clone, Default)]
enum TailscaleProbeCandidates {
    #[default]
    Default,
    #[cfg(test)]
    Custom(Vec<(String, Vec<String>)>),
}

impl TailscaleProbeCandidates {
    async fn probe(&self, timeout: Duration, log_timeout_warn: bool) -> TailscaleProbeOutcome {
        match self {
            Self::Default => {
                probe_tailscale_candidates(DEFAULT_TAILSCALE_CANDIDATES, timeout, log_timeout_warn)
                    .await
            }
            #[cfg(test)]
            Self::Custom(items) => {
                let arg_slices: Vec<Vec<&str>> = items
                    .iter()
                    .map(|(_, args)| args.iter().map(String::as_str).collect())
                    .collect();
                let borrowed: Vec<(&str, &[&str])> = items
                    .iter()
                    .zip(arg_slices.iter())
                    .map(|((bin, _), args)| (bin.as_str(), args.as_slice()))
                    .collect();
                probe_tailscale_candidates(&borrowed, timeout, log_timeout_warn).await
            }
        }
    }
}

struct TailscaleProbeRuntime<'a> {
    backoff: &'a mut TailscaleProbeBackoff,
    clock: &'a Clock,
    candidates: &'a TailscaleProbeCandidates,
}

#[derive(Debug, Clone)]
struct PeriodicReportOptions {
    initial_jitter: Duration,
    interval_override: Option<Duration>,
    cmd_timeout: Duration,
    tailscale_backoff_policy: TailscaleBackoffPolicy,
    tailscale_candidates: TailscaleProbeCandidates,
}

impl Default for PeriodicReportOptions {
    fn default() -> Self {
        Self {
            initial_jitter: Duration::from_secs(3),
            interval_override: None,
            cmd_timeout: PROBE_CMD_TIMEOUT,
            tailscale_backoff_policy: TailscaleBackoffPolicy::default(),
            tailscale_candidates: TailscaleProbeCandidates::Default,
        }
    }
}

/// Spawns the periodic host telemetry & schedule reporter inside `board watch`.
/// Stays idle whenever neither `[telemetry]` nor `[schedules]` is enabled in `config_rx`.
pub fn spawn_periodic(
    client: Client,
    device: DeviceName,
    config_rx: watch::Receiver<Config>,
    shutdown: Shutdown,
) -> JoinHandle<()> {
    spawn_periodic_with_reachability(
        client,
        device,
        config_rx,
        shutdown,
        Arc::new(ServerReachability::new()),
    )
}

/// Like [`spawn_periodic`], sharing `reachability` with the rest of `board watch` so
/// unreachable failures back off, deduplicate `WARN` logs, and resume immediately on recovery.
pub(crate) fn spawn_periodic_with_reachability(
    client: Client,
    device: DeviceName,
    config_rx: watch::Receiver<Config>,
    shutdown: Shutdown,
    reachability: Arc<ServerReachability>,
) -> JoinHandle<()> {
    spawn_periodic_with_options(
        client,
        device,
        config_rx,
        shutdown,
        reachability,
        PeriodicReportOptions::default(),
    )
}

fn spawn_periodic_with_options(
    client: Client,
    device: DeviceName,
    config_rx: watch::Receiver<Config>,
    mut shutdown: Shutdown,
    reachability: Arc<ServerReachability>,
    options: PeriodicReportOptions,
) -> JoinHandle<()> {
    tokio::spawn(
        async move {
        let mut logged_unsupported = false;
        let mut tailscale_backoff = TailscaleProbeBackoff::new(options.tailscale_backoff_policy);
        let reach_for_clock = Arc::clone(&reachability);
        let clock: Clock = Arc::new(move || reach_for_clock.now());
        // Brief initial jitter so startup heartbeats/sync run first.
        if !options.initial_jitter.is_zero() {
            tokio::select! {
                () = shutdown.wait() => return,
                () = tokio::time::sleep(options.initial_jitter) => {}
            }
        }
        loop {
            let cfg = config_rx.borrow().clone();
            let base_interval = options.interval_override.unwrap_or_else(|| {
                let secs = cfg
                    .telemetry
                    .as_ref()
                    .map(|t| t.interval_secs.max(30))
                    .unwrap_or(60);
                Duration::from_secs(secs)
            });
            let mut unreachable_wait: Option<(Duration, u64)> = None;
            if is_enabled(&cfg) {
                if !cfg.telemetry.as_ref().is_some_and(|t| t.tailscale) {
                    tailscale_backoff.clear();
                }
                let outcome = tokio::select! {
                    () = shutdown.wait() => break,
                    res = async {
                        let collected = collect_with_options(
                            cfg.telemetry.as_ref(),
                            cfg.schedules.as_ref(),
                            reachability.now(),
                            options.cmd_timeout,
                            Some(TailscaleProbeRuntime {
                                backoff: &mut tailscale_backoff,
                                clock: &clock,
                                candidates: &options.tailscale_candidates,
                            }),
                        )
                        .await;
                        push_collected_report(
                            &client,
                            &device,
                            cfg.telemetry.as_ref(),
                            cfg.schedules.as_ref(),
                            collected,
                        )
                        .await
                    } => res,
                };
                match outcome {
                    Ok(summary) => {
                        logged_unsupported = false;
                        if summary.health_pushed || !summary.schedule_sources.is_empty() {
                            reachability
                                .record_reachable(ReachabilityLoop::HostReport, reachability.now());
                        }
                        tracing::debug!(
                            host = %summary.host,
                            jobs = summary.total_jobs,
                            "host health/schedules reported"
                        );
                    }
                    Err(err) if is_endpoint_unsupported(&err) => {
                        reachability
                            .record_reachable(ReachabilityLoop::HostReport, reachability.now());
                        if !logged_unsupported {
                            tracing::info!(
                                "board server does not expose /v1/hosts/{device}/health yet; pausing host telemetry"
                            );
                            logged_unsupported = true;
                        }
                    }
                    Err(err) if is_transient_unavailable(&err) => {
                        let decision = reachability.record_unreachable_and_log(
                            ReachabilityLoop::HostReport,
                            &err,
                            reachability.now(),
                            base_interval.saturating_mul(2),
                        );
                        unreachable_wait = Some((decision.wait, decision.recovery_gen));
                    }
                    Err(err) => {
                        reachability.clear_loop_backoff(ReachabilityLoop::HostReport);
                        tracing::warn!("periodic host report failed: {err:#}");
                    }
                }
            } else {
                tailscale_backoff.clear();
            }
            if let Some((wait, recovery_gen)) = unreachable_wait {
                tokio::select! {
                    () = shutdown.wait() => break,
                    () = reachability.wait_recovery_after(recovery_gen) => {}
                    () = tokio::time::sleep(wait) => {}
                }
            } else {
                let wait = if logged_unsupported {
                    Duration::from_secs(300)
                } else {
                    base_interval
                };
                tokio::select! {
                    () = shutdown.wait() => break,
                    () = tokio::time::sleep(wait) => {}
                }
            }
        }
    }
    .with_current_subscriber())
}

/// Runs `board report-host` from the CLI.
#[allow(clippy::disallowed_methods)] // host collector CLI wall-clock boundary
pub async fn run_cli(
    home: &Home,
    config_path: Option<&Path>,
    host_override: Option<DeviceName>,
    dry_run: bool,
    json: bool,
) -> Result<()> {
    let base_config = Config::load(home)?;
    let file_cfg = match config_path {
        Some(path) => Some(load_file_config(path)?),
        None => None,
    };

    let telemetry = file_cfg
        .as_ref()
        .and_then(|f| f.telemetry.clone())
        .or(base_config.telemetry.clone())
        .unwrap_or_else(|| TelemetryConfig {
            enabled: true,
            ..TelemetryConfig::default()
        });
    let schedules = file_cfg
        .as_ref()
        .and_then(|f| f.schedules.clone())
        .or(base_config.schedules.clone());

    if dry_run {
        let collected = collect(Some(&telemetry), schedules.as_ref(), Utc::now()).await;
        crate::stdout::write_line(&serde_json::to_string_pretty(&collected)?)?;
        return Ok(());
    }

    let server = file_cfg
        .as_ref()
        .and_then(|f| f.server.clone())
        .or(base_config.server.clone())
        .context("no server configured: pass --config with `server = ...` or run `board login`")?;
    let host = host_override
        .or_else(|| file_cfg.as_ref().and_then(|f| f.device.clone()))
        .or(base_config.device.clone())
        .context(
            "no device/host configured: pass --host, set `device` in config, or run `board login`",
        )?;
    let token = match file_cfg.as_ref().and_then(|f| f.token_file.as_ref()) {
        Some(path) => std::fs::read_to_string(path)
            .with_context(|| format!("reading token_file {}", path.display()))?
            .trim()
            .to_owned(),
        None => crate::config::load_token(home)?
            .context("no device token found: run `board login` or set `token_file` in --config")?,
    };

    let client = Client::new(&server, token, None, Some(Duration::from_secs(30)))?
        .with_read_retries(crate::client::READ_RETRY_DELAYS)
        .with_connect_retries(crate::client::CONNECT_RETRY_DELAYS);
    let summary = collect_and_push(&client, &host, Some(&telemetry), schedules.as_ref()).await?;
    if json {
        crate::stdout::write_line(&serde_json::to_string_pretty(&summary)?)?;
    } else {
        crate::stdout::write_line(&format!(
            "reported host {} (collector={}, schedules=[{}], jobs={})",
            summary.host,
            summary.collector,
            summary.schedule_sources.join(","),
            summary.total_jobs
        ))?;
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Secret redaction & bounded error tails (shared from `board_proto`)
// ---------------------------------------------------------------------------

pub use board_proto::{redact_secrets, redact_tail};

// ---------------------------------------------------------------------------
// Host resources, uptime, versions, and Tailscale
// ---------------------------------------------------------------------------

enum CmdOutcome {
    Output(String),
    Failed,
    TimedOut,
}

#[cfg(unix)]
struct ProcessGroupGuard {
    pgid: Option<rustix::process::Pid>,
}

#[cfg(unix)]
impl ProcessGroupGuard {
    fn new(child: &tokio::process::Child) -> Self {
        let pgid = child
            .id()
            .and_then(|raw| i32::try_from(raw).ok())
            .and_then(rustix::process::Pid::from_raw);
        Self { pgid }
    }

    fn kill_now(&self) {
        if let Some(pgid) = self.pgid {
            let _ = rustix::process::kill_process_group(pgid, rustix::process::Signal::KILL);
        }
    }

    fn disarm(&mut self) {
        self.pgid = None;
    }
}

#[cfg(unix)]
impl Drop for ProcessGroupGuard {
    fn drop(&mut self) {
        self.kill_now();
    }
}

async fn run_cmd_with_timeout(bin: &str, args: &[&str], timeout: Duration) -> Option<String> {
    match run_cmd_outcome(bin, args, timeout).await {
        CmdOutcome::Output(out) => Some(out),
        CmdOutcome::Failed | CmdOutcome::TimedOut => None,
    }
}

async fn run_cmd_outcome(bin: &str, args: &[&str], timeout: Duration) -> CmdOutcome {
    run_cmd_outcome_with_log(bin, args, timeout, true).await
}

async fn run_cmd_outcome_with_log(
    bin: &str,
    args: &[&str],
    timeout: Duration,
    log_timeout_warn: bool,
) -> CmdOutcome {
    use tokio::io::AsyncReadExt as _;

    let mut cmd = tokio::process::Command::new(bin);
    cmd.args(args)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true);
    #[cfg(unix)]
    cmd.process_group(0);

    let mut child = match cmd.spawn() {
        Ok(child) => child,
        Err(err) => {
            tracing::debug!(bin, "failed to spawn host probe: {err}");
            return CmdOutcome::Failed;
        }
    };
    // Declare `pg_guard` after `child` so drop runs `kill_process_group` while `child`
    // is still un-reaped (preventing PID/PGID reuse), and then `child`'s `kill_on_drop`
    // signals and registers the child with Tokio's orphan reaper.
    #[cfg(unix)]
    let mut pg_guard = ProcessGroupGuard::new(&child);

    let Some(mut stdout_pipe) = child.stdout.take() else {
        #[cfg(unix)]
        pg_guard.kill_now();
        let _ = child.start_kill();
        if tokio::time::timeout(PROBE_REAP_GRACE, child.wait())
            .await
            .is_ok()
        {
            #[cfg(unix)]
            pg_guard.disarm();
        }
        return CmdOutcome::Failed;
    };

    let outcome = tokio::time::timeout(timeout, async {
        let mut stdout = Vec::new();
        let read_res = stdout_pipe.read_to_end(&mut stdout).await;
        let status_res = child.wait().await;
        (read_res, status_res, stdout)
    })
    .await;

    match outcome {
        Ok((Ok(_), Ok(status), stdout)) => {
            #[cfg(unix)]
            pg_guard.disarm();
            if !status.success() {
                return CmdOutcome::Failed;
            }
            match String::from_utf8(stdout) {
                Ok(text) => CmdOutcome::Output(text),
                Err(_) => CmdOutcome::Failed,
            }
        }
        Ok((_read_res, status_res, _)) => {
            if status_res.is_ok() {
                #[cfg(unix)]
                pg_guard.disarm();
            } else {
                drop(stdout_pipe);
                #[cfg(unix)]
                pg_guard.kill_now();
                let _ = child.start_kill();
                if tokio::time::timeout(PROBE_REAP_GRACE, child.wait())
                    .await
                    .is_ok()
                {
                    #[cfg(unix)]
                    pg_guard.disarm();
                }
            }
            CmdOutcome::Failed
        }
        Err(_) => {
            drop(stdout_pipe);
            if log_timeout_warn {
                let redacted_args = redact_secrets(&args.join(" "));
                tracing::warn!(
                    bin,
                    args = %redacted_args,
                    timeout_ms = timeout.as_millis() as u64,
                    "host probe subprocess timed out; killing and reaping process"
                );
            }
            #[cfg(unix)]
            pg_guard.kill_now();
            let _ = child.start_kill();
            if tokio::time::timeout(PROBE_REAP_GRACE, child.wait())
                .await
                .is_ok()
            {
                #[cfg(unix)]
                pg_guard.disarm();
            }
            CmdOutcome::TimedOut
        }
    }
}

async fn collect_versions(
    probes: &BTreeMap<String, Vec<String>>,
    timeout: Duration,
) -> BTreeMap<String, String> {
    let mut versions = BTreeMap::new();
    if crate::COMMIT != "unknown" {
        versions.insert("board".to_owned(), crate::COMMIT.to_owned());
    }
    let items: Vec<(String, String, Vec<String>)> = probes
        .iter()
        .filter_map(|(comp, argv)| {
            let (bin, args) = argv.split_first()?;
            Some((comp.clone(), bin.clone(), args.to_vec()))
        })
        .collect();
    let probed: Vec<(String, String)> = stream::iter(items)
        .map(|(comp, bin, args)| async move {
            let arg_refs: Vec<&str> = args.iter().map(String::as_str).collect();
            let raw = run_cmd_with_timeout(&bin, &arg_refs, timeout).await?;
            let line = raw
                .lines()
                .map(str::trim)
                .find(|l| !l.is_empty())
                .unwrap_or("")
                .chars()
                .take(80)
                .collect::<String>();
            (!line.is_empty()).then_some((comp, line))
        })
        .buffer_unordered(PROBE_CONCURRENCY)
        .filter_map(|entry| async move { entry })
        .collect()
        .await;
    for (comp, line) in probed {
        versions.insert(comp, line);
    }
    versions
}

async fn collect_uptime_secs(now: Timestamp, timeout: Duration) -> Option<u64> {
    #[cfg(target_os = "linux")]
    {
        let _ = (now, timeout);
        let raw = tokio::fs::read_to_string("/proc/uptime").await.ok()?;
        let secs: f64 = raw.split_whitespace().next()?.parse().ok()?;
        (secs.is_finite() && secs >= 0.0).then_some(secs as u64)
    }
    #[cfg(target_os = "macos")]
    {
        let raw =
            run_cmd_with_timeout("/usr/sbin/sysctl", &["-n", "kern.boottime"], timeout).await?;
        parse_macos_boottime(&raw, now.timestamp())
    }
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    {
        let _ = (now, timeout);
        None
    }
}

#[cfg_attr(not(target_os = "macos"), allow(dead_code))]
fn parse_macos_boottime(raw: &str, now_secs: i64) -> Option<u64> {
    let after = raw.split("sec =").nth(1)?;
    let boot_secs: i64 = after.split(',').next()?.trim().parse().ok()?;
    (now_secs >= boot_secs).then_some((now_secs - boot_secs) as u64)
}

async fn collect_host_resources(
    cpu_cap_slice: Option<&str>,
    timeout: Duration,
) -> Option<HostResources> {
    let mut res = HostResources::default();

    #[cfg(target_os = "linux")]
    {
        let (disk, loadavg, meminfo, slice_raw) = tokio::join!(
            collect_root_disk_gib(timeout),
            tokio::fs::read_to_string("/proc/loadavg"),
            tokio::fs::read_to_string("/proc/meminfo"),
            async {
                match cpu_cap_slice {
                    Some(slice) => {
                        run_cmd_with_timeout(
                            "systemctl",
                            &["show", slice, "--property=CPUQuotaPerSecUSec"],
                            timeout,
                        )
                        .await
                    }
                    None => None,
                }
            }
        );
        if let Some((used, total, free)) = disk {
            res.disk_used_gib = Some(used);
            res.disk_total_gib = Some(total);
            res.disk_free_gib = Some(free);
        }
        if let Ok(loadavg) = loadavg {
            let parts: Vec<f64> = loadavg
                .split_whitespace()
                .take(3)
                .filter_map(|p| p.parse::<f64>().ok())
                .collect();
            if parts.len() == 3 {
                res.load_1m = Some(parts[0]);
                res.load_5m = Some(parts[1]);
                res.load_15m = Some(parts[2]);
                if let Some(cores) = crate::daemon::device::host_cpu_cores()
                    && cores > 0
                {
                    res.cpu_pct = Some(((parts[0] / f64::from(cores)) * 100.0).min(100.0));
                }
            }
        }
        if let Ok(meminfo) = meminfo
            && let Some((used, total)) = parse_linux_meminfo_gib(&meminfo)
        {
            res.mem_used_gib = Some(used);
            res.mem_total_gib = Some(total);
        }
        if let Some(raw) = slice_raw
            && let Some(cap) = parse_systemd_cpu_quota(&raw)
        {
            res.slice_cpu_cap_pct = Some(cap);
        }
    }

    #[cfg(target_os = "macos")]
    {
        let _ = cpu_cap_slice;
        let (disk, load_raw, mem_raw, vm_out) = tokio::join!(
            collect_root_disk_gib(timeout),
            run_cmd_with_timeout("/usr/sbin/sysctl", &["-n", "vm.loadavg"], timeout),
            run_cmd_with_timeout("/usr/sbin/sysctl", &["-n", "hw.memsize"], timeout),
            run_cmd_with_timeout("/usr/bin/vm_stat", &[], timeout),
        );
        if let Some((used, total, free)) = disk {
            res.disk_used_gib = Some(used);
            res.disk_total_gib = Some(total);
            res.disk_free_gib = Some(free);
        }
        if let Some(raw) = load_raw {
            let nums: Vec<f64> = raw
                .trim_matches(|c: char| c == '{' || c == '}' || c.is_whitespace())
                .split_whitespace()
                .filter_map(|p| p.parse::<f64>().ok())
                .collect();
            if nums.len() >= 3 {
                res.load_1m = Some(nums[0]);
                res.load_5m = Some(nums[1]);
                res.load_15m = Some(nums[2]);
                if let Some(cores) = crate::daemon::device::host_cpu_cores()
                    && cores > 0
                {
                    res.cpu_pct = Some(((nums[0] / f64::from(cores)) * 100.0).min(100.0));
                }
            }
        }
        if let Some(total_bytes) = mem_raw.and_then(|s| s.trim().parse::<u64>().ok()) {
            let total_gib = total_bytes as f64 / (1024.0 * 1024.0 * 1024.0);
            res.mem_total_gib = Some((total_gib * 10.0).round() / 10.0);
            if let Some(vm_out) = vm_out
                && let Some(used_gib) = parse_macos_vm_stat_used_gib(&vm_out)
            {
                res.mem_used_gib = Some((used_gib.min(total_gib) * 10.0).round() / 10.0);
            }
        }
    }

    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    {
        let _ = cpu_cap_slice;
        if let Some((used, total, free)) = collect_root_disk_gib(timeout).await {
            res.disk_used_gib = Some(used);
            res.disk_total_gib = Some(total);
            res.disk_free_gib = Some(free);
        }
    }

    Some(res)
}

async fn collect_root_disk_gib(timeout: Duration) -> Option<(f64, f64, f64)> {
    let raw = run_cmd_with_timeout("df", &["-kP", "/"], timeout).await?;
    let (used, total, free) = parse_df_kp_gib(&raw)?;
    // On macOS APFS, `/` is a sealed read-only snapshot whose `Used` excludes the shared
    // Data volume in the same container; `total - free` reflects real container usage.
    #[cfg(target_os = "macos")]
    let used = ((total - free).max(used) * 10.0).round() / 10.0;
    Some((used, total, free))
}

/// Parses `df -kP /` output into `(used_gib, total_gib, free_gib)`.
pub fn parse_df_kp_gib(raw: &str) -> Option<(f64, f64, f64)> {
    let line = raw.lines().nth(1)?;
    let cols: Vec<&str> = line.split_whitespace().collect();
    if cols.len() < 4 {
        return None;
    }
    let total_kib: f64 = cols[1].parse().ok()?;
    let used_kib: f64 = cols[2].parse().ok()?;
    let avail_kib: f64 = cols[3].parse().ok()?;
    let gib = |k: f64| ((k / (1024.0 * 1024.0)) * 10.0).round() / 10.0;
    Some((gib(used_kib), gib(total_kib), gib(avail_kib)))
}

#[cfg_attr(target_os = "macos", allow(dead_code))]
pub fn parse_linux_meminfo_gib(meminfo: &str) -> Option<(f64, f64)> {
    let mut total_kib: Option<f64> = None;
    let mut avail_kib: Option<f64> = None;
    for line in meminfo.lines() {
        if let Some(rest) = line.strip_prefix("MemTotal:") {
            total_kib = rest.split_whitespace().next()?.parse().ok();
        } else if let Some(rest) = line.strip_prefix("MemAvailable:") {
            avail_kib = rest.split_whitespace().next()?.parse().ok();
        }
    }
    let total = total_kib?;
    let avail = avail_kib.unwrap_or(0.0);
    let used = (total - avail).max(0.0);
    let gib = |k: f64| ((k / (1024.0 * 1024.0)) * 10.0).round() / 10.0;
    Some((gib(used), gib(total)))
}

#[cfg_attr(target_os = "macos", allow(dead_code))]
pub fn parse_systemd_cpu_quota(raw: &str) -> Option<f64> {
    let val = raw.trim().strip_prefix("CPUQuotaPerSecUSec=")?;
    if val == "infinity" || val.is_empty() {
        return None;
    }
    let mut total_secs = 0.0f64;
    let mut parsed_any = false;
    for token in val.split_whitespace() {
        if let Some(ms) = token.strip_suffix("ms") {
            total_secs += ms.parse::<f64>().ok()? / 1_000.0;
            parsed_any = true;
        } else if let Some(us) = token.strip_suffix("us") {
            total_secs += us.parse::<f64>().ok()? / 1_000_000.0;
            parsed_any = true;
        } else {
            let s = token.strip_suffix('s')?;
            total_secs += s.parse::<f64>().ok()?;
            parsed_any = true;
        }
    }
    (parsed_any && total_secs > 0.0).then(|| (total_secs * 100.0 * 10.0).round() / 10.0)
}

#[cfg_attr(not(target_os = "macos"), allow(dead_code))]
pub fn parse_macos_vm_stat_used_gib(raw: &str) -> Option<f64> {
    let mut page_size: u64 = 16_384;
    if let Some(first) = raw.lines().next()
        && let Some(after) = first.split("page size of ").nth(1)
        && let Some(num) = after.split_whitespace().next()
        && let Ok(parsed) = num.parse::<u64>()
    {
        page_size = parsed;
    }
    let mut active = 0u64;
    let mut wired = 0u64;
    let mut compressed = 0u64;
    for line in raw.lines() {
        let Some((k, v)) = line.split_once(':') else {
            continue;
        };
        let pages: u64 = v.trim().trim_end_matches('.').parse().unwrap_or(0);
        match k.trim() {
            "Pages active" => active = pages,
            "Pages wired down" => wired = pages,
            "Pages occupied by compressor" => compressed = pages,
            _ => {}
        }
    }
    let used_bytes = active
        .saturating_add(wired)
        .saturating_add(compressed)
        .saturating_mul(page_size);
    (used_bytes > 0).then_some(used_bytes as f64 / (1024.0 * 1024.0 * 1024.0))
}

enum TailscaleProbeOutcome {
    Ok(HostNetworkStatus),
    TimedOut { bin: String, args: Vec<String> },
    Unavailable,
}

async fn probe_tailscale_candidates(
    candidates: &[(&str, &[&str])],
    timeout: Duration,
    log_timeout_warn: bool,
) -> TailscaleProbeOutcome {
    for &(bin, args) in candidates {
        match run_cmd_outcome_with_log(bin, args, timeout, log_timeout_warn).await {
            CmdOutcome::Output(raw) => {
                return match parse_tailscale_status_json(&raw) {
                    Some(status) => TailscaleProbeOutcome::Ok(status),
                    None => TailscaleProbeOutcome::Unavailable,
                };
            }
            // Do not spend a second timeout budget against the same hung tailscaled daemon.
            CmdOutcome::TimedOut => {
                return TailscaleProbeOutcome::TimedOut {
                    bin: bin.to_owned(),
                    args: args.iter().map(|s| (*s).to_owned()).collect(),
                };
            }
            CmdOutcome::Failed => continue,
        }
    }
    TailscaleProbeOutcome::Unavailable
}

async fn collect_tailscale_status_with_runtime(
    timeout: Duration,
    runtime: Option<TailscaleProbeRuntime<'_>>,
) -> Option<HostNetworkStatus> {
    let Some(rt) = runtime else {
        return match probe_tailscale_candidates(DEFAULT_TAILSCALE_CANDIDATES, timeout, true).await {
            TailscaleProbeOutcome::Ok(status) => Some(status),
            TailscaleProbeOutcome::TimedOut { .. } | TailscaleProbeOutcome::Unavailable => None,
        };
    };

    let now_before = (rt.clock)();
    if !rt.backoff.should_attempt(now_before) {
        let (skipped_ticks, consecutive_timeouts) = rt.backoff.record_skipped();
        tracing::debug!(
            skipped_ticks,
            consecutive_timeouts,
            "skipping periodic tailscale status probe during timeout backoff"
        );
        return None;
    }

    let outcome = rt.candidates.probe(timeout, false).await;
    let now_after = (rt.clock)();
    match outcome {
        TailscaleProbeOutcome::Ok(status) => {
            rt.backoff.record_success_and_log(now_after);
            Some(status)
        }
        TailscaleProbeOutcome::TimedOut { bin, args } => {
            let arg_refs: Vec<&str> = args.iter().map(String::as_str).collect();
            rt.backoff
                .record_timeout_and_log(&bin, &arg_refs, timeout, now_after);
            None
        }
        TailscaleProbeOutcome::Unavailable => {
            rt.backoff.record_non_timeout_and_log(now_after);
            None
        }
    }
}

pub fn parse_tailscale_status_json(raw: &str) -> Option<HostNetworkStatus> {
    let val: serde_json::Value = serde_json::from_str(raw).ok()?;
    let self_node = val.get("Self")?;
    let online = self_node.get("Online").and_then(|v| v.as_bool());
    let mode = if online == Some(true) {
        // Inspect active peers: a non-empty `CurAddr` indicates a direct UDP path; an active
        // peer with empty `CurAddr` and non-empty `Relay` is going through DERP.
        let mut any_direct = false;
        let mut any_relayed = false;
        if let Some(peers) = val.get("Peer").and_then(|p| p.as_object()) {
            for peer in peers.values() {
                if peer.get("Active").and_then(|v| v.as_bool()) != Some(true) {
                    continue;
                }
                let has_direct = peer
                    .get("CurAddr")
                    .and_then(|v| v.as_str())
                    .is_some_and(|s| !s.is_empty());
                if has_direct {
                    any_direct = true;
                } else if peer
                    .get("Relay")
                    .and_then(|v| v.as_str())
                    .is_some_and(|s| !s.is_empty())
                {
                    any_relayed = true;
                }
            }
        }
        Some(
            if any_direct {
                "direct"
            } else if any_relayed {
                "relay"
            } else {
                "online"
            }
            .to_owned(),
        )
    } else {
        None
    };
    Some(HostNetworkStatus {
        tailscale_online: online,
        tailscale_mode: mode,
        ..HostNetworkStatus::default()
    })
}

// ---------------------------------------------------------------------------
// Services & Docker containers
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SystemdBus {
    System,
    User,
}

impl SystemdBus {
    fn service_kind(self) -> &'static str {
        match self {
            Self::System => "systemd",
            Self::User => "systemd-user",
        }
    }

    fn timer_job_id(self, unit: &str) -> String {
        match self {
            Self::System => unit.to_owned(),
            Self::User => format!("user:{unit}"),
        }
    }
}

async fn collect_services(
    tel: &TelemetryConfig,
    now: Timestamp,
    timeout: Duration,
) -> Vec<ServiceStatus> {
    collect_services_with_systemctl("systemctl", tel, now, timeout).await
}

async fn collect_services_with_systemctl(
    systemctl_bin: &str,
    tel: &TelemetryConfig,
    now: Timestamp,
    timeout: Duration,
) -> Vec<ServiceStatus> {
    let systemd_fut = async {
        if tel.systemd_services.is_empty() {
            Vec::new()
        } else {
            collect_systemd_services_with_bin(
                systemctl_bin,
                &tel.systemd_services,
                SystemdBus::System,
                now,
                timeout,
            )
            .await
        }
    };
    let systemd_user_fut = async {
        if tel.systemd_user_services.is_empty() {
            Vec::new()
        } else {
            collect_systemd_services_with_bin(
                systemctl_bin,
                &tel.systemd_user_services,
                SystemdBus::User,
                now,
                timeout,
            )
            .await
        }
    };
    let launchd_fut = async {
        if tel.launchd_services.is_empty() {
            Vec::new()
        } else {
            collect_launchd_services(&tel.launchd_services, timeout).await
        }
    };
    let (mut out, systemd_user, launchd) = tokio::join!(systemd_fut, systemd_user_fut, launchd_fut);
    out.extend(systemd_user);
    out.extend(launchd);
    out
}

async fn collect_docker_containers(timeout: Duration) -> Vec<ContainerStatus> {
    let Some(raw) =
        run_cmd_with_timeout("docker", &["ps", "-a", "--format", "{{json .}}"], timeout).await
    else {
        return Vec::new();
    };
    parse_docker_ps_lines(&raw)
}

/// Parses newline-delimited JSON lines from `docker ps -a --format '{{json .}}'`.
pub fn parse_docker_ps_lines(raw: &str) -> Vec<ContainerStatus> {
    let mut out = Vec::new();
    for line in raw.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let Ok(v) = serde_json::from_str::<serde_json::Value>(trimmed) else {
            continue;
        };
        let Some(name) = v.get("Names").and_then(|x| x.as_str()) else {
            continue;
        };
        let state = v
            .get("State")
            .and_then(|x| x.as_str())
            .unwrap_or("unknown")
            .to_ascii_lowercase();
        let status_text = v.get("Status").and_then(|x| x.as_str()).map(str::to_owned);
        let explicit_health = v
            .get("HealthStatus")
            .and_then(|x| x.as_str())
            .filter(|s| !s.is_empty() && *s != "none")
            .map(str::to_ascii_lowercase);
        let inferred_health = explicit_health.or_else(|| {
            let st = status_text.as_deref()?;
            if st.contains("(unhealthy)") {
                Some("unhealthy".to_owned())
            } else if st.contains("(healthy)") {
                Some("healthy".to_owned())
            } else if st.contains("(health: starting)") {
                Some("starting".to_owned())
            } else {
                None
            }
        });
        out.push(ContainerStatus {
            name: name.to_owned(),
            image: v.get("Image").and_then(|x| x.as_str()).map(str::to_owned),
            state,
            health: inferred_health,
            uptime_secs: None,
            restarts: None,
            status_text,
        });
    }
    out.sort_by(|a, b| a.name.cmp(&b.name));
    out
}

fn build_systemctl_show_service_args(bus: SystemdBus, units: &[String]) -> Vec<String> {
    let mut args = Vec::with_capacity(units.len() + 3);
    if bus == SystemdBus::User {
        args.push("--user".to_owned());
    }
    args.push("show".to_owned());
    args.push(
        "--property=Id,ActiveState,SubState,MainPID,MemoryCurrent,ActiveEnterTimestampUSec,NRestarts"
            .to_owned(),
    );
    args.extend(units.iter().cloned());
    args
}

async fn collect_systemd_services_with_bin(
    systemctl_bin: &str,
    units: &[String],
    bus: SystemdBus,
    now: Timestamp,
    timeout: Duration,
) -> Vec<ServiceStatus> {
    let args = build_systemctl_show_service_args(bus, units);
    let arg_refs: Vec<&str> = args.iter().map(String::as_str).collect();
    let Some(raw) = run_cmd_with_timeout(systemctl_bin, &arg_refs, timeout).await else {
        return Vec::new();
    };
    parse_systemd_show_services_with_kind(&raw, now, bus.service_kind())
}

/// Parses batched `systemctl show` output (blank-line-separated property blocks) into services.
pub fn parse_systemd_show_services(raw: &str, now: Timestamp) -> Vec<ServiceStatus> {
    parse_systemd_show_services_with_kind(raw, now, SystemdBus::System.service_kind())
}

/// Parses batched `systemctl --user show` output into user-bus services (`kind = "systemd-user"`).
pub fn parse_systemd_show_user_services(raw: &str, now: Timestamp) -> Vec<ServiceStatus> {
    parse_systemd_show_services_with_kind(raw, now, SystemdBus::User.service_kind())
}

fn parse_systemd_show_services_with_kind(
    raw: &str,
    now: Timestamp,
    kind: &str,
) -> Vec<ServiceStatus> {
    let mut out = Vec::new();
    for block in split_kv_blocks(raw) {
        let Some(name) = block.get("Id") else {
            continue;
        };
        let active = block.get("ActiveState").map(String::as_str).unwrap_or("");
        let sub = block.get("SubState").map(String::as_str).unwrap_or("");
        let state = match active {
            "active" | "reloading" => ServiceState::Running,
            "failed" => ServiceState::Failed,
            "deactivating" | "activating" => ServiceState::Degraded,
            "inactive" => ServiceState::Stopped,
            _ => ServiceState::Unknown,
        };
        let pid = block
            .get("MainPID")
            .and_then(|v| v.parse::<u32>().ok())
            .filter(|&p| p > 0);
        let memory_mib = block
            .get("MemoryCurrent")
            .and_then(|v| v.parse::<u64>().ok())
            .filter(|&b| b < u64::MAX / 2)
            .map(|b| ((b as f64 / (1024.0 * 1024.0)) * 10.0).round() / 10.0);
        let uptime_secs = block
            .get("ActiveEnterTimestampUSec")
            .and_then(|v| parse_systemd_usec(v))
            .map(|started| now.signed_duration_since(started).num_seconds().max(0) as u64);
        let restarts = block.get("NRestarts").and_then(|v| v.parse::<u32>().ok());
        out.push(ServiceStatus {
            name: name.clone(),
            kind: kind.to_owned(),
            state,
            pid,
            memory_mib,
            uptime_secs,
            restarts,
            detail: (!sub.is_empty()).then(|| format!("{active} ({sub})")),
        });
    }
    out
}

async fn collect_launchd_services(labels: &[String], timeout: Duration) -> Vec<ServiceStatus> {
    let uid = current_uid_string(timeout).await;
    let items: Vec<(String, String)> = labels
        .iter()
        .map(|label| (label.clone(), format!("gui/{uid}/{label}")))
        .collect();
    stream::iter(items)
        .map(|(label, target)| async move {
            match run_cmd_with_timeout("/bin/launchctl", &["print", &target], timeout).await {
                Some(raw) => {
                    let parsed = parse_launchctl_print(&raw);
                    let state = if parsed.state.as_deref() == Some("running")
                        || (parsed.pid.is_some() && !parsed.last_exit_code.is_some_and(|c| c != 0))
                    {
                        ServiceState::Running
                    } else if parsed.last_exit_code.is_some_and(|c| c != 0) {
                        ServiceState::Failed
                    } else {
                        ServiceState::Stopped
                    };
                    ServiceStatus {
                        name: label,
                        kind: "launchd".to_owned(),
                        state,
                        pid: parsed.pid,
                        memory_mib: None,
                        uptime_secs: None,
                        restarts: parsed
                            .runs
                            .and_then(|r| u32::try_from(r.saturating_sub(1)).ok()),
                        detail: parsed.state,
                    }
                }
                None => ServiceStatus {
                    name: label,
                    kind: "launchd".to_owned(),
                    state: ServiceState::Stopped,
                    pid: None,
                    memory_mib: None,
                    uptime_secs: None,
                    restarts: None,
                    detail: Some("not loaded".to_owned()),
                },
            }
        })
        .buffered(PROBE_CONCURRENCY)
        .collect()
        .await
}

// ---------------------------------------------------------------------------
// macOS launchd scheduled jobs collector
// ---------------------------------------------------------------------------

#[derive(Debug, Default, PartialEq, Eq)]
pub struct LaunchctlPrintInfo {
    pub state: Option<String>,
    pub runs: Option<u64>,
    pub last_exit_code: Option<i32>,
    pub pid: Option<u32>,
    pub stdout_path: Option<String>,
    pub stderr_path: Option<String>,
}

/// Parses `launchctl print gui/<uid>/<label>` output into typed status fields.
///
/// Only top-level service properties (single-tab or <=4-space indentation) populate `state`,
/// `runs`, `last_exit_code`, and `pid`, so nested sections such as event channels or Mach
/// endpoints (`\t\tstate = active`) never overwrite the service's own `state = running`.
pub fn parse_launchctl_print(raw: &str) -> LaunchctlPrintInfo {
    let mut info = LaunchctlPrintInfo::default();
    for line in raw.lines() {
        let is_nested = line.starts_with("\t\t") || line.starts_with("        ");
        let trimmed = line.trim();
        if let Some(v) = trimmed.strip_prefix("state = ") {
            if !is_nested && info.state.is_none() {
                info.state = Some(v.trim().to_owned());
            }
        } else if let Some(v) = trimmed.strip_prefix("runs = ") {
            if !is_nested && info.runs.is_none() {
                info.runs = v.trim().parse().ok();
            }
        } else if let Some(v) = trimmed.strip_prefix("last exit code = ") {
            // `last exit code = 0` or `last exit code = (never exited)`
            if !is_nested && info.last_exit_code.is_none() {
                info.last_exit_code = v.trim().parse().ok();
            }
        } else if let Some(v) = trimmed.strip_prefix("pid = ") {
            if !is_nested && info.pid.is_none() {
                info.pid = v.trim().parse().ok();
            }
        } else if let Some(v) = trimmed.strip_prefix("stdout path = ") {
            let p = v.trim();
            if !p.is_empty() && info.stdout_path.is_none() {
                info.stdout_path = Some(p.to_owned());
            }
        } else if let Some(v) = trimmed.strip_prefix("stderr path = ") {
            let p = v.trim();
            if !p.is_empty() && info.stderr_path.is_none() {
                info.stderr_path = Some(p.to_owned());
            }
        }
    }
    info
}

async fn current_uid_string(timeout: Duration) -> String {
    #[cfg(unix)]
    {
        let _ = timeout;
        rustix::process::geteuid().as_raw().to_string()
    }
    #[cfg(not(unix))]
    {
        run_cmd_with_timeout("/usr/bin/id", &["-u"], timeout)
            .await
            .map(|s| s.trim().to_owned())
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| "501".to_owned())
    }
}

async fn collect_launchd_schedules(
    cfg: &SchedulesConfig,
    now: Timestamp,
    timeout: Duration,
) -> Vec<ScheduledJobReport> {
    let dir = cfg
        .launchd_dir
        .clone()
        .or_else(|| dirs::home_dir().map(|h| h.join("Library").join("LaunchAgents")));
    let Some(dir) = dir else {
        return Vec::new();
    };
    let Ok(mut entries) = tokio::fs::read_dir(&dir).await else {
        return Vec::new();
    };
    let mut plist_paths = Vec::new();
    while let Ok(Some(entry)) = entries.next_entry().await {
        let path = entry.path();
        if path.extension().and_then(|e| e.to_str()) == Some("plist") {
            plist_paths.push(path);
        }
    }
    let uid = current_uid_string(timeout).await;
    let items: Vec<(PathBuf, String, SchedulesConfig)> = plist_paths
        .into_iter()
        .map(|path| (path, uid.clone(), cfg.clone()))
        .collect();
    let mut jobs: Vec<ScheduledJobReport> = stream::iter(items)
        .map(|(path, uid, cfg)| async move {
            let path_str = path.to_string_lossy().into_owned();
            let json_text = run_cmd_with_timeout(
                "/usr/bin/plutil",
                &["-convert", "json", "-o", "-", &path_str],
                timeout,
            )
            .await?;
            let plist = serde_json::from_str::<serde_json::Value>(&json_text).ok()?;
            let label = plist.get("Label").and_then(|v| v.as_str())?;
            if !matches_include_exclude(label, &cfg.launchd_include, &cfg.launchd_exclude) {
                return None;
            }
            let target = format!("gui/{uid}/{label}");
            let lc_info = run_cmd_with_timeout("/bin/launchctl", &["print", &target], timeout)
                .await
                .map(|out| parse_launchctl_print(&out));
            build_launchd_job(&plist, lc_info.as_ref(), &cfg, now)
        })
        .buffer_unordered(PROBE_CONCURRENCY)
        .filter_map(|job| async move { job })
        .collect()
        .await;
    jobs.sort_by(|a, b| a.id.cmp(&b.id));
    jobs
}

/// Converts a parsed LaunchAgent plist JSON + optional `launchctl print` info into a
/// [`ScheduledJobReport`]. Returns `None` for pure `KeepAlive` daemons with no schedule.
pub fn build_launchd_job(
    plist: &serde_json::Value,
    lc: Option<&LaunchctlPrintInfo>,
    cfg: &SchedulesConfig,
    now: Timestamp,
) -> Option<ScheduledJobReport> {
    let label = plist.get("Label")?.as_str()?.trim();
    if label.is_empty() {
        return None;
    }
    let start_interval = plist.get("StartInterval").and_then(|v| v.as_u64());
    let calendar = plist.get("StartCalendarInterval");
    let has_watch_paths = plist
        .get("WatchPaths")
        .and_then(|v| v.as_array())
        .is_some_and(|a| !a.is_empty());

    // Skip pure KeepAlive daemons that have no timer/calendar schedule.
    if start_interval.is_none() && calendar.is_none() {
        return None;
    }

    let disabled = plist
        .get("Disabled")
        .and_then(|v| v.as_bool())
        .unwrap_or(false)
        || lc.is_none();

    let (schedule_human, schedule_raw, expected_interval_secs) =
        describe_launchd_schedule(start_interval, calendar, has_watch_paths);

    let runs = lc.and_then(|i| i.runs);
    let last_exit_code = lc.and_then(|i| i.last_exit_code);
    let is_running = lc.and_then(|i| i.state.as_deref()) == Some("running");

    let stdout_path = lc
        .and_then(|i| i.stdout_path.as_deref())
        .or_else(|| plist.get("StandardOutPath").and_then(|v| v.as_str()));
    let stderr_path = lc
        .and_then(|i| i.stderr_path.as_deref())
        .or_else(|| plist.get("StandardErrorPath").and_then(|v| v.as_str()));

    // Non-empty log files persist across macOS reboots even after `launchctl print` resets
    // `runs` to 0, proving the job has executed previously.
    let log_mtime = latest_mtime([stderr_path, stdout_path]);

    let state = if disabled {
        ScheduleState::Disabled
    } else if is_running {
        ScheduleState::Running
    } else if last_exit_code.is_some_and(|c| c != 0) {
        ScheduleState::Failing
    } else if runs == Some(0) && log_mtime.is_none() {
        ScheduleState::NeverRun
    } else {
        ScheduleState::Ok
    };

    let last_run_at = log_mtime;

    let next_run_at = if !disabled {
        compute_launchd_next_run(start_interval, calendar, last_run_at, runs, now)
    } else {
        None
    };

    let last_error = if state == ScheduleState::Failing {
        read_failing_log_tail(stderr_path, stdout_path)
    } else {
        None
    };

    let command_preview = extract_launchd_command(plist).map(|cmd| {
        let redacted = redact_secrets(&cmd);
        redacted.chars().take(SCHEDULE_COMMAND_CHARS_MAX).collect()
    });

    let category = classify_category(label, label, &cfg.categories, &cfg.os_timer_prefixes);

    Some(ScheduledJobReport {
        id: label.to_owned(),
        name: label.to_owned(),
        category,
        enabled: !disabled,
        schedule_human,
        schedule_raw,
        expected_interval_secs,
        state,
        last_run_at,
        next_run_at,
        last_duration_ms: None,
        last_exit_code,
        run_count: runs,
        last_error,
        command_preview,
        deep_link: None,
    })
}

fn describe_launchd_schedule(
    interval: Option<u64>,
    calendar: Option<&serde_json::Value>,
    watch_paths: bool,
) -> (String, String, Option<u64>) {
    let mut parts_human = Vec::new();
    let mut parts_raw = Vec::new();
    let mut expected = interval;

    if let Some(secs) = interval {
        parts_human.push(format_interval_human(secs));
        parts_raw.push(format!("StartInterval={secs}"));
    }
    if let Some(cal) = calendar {
        let (h, r, cal_secs) = describe_calendar_interval(cal);
        parts_human.push(h);
        parts_raw.push(r);
        if expected.is_none() {
            expected = cal_secs;
        }
    }
    if watch_paths {
        parts_human.push("+ WatchPaths".to_owned());
    }
    (parts_human.join(" "), parts_raw.join("; "), expected)
}

fn describe_calendar_interval(cal: &serde_json::Value) -> (String, String, Option<u64>) {
    if let Some(arr) = cal.as_array() {
        let raw = format!("StartCalendarInterval={cal}");
        if arr.len() > 1 {
            return (format!("Calendar ({} slots)", arr.len()), raw, Some(86_400));
        }
        if let Some(first) = arr.first() {
            return describe_calendar_dict(first);
        }
    }
    describe_calendar_dict(cal)
}

fn describe_calendar_dict(obj: &serde_json::Value) -> (String, String, Option<u64>) {
    let month = obj.get("Month").and_then(|v| v.as_u64());
    let day = obj.get("Day").and_then(|v| v.as_u64());
    let weekday = obj.get("Weekday").and_then(|v| v.as_u64());
    let hour = obj.get("Hour").and_then(|v| v.as_u64());
    let minute = obj.get("Minute").and_then(|v| v.as_u64()).unwrap_or(0);
    let raw = format!("StartCalendarInterval={obj}");
    if month.is_some() || day.is_some() {
        let time_str = match hour {
            Some(h) => format!("{h:02}:{minute:02}"),
            None => format!(":{minute:02}"),
        };
        let label = match (month, day) {
            (Some(m), Some(d)) => format!("Yearly {m:02}-{d:02} {time_str}"),
            (Some(m), None) => format!("Month {m:02} {time_str}"),
            (None, Some(d)) => format!("Monthly day {d} {time_str}"),
            (None, None) => unreachable!(),
        };
        return (label, raw, None);
    }
    match (weekday, hour) {
        (Some(wd), Some(h)) => (
            format!("{} {:02}:{:02}", weekday_name(wd), h, minute),
            raw,
            Some(604_800),
        ),
        (None, Some(h)) => (format!("Daily {:02}:{:02}", h, minute), raw, Some(86_400)),
        (None, None) => (format!("Hourly :{minute:02}"), raw, Some(3_600)),
        (Some(wd), None) => (
            format!("{} hourly :{minute:02}", weekday_name(wd)),
            raw,
            Some(604_800),
        ),
    }
}

fn weekday_name(wd: u64) -> &'static str {
    match wd % 7 {
        0 => "Sun",
        1 => "Mon",
        2 => "Tue",
        3 => "Wed",
        4 => "Thu",
        5 => "Fri",
        _ => "Sat",
    }
}

/// Minimum gap after an observed `last_run_at` before a single-slot daily/weekly/monthly/yearly
/// pure `StartCalendarInterval` job can select its next local wall-clock slot. Prevents a
/// timezone offset shift or DST fallback from selecting a duplicate slot ~1h after a clean run.
const SINGLE_SLOT_CALENDAR_MIN_GAP: TimeDelta = TimeDelta::hours(12);

fn compute_launchd_next_run(
    interval: Option<u64>,
    calendar: Option<&serde_json::Value>,
    last_run_at: Option<Timestamp>,
    runs: Option<u64>,
    now: Timestamp,
) -> Option<Timestamp> {
    compute_launchd_next_run_in_tz(interval, calendar, last_run_at, runs, now, &Local)
}

fn compute_launchd_next_run_in_tz<Tz: TimeZone>(
    interval: Option<u64>,
    calendar: Option<&serde_json::Value>,
    last_run_at: Option<Timestamp>,
    runs: Option<u64>,
    now: Timestamp,
    tz: &Tz,
) -> Option<Timestamp> {
    let mut earliest: Option<Timestamp> = None;
    if let Some(cal) = calendar {
        let slots: Vec<&serde_json::Map<String, serde_json::Value>> =
            if let Some(obj) = cal.as_object() {
                vec![obj]
            } else if let Some(arr) = cal.as_array() {
                arr.iter().filter_map(|v| v.as_object()).collect()
            } else {
                Vec::new()
            };
        let is_single_slot_pure_calendar =
            interval.is_none() && slots.len() == 1 && cal.as_array().is_none_or(|a| a.len() == 1);
        let local_now = now.with_timezone(tz);
        for obj in slots {
            let minute = obj.get("Minute").and_then(|v| v.as_u64()).unwrap_or(0) as u32;
            let hour = obj.get("Hour").and_then(|v| v.as_u64()).map(|v| v as u32);
            let day = obj.get("Day").and_then(|v| v.as_u64()).map(|v| v as u32);
            let month = obj.get("Month").and_then(|v| v.as_u64()).map(|v| v as u32);
            let weekday = obj
                .get("Weekday")
                .and_then(|v| v.as_u64())
                .map(|v| (v % 7) as u32);
            let min_next = if is_single_slot_pure_calendar && hour.is_some() {
                last_run_at.map(|last| last + SINGLE_SLOT_CALENDAR_MIN_GAP)
            } else {
                None
            };
            // Account for skipping a duplicate slot at `day_offset == 1` when a backward TZ/DST
            // shift crosses local midnight:
            // - yearly (leap year): 1 + 366 = 367 -> 368
            // - monthly (day 31 across a 30-day month, e.g. Aug 31 -> Oct 31): 1 + 61 = 62 -> 63
            // - weekly: 1 + 7 = 8 -> 9
            let max_days = if month.is_some() {
                368
            } else if day.is_some() {
                63
            } else {
                9
            };
            for day_offset in 0..max_days {
                let candidate_date = local_now.date_naive() + TimeDelta::days(day_offset);
                if let Some(m) = month
                    && candidate_date.month() != m
                {
                    continue;
                }
                if let Some(d) = day
                    && candidate_date.day() != d
                {
                    continue;
                }
                if let Some(wd) = weekday
                    && candidate_date.weekday().num_days_from_sunday() != wd
                {
                    continue;
                }
                let h = match hour {
                    Some(h) => h,
                    None if day_offset == 0 => {
                        let cur_h = local_now.hour();
                        if local_now.minute() < minute {
                            cur_h
                        } else if cur_h < 23 {
                            cur_h + 1
                        } else {
                            continue;
                        }
                    }
                    None => 0,
                };
                if let Some(naive_dt) = candidate_date.and_hms_opt(h, minute, 0)
                    && let Some(local_dt) = tz.from_local_datetime(&naive_dt).earliest()
                {
                    let utc_dt = local_dt.with_timezone(&Utc);
                    if utc_dt > now && min_next.is_none_or(|min| utc_dt >= min) {
                        if earliest.is_none_or(|prev| utc_dt < prev) {
                            earliest = Some(utc_dt);
                        }
                        break;
                    }
                }
            }
        }
    }
    // `last_run_at` for launchd comes from stdout/stderr log mtime, which stops updating when a
    // clean run prints nothing. Only derive a `next_run_at` from `last_run_at + StartInterval`
    // when it lands in the future AND `runs != Some(0)`: after a reboot or reload (`runs == 0`),
    // launchd restarts its `StartInterval` timer from load/boot, so a pre-reboot log mtime cannot
    // determine when the next interval run will fire.
    if runs != Some(0)
        && let (Some(secs), Some(last)) = (interval, last_run_at)
    {
        let candidate = last + TimeDelta::seconds(secs as i64);
        if candidate > now && earliest.is_none_or(|prev| candidate < prev) {
            earliest = Some(candidate);
        }
    }
    earliest
}

fn latest_mtime(paths: [Option<&str>; 2]) -> Option<Timestamp> {
    paths
        .into_iter()
        .flatten()
        .filter_map(|p| {
            let meta = std::fs::metadata(p).ok()?;
            // Ignore empty log files: launchd creates 0-byte stdout/stderr files at load time,
            // so their mtime reflects creation rather than a job run.
            if meta.len() == 0 {
                return None;
            }
            meta.modified().ok()
        })
        .map(DateTime::<Utc>::from)
        .max()
}

/// Reads at most the final 64 KiB of a failing job's log so large log files never cause
/// memory or CPU spikes during periodic host reporting.
fn read_tail_bytes(path: &str, max_bytes: u64) -> Option<String> {
    use std::io::{Read, Seek, SeekFrom};
    let mut file = std::fs::File::open(path).ok()?;
    let len = file.metadata().ok()?.len();
    let start = len.saturating_sub(max_bytes);
    if start > 0 {
        file.seek(SeekFrom::Start(start)).ok()?;
    }
    let mut buf = Vec::with_capacity((len - start) as usize);
    file.take(max_bytes).read_to_end(&mut buf).ok()?;
    Some(String::from_utf8_lossy(&buf).into_owned())
}

fn read_failing_log_tail(stderr_path: Option<&str>, stdout_path: Option<&str>) -> Option<String> {
    const MAX_LOG_READ_BYTES: u64 = 64 * 1024;
    for path in [stderr_path, stdout_path].into_iter().flatten() {
        if let Some(content) = read_tail_bytes(path, MAX_LOG_READ_BYTES)
            && let Some(tail) = redact_tail(&content, 15, SCHEDULE_ERROR_BYTES_MAX)
        {
            return Some(tail);
        }
    }
    None
}

fn extract_launchd_command(plist: &serde_json::Value) -> Option<String> {
    if let Some(arr) = plist.get("ProgramArguments").and_then(|v| v.as_array()) {
        let joined: Vec<&str> = arr.iter().filter_map(|v| v.as_str()).collect();
        if !joined.is_empty() {
            return Some(joined.join(" "));
        }
    }
    plist
        .get("Program")
        .and_then(|v| v.as_str())
        .map(str::to_owned)
}

// ---------------------------------------------------------------------------
// T3 Code read-only `statev2.sqlite` (`scheduled_tasks`) collector
// ---------------------------------------------------------------------------

/// Reads `scheduled_tasks` from a T3 Code `statev2.sqlite` database strictly read-only.
pub fn collect_t3_schedules(
    db_path: &Path,
    cfg: &SchedulesConfig,
) -> Result<Vec<ScheduledJobReport>> {
    let conn = Connection::open_with_flags(
        db_path,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )
    .with_context(|| format!("opening T3 state DB read-only at {}", db_path.display()))?;
    conn.busy_timeout(Duration::from_secs(2))?;
    conn.pragma_update(None, "query_only", "ON")?;

    let mut stmt = conn.prepare(
        "SELECT task_id, title, prompt, enabled, schedule_json, thread_id, \
                next_run_at, last_run_at, last_run_status, last_run_error, run_count \
         FROM scheduled_tasks ORDER BY title",
    )?;
    let rows = stmt.query_map([], |r| {
        Ok((
            r.get::<_, String>(0)?,
            r.get::<_, String>(1)?,
            r.get::<_, String>(2)?,
            r.get::<_, i64>(3)? != 0,
            r.get::<_, String>(4)?,
            r.get::<_, Option<String>>(5)?,
            r.get::<_, Option<String>>(6)?,
            r.get::<_, Option<String>>(7)?,
            r.get::<_, String>(8)?,
            r.get::<_, Option<String>>(9)?,
            r.get::<_, i64>(10)?,
        ))
    })?;

    let mut out = Vec::new();
    for row in rows {
        let (
            task_id,
            title,
            prompt,
            enabled,
            schedule_json,
            thread_id,
            next_run_raw,
            last_run_raw,
            last_status,
            last_error,
            run_count,
        ) = row?;

        let (schedule_human, expected_interval_secs) = describe_t3_schedule(&schedule_json);
        let state = if !enabled {
            ScheduleState::Disabled
        } else {
            match last_status.to_ascii_lowercase().as_str() {
                "running" | "in_progress" => ScheduleState::Running,
                "failed" | "error" => ScheduleState::Failing,
                "never" | "" => ScheduleState::NeverRun,
                _ => ScheduleState::Ok,
            }
        };

        let last_run_at = last_run_raw
            .as_deref()
            .and_then(|s| DateTime::parse_from_rfc3339(s).ok())
            .map(|dt| dt.with_timezone(&Utc));
        let next_run_at = next_run_raw
            .as_deref()
            .and_then(|s| DateTime::parse_from_rfc3339(s).ok())
            .map(|dt| dt.with_timezone(&Utc));

        let deep_link = thread_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(|tid| match cfg.t3_link_base.as_deref() {
                Some(base) => format!("{}/{tid}", base.trim_end_matches('/')),
                None => format!("t3://thread/{tid}"),
            });

        let redacted_prompt: String = redact_secrets(&prompt)
            .split_whitespace()
            .collect::<Vec<_>>()
            .join(" ")
            .chars()
            .take(SCHEDULE_COMMAND_CHARS_MAX)
            .collect();

        let redacted_err = last_error
            .as_deref()
            .and_then(|e| redact_tail(e, 15, SCHEDULE_ERROR_BYTES_MAX));

        let category = classify_category(&task_id, &title, &cfg.categories, &cfg.os_timer_prefixes);
        let category = if category == ScheduleCategory::Other {
            ScheduleCategory::AgentOps
        } else {
            category
        };

        out.push(ScheduledJobReport {
            id: task_id,
            name: title,
            category,
            enabled,
            schedule_human,
            schedule_raw: schedule_json.chars().take(500).collect(),
            expected_interval_secs,
            state,
            last_run_at,
            next_run_at,
            last_duration_ms: None,
            last_exit_code: (state == ScheduleState::Failing).then_some(1),
            run_count: Some(run_count.max(0) as u64),
            last_error: redacted_err,
            command_preview: (!redacted_prompt.is_empty()).then_some(redacted_prompt),
            deep_link,
        });
    }
    Ok(out)
}

/// Normalizes T3's `schedule_json` into `(schedule_human, expected_interval_secs)`.
pub fn describe_t3_schedule(schedule_json: &str) -> (String, Option<u64>) {
    let Ok(v) = serde_json::from_str::<serde_json::Value>(schedule_json) else {
        return ("Scheduled".to_owned(), None);
    };
    match v.get("type").and_then(|t| t.as_str()) {
        Some("interval") => {
            let secs = v
                .get("everyMs")
                .and_then(|n| n.as_u64())
                .map(|ms| (ms / 1_000).max(1));
            match secs {
                Some(s) => (format_interval_human(s), Some(s)),
                None => ("Interval".to_owned(), None),
            }
        }
        Some("fixed_time") => {
            let tod = v
                .get("timeOfDay")
                .and_then(|s| s.as_str())
                .unwrap_or("00:00");
            let tz = v
                .get("timezone")
                .and_then(|s| s.as_str())
                .map(|t| match t {
                    "Asia/Tokyo" => " JST",
                    "UTC" => " UTC",
                    _ => "",
                })
                .unwrap_or("");
            if let Some(days) = v
                .get("weekdays")
                .or_else(|| v.get("daysOfWeek"))
                .and_then(|d| d.as_array())
                .filter(|a| !a.is_empty() && a.len() < 7)
            {
                let labels: Vec<&str> = days
                    .iter()
                    .filter_map(|d| d.as_u64().map(weekday_name))
                    .collect();
                (format!("{} {tod}{tz}", labels.join(",")), Some(604_800))
            } else {
                (format!("Daily {tod}{tz}"), Some(86_400))
            }
        }
        Some("once") => {
            let run_at = v.get("runAt").and_then(|s| s.as_str()).unwrap_or("");
            let short = run_at.get(..16).unwrap_or(run_at);
            (format!("Once {short}"), None)
        }
        _ => ("Scheduled".to_owned(), None),
    }
}

// ---------------------------------------------------------------------------
// Linux systemd timers & crontab collectors
// ---------------------------------------------------------------------------

#[derive(Debug, Deserialize)]
struct SystemdTimerJson {
    unit: String,
    #[serde(default)]
    activates: Option<String>,
    #[serde(default)]
    next: Option<u64>,
    #[serde(default)]
    last: Option<u64>,
}

fn build_systemctl_list_timers_args(bus: SystemdBus) -> Vec<&'static str> {
    match bus {
        SystemdBus::System => vec!["list-timers", "--all", "--output=json", "--no-pager"],
        SystemdBus::User => vec![
            "--user",
            "list-timers",
            "--all",
            "--output=json",
            "--no-pager",
        ],
    }
}

fn build_systemctl_show_timers_args(bus: SystemdBus, timers: &[SystemdTimerJson]) -> Vec<String> {
    let mut args = Vec::with_capacity(timers.len() * 2 + 3);
    if bus == SystemdBus::User {
        args.push("--user".to_owned());
    }
    args.push("show".to_owned());
    args.push(
        "--property=Id,Description,ActiveState,SubState,Result,ExecMainStatus,ExecMainStartTimestampUSec,ExecMainExitTimestampUSec,UnitFileState,TimersCalendar,TimersMonotonic"
            .to_owned(),
    );
    for t in timers {
        args.push(t.unit.clone());
        if let Some(svc) = &t.activates {
            args.push(svc.clone());
        }
    }
    args
}

fn build_journalctl_tail_args(bus: SystemdBus, svc_unit: &str) -> Vec<&str> {
    match bus {
        SystemdBus::System => vec!["-u", svc_unit, "-n", "20", "--no-pager", "-o", "cat"],
        SystemdBus::User => vec![
            "--user",
            "-u",
            svc_unit,
            "-n",
            "20",
            "--no-pager",
            "-o",
            "cat",
        ],
    }
}

async fn collect_systemd_schedule_jobs_with_bins(
    systemctl_bin: &str,
    journalctl_bin: &str,
    cfg: &SchedulesConfig,
    timeout: Duration,
) -> Option<Vec<ScheduledJobReport>> {
    if !cfg.systemd_timers && !cfg.systemd_user_timers {
        return None;
    }
    let sys_fut = async {
        if cfg.systemd_timers {
            collect_systemd_timers_with_bins(
                systemctl_bin,
                journalctl_bin,
                cfg,
                SystemdBus::System,
                timeout,
            )
            .await
        } else {
            Vec::new()
        }
    };
    let user_fut = async {
        if cfg.systemd_user_timers {
            collect_systemd_timers_with_bins(
                systemctl_bin,
                journalctl_bin,
                cfg,
                SystemdBus::User,
                timeout,
            )
            .await
        } else {
            Vec::new()
        }
    };
    let (mut jobs, user_jobs) = tokio::join!(sys_fut, user_fut);
    jobs.extend(user_jobs);
    jobs.sort_by(|a, b| a.id.cmp(&b.id));
    Some(jobs)
}

async fn collect_systemd_timers_with_bins(
    systemctl_bin: &str,
    journalctl_bin: &str,
    cfg: &SchedulesConfig,
    bus: SystemdBus,
    timeout: Duration,
) -> Vec<ScheduledJobReport> {
    let list_args = build_systemctl_list_timers_args(bus);
    let Some(raw) = run_cmd_with_timeout(systemctl_bin, &list_args, timeout).await else {
        return Vec::new();
    };
    let Ok(timers) = serde_json::from_str::<Vec<SystemdTimerJson>>(&raw) else {
        return Vec::new();
    };
    if timers.is_empty() {
        return Vec::new();
    }

    // Batch `systemctl [--user] show` across all timer + service units in one call.
    let show_args = build_systemctl_show_timers_args(bus, &timers);
    let arg_refs: Vec<&str> = show_args.iter().map(String::as_str).collect();
    let show_raw = run_cmd_with_timeout(systemctl_bin, &arg_refs, timeout)
        .await
        .unwrap_or_default();
    let mut jobs = parse_systemd_timers_with_show_for_bus(&raw, &show_raw, cfg, bus);

    // Populate redacted journal tails only for failing units (with bounded concurrency).
    let failing_indices: Vec<(usize, String)> = jobs
        .iter()
        .enumerate()
        .filter(|(_, job)| job.state == ScheduleState::Failing)
        .map(|(idx, job)| {
            let svc_unit = job.command_preview.clone().unwrap_or_else(|| {
                job.id
                    .strip_prefix("user:")
                    .unwrap_or(&job.id)
                    .replace(".timer", ".service")
            });
            (idx, svc_unit)
        })
        .collect();
    let tails: Vec<(usize, Option<String>)> = stream::iter(failing_indices)
        .map(|(idx, svc_unit)| async move {
            let journal_args = build_journalctl_tail_args(bus, &svc_unit);
            let tail = run_cmd_with_timeout(journalctl_bin, &journal_args, timeout)
                .await
                .and_then(|log| redact_tail(&log, 15, SCHEDULE_ERROR_BYTES_MAX));
            (idx, tail)
        })
        .buffer_unordered(PROBE_CONCURRENCY)
        .collect()
        .await;
    for (idx, tail) in tails {
        if let Some(tail) = tail {
            jobs[idx].last_error = Some(tail);
        }
    }
    jobs
}

/// Pure parser combining `systemctl list-timers --all --output=json` and `systemctl show`.
pub fn parse_systemd_timers_with_show(
    timers_json: &str,
    show_output: &str,
    cfg: &SchedulesConfig,
) -> Vec<ScheduledJobReport> {
    parse_systemd_timers_with_show_for_bus(timers_json, show_output, cfg, SystemdBus::System)
}

/// Pure parser combining `systemctl --user list-timers --all --output=json` and
/// `systemctl --user show`, prefixing job IDs with `user:` so user timers never collide with
/// identically named system timers in the shared `systemd` schedule batch.
pub fn parse_systemd_user_timers_with_show(
    timers_json: &str,
    show_output: &str,
    cfg: &SchedulesConfig,
) -> Vec<ScheduledJobReport> {
    parse_systemd_timers_with_show_for_bus(timers_json, show_output, cfg, SystemdBus::User)
}

fn parse_systemd_timers_with_show_for_bus(
    timers_json: &str,
    show_output: &str,
    cfg: &SchedulesConfig,
    bus: SystemdBus,
) -> Vec<ScheduledJobReport> {
    let Ok(timers) = serde_json::from_str::<Vec<SystemdTimerJson>>(timers_json) else {
        return Vec::new();
    };
    let mut props_by_unit: BTreeMap<String, BTreeMap<String, String>> = BTreeMap::new();
    for block in split_kv_blocks(show_output) {
        if let Some(id) = block.get("Id").cloned() {
            props_by_unit.insert(id, block);
        }
    }

    let mut out = Vec::with_capacity(timers.len());
    for timer in timers {
        let t_props = props_by_unit.get(&timer.unit);
        let svc_name = timer
            .activates
            .clone()
            .unwrap_or_else(|| timer.unit.replace(".timer", ".service"));
        let s_props = props_by_unit.get(&svc_name);

        let enabled = t_props
            .and_then(|p| p.get("ActiveState"))
            .map(|s| s == "active" || s == "waiting")
            .unwrap_or(true);
        let svc_active = s_props
            .and_then(|p| p.get("ActiveState"))
            .map(String::as_str)
            .unwrap_or("");
        let svc_result = s_props
            .and_then(|p| p.get("Result"))
            .map(String::as_str)
            .unwrap_or("");
        let exit_code = s_props
            .and_then(|p| p.get("ExecMainStatus"))
            .and_then(|v| v.parse::<i32>().ok());

        let last_run_at = timer.last.and_then(usec_to_timestamp);
        let next_run_at = timer.next.and_then(usec_to_timestamp);

        let last_duration_ms = match (
            s_props
                .and_then(|p| p.get("ExecMainStartTimestampUSec"))
                .and_then(|v| parse_systemd_usec(v)),
            s_props
                .and_then(|p| p.get("ExecMainExitTimestampUSec"))
                .and_then(|v| parse_systemd_usec(v)),
        ) {
            (Some(start), Some(end)) if end >= start => {
                Some(end.signed_duration_since(start).num_milliseconds().max(0) as u64)
            }
            _ => None,
        };

        let state = if !enabled {
            ScheduleState::Disabled
        } else if svc_active == "activating" || svc_active == "active" {
            ScheduleState::Running
        } else if svc_active == "failed"
            || (svc_result != "success" && !svc_result.is_empty())
            || exit_code.is_some_and(|c| c != 0)
        {
            ScheduleState::Failing
        } else if last_run_at.is_none() {
            ScheduleState::NeverRun
        } else {
            ScheduleState::Ok
        };

        let cal_spec = t_props
            .and_then(|p| p.get("TimersCalendar"))
            .filter(|s| !s.is_empty())
            .cloned();
        let mono_spec = t_props
            .and_then(|p| p.get("TimersMonotonic"))
            .filter(|s| !s.is_empty())
            .cloned();
        let (schedule_human, schedule_raw, expected_interval_secs) = describe_systemd_timer_spec(
            cal_spec.as_deref(),
            mono_spec.as_deref(),
            last_run_at,
            next_run_at,
        );

        let name = t_props
            .and_then(|p| p.get("Description"))
            .filter(|s| !s.is_empty())
            .cloned()
            .unwrap_or_else(|| timer.unit.clone());

        let job_id = bus.timer_job_id(&timer.unit);
        let category = classify_category(&job_id, &name, &cfg.categories, &cfg.os_timer_prefixes);

        out.push(ScheduledJobReport {
            id: job_id,
            name,
            category,
            enabled,
            schedule_human,
            schedule_raw,
            expected_interval_secs,
            state,
            last_run_at,
            next_run_at,
            last_duration_ms,
            last_exit_code: exit_code,
            run_count: None,
            last_error: (state == ScheduleState::Failing && !svc_result.is_empty())
                .then(|| format!("systemd result={svc_result}")),
            command_preview: Some(svc_name),
            deep_link: None,
        });
    }
    out.sort_by(|a, b| a.id.cmp(&b.id));
    out
}

/// Strips ephemeral systemd `; next_elapse=...` clauses before bounding `schedule_raw` so
/// variable-length wall-clock timestamps never shift a 500-character truncation boundary.
fn strip_systemd_next_elapse(raw: &str) -> String {
    if !raw.contains("next_elapse=") {
        return raw.to_owned();
    }
    let mut out = String::with_capacity(raw.len());
    let mut rest = raw;
    while let Some(idx) = rest.find("next_elapse=") {
        let trimmed_ws = rest[..idx].trim_end();
        let kept = trimmed_ws
            .strip_suffix(';')
            .map(str::trim_end)
            .unwrap_or(trimmed_ws);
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
    out
}

fn describe_systemd_timer_spec(
    cal: Option<&str>,
    mono: Option<&str>,
    last: Option<Timestamp>,
    next: Option<Timestamp>,
) -> (String, String, Option<u64>) {
    let raw = match (cal, mono) {
        (Some(c), _) => strip_systemd_next_elapse(c).chars().take(500).collect(),
        (None, Some(m)) => strip_systemd_next_elapse(m).chars().take(500).collect(),
        (None, None) => String::new(),
    };
    let inferred_secs = match (last, next) {
        (Some(l), Some(n)) if n > l => {
            let diff = n.signed_duration_since(l).num_seconds();
            (diff > 0 && diff <= 31 * 86_400).then_some(diff as u64)
        }
        _ => None,
    };
    if let Some(m) = mono
        && let Some(secs) = extract_systemd_monotonic_secs(m)
    {
        return (format_interval_human(secs), raw, Some(secs));
    }
    if let Some(c) = cal {
        let exprs: Vec<&str> = c
            .split("OnCalendar=")
            .skip(1)
            .filter_map(|s| {
                let expr = s.split([';', '}']).next().map(str::trim).unwrap_or("");
                (!expr.is_empty()).then_some(expr)
            })
            .collect();
        if !exprs.is_empty() {
            return (
                exprs.join(", ").chars().take(120).collect(),
                raw,
                inferred_secs,
            );
        }
    }
    let human = inferred_secs
        .map(format_interval_human)
        .unwrap_or_else(|| "Systemd timer".to_owned());
    (human, raw, inferred_secs)
}

fn extract_systemd_monotonic_secs(spec: &str) -> Option<u64> {
    for key in [
        "OnUnitActiveUSec=",
        "OnUnitActiveSec=",
        "OnUnitInactiveUSec=",
        "OnUnitInactiveSec=",
    ] {
        for after in spec.split(key).skip(1) {
            let token = after.split([';', '}']).next().unwrap_or("").trim();
            if let Some(secs) = parse_systemd_duration_secs(token) {
                return Some(secs);
            }
        }
    }
    None
}

fn parse_systemd_duration_secs(raw: &str) -> Option<u64> {
    let mut total: u64 = 0;
    for part in raw.split_whitespace() {
        let secs = if let Some(n) = part.strip_suffix("month") {
            // systemd USEC_PER_MONTH = 30.4375 days = 2,629,800 s
            n.parse::<u64>().ok()?.checked_mul(2_629_800)?
        } else if let Some(n) = part.strip_suffix("min") {
            n.parse::<u64>().ok()?.checked_mul(60)?
        } else if let Some(n) = part.strip_suffix("ms") {
            n.parse::<u64>().ok()? / 1_000
        } else if let Some(n) = part.strip_suffix("us") {
            n.parse::<u64>().ok()? / 1_000_000
        } else if let Some(n) = part.strip_suffix('y') {
            // systemd USEC_PER_YEAR = 365.25 days = 31,557,600 s
            n.parse::<u64>().ok()?.checked_mul(31_557_600)?
        } else if let Some(n) = part.strip_suffix('w') {
            n.parse::<u64>().ok()?.checked_mul(604_800)?
        } else if let Some(n) = part.strip_suffix('d') {
            n.parse::<u64>().ok()?.checked_mul(86_400)?
        } else if let Some(n) = part.strip_suffix('h') {
            n.parse::<u64>().ok()?.checked_mul(3_600)?
        } else {
            let n = part.strip_suffix('s')?;
            if let Some((whole, frac)) = n.split_once('.') {
                if frac.is_empty() || !frac.bytes().all(|b| b.is_ascii_digit()) {
                    return None;
                }
                whole.parse::<u64>().ok()?
            } else {
                n.parse::<u64>().ok()?
            }
        };
        total = total.checked_add(secs)?;
    }
    (total > 0).then_some(total)
}

fn usec_to_timestamp(usec: u64) -> Option<Timestamp> {
    if usec == 0 || usec > i64::MAX as u64 {
        return None;
    }
    DateTime::from_timestamp_micros(usec as i64)
}

fn parse_systemd_usec(raw: &str) -> Option<Timestamp> {
    let v: u64 = raw.trim().parse().ok()?;
    usec_to_timestamp(v)
}

async fn collect_crontab_schedules(
    cfg: &SchedulesConfig,
    timeout: Duration,
) -> Vec<ScheduledJobReport> {
    let Some(raw) = run_cmd_with_timeout("crontab", &["-l"], timeout).await else {
        return Vec::new();
    };
    parse_crontab(&raw, cfg)
}

/// Parses `crontab -l` text into normalized [`ScheduledJobReport`] entries with redacted commands.
pub fn parse_crontab(raw: &str, cfg: &SchedulesConfig) -> Vec<ScheduledJobReport> {
    let mut out = Vec::new();
    for (idx, line) in raw.lines().enumerate() {
        let trimmed = line.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            continue;
        }
        // Skip env var assignments (`PATH=...`, `SHELL=...`).
        if let Some((lhs, _)) = trimmed.split_once('=')
            && !lhs.contains(char::is_whitespace)
            && !trimmed.starts_with('@')
        {
            continue;
        }
        let (schedule, command) = if trimmed.starts_with('@') {
            let Some((sched, cmd)) = trimmed.split_once(char::is_whitespace) else {
                continue;
            };
            (sched.to_owned(), cmd.trim().to_owned())
        } else {
            let parts: Vec<&str> = trimmed.split_whitespace().collect();
            if parts.len() < 6 {
                continue;
            }
            (parts[..5].join(" "), parts[5..].join(" "))
        };
        let redacted_cmd: String = redact_secrets(&command)
            .chars()
            .take(SCHEDULE_COMMAND_CHARS_MAX)
            .collect();
        let id = format!("cron-line-{}", idx + 1);
        let name: String = redacted_cmd.chars().take(80).collect();
        let category = classify_category(&id, &name, &cfg.categories, &cfg.os_timer_prefixes);
        out.push(ScheduledJobReport {
            id,
            name,
            category,
            enabled: true,
            schedule_human: schedule.clone(),
            schedule_raw: schedule,
            expected_interval_secs: None,
            state: ScheduleState::Ok,
            last_run_at: None,
            next_run_at: None,
            last_duration_ms: None,
            last_exit_code: None,
            run_count: None,
            last_error: None,
            command_preview: Some(redacted_cmd),
            deep_link: None,
        });
    }
    out
}

// ---------------------------------------------------------------------------
// Shared classification & formatting helpers
// ---------------------------------------------------------------------------

fn split_kv_blocks(raw: &str) -> Vec<BTreeMap<String, String>> {
    let mut blocks = Vec::new();
    let mut cur: BTreeMap<String, String> = BTreeMap::new();
    for line in raw.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            if !cur.is_empty() {
                blocks.push(std::mem::take(&mut cur));
            }
            continue;
        }
        if let Some((k, v)) = trimmed.split_once('=') {
            if matches!(k, "TimersMonotonic" | "TimersCalendar") {
                if !v.is_empty() {
                    cur.entry(k.to_owned())
                        .and_modify(|existing| {
                            existing.push(' ');
                            existing.push_str(v);
                        })
                        .or_insert_with(|| v.to_owned());
                }
            } else {
                cur.insert(k.to_owned(), v.to_owned());
            }
        }
    }
    if !cur.is_empty() {
        blocks.push(cur);
    }
    blocks
}

fn matches_include_exclude(label: &str, include: &[String], exclude: &[String]) -> bool {
    if !include.is_empty() && !include.iter().any(|p| prefix_or_glob_match(p, label)) {
        return false;
    }
    if exclude.iter().any(|p| prefix_or_glob_match(p, label)) {
        return false;
    }
    true
}

fn prefix_or_glob_match(pattern: &str, value: &str) -> bool {
    if let Some(prefix) = pattern.strip_suffix('*') {
        value.starts_with(prefix)
    } else {
        value == pattern || value.starts_with(pattern)
    }
}

fn classify_category(
    id: &str,
    name: &str,
    overrides: &BTreeMap<String, ScheduleCategory>,
    extra_os_prefixes: &[String],
) -> ScheduleCategory {
    let id_lower = id.to_ascii_lowercase();
    let prefix_id = id_lower.strip_prefix("user:").unwrap_or(&id_lower);
    let name_lower = name.to_ascii_lowercase();
    for (needle, cat) in overrides {
        let n = needle.to_ascii_lowercase();
        if id_lower.contains(&n) || name_lower.contains(&n) {
            return *cat;
        }
    }
    if DEFAULT_OS_TIMER_PREFIXES
        .iter()
        .any(|p| prefix_id.starts_with(p))
        || extra_os_prefixes
            .iter()
            .any(|p| prefix_id.starts_with(&p.to_ascii_lowercase()))
    {
        return ScheduleCategory::Os;
    }
    let combined = format!("{id_lower} {name_lower}");
    if combined.contains("backup")
        || combined.contains("snapshot")
        || combined.contains("restic")
        || combined.contains("replicate")
        || combined.contains("prune")
        || combined.contains("archive")
    {
        ScheduleCategory::Backup
    } else if combined.contains("cert")
        || combined.contains("vault")
        || combined.contains("egress")
        || combined.contains("security")
        || combined.contains("audit")
    {
        ScheduleCategory::Security
    } else if combined.contains("monitor")
        || combined.contains("heartbeat")
        || combined.contains("alert")
        || combined.contains("health")
        || combined.contains("disk-space")
        || combined.contains("storage-check")
    {
        ScheduleCategory::Monitoring
    } else if combined.contains("sync")
        || combined.contains("export")
        || combined.contains("upstream")
    {
        ScheduleCategory::Sync
    } else if combined.contains("dependabot")
        || combined.contains("cache")
        || combined.contains("clean")
        || combined.contains("gc")
    {
        ScheduleCategory::Maintenance
    } else if combined.contains("factory")
        || combined.contains("skills")
        || combined.contains("settle")
        || combined.contains("friction")
        || combined.contains("review")
    {
        ScheduleCategory::AgentOps
    } else {
        ScheduleCategory::Other
    }
}

fn format_interval_human(secs: u64) -> String {
    if secs >= 604_800 && secs.is_multiple_of(604_800) {
        let w = secs / 604_800;
        if w == 1 {
            "Weekly".to_owned()
        } else {
            format!("Every {w}w")
        }
    } else if secs >= 86_400 && secs.is_multiple_of(86_400) {
        let d = secs / 86_400;
        if d == 1 {
            "Daily".to_owned()
        } else {
            format!("Every {d}d")
        }
    } else if secs >= 3_600 && secs.is_multiple_of(3_600) {
        let h = secs / 3_600;
        if h == 1 {
            "Hourly".to_owned()
        } else {
            format!("Every {h}h")
        }
    } else if secs >= 60 && secs.is_multiple_of(60) {
        format!("Every {}m", secs / 60)
    } else {
        format!("Every {secs}s")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn secret_redaction_strips_tokens_urls_env_json_and_caps_tail() {
        let raw = "\x1b[31mERROR\x1b[0m failed calling https://alice:supersecret123@api.example.com/v1\n\
                   Authorization: Bearer eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiIxMjM0NTY3ODkwIn0.signaturepart\n\
                   BOARD_TOKEN=abcdef0123456789 RESTIC_PASSWORD=my-vault-pass\n\
                   ghp_1234567890abcdef1234567890abcdef1234 sk-live-secret1234567890\n\
                   {\"api_key\": \"secret-val-99\", \"ok\": false}\n\
                   --token mysecretcliarg";
        let clean = redact_secrets(raw);
        for leaked in [
            "supersecret123",
            "eyJhbGci",
            "abcdef0123456789",
            "my-vault-pass",
            "ghp_123456",
            "sk-live-secret",
            "secret-val-99",
            "mysecretcliarg",
            "\x1b[31m",
        ] {
            assert!(!clean.contains(leaked), "leaked {leaked:?} in:\n{clean}");
        }
        assert!(
            clean.contains("https://<redacted>@api.example.com/v1"),
            "{clean}"
        );
        assert!(clean.contains("BOARD_TOKEN=<redacted>"), "{clean}");
        assert!(clean.contains("\"api_key\": \"<redacted>\""), "{clean}");

        let huge = format!("{}\nFINAL_FAILURE_LINE", "x".repeat(4000));
        let tail = redact_tail(&huge, 15, SCHEDULE_ERROR_BYTES_MAX).unwrap();
        assert!(tail.len() <= SCHEDULE_ERROR_BYTES_MAX);
        assert!(tail.ends_with("FINAL_FAILURE_LINE"));
    }

    #[test]
    fn secret_redaction_splits_tab_separated_flags_and_tokens() {
        let raw = "cmd\t--token\tghp_1234567890abcdef1234\n\
                   cmd\t--secret\topaque-cli-secret\n\
                   cmd\t--api-key\t\tmulti-tab-secret\n\
                   Authorization:\tBearer\topaque-tab-bearer\n\
                   Bearer\tstandalone-tab-bearer\n\
                   X-API-Key:\ttab-header-key\n\
                   prefix\tghp_abcdef1234567890abcd\tsk-abcdef1234567890abcd\tsuffix";
        let clean = redact_secrets(raw);
        for leaked in [
            "ghp_1234567890abcdef1234",
            "opaque-cli-secret",
            "multi-tab-secret",
            "opaque-tab-bearer",
            "standalone-tab-bearer",
            "tab-header-key",
            "ghp_abcdef1234567890abcd",
            "sk-abcdef1234567890abcd",
        ] {
            assert!(!clean.contains(leaked), "leaked {leaked:?} in:\n{clean}");
        }
        assert!(clean.contains("cmd --token <redacted>"), "{clean}");
        assert!(clean.contains("cmd --secret <redacted>"), "{clean}");
        assert!(clean.contains("cmd --api-key <redacted>"), "{clean}");
        assert!(
            clean.contains("Authorization: Bearer <redacted>"),
            "{clean}"
        );
        assert!(clean.contains("Bearer <redacted>"), "{clean}");
        assert!(clean.contains("X-API-Key: <redacted>"), "{clean}");
        assert!(
            clean.contains("prefix <redacted> <redacted> suffix"),
            "{clean}"
        );
    }

    #[test]
    fn secret_redaction_matches_json_secret_keys_case_insensitively_with_utf8() {
        // Includes 'İ' (U+0130, 2 -> 3 bytes under Unicode to_lowercase) and 'K' (U+212A, 3 -> 1 byte)
        // plus CJK and 4-byte emoji to verify ASCII lowercasing preserves UTF-8 byte offsets.
        let raw = "{\"note\": \"İK🔑秘密\", \"API_KEY\": \"İ-secret-🔑\", \"ApiKey\": \"camel-secret\", \
                   \"Token\": \"秘密-tok\", \"TOKEN\": \"tok-two\", \"Authorization\": \"Bearer auth-secret\", \
                   \"Password\": \"pw-K-123\", \"ACCESS_TOKEN\": \"acc-secret\", \"Refresh_Token\": \"ref-secret\", \
                   \"SECRET\": \"top-secret\", \"Webhook_Secret\": \"wh-secret\", \"tail\": \"İK日本語\"}\n\
                   {\"label\": \"Token\", \"Token\": \"actual-secret\"}";
        let clean = redact_secrets(raw);
        for leaked in [
            "İ-secret-🔑",
            "camel-secret",
            "秘密-tok",
            "tok-two",
            "auth-secret",
            "pw-K-123",
            "acc-secret",
            "ref-secret",
            "top-secret",
            "wh-secret",
            "actual-secret",
        ] {
            assert!(!clean.contains(leaked), "leaked {leaked:?} in:\n{clean}");
        }
        for expected in [
            "\"note\": \"İK🔑秘密\"",
            "\"API_KEY\": \"<redacted>\"",
            "\"ApiKey\": \"<redacted>\"",
            "\"Token\": \"<redacted>\"",
            "\"TOKEN\": \"<redacted>\"",
            "\"Authorization\": \"<redacted>\"",
            "\"Password\": \"<redacted>\"",
            "\"ACCESS_TOKEN\": \"<redacted>\"",
            "\"Refresh_Token\": \"<redacted>\"",
            "\"SECRET\": \"<redacted>\"",
            "\"Webhook_Secret\": \"<redacted>\"",
            "\"tail\": \"İK日本語\"",
            "\"label\": \"Token\"",
        ] {
            assert!(
                clean.contains(expected),
                "missing {expected:?} in:\n{clean}"
            );
        }
    }

    #[test]
    fn launchd_plist_and_launchctl_print_parse_cleanly() {
        let plist = serde_json::json!({
            "Label": "com.example.weekly-audit",
            "ProgramArguments": ["/usr/bin/env", "bun", "/opt/audit.js", "--token", "secret123"],
            "StartCalendarInterval": { "Weekday": 1, "Hour": 13, "Minute": 30 }
        });
        let lc_raw = "\
gui/501/com.example.weekly-audit = {
\tstate = not running
\truns = 3
\tlast exit code = 1
}";
        let lc = parse_launchctl_print(lc_raw);
        assert_eq!(lc.runs, Some(3));
        assert_eq!(lc.last_exit_code, Some(1));

        let now = Utc.with_ymd_and_hms(2026, 11, 26, 0, 0, 0).unwrap();
        let cfg = SchedulesConfig::default();
        let job = build_launchd_job(&plist, Some(&lc), &cfg, now).unwrap();
        assert_eq!(job.id, "com.example.weekly-audit");
        assert_eq!(job.state, ScheduleState::Failing);
        assert_eq!(job.schedule_human, "Mon 13:30");
        assert_eq!(job.expected_interval_secs, Some(604_800));
        assert_eq!(job.last_exit_code, Some(1));
        assert_eq!(job.run_count, Some(3));
        assert!(
            !job.command_preview
                .as_deref()
                .unwrap()
                .contains("secret123")
        );

        // Pure KeepAlive daemon without schedule returns None.
        let daemon_plist = serde_json::json!({
            "Label": "com.example.daemon",
            "KeepAlive": true
        });
        assert!(build_launchd_job(&daemon_plist, Some(&lc), &cfg, now).is_none());
    }

    #[test]
    fn t3_sqlite_collector_reads_scheduled_tasks_read_only() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("statev2.sqlite");
        {
            let conn = Connection::open(&db_path).unwrap();
            conn.execute_batch(
                "CREATE TABLE scheduled_tasks (
                    task_id TEXT PRIMARY KEY,
                    title TEXT NOT NULL,
                    prompt TEXT NOT NULL,
                    enabled INTEGER NOT NULL,
                    schedule_json TEXT NOT NULL,
                    thread_id TEXT,
                    next_run_at TEXT,
                    last_run_at TEXT,
                    last_run_status TEXT NOT NULL,
                    last_run_error TEXT,
                    run_count INTEGER NOT NULL
                );
                INSERT INTO scheduled_tasks VALUES (
                    'sched-1', 'Daily sync', 'Sync upstream with token=secret42', 1,
                    '{\"type\":\"fixed_time\",\"timeOfDay\":\"10:00\",\"timezone\":\"Asia/Tokyo\"}',
                    'thread-abc', '2026-11-27T01:00:00Z', '2026-11-26T01:00:00Z',
                    'succeeded', NULL, 5
                );
                INSERT INTO scheduled_tasks VALUES (
                    'sched-2', 'Weekly monitor', 'Check compatibility', 1,
                    '{\"type\":\"fixed_time\",\"timeOfDay\":\"10:00\",\"daysOfWeek\":[1],\"timezone\":\"Asia/Tokyo\"}',
                    NULL, '2026-11-30T01:00:00Z', NULL,
                    'never', NULL, 0
                );
                INSERT INTO scheduled_tasks VALUES (
                    'sched-3', 'Disabled job', 'Old task', 0,
                    '{\"type\":\"interval\",\"everyMs\":3600000}',
                    NULL, NULL, NULL,
                    'failed', 'Bearer ghp_1234567890abcdef1234', 2
                );",
            )
            .unwrap();
        }
        let cfg = SchedulesConfig {
            t3_link_base: Some("t3://thread/".to_owned()),
            ..SchedulesConfig::default()
        };
        let jobs = collect_t3_schedules(&db_path, &cfg).unwrap();
        assert_eq!(jobs.len(), 3);
        let sync = jobs.iter().find(|j| j.id == "sched-1").unwrap();
        assert_eq!(sync.state, ScheduleState::Ok);
        assert_eq!(sync.schedule_human, "Daily 10:00 JST");
        assert_eq!(sync.deep_link.as_deref(), Some("t3://thread/thread-abc"));
        assert!(
            !sync
                .command_preview
                .as_deref()
                .unwrap()
                .contains("secret42")
        );
        assert_eq!(sync.category, ScheduleCategory::Sync);

        let weekly = jobs.iter().find(|j| j.id == "sched-2").unwrap();
        assert_eq!(weekly.state, ScheduleState::NeverRun);
        assert_eq!(weekly.schedule_human, "Mon 10:00 JST");
        assert_eq!(weekly.expected_interval_secs, Some(604_800));

        let disabled = jobs.iter().find(|j| j.id == "sched-3").unwrap();
        assert_eq!(disabled.state, ScheduleState::Disabled);
        assert!(
            !disabled
                .last_error
                .as_deref()
                .unwrap()
                .contains("ghp_12345")
        );
    }

    #[test]
    fn linux_systemd_timers_services_docker_and_crontab_parse_cleanly() {
        let timers_json = r#"[
            {"next":1795652062000000,"last":1795652002000000,"unit":"app-heartbeat.timer","activates":"app-heartbeat.service"},
            {"next":1795682665000000,"last":1795611061000000,"unit":"apt-daily.timer","activates":"apt-daily.service"}
        ]"#;
        let show_out = "\
Id=app-heartbeat.timer
Description=App heartbeat timer
ActiveState=active
TimersMonotonic=OnUnitActiveSec=1min

Id=app-heartbeat.service
ActiveState=inactive
Result=success
ExecMainStatus=0
ExecMainStartTimestampUSec=1795652002000000
ExecMainExitTimestampUSec=1795652002500000

Id=apt-daily.timer
Description=Daily apt download activities
ActiveState=active
TimersCalendar=OnCalendar=*-*-* 06:00:00

Id=apt-daily.service
ActiveState=failed
Result=exit-code
ExecMainStatus=1
";
        let cfg = SchedulesConfig::default();
        let jobs = parse_systemd_timers_with_show(timers_json, show_out, &cfg);
        assert_eq!(jobs.len(), 2);
        let hb = jobs.iter().find(|j| j.id == "app-heartbeat.timer").unwrap();
        assert_eq!(hb.state, ScheduleState::Ok);
        assert_eq!(hb.category, ScheduleCategory::Monitoring);
        assert_eq!(hb.schedule_human, "Every 1m");
        assert_eq!(hb.last_duration_ms, Some(500));

        let apt = jobs.iter().find(|j| j.id == "apt-daily.timer").unwrap();
        assert_eq!(apt.category, ScheduleCategory::Os);
        assert_eq!(apt.state, ScheduleState::Failing);
        assert_eq!(apt.last_exit_code, Some(1));

        let docker_raw = "\
{\"Names\":\"app-db\",\"Image\":\"postgres:16\",\"State\":\"running\",\"Status\":\"Up 9 hours (healthy)\",\"HealthStatus\":\"healthy\"}
{\"Names\":\"app-web\",\"Image\":\"nginx:alpine\",\"State\":\"running\",\"Status\":\"Up 2 hours\",\"HealthStatus\":\"none\"}";
        let containers = parse_docker_ps_lines(docker_raw);
        assert_eq!(containers.len(), 2);
        assert_eq!(containers[0].name, "app-db");
        assert_eq!(containers[0].health.as_deref(), Some("healthy"));
        assert_eq!(containers[1].health, None);

        let cron_raw = "# comment\nPATH=/usr/bin\n*/5 * * * * /usr/local/bin/check --token secret99\n@daily /usr/local/bin/backup\n";
        let cron_jobs = parse_crontab(cron_raw, &cfg);
        assert_eq!(cron_jobs.len(), 2);
        assert_eq!(cron_jobs[0].schedule_human, "*/5 * * * *");
        assert!(
            !cron_jobs[0]
                .command_preview
                .as_deref()
                .unwrap()
                .contains("secret99")
        );
        assert_eq!(cron_jobs[1].category, ScheduleCategory::Backup);
    }

    #[test]
    fn systemd_multiline_timers_monotonic_usec_and_calendar_parse_without_next_run() {
        // Exact multi-line `systemctl show` shape where `OnUnitActiveUSec=1min` is followed by
        // `OnBootUSec=3min` and `next` is transiently `null`.
        let timers_json = r#"[
            {"next":null,"last":1795652002000000,"unit":"ci-egress-direct-watchdog.timer","activates":"ci-egress-direct-watchdog.service"},
            {"next":null,"last":1795652002000000,"unit":"reverse-order.timer","activates":"reverse-order.service"},
            {"next":1795682665000000,"last":1795611061000000,"unit":"multi-cal.timer","activates":"multi-cal.service"}
        ]"#;
        let show_out = "\
Id=ci-egress-direct-watchdog.timer
Description=CI egress direct watchdog timer
ActiveState=active
TimersMonotonic={ OnUnitActiveUSec=1min ; next_elapse=3d 8h 36min 54.960339s }
TimersMonotonic={ OnBootUSec=3min ; next_elapse=3min }

Id=ci-egress-direct-watchdog.service
ActiveState=inactive
Result=success
ExecMainStatus=0

Id=reverse-order.timer
Description=Reverse order monotonic timer
ActiveState=active
TimersMonotonic={ OnBootUSec=3min ; next_elapse=3min }
TimersMonotonic={ OnUnitActiveUSec=5min ; next_elapse=4min 12s }

Id=reverse-order.service
ActiveState=inactive
Result=success
ExecMainStatus=0

Id=multi-cal.timer
Description=Multi calendar timer
ActiveState=active
TimersCalendar={ OnCalendar=Mon 09:00 ; next_elapse=Mon 2026-11-30 09:00:00 UTC }
TimersCalendar={ OnCalendar=Fri 09:00 ; next_elapse=Fri 2026-12-04 09:00:00 UTC }

Id=multi-cal.service
ActiveState=inactive
Result=success
ExecMainStatus=0
";
        let cfg = SchedulesConfig::default();
        let jobs = parse_systemd_timers_with_show(timers_json, show_out, &cfg);
        assert_eq!(jobs.len(), 3);

        let wd = jobs
            .iter()
            .find(|j| j.id == "ci-egress-direct-watchdog.timer")
            .unwrap();
        assert_eq!(wd.schedule_human, "Every 1m");
        assert_eq!(wd.expected_interval_secs, Some(60));
        assert!(wd.schedule_raw.contains("OnUnitActiveUSec=1min"));
        assert!(wd.schedule_raw.contains("OnBootUSec=3min"));
        assert!(
            !wd.schedule_raw.contains("next_elapse="),
            "ephemeral next_elapse= should be stripped before truncation: {}",
            wd.schedule_raw
        );

        let rev = jobs.iter().find(|j| j.id == "reverse-order.timer").unwrap();
        assert_eq!(rev.schedule_human, "Every 5m");
        assert_eq!(rev.expected_interval_secs, Some(300));

        let cal = jobs.iter().find(|j| j.id == "multi-cal.timer").unwrap();
        assert_eq!(cal.schedule_human, "Mon 09:00, Fri 09:00");
        assert!(cal.schedule_raw.contains("OnCalendar=Mon 09:00"));
        assert!(cal.schedule_raw.contains("OnCalendar=Fri 09:00"));
        assert!(!cal.schedule_raw.contains("next_elapse="));

        // Cover OnUnitInactiveUSec=, week/month/fractional units, and overflow safety.
        assert_eq!(
            extract_systemd_monotonic_secs("{ OnUnitInactiveUSec=1w ; next_elapse=6d }"),
            Some(604_800)
        );
        assert_eq!(parse_systemd_duration_secs("1month"), Some(2_629_800));
        assert_eq!(parse_systemd_duration_secs("1y"), Some(31_557_600));
        assert_eq!(parse_systemd_duration_secs("1.500s"), Some(1));
        assert_eq!(parse_systemd_duration_secs("99999999999999w"), None);
    }

    #[test]
    fn df_and_meminfo_parsers_handle_standard_outputs() {
        let df = "Filesystem 1024-blocks Used Available Capacity Mounted on\n/dev/disk3s1 239075328 161480704 77594624 68% /\n";
        let (used, total, free) = parse_df_kp_gib(df).unwrap();
        assert!((total - 228.0).abs() < 0.2);
        assert!((used - 154.0).abs() < 0.2);
        assert!((free - 74.0).abs() < 0.2);

        let meminfo = "MemTotal:       16777216 kB\nMemAvailable:    8388608 kB\n";
        let (mused, mtotal) = parse_linux_meminfo_gib(meminfo).unwrap();
        assert_eq!((mused, mtotal), (8.0, 16.0));
    }

    #[test]
    fn review_regressions_auth_header_cpu_quota_tailscale_and_monthly_calendar() {
        // Opaque Bearer & Basic tokens after `Authorization:` must be redacted.
        let r1 = redact_secrets("Authorization: Bearer opaque-device-token-123");
        assert!(!r1.contains("opaque-device-token-123"));
        assert!(r1.contains("Bearer <redacted>"));
        let r2 = redact_secrets("Authorization: Basic dXNlcjpwYXNz");
        assert!(!r2.contains("dXNlcjpwYXNz"));
        assert!(r2.contains("Basic <redacted>"));

        // Sub-100% and compound systemd CPUQuotaPerSecUSec values.
        assert_eq!(
            parse_systemd_cpu_quota("CPUQuotaPerSecUSec=700ms"),
            Some(70.0)
        );
        assert_eq!(
            parse_systemd_cpu_quota("CPUQuotaPerSecUSec=1s 500ms"),
            Some(150.0)
        );
        assert_eq!(
            parse_systemd_cpu_quota("CPUQuotaPerSecUSec=2s"),
            Some(200.0)
        );
        assert_eq!(parse_systemd_cpu_quota("CPUQuotaPerSecUSec=infinity"), None);

        // Tailscale direct vs relay from active peers, not Self.Relay.
        let ts_direct = r#"{"Self":{"Online":true,"Relay":"nrt"},"Peer":{"a":{"Active":true,"CurAddr":"1.2.3.4:41641","Relay":"nrt"}}}"#;
        assert_eq!(
            parse_tailscale_status_json(ts_direct)
                .unwrap()
                .tailscale_mode
                .as_deref(),
            Some("direct")
        );
        let ts_relay = r#"{"Self":{"Online":true,"Relay":"nrt"},"Peer":{"a":{"Active":true,"CurAddr":"","Relay":"nrt"}}}"#;
        assert_eq!(
            parse_tailscale_status_json(ts_relay)
                .unwrap()
                .tailscale_mode
                .as_deref(),
            Some("relay")
        );

        // Monthly StartCalendarInterval does not get a 1-day expected_interval_secs.
        let monthly = serde_json::json!({"Day": 1, "Hour": 3, "Minute": 0});
        let (human, _raw, expected) = describe_calendar_dict(&monthly);
        assert_eq!(human, "Monthly day 1 03:00");
        assert_eq!(expected, None);
    }

    #[test]
    fn launchd_ignores_empty_log_mtime_and_stale_interval_next_run() {
        let dir = tempfile::tempdir().unwrap();
        let empty_log = dir.path().join("empty.log");
        std::fs::write(&empty_log, b"").unwrap();
        let non_empty_log = dir.path().join("output.log");
        std::fs::write(&non_empty_log, b"ran ok\n").unwrap();

        let log_mtime = DateTime::<Utc>::from(
            std::fs::metadata(&non_empty_log)
                .unwrap()
                .modified()
                .unwrap(),
        );
        let cfg = SchedulesConfig::default();

        // 1. 0-byte log file (untouched since launchd created it) must not produce last_run_at
        //    or a fabricated past next_run_at.
        let empty_plist = serde_json::json!({
            "Label": "com.example.silent-empty",
            "StartInterval": 3600,
            "StandardOutPath": empty_log.to_string_lossy()
        });
        let lc = LaunchctlPrintInfo {
            state: Some("not running".to_owned()),
            runs: Some(70),
            last_exit_code: Some(0),
            ..LaunchctlPrintInfo::default()
        };
        let now_after = log_mtime + TimeDelta::hours(5);
        let empty_job = build_launchd_job(&empty_plist, Some(&lc), &cfg, now_after).unwrap();
        assert_eq!(empty_job.state, ScheduleState::Ok);
        assert_eq!(empty_job.last_run_at, None);
        assert_eq!(empty_job.next_run_at, None);

        // 2. Non-empty log file with recent mtime (< StartInterval ago) produces future next_run_at.
        let non_empty_plist = serde_json::json!({
            "Label": "com.example.silent-stale",
            "StartInterval": 3600,
            "StandardOutPath": non_empty_log.to_string_lossy()
        });
        let now_recent = log_mtime + TimeDelta::minutes(10);
        let recent_job = build_launchd_job(&non_empty_plist, Some(&lc), &cfg, now_recent).unwrap();
        assert_eq!(recent_job.last_run_at, Some(log_mtime));
        assert_eq!(
            recent_job.next_run_at,
            Some(log_mtime + TimeDelta::hours(1))
        );

        // 3. Same non-empty log file once mtime + StartInterval is in the past: keep last_run_at
        //    as lower-bound output timestamp, but omit next_run_at instead of fabricating a past
        //    due time.
        let stale_job = build_launchd_job(&non_empty_plist, Some(&lc), &cfg, now_after).unwrap();
        assert_eq!(stale_job.last_run_at, Some(log_mtime));
        assert_eq!(stale_job.next_run_at, None);

        // 4. Combined StartInterval + StartCalendarInterval picks the earlier future trigger
        //    when the interval run is upcoming, and falls back to calendar when mtime is stale.
        let combo_plist = serde_json::json!({
            "Label": "com.example.combo",
            "StartInterval": 3600,
            "StartCalendarInterval": { "Weekday": 1, "Hour": 9, "Minute": 0 },
            "StandardOutPath": non_empty_log.to_string_lossy()
        });
        let combo_recent = build_launchd_job(&combo_plist, Some(&lc), &cfg, now_recent).unwrap();
        let cal_only = compute_launchd_next_run(
            None,
            combo_plist.get("StartCalendarInterval"),
            None,
            Some(70),
            now_recent,
        )
        .unwrap();
        let expected_combo = std::cmp::min(cal_only, log_mtime + TimeDelta::hours(1));
        assert_eq!(combo_recent.next_run_at, Some(expected_combo));

        let combo_stale = build_launchd_job(&combo_plist, Some(&lc), &cfg, now_after).unwrap();
        let cal_after = compute_launchd_next_run(
            None,
            combo_plist.get("StartCalendarInterval"),
            None,
            Some(70),
            now_after,
        );
        assert_eq!(combo_stale.next_run_at, cal_after);
    }

    #[test]
    fn parse_launchctl_print_ignores_nested_state_active() {
        let raw = "\
gui/501/dev.agent-board.watch = {\n\
\tactive count = 1\n\
\tstate = running\n\
\truns = 1\n\
\tpid = 651\n\
\tlast exit code = (never exited)\n\
\tevent channels = {\n\
\t\t\"com.apple.notifyd.matching\" = {\n\
\t\t\tport = 0x1234\n\
\t\t\tstate = active\n\
\t\t}\n\
\t}\n\
\tendpoints = {\n\
\t\tstate = active\n\
\t}\n\
}\n";
        let info = parse_launchctl_print(raw);
        assert_eq!(info.state.as_deref(), Some("running"));
        assert_eq!(info.runs, Some(1));
        assert_eq!(info.pid, Some(651));
        assert_eq!(info.last_exit_code, None);
    }

    #[test]
    fn launchd_reboot_runs_zero_with_non_empty_log_is_ok_not_never_run() {
        let dir = tempfile::tempdir().unwrap();
        let non_empty_log = dir.path().join("friction.log");
        std::fs::write(&non_empty_log, b"Judged 0 turns\n").unwrap();
        let log_mtime = DateTime::<Utc>::from(
            std::fs::metadata(&non_empty_log)
                .unwrap()
                .modified()
                .unwrap(),
        );
        let empty_log = dir.path().join("fresh.log");
        std::fs::write(&empty_log, b"").unwrap();
        let cfg = SchedulesConfig::default();
        let lc_zero = LaunchctlPrintInfo {
            state: Some("not running".to_owned()),
            runs: Some(0),
            last_exit_code: None,
            ..LaunchctlPrintInfo::default()
        };
        let now = log_mtime + TimeDelta::minutes(15);

        // Non-empty log proves the job ran prior to reboot -> Ok with log_mtime, not NeverRun,
        // and no pre-reboot `last_run_at + StartInterval` next_run_at while `runs == 0`.
        let plist_ran = serde_json::json!({
            "Label": "com.example.friction",
            "StartInterval": 3600,
            "StandardOutPath": non_empty_log.to_string_lossy()
        });
        let job = build_launchd_job(&plist_ran, Some(&lc_zero), &cfg, now).unwrap();
        assert_eq!(job.state, ScheduleState::Ok);
        assert_eq!(job.last_run_at, Some(log_mtime));
        assert_eq!(
            job.next_run_at, None,
            "runs=0 after reboot must not emit pre-reboot log_mtime + StartInterval"
        );

        // Once the job runs post-boot (runs > 0), StartInterval next_run_at resumes normally.
        let lc_one = LaunchctlPrintInfo {
            state: Some("not running".to_owned()),
            runs: Some(1),
            last_exit_code: Some(0),
            ..LaunchctlPrintInfo::default()
        };
        let ran_again = build_launchd_job(&plist_ran, Some(&lc_one), &cfg, now).unwrap();
        assert_eq!(ran_again.next_run_at, Some(log_mtime + TimeDelta::hours(1)));

        // Combined StartInterval + StartCalendarInterval at runs == 0 drops the pre-reboot
        // interval candidate (`log_mtime + 1h`) and keeps only the calendar candidate.
        let plist_combo = serde_json::json!({
            "Label": "com.example.combo-reboot",
            "StartInterval": 3600,
            "StartCalendarInterval": { "Weekday": 1, "Hour": 9, "Minute": 0 },
            "StandardOutPath": non_empty_log.to_string_lossy()
        });
        let combo = build_launchd_job(&plist_combo, Some(&lc_zero), &cfg, now).unwrap();
        let expected_cal = compute_launchd_next_run(
            None,
            plist_combo.get("StartCalendarInterval"),
            None,
            Some(0),
            now,
        );
        assert_eq!(combo.last_run_at, Some(log_mtime));
        assert_eq!(combo.next_run_at, expected_cal);

        // 0-byte log with runs == 0 truly never ran -> NeverRun.
        let plist_fresh = serde_json::json!({
            "Label": "com.example.fresh",
            "StartInterval": 3600,
            "StandardOutPath": empty_log.to_string_lossy()
        });
        let fresh = build_launchd_job(&plist_fresh, Some(&lc_zero), &cfg, now).unwrap();
        assert_eq!(fresh.state, ScheduleState::NeverRun);
        assert_eq!(fresh.last_run_at, None);
    }

    #[test]
    fn compute_launchd_next_run_skips_timezone_shifted_duplicate_slot() {
        let plus8 = chrono::FixedOffset::east_opt(8 * 3600).unwrap();
        // Exact board-feedback-1815 repro: Daily 04:30 ran at 04:30:14+09:00 (2026-12-27T19:30:14.493Z),
        // while chrono sees +08:00 where 04:30:00+08:00 is 2026-12-27T20:30:00Z (only 59m46s later).
        let last_run = DateTime::parse_from_rfc3339("2026-12-27T19:30:14.493Z")
            .unwrap()
            .with_timezone(&Utc);
        let now = DateTime::parse_from_rfc3339("2026-12-27T19:35:00Z")
            .unwrap()
            .with_timezone(&Utc);
        let next_day_slot = DateTime::parse_from_rfc3339("2026-12-28T20:30:00Z")
            .unwrap()
            .with_timezone(&Utc);
        let dup_slot = DateTime::parse_from_rfc3339("2026-12-27T20:30:00Z")
            .unwrap()
            .with_timezone(&Utc);

        // 1. Single-slot Daily 04:30 skips the +08:00 duplicate 59m46s later and advances to next day.
        let daily = serde_json::json!({ "Hour": 4, "Minute": 30 });
        assert_eq!(
            compute_launchd_next_run_in_tz(
                None,
                Some(&daily),
                Some(last_run),
                Some(2),
                now,
                &plus8
            ),
            Some(next_day_slot)
        );
        // Single-element array form behaves the same as a single dict.
        let single_arr = serde_json::json!([{ "Hour": 4, "Minute": 30 }]);
        assert_eq!(
            compute_launchd_next_run_in_tz(
                None,
                Some(&single_arr),
                Some(last_run),
                Some(2),
                now,
                &plus8
            ),
            Some(next_day_slot)
        );

        // 2. Normal next-day run (last_run > 12h ago) returns today's upcoming 04:30 slot unchanged.
        let prev_day_run = last_run - TimeDelta::hours(24);
        assert_eq!(
            compute_launchd_next_run_in_tz(
                None,
                Some(&daily),
                Some(prev_day_run),
                Some(1),
                now,
                &plus8
            ),
            Some(dup_slot)
        );

        // 3. Weekly single-slot (Monday 04:30, since 2026-12-28T04:30+08:00 is Monday) skips the
        //    duplicate slot and advances 7 days to 2027-01-04 04:30+08:00 (2027-01-03T20:30:00Z).
        let weekly = serde_json::json!({ "Weekday": 1, "Hour": 4, "Minute": 30 });
        let next_week_slot = DateTime::parse_from_rfc3339("2027-01-03T20:30:00Z")
            .unwrap()
            .with_timezone(&Utc);
        assert_eq!(
            compute_launchd_next_run_in_tz(
                None,
                Some(&weekly),
                Some(last_run),
                Some(2),
                now,
                &plus8
            ),
            Some(next_week_slot)
        );

        // 4. Monthly single-slot (Day 28 04:30) skips the duplicate slot and advances to next month.
        let monthly = serde_json::json!({ "Day": 28, "Hour": 4, "Minute": 30 });
        let next_month_slot = DateTime::parse_from_rfc3339("2027-01-27T20:30:00Z")
            .unwrap()
            .with_timezone(&Utc);
        assert_eq!(
            compute_launchd_next_run_in_tz(
                None,
                Some(&monthly),
                Some(last_run),
                Some(2),
                now,
                &plus8
            ),
            Some(next_month_slot)
        );

        // 5. Yearly single-slot on a leap year (2028-01-01 -> 2029-01-01 is 366 days) advances cleanly.
        let yearly = serde_json::json!({ "Month": 1, "Day": 1, "Hour": 4, "Minute": 30 });
        let leap_last = DateTime::parse_from_rfc3339("2027-12-31T19:30:14Z")
            .unwrap()
            .with_timezone(&Utc);
        let leap_now = DateTime::parse_from_rfc3339("2027-12-31T19:35:00Z")
            .unwrap()
            .with_timezone(&Utc);
        let next_year_slot = DateTime::parse_from_rfc3339("2028-12-31T20:30:00Z")
            .unwrap()
            .with_timezone(&Utc);
        assert_eq!(
            compute_launchd_next_run_in_tz(
                None,
                Some(&yearly),
                Some(leap_last),
                Some(2),
                leap_now,
                &plus8
            ),
            Some(next_year_slot)
        );

        // 6. Hourly single-slot (`Hour` omitted) is untouched so hourly runs never skip 12 hours.
        let hourly = serde_json::json!({ "Minute": 30 });
        assert_eq!(
            compute_launchd_next_run_in_tz(
                None,
                Some(&hourly),
                Some(last_run),
                Some(2),
                now,
                &plus8
            ),
            Some(dup_slot)
        );

        // 7. Multi-slot StartCalendarInterval=[...] arrays remain untouched so close slots still alert.
        let multi = serde_json::json!([
            { "Hour": 4, "Minute": 30 },
            { "Hour": 6, "Minute": 30 }
        ]);
        assert_eq!(
            compute_launchd_next_run_in_tz(
                None,
                Some(&multi),
                Some(last_run),
                Some(2),
                now,
                &plus8
            ),
            Some(dup_slot)
        );
        let after_first_slot = DateTime::parse_from_rfc3339("2026-12-27T20:30:10Z")
            .unwrap()
            .with_timezone(&Utc);
        let now_after_first = DateTime::parse_from_rfc3339("2026-12-27T20:35:00Z")
            .unwrap()
            .with_timezone(&Utc);
        let second_slot = DateTime::parse_from_rfc3339("2026-12-27T22:30:00Z")
            .unwrap()
            .with_timezone(&Utc);
        assert_eq!(
            compute_launchd_next_run_in_tz(
                None,
                Some(&multi),
                Some(after_first_slot),
                Some(2),
                now_after_first,
                &plus8
            ),
            Some(second_slot)
        );

        // 8. Combined StartInterval + StartCalendarInterval does not suppress the calendar slot.
        assert_eq!(
            compute_launchd_next_run_in_tz(
                Some(7_200),
                Some(&daily),
                Some(last_run),
                Some(2),
                now,
                &plus8
            ),
            Some(dup_slot)
        );
    }

    #[test]
    fn compute_launchd_next_run_handles_midnight_crossing_timezone_shifts() {
        let plus8 = chrono::FixedOffset::east_opt(8 * 3600).unwrap();

        // 1. Weekly {Weekday: 1, Hour: 0, Minute: 30}: ran at 2026-12-28 00:30:14+09:00
        //    (2026-12-27T15:30:14Z). At 2026-12-27T15:35:00Z in +08:00 (Sunday 23:35, day_offset=0),
        //    Monday 00:30+08:00 is at day_offset=1 (skipped), so next Monday is day_offset=8.
        let weekly = serde_json::json!({ "Weekday": 1, "Hour": 0, "Minute": 30 });
        let weekly_last = DateTime::parse_from_rfc3339("2026-12-27T15:30:14Z")
            .unwrap()
            .with_timezone(&Utc);
        let weekly_now = DateTime::parse_from_rfc3339("2026-12-27T15:35:00Z")
            .unwrap()
            .with_timezone(&Utc);
        let weekly_expected = DateTime::parse_from_rfc3339("2027-01-03T16:30:00Z")
            .unwrap()
            .with_timezone(&Utc);
        assert_eq!(
            compute_launchd_next_run_in_tz(
                None,
                Some(&weekly),
                Some(weekly_last),
                Some(2),
                weekly_now,
                &plus8
            ),
            Some(weekly_expected)
        );

        // 2. Monthly {Day: 31, Hour: 0, Minute: 30} across a 30-day month (Sep): ran at
        //    2026-08-31 00:30:14+09:00 (2026-08-30T15:30:14Z). At 2026-08-30T15:35:00Z in +08:00
        //    (Aug 30 23:35, day_offset=0), Aug 31 00:30+08:00 is at day_offset=1 (skipped), and
        //    Oct 31 00:30+08:00 is at day_offset=62.
        let monthly = serde_json::json!({ "Day": 31, "Hour": 0, "Minute": 30 });
        let monthly_last = DateTime::parse_from_rfc3339("2026-08-30T15:30:14Z")
            .unwrap()
            .with_timezone(&Utc);
        let monthly_now = DateTime::parse_from_rfc3339("2026-08-30T15:35:00Z")
            .unwrap()
            .with_timezone(&Utc);
        let monthly_expected = DateTime::parse_from_rfc3339("2026-10-30T16:30:00Z")
            .unwrap()
            .with_timezone(&Utc);
        assert_eq!(
            compute_launchd_next_run_in_tz(
                None,
                Some(&monthly),
                Some(monthly_last),
                Some(2),
                monthly_now,
                &plus8
            ),
            Some(monthly_expected)
        );

        // 3. Yearly {Month: 1, Day: 1, Hour: 0, Minute: 30} on a leap year (2028): ran at
        //    2028-01-01 00:30:14+09:00 (2027-12-31T15:30:14Z). At 2027-12-31T15:35:00Z in +08:00
        //    (Dec 31 2027 23:35, day_offset=0), Jan 1 2028 00:30+08:00 is at day_offset=1 (skipped),
        //    and Jan 1 2029 00:30+08:00 is at day_offset=367.
        let yearly = serde_json::json!({ "Month": 1, "Day": 1, "Hour": 0, "Minute": 30 });
        let yearly_last = DateTime::parse_from_rfc3339("2027-12-31T15:30:14Z")
            .unwrap()
            .with_timezone(&Utc);
        let yearly_now = DateTime::parse_from_rfc3339("2027-12-31T15:35:00Z")
            .unwrap()
            .with_timezone(&Utc);
        let yearly_expected = DateTime::parse_from_rfc3339("2028-12-31T16:30:00Z")
            .unwrap()
            .with_timezone(&Utc);
        assert_eq!(
            compute_launchd_next_run_in_tz(
                None,
                Some(&yearly),
                Some(yearly_last),
                Some(2),
                yearly_now,
                &plus8
            ),
            Some(yearly_expected)
        );
    }

    #[test]
    fn describe_t3_schedule_supports_weekdays_and_days_of_week() {
        let (human, interval) =
            describe_t3_schedule(r#"{"type":"fixed_time","timeOfDay":"10:00","weekdays":[1]}"#);
        assert_eq!(human, "Mon 10:00");
        assert_eq!(interval, Some(604_800));

        let (human_legacy, interval_legacy) = describe_t3_schedule(
            r#"{"type":"fixed_time","timeOfDay":"09:30","daysOfWeek":[1,5],"timezone":"Asia/Tokyo"}"#,
        );
        assert_eq!(human_legacy, "Mon,Fri 09:30 JST");
        assert_eq!(interval_legacy, Some(604_800));
    }

    #[test]
    fn probe_cmd_timeout_leaves_margin_inside_rpc_deadline() {
        assert!(PROBE_CMD_TIMEOUT > Duration::ZERO);
        assert!(PROBE_CMD_TIMEOUT <= Duration::from_secs(5));
    }

    #[cfg(unix)]
    fn process_exists(raw_pid: u32) -> bool {
        let Ok(raw) = i32::try_from(raw_pid) else {
            return false;
        };
        let Some(pid) = rustix::process::Pid::from_raw(raw) else {
            return false;
        };
        !matches!(
            rustix::process::test_kill_process(pid),
            Err(rustix::io::Errno::SRCH)
        )
    }

    #[cfg(unix)]
    async fn wait_for_pid_file(path: &Path, limit: Duration) -> u32 {
        let deadline = tokio::time::Instant::now() + limit;
        loop {
            if let Ok(text) = tokio::fs::read_to_string(path).await
                && let Ok(pid) = text.trim().parse::<u32>()
            {
                return pid;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "timed out waiting for pid file {}",
                path.display()
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    #[cfg(unix)]
    async fn wait_until_reaped(pid: u32, limit: Duration) -> bool {
        let deadline = tokio::time::Instant::now() + limit;
        while tokio::time::Instant::now() < deadline {
            if !process_exists(pid) {
                return true;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        !process_exists(pid)
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn run_cmd_with_timeout_captures_stdout_and_rejects_failures() {
        let out = run_cmd_with_timeout(
            "/bin/sh",
            &["-c", "printf 'ok-output\\n'"],
            Duration::from_secs(2),
        )
        .await;
        assert_eq!(out.as_deref(), Some("ok-output\n"));

        let failed =
            run_cmd_with_timeout("/bin/sh", &["-c", "exit 7"], Duration::from_secs(2)).await;
        assert_eq!(failed, None);

        let missing = run_cmd_with_timeout(
            "/nonexistent-host-report-probe-binary",
            &[],
            Duration::from_secs(2),
        )
        .await;
        assert_eq!(missing, None);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn run_cmd_with_timeout_bounds_kills_and_reaps_hanging_probe_and_grandchild() {
        let dir = tempfile::tempdir().unwrap();
        let child_pid_file = dir.path().join("child.pid");
        let grandchild_pid_file = dir.path().join("grandchild.pid");
        let script = r#"
echo $$ > "$1.tmp" && mv "$1.tmp" "$1"
sleep 30 &
echo $! > "$2.tmp" && mv "$2.tmp" "$2"
wait
"#;

        let started = tokio::time::Instant::now();
        let out = run_cmd_with_timeout(
            "/bin/sh",
            &[
                "-c",
                script,
                "probe",
                child_pid_file.to_str().unwrap(),
                grandchild_pid_file.to_str().unwrap(),
            ],
            Duration::from_millis(250),
        )
        .await;
        let elapsed = started.elapsed();

        assert_eq!(out, None);
        assert!(
            elapsed < Duration::from_secs(3),
            "hanging probe took {elapsed:?}, expected bounded timeout"
        );

        let child_pid: u32 = std::fs::read_to_string(&child_pid_file)
            .expect("child pid file written")
            .trim()
            .parse()
            .expect("valid child pid");
        let grandchild_pid: u32 = std::fs::read_to_string(&grandchild_pid_file)
            .expect("grandchild pid file written")
            .trim()
            .parse()
            .expect("valid grandchild pid");

        // Direct child must already be killed AND reaped before `run_cmd_with_timeout` returns
        // (an unreaped zombie still responds `Ok(())` to `kill(pid, 0)`).
        assert!(
            !process_exists(child_pid),
            "timed-out probe child {child_pid} was still alive or unreaped"
        );
        // Grandchild in the same process group must also be terminated by `kill_process_group`.
        assert!(
            wait_until_reaped(grandchild_pid, Duration::from_secs(2)).await,
            "timed-out probe grandchild {grandchild_pid} survived process-group kill"
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn dropping_collect_future_kills_and_reaps_inflight_probes() {
        let dir = tempfile::tempdir().unwrap();
        let pid_file = dir.path().join("rpc-cancel.pid");
        let script = r#"echo $$ > "$1.tmp" && mv "$1.tmp" "$1"; exec sleep 30"#;

        let mut tel = TelemetryConfig {
            enabled: true,
            resources: false,
            tailscale: false,
            docker: false,
            ..TelemetryConfig::default()
        };
        tel.version_probes.insert(
            "hung".to_owned(),
            vec![
                "/bin/sh".to_owned(),
                "-c".to_owned(),
                script.to_owned(),
                "probe".to_owned(),
                pid_file.to_str().unwrap().to_owned(),
            ],
        );

        let now = Utc.with_ymd_and_hms(2026, 12, 1, 0, 0, 0).unwrap();
        // Use a long per-command timeout (30s) so termination can ONLY come from dropping
        // the `collect` future (the same path as `host.report_now` RPC `timeout_at`).
        let mut collect_fut = Box::pin(collect_with_timeout(
            Some(&tel),
            None,
            now,
            Duration::from_secs(30),
        ));

        let pid = tokio::select! {
            _ = &mut collect_fut => panic!("collect returned before cancellation"),
            pid = wait_for_pid_file(&pid_file, Duration::from_secs(5)) => pid,
        };
        assert!(
            process_exists(pid),
            "probe child {pid} should be running prior to cancellation"
        );

        // Cancel the in-flight collection by dropping the future.
        drop(collect_fut);

        assert!(
            wait_until_reaped(pid, Duration::from_secs(2)).await,
            "in-flight probe child {pid} was not killed and reaped when collect future dropped"
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn single_hung_probe_returns_none_while_sibling_probes_and_next_tick_proceed() {
        let dir = tempfile::tempdir().unwrap();
        let now = Utc.with_ymd_and_hms(2026, 12, 1, 0, 0, 0).unwrap();

        for tick in 0..2 {
            let pid_file = dir.path().join(format!("tick-{tick}.pid"));
            let script = r#"echo $$ > "$1.tmp" && mv "$1.tmp" "$1"; exec sleep 30"#;

            let mut tel = TelemetryConfig {
                enabled: true,
                resources: false,
                tailscale: false,
                docker: false,
                ..TelemetryConfig::default()
            };
            tel.version_probes.insert(
                "hung".to_owned(),
                vec![
                    "/bin/sh".to_owned(),
                    "-c".to_owned(),
                    script.to_owned(),
                    "probe".to_owned(),
                    pid_file.to_str().unwrap().to_owned(),
                ],
            );
            tel.version_probes.insert(
                "fast".to_owned(),
                vec![
                    "/bin/sh".to_owned(),
                    "-c".to_owned(),
                    format!("printf 'v1.2.{tick}\\n'"),
                ],
            );

            let started = tokio::time::Instant::now();
            let report =
                collect_with_timeout(Some(&tel), None, now, Duration::from_millis(250)).await;
            let elapsed = started.elapsed();

            assert!(
                elapsed < Duration::from_secs(3),
                "tick {tick} took {elapsed:?}, expected bounded timeout"
            );
            assert_eq!(
                report.health.versions.get("fast").map(String::as_str),
                Some(format!("v1.2.{tick}").as_str())
            );
            assert!(!report.health.versions.contains_key("hung"));

            let pid: u32 = std::fs::read_to_string(&pid_file)
                .expect("hung probe pid file written")
                .trim()
                .parse()
                .expect("valid pid");
            assert!(
                !process_exists(pid),
                "tick {tick} hung probe {pid} was still alive or unreaped"
            );
        }
    }

    #[tokio::test]
    async fn spawn_periodic_deduplicates_unreachable_warns_wakes_on_recovery_and_keeps_500_warns() {
        use crate::daemon::reachability::{ReachabilityPolicy, test_capture::LogCapture};
        use axum::{Router, http::StatusCode, routing::post};
        use std::sync::atomic::{AtomicUsize, Ordering};
        use tracing::Level;

        let device: DeviceName = "test-mac".parse().unwrap();
        let cfg = Config {
            telemetry: Some(TelemetryConfig {
                enabled: true,
                resources: false,
                tailscale: false,
                docker: false,
                ..TelemetryConfig::default()
            }),
            ..Config::default()
        };
        let (_cfg_tx, cfg_rx) = watch::channel(cfg);

        // 1. Unreachable closed port: burst emits 1 initial WARN, suppresses repeats to DEBUG,
        //    and wakes immediately on shared recovery notification.
        let closed = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let closed_url = format!("http://{}", closed.local_addr().unwrap());
        drop(closed);

        let policy = ReachabilityPolicy {
            summary_every: Duration::from_secs(600),
            max_backoff: Duration::from_secs(10),
            event_stream_max_backoff: Duration::from_secs(10),
        };
        let reach = Arc::new(ServerReachability::with_policy(policy));
        let (capture, subscriber) = LogCapture::new();
        let (stopper, shutdown) = Shutdown::manual();
        let client = Client::new(
            &closed_url,
            "tok".into(),
            None,
            Some(Duration::from_secs(2)),
        )
        .unwrap();

        let handle = tracing::subscriber::with_default(subscriber, || {
            spawn_periodic_with_options(
                client,
                device.clone(),
                cfg_rx.clone(),
                shutdown,
                Arc::clone(&reach),
                PeriodicReportOptions {
                    initial_jitter: Duration::ZERO,
                    interval_override: Some(Duration::from_millis(10)),
                    ..PeriodicReportOptions::default()
                },
            )
        });

        let suppressed_debugs = || {
            capture
                .messages_at(Level::DEBUG)
                .into_iter()
                .filter(|m| {
                    m.contains(ReachabilityLoop::HostReport.context())
                        && m.contains("unreachable warning suppressed #")
                })
                .count()
        };
        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        while capture.count_level(Level::WARN) < 1 || suppressed_debugs() < 2 {
            assert!(
                tokio::time::Instant::now() < deadline,
                "timed out waiting for suppressed host_report unreachable failures: {:?}",
                capture.events()
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(
            capture.count_level(Level::WARN),
            1,
            "unreachable burst must emit only 1 initial WARN: {:?}",
            capture.messages_at(Level::WARN)
        );
        assert!(reach.is_unreachable());

        // Signal recovery from another loop: host_report must wake from its backoff immediately.
        assert!(reach.record_reachable(ReachabilityLoop::EventStream, reach.now()));
        let wake_deadline = tokio::time::Instant::now() + Duration::from_millis(500);
        while capture.count_level(Level::WARN) < 2 {
            assert!(
                tokio::time::Instant::now() < wake_deadline,
                "host_report did not wake promptly after recovery: {:?}",
                capture.events()
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        stopper.stop();
        let _ = handle.await;

        // 2. Non-unreachable HTTP 500 ServerError: every failure logs WARN without suppression.
        let hits = Arc::new(AtomicUsize::new(0));
        let hits_srv = Arc::clone(&hits);
        let app = Router::new().route(
            "/v1/hosts/{host}/health",
            post(move || {
                let hits_srv = Arc::clone(&hits_srv);
                async move {
                    hits_srv.fetch_add(1, Ordering::SeqCst);
                    (
                        StatusCode::INTERNAL_SERVER_ERROR,
                        axum::Json(serde_json::json!({
                            "code": "internal",
                            "message": "telemetry write failed"
                        })),
                    )
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server_task = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let reach500 = Arc::new(ServerReachability::with_policy(policy));
        let (capture500, subscriber500) = LogCapture::new();
        let (stopper500, shutdown500) = Shutdown::manual();
        let client500 = Client::new(
            &format!("http://{addr}"),
            "tok".into(),
            None,
            Some(Duration::from_secs(2)),
        )
        .unwrap();
        let handle500 = tracing::subscriber::with_default(subscriber500, || {
            spawn_periodic_with_options(
                client500,
                device,
                cfg_rx,
                shutdown500,
                Arc::clone(&reach500),
                PeriodicReportOptions {
                    initial_jitter: Duration::ZERO,
                    interval_override: Some(Duration::from_millis(10)),
                    ..PeriodicReportOptions::default()
                },
            )
        });
        let deadline500 = tokio::time::Instant::now() + Duration::from_secs(2);
        while capture500.count_level(Level::WARN) < 3 {
            assert!(
                tokio::time::Instant::now() < deadline500,
                "HTTP 500 errors must log WARN without suppression: hits={}, warns={:?}",
                hits.load(Ordering::SeqCst),
                capture500.messages_at(Level::WARN)
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(!reach500.is_unreachable());
        stopper500.stop();
        let _ = handle500.await;
        server_task.abort();
    }

    #[tokio::test]
    async fn spawn_periodic_deduplicates_502_503_504_and_wakes_on_recovery() {
        use crate::daemon::reachability::{ReachabilityPolicy, test_capture::LogCapture};
        use axum::{Router, http::StatusCode, routing::post};
        use std::sync::atomic::{AtomicUsize, Ordering};
        use tracing::Level;

        let device: DeviceName = "test-mac".parse().unwrap();
        let cfg = Config {
            telemetry: Some(TelemetryConfig {
                enabled: true,
                resources: false,
                tailscale: false,
                docker: false,
                ..TelemetryConfig::default()
            }),
            ..Config::default()
        };
        let (_cfg_tx, cfg_rx) = watch::channel(cfg);

        let seq = Arc::new(AtomicUsize::new(0));
        let seq_srv = Arc::clone(&seq);
        let app = Router::new().route(
            "/v1/hosts/{host}/health",
            post(move || {
                let s = Arc::clone(&seq_srv);
                async move {
                    let status = match s.fetch_add(1, Ordering::SeqCst) % 3 {
                        0 => StatusCode::BAD_GATEWAY,
                        1 => StatusCode::SERVICE_UNAVAILABLE,
                        _ => StatusCode::GATEWAY_TIMEOUT,
                    };
                    (status, "proxy restarting")
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let server_task = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let policy = ReachabilityPolicy {
            summary_every: Duration::from_secs(600),
            max_backoff: Duration::from_secs(10),
            event_stream_max_backoff: Duration::from_secs(10),
        };
        let reach = Arc::new(ServerReachability::with_policy(policy));
        let (capture, subscriber) = LogCapture::new();
        let (stopper, shutdown) = Shutdown::manual();
        let client = Client::new(&url, "tok".into(), None, Some(Duration::from_secs(2))).unwrap();

        let handle = tracing::subscriber::with_default(subscriber, || {
            spawn_periodic_with_options(
                client,
                device,
                cfg_rx,
                shutdown,
                Arc::clone(&reach),
                PeriodicReportOptions {
                    initial_jitter: Duration::ZERO,
                    interval_override: Some(Duration::from_millis(10)),
                    ..PeriodicReportOptions::default()
                },
            )
        });

        let suppressed_debugs = || {
            capture
                .messages_at(Level::DEBUG)
                .into_iter()
                .filter(|m| {
                    m.contains(ReachabilityLoop::HostReport.context())
                        && m.contains("unreachable warning suppressed #")
                })
                .count()
        };
        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        while capture.count_level(Level::WARN) < 1 || suppressed_debugs() < 2 {
            assert!(
                tokio::time::Instant::now() < deadline,
                "timed out waiting for suppressed host_report 502/503/504 failures: {:?}",
                capture.events()
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(
            capture.count_level(Level::WARN),
            1,
            "502/503/504 burst must emit only 1 initial WARN: {:?}",
            capture.messages_at(Level::WARN)
        );
        assert!(
            seq.load(Ordering::SeqCst) >= 3,
            "expected all three 502/503/504 responses before recovery, got {}",
            seq.load(Ordering::SeqCst)
        );
        assert!(reach.is_unreachable());

        assert!(reach.record_reachable(ReachabilityLoop::EventStream, reach.now()));
        let wake_deadline = tokio::time::Instant::now() + Duration::from_millis(500);
        while capture.count_level(Level::WARN) < 2 {
            assert!(
                tokio::time::Instant::now() < wake_deadline,
                "host_report did not wake promptly after recovery from 502/503/504: {:?}",
                capture.events()
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        stopper.stop();
        let _ = handle.await;
        server_task.abort();
    }

    #[test]
    fn tailscale_probe_backoff_applies_exponential_schedule_caps_warns_and_recovers() {
        let t0 = Utc.with_ymd_and_hms(2026, 12, 24, 0, 0, 0).unwrap();
        let mut backoff = TailscaleProbeBackoff::new(TailscaleBackoffPolicy::default());
        assert_eq!(backoff.policy.initial_backoff, Duration::from_secs(60));
        assert_eq!(backoff.policy.max_backoff, Duration::from_secs(15 * 60));
        assert_eq!(backoff.policy.summary_every, Duration::from_secs(15 * 60));
        assert!(backoff.should_attempt(t0));

        // 1st timeout -> InitialWarn, backoff = 1m.
        let d1 = backoff.record_timeout(t0);
        assert_eq!(
            d1,
            TailscaleTimeoutDecision {
                action: TailscaleTimeoutLogAction::InitialWarn,
                wait: Duration::from_secs(60),
            }
        );
        assert!(!backoff.should_attempt(t0 + TimeDelta::seconds(30)));
        assert_eq!(backoff.record_skipped(), (1, 1));
        // Clock stepping backward before recorded_at must never stall probing.
        assert!(backoff.should_attempt(t0 - TimeDelta::seconds(5)));
        assert!(backoff.should_attempt(t0 + TimeDelta::seconds(60)));

        // 2nd timeout at +1m -> SuppressedDebug, backoff = 2m.
        let t1 = t0 + TimeDelta::minutes(1);
        let d2 = backoff.record_timeout(t1);
        assert_eq!(
            d2,
            TailscaleTimeoutDecision {
                action: TailscaleTimeoutLogAction::SuppressedDebug {
                    consecutive_timeouts: 2,
                    suppressed_since_last_warn: 1,
                },
                wait: Duration::from_secs(2 * 60),
            }
        );
        assert!(!backoff.should_attempt(t1 + TimeDelta::seconds(119)));
        assert!(backoff.should_attempt(t1 + TimeDelta::minutes(2)));

        // 3rd timeout at +3m -> SuppressedDebug, backoff = 4m.
        let t2 = t1 + TimeDelta::minutes(2);
        let d3 = backoff.record_timeout(t2);
        assert_eq!(
            d3,
            TailscaleTimeoutDecision {
                action: TailscaleTimeoutLogAction::SuppressedDebug {
                    consecutive_timeouts: 3,
                    suppressed_since_last_warn: 2,
                },
                wait: Duration::from_secs(4 * 60),
            }
        );

        // 4th timeout at +7m -> SuppressedDebug, backoff = 8m.
        let t3 = t2 + TimeDelta::minutes(4);
        let d4 = backoff.record_timeout(t3);
        assert_eq!(
            d4,
            TailscaleTimeoutDecision {
                action: TailscaleTimeoutLogAction::SuppressedDebug {
                    consecutive_timeouts: 4,
                    suppressed_since_last_warn: 3,
                },
                wait: Duration::from_secs(8 * 60),
            }
        );
        for _ in 0..5 {
            backoff.record_skipped();
        }

        // 5th timeout at +15m -> SummaryWarn (summary window elapsed), backoff capped at 15m.
        let t4 = t3 + TimeDelta::minutes(8);
        let d5 = backoff.record_timeout(t4);
        assert_eq!(
            d5,
            TailscaleTimeoutDecision {
                action: TailscaleTimeoutLogAction::SummaryWarn {
                    outage_for: Duration::from_secs(15 * 60),
                    consecutive_timeouts: 5,
                    suppressed_since_last_warn: 3,
                    total_suppressed: 3,
                    skipped_ticks: 6,
                },
                wait: Duration::from_secs(15 * 60),
            }
        );

        // 6th timeout at +30m -> stays capped at 15m and emits the next periodic SummaryWarn.
        let t5 = t4 + TimeDelta::minutes(15);
        let d6 = backoff.record_timeout(t5);
        assert_eq!(
            d6,
            TailscaleTimeoutDecision {
                action: TailscaleTimeoutLogAction::SummaryWarn {
                    outage_for: Duration::from_secs(30 * 60),
                    consecutive_timeouts: 6,
                    suppressed_since_last_warn: 0,
                    total_suppressed: 3,
                    skipped_ticks: 6,
                },
                wait: Duration::from_secs(15 * 60),
            }
        );

        // Immediate recovery clears all timeout state; subsequent timeout starts fresh at 1m.
        assert!(backoff.record_success_and_log(t5 + TimeDelta::minutes(15)));
        assert!(!backoff.record_success_and_log(t5 + TimeDelta::minutes(16)));
        assert!(backoff.should_attempt(t5 + TimeDelta::minutes(16)));
        let fresh = backoff.record_timeout(t5 + TimeDelta::minutes(17));
        assert_eq!(
            fresh,
            TailscaleTimeoutDecision {
                action: TailscaleTimeoutLogAction::InitialWarn,
                wait: Duration::from_secs(60),
            }
        );

        // Non-timeout failure breaks the consecutive timeout streak so future timeouts start fresh.
        assert!(backoff.record_non_timeout_and_log(t5 + TimeDelta::minutes(18)));
        assert!(backoff.should_attempt(t5 + TimeDelta::minutes(18)));
        let after_non_timeout = backoff.record_timeout(t5 + TimeDelta::minutes(19));
        assert_eq!(
            after_non_timeout,
            TailscaleTimeoutDecision {
                action: TailscaleTimeoutLogAction::InitialWarn,
                wait: Duration::from_secs(60),
            }
        );

        // Verify suppression resumes after a SummaryWarn when summary_every > max_backoff.
        let mut custom = TailscaleProbeBackoff::new(TailscaleBackoffPolicy {
            initial_backoff: Duration::from_secs(60),
            max_backoff: Duration::from_secs(5 * 60),
            summary_every: Duration::from_secs(15 * 60),
        });
        assert_eq!(
            custom.record_timeout(t0).action,
            TailscaleTimeoutLogAction::InitialWarn
        );
        assert!(matches!(
            custom.record_timeout(t0 + TimeDelta::minutes(15)).action,
            TailscaleTimeoutLogAction::SummaryWarn {
                consecutive_timeouts: 2,
                suppressed_since_last_warn: 0,
                ..
            }
        ));
        assert_eq!(
            custom.record_timeout(t0 + TimeDelta::minutes(20)).action,
            TailscaleTimeoutLogAction::SuppressedDebug {
                consecutive_timeouts: 3,
                suppressed_since_last_warn: 1,
            }
        );
        assert!(matches!(
            custom.record_timeout(t0 + TimeDelta::minutes(30)).action,
            TailscaleTimeoutLogAction::SummaryWarn {
                consecutive_timeouts: 4,
                suppressed_since_last_warn: 1,
                total_suppressed: 1,
                ..
            }
        ));
    }

    #[cfg(unix)]
    fn write_fake_tailscale_script(dir: &Path) -> (PathBuf, PathBuf, TailscaleProbeCandidates) {
        let calls_file = dir.join("tailscale.calls");
        let mode_file = dir.join("tailscale.mode");
        std::fs::write(&mode_file, "hang").unwrap();
        let script = r#"
printf 'x\n' >> "$1"
mode=$(cat "$2" 2>/dev/null || printf 'hang')
if [ "$mode" = "ok" ]; then
    printf '{"Self":{"Online":true},"Peer":{"p1":{"Active":true,"CurAddr":"100.64.0.2:41641"}}}\n'
    exit 0
fi
exec sleep 30
"#;
        let candidates = TailscaleProbeCandidates::Custom(vec![
            (
                "/nonexistent-tailscale-primary-probe".to_owned(),
                vec!["status".to_owned(), "--json".to_owned()],
            ),
            (
                "/bin/sh".to_owned(),
                vec![
                    "-c".to_owned(),
                    script.to_owned(),
                    "tailscale".to_owned(),
                    calls_file.to_string_lossy().into_owned(),
                    mode_file.to_string_lossy().into_owned(),
                ],
            ),
        ]);
        (calls_file, mode_file, candidates)
    }

    #[cfg(unix)]
    fn count_lines(path: &Path) -> usize {
        std::fs::read_to_string(path)
            .map(|text| text.lines().count())
            .unwrap_or(0)
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn collect_tailscale_status_backs_off_caps_warns_and_recovers_on_response() {
        use crate::daemon::reachability::test_capture::LogCapture;
        use std::sync::Mutex;
        use tracing::Level;

        let dir = tempfile::tempdir().unwrap();
        let (calls_file, mode_file, candidates) = write_fake_tailscale_script(dir.path());
        let t0 = Utc.with_ymd_and_hms(2026, 12, 24, 1, 0, 0).unwrap();
        let now_cell = Arc::new(Mutex::new(t0));
        let clock: Clock = {
            let now_cell = Arc::clone(&now_cell);
            Arc::new(move || *now_cell.lock().unwrap())
        };
        let mut backoff = TailscaleProbeBackoff::new(TailscaleBackoffPolicy::default());
        let (capture, subscriber) = LogCapture::new();
        let probe_timeout = Duration::from_millis(120);

        async {
            // Tick 0 (t0): fallback binary times out -> initial WARN, backoff = 1m.
            let res0 = collect_tailscale_status_with_runtime(
                probe_timeout,
                Some(TailscaleProbeRuntime {
                    backoff: &mut backoff,
                    clock: &clock,
                    candidates: &candidates,
                }),
            )
            .await;
            assert!(res0.is_none());
            assert_eq!(count_lines(&calls_file), 1);
            assert_eq!(capture.count_level(Level::WARN), 1);

            // Tick 1 (+30s, inside 1m backoff): skips subprocess completely, no new WARN.
            *now_cell.lock().unwrap() = t0 + TimeDelta::seconds(30);
            let res1 = collect_tailscale_status_with_runtime(
                probe_timeout,
                Some(TailscaleProbeRuntime {
                    backoff: &mut backoff,
                    clock: &clock,
                    candidates: &candidates,
                }),
            )
            .await;
            assert!(res1.is_none());
            assert_eq!(count_lines(&calls_file), 1);
            assert_eq!(capture.count_level(Level::WARN), 1);

            // Tick 2 (+1m): probes again, times out -> suppressed DEBUG, backoff = 2m.
            *now_cell.lock().unwrap() = t0 + TimeDelta::minutes(1);
            let res2 = collect_tailscale_status_with_runtime(
                probe_timeout,
                Some(TailscaleProbeRuntime {
                    backoff: &mut backoff,
                    clock: &clock,
                    candidates: &candidates,
                }),
            )
            .await;
            assert!(res2.is_none());
            assert_eq!(count_lines(&calls_file), 2);
            assert_eq!(capture.count_level(Level::WARN), 1);

            // Tick 3 (+2m, inside 2m backoff): skips subprocess.
            *now_cell.lock().unwrap() = t0 + TimeDelta::minutes(2);
            assert!(
                collect_tailscale_status_with_runtime(
                    probe_timeout,
                    Some(TailscaleProbeRuntime {
                        backoff: &mut backoff,
                        clock: &clock,
                        candidates: &candidates,
                    }),
                )
                .await
                .is_none()
            );
            assert_eq!(count_lines(&calls_file), 2);

            // Tick 4 (+3m): probes again, times out -> suppressed DEBUG, backoff = 4m.
            *now_cell.lock().unwrap() = t0 + TimeDelta::minutes(3);
            assert!(
                collect_tailscale_status_with_runtime(
                    probe_timeout,
                    Some(TailscaleProbeRuntime {
                        backoff: &mut backoff,
                        clock: &clock,
                        candidates: &candidates,
                    }),
                )
                .await
                .is_none()
            );
            assert_eq!(count_lines(&calls_file), 3);
            assert_eq!(capture.count_level(Level::WARN), 1);

            // Tick 5 (+15m, summary window elapsed): probes again, emits 1 periodic summary WARN.
            *now_cell.lock().unwrap() = t0 + TimeDelta::minutes(15);
            assert!(
                collect_tailscale_status_with_runtime(
                    probe_timeout,
                    Some(TailscaleProbeRuntime {
                        backoff: &mut backoff,
                        clock: &clock,
                        candidates: &candidates,
                    }),
                )
                .await
                .is_none()
            );
            assert_eq!(count_lines(&calls_file), 4);
            let warns = capture.messages_at(Level::WARN);
            assert_eq!(warns.len(), 2, "expected initial + summary WARN: {warns:?}");
            assert!(
                warns[1].contains("4 consecutive timeouts")
                    && warns[1].contains("2 warnings suppressed since last summary")
                    && warns[1].contains("2 ticks skipped"),
                "unexpected summary WARN: {}",
                warns[1]
            );

            // Recovery: Tailscale responds again at next allowed probe (+23m -> >= +15m + 8m).
            std::fs::write(&mode_file, "ok").unwrap();
            *now_cell.lock().unwrap() = t0 + TimeDelta::minutes(23);
            let recovered = collect_tailscale_status_with_runtime(
                probe_timeout,
                Some(TailscaleProbeRuntime {
                    backoff: &mut backoff,
                    clock: &clock,
                    candidates: &candidates,
                }),
            )
            .await
            .expect("tailscale status should parse on recovery");
            assert_eq!(recovered.tailscale_online, Some(true));
            assert_eq!(recovered.tailscale_mode.as_deref(), Some("direct"));
            assert_eq!(count_lines(&calls_file), 5);
            let infos = capture.messages_at(Level::INFO);
            assert!(
                infos
                    .iter()
                    .any(|m| m.contains("periodic tailscale probe recovered")),
                "expected INFO recovery log, got: {infos:?}"
            );

            // Immediate follow-up tick (+23m01s): backoff is cleared, so probe runs immediately.
            *now_cell.lock().unwrap() = t0 + TimeDelta::minutes(23) + TimeDelta::seconds(1);
            let follow_up = collect_tailscale_status_with_runtime(
                probe_timeout,
                Some(TailscaleProbeRuntime {
                    backoff: &mut backoff,
                    clock: &clock,
                    candidates: &candidates,
                }),
            )
            .await
            .expect("follow-up probe should run immediately after recovery");
            assert_eq!(follow_up.tailscale_online, Some(true));
            assert_eq!(count_lines(&calls_file), 6);

            // On-demand probes (no backoff runtime, log_timeout_warn = true) remain unsuppressed
            // and functional even when Tailscale hangs consecutively.
            std::fs::write(&mode_file, "hang").unwrap();
            let warns_before = capture.count_level(Level::WARN);
            assert!(matches!(
                candidates.probe(probe_timeout, true).await,
                TailscaleProbeOutcome::TimedOut { .. }
            ));
            assert!(matches!(
                candidates.probe(probe_timeout, true).await,
                TailscaleProbeOutcome::TimedOut { .. }
            ));
            assert_eq!(count_lines(&calls_file), 8);
            assert_eq!(capture.count_level(Level::WARN), warns_before + 2);
        }
        .with_subscriber(subscriber)
        .await;
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn spawn_periodic_backs_off_tailscale_probe_timeouts_and_recovers() {
        use crate::daemon::reachability::test_capture::LogCapture;
        use axum::{Json, Router, http::StatusCode, routing::post};
        use std::sync::Mutex;
        use tracing::Level;

        let dir = tempfile::tempdir().unwrap();
        let (calls_file, mode_file, candidates) = write_fake_tailscale_script(dir.path());

        let device: DeviceName = "test-mac".parse().unwrap();
        let reports: Arc<Mutex<Vec<HostHealthReport>>> = Arc::new(Mutex::new(Vec::new()));
        let reports_srv = Arc::clone(&reports);
        let ack_host = device.clone();
        let app = Router::new().route(
            "/v1/hosts/{host}/health",
            post(move |Json(payload): Json<HostHealthReport>| {
                let reports_srv = Arc::clone(&reports_srv);
                let ack_host = ack_host.clone();
                async move {
                    let ack = board_proto::HostHealthAck {
                        host: ack_host,
                        collector: payload.collector.clone(),
                        reported_at: payload.reported_at.unwrap_or_else(|| {
                            Utc.with_ymd_and_hms(2026, 12, 24, 0, 0, 0).unwrap()
                        }),
                        ttl_secs: payload.ttl_secs,
                        recorded_sample: true,
                    };
                    reports_srv.lock().unwrap().push(payload);
                    (StatusCode::OK, Json(ack))
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server_task = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let cfg = Config {
            telemetry: Some(TelemetryConfig {
                enabled: true,
                resources: false,
                tailscale: true,
                docker: false,
                ..TelemetryConfig::default()
            }),
            ..Config::default()
        };
        let (_cfg_tx, cfg_rx) = watch::channel(cfg);
        let reach = Arc::new(ServerReachability::new());
        let (capture, subscriber) = LogCapture::new();
        let (stopper, shutdown) = Shutdown::manual();
        let client = Client::new(
            &format!("http://{addr}"),
            "tok".into(),
            None,
            Some(Duration::from_secs(2)),
        )
        .unwrap();

        let handle = tracing::subscriber::with_default(subscriber, || {
            spawn_periodic_with_options(
                client,
                device,
                cfg_rx,
                shutdown,
                Arc::clone(&reach),
                PeriodicReportOptions {
                    initial_jitter: Duration::ZERO,
                    interval_override: Some(Duration::from_millis(20)),
                    cmd_timeout: Duration::from_millis(120),
                    tailscale_backoff_policy: TailscaleBackoffPolicy {
                        initial_backoff: Duration::from_millis(200),
                        max_backoff: Duration::from_millis(800),
                        summary_every: Duration::from_secs(60),
                    },
                    tailscale_candidates: candidates,
                },
            )
        });

        // Phase 1: while Tailscale hangs, periodic ticks keep pushing health reports, skip
        // spawning the probe during backoff, and cap WARN emissions to 1 initial warning.
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while !capture
            .messages_at(Level::DEBUG)
            .iter()
            .any(|m| m.contains("tailscale timeout warning suppressed"))
            || reports.lock().unwrap().len() < 6
        {
            assert!(
                tokio::time::Instant::now() < deadline,
                "timed out waiting for periodic tailscale backoff: calls={}, reports={}, events={:?}",
                count_lines(&calls_file),
                reports.lock().unwrap().len(),
                capture.events()
            );
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
        let phase1_calls = count_lines(&calls_file);
        let phase1_reports = reports.lock().unwrap().clone();
        assert!(
            phase1_calls >= 2,
            "expected at least 2 probe attempts before suppressed timeout log (calls={phase1_calls})"
        );
        assert!(
            phase1_reports.len() > phase1_calls,
            "expected backoff to skip tailscale subprocess on intermediate ticks (reports={}, calls={phase1_calls})",
            phase1_reports.len()
        );
        assert!(phase1_reports.iter().all(|r| r.network.is_none()));
        assert_eq!(
            capture.count_level(Level::WARN),
            1,
            "repeated periodic tailscale timeouts must emit only 1 WARN before summary_every: {:?}",
            capture.messages_at(Level::WARN)
        );
        let debugs = capture.messages_at(Level::DEBUG);
        assert!(
            debugs
                .iter()
                .any(|m| m
                    .contains("skipping periodic tailscale status probe during timeout backoff")),
            "expected skipped-tick DEBUG log, got: {debugs:?}"
        );

        // Phase 2: Tailscale starts responding -> periodic loop recovers, clears backoff, and
        // resumes probing on every tick.
        std::fs::write(&mode_file, "ok").unwrap();
        let recover_deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        loop {
            let recovered = reports.lock().unwrap().iter().any(|r| {
                r.network.as_ref().is_some_and(|n| {
                    n.tailscale_online == Some(true)
                        && n.tailscale_mode.as_deref() == Some("direct")
                })
            });
            if recovered {
                break;
            }
            assert!(
                tokio::time::Instant::now() < recover_deadline,
                "timed out waiting for periodic tailscale recovery: calls={}, reports={}, events={:?}",
                count_lines(&calls_file),
                reports.lock().unwrap().len(),
                capture.events()
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }

        let infos = capture.messages_at(Level::INFO);
        assert!(
            infos
                .iter()
                .any(|m| m.contains("periodic tailscale probe recovered")),
            "expected recovery INFO log, got: {infos:?}"
        );
        let calls_after_recovery = count_lines(&calls_file);
        let follow_deadline = tokio::time::Instant::now() + Duration::from_secs(3);
        while count_lines(&calls_file) < calls_after_recovery + 2 {
            assert!(
                tokio::time::Instant::now() < follow_deadline,
                "expected normal probe cadence immediately after recovery: calls={}, baseline={calls_after_recovery}",
                count_lines(&calls_file)
            );
            tokio::time::sleep(Duration::from_millis(15)).await;
        }

        stopper.stop();
        let _ = handle.await;
        server_task.abort();
    }

    #[test]
    fn systemd_user_service_and_timer_parsers_and_command_args() {
        let now = Utc.with_ymd_and_hms(2026, 12, 31, 14, 0, 0).unwrap();
        let started_usec = (now - TimeDelta::seconds(300)).timestamp_micros();
        let show_services = format!(
            "\
Id=agent-board-watch.service
ActiveState=active
SubState=running
MainPID=1327
MemoryCurrent=2140782592
ActiveEnterTimestampUSec={started_usec}
NRestarts=2

Id=wayvnc.service
ActiveState=failed
SubState=failed
MainPID=0
NRestarts=1
"
        );

        let sys_svcs = parse_systemd_show_services(&show_services, now);
        assert_eq!(sys_svcs.len(), 2);
        assert_eq!(sys_svcs[0].name, "agent-board-watch.service");
        assert_eq!(sys_svcs[0].kind, "systemd");
        assert_eq!(sys_svcs[0].state, ServiceState::Running);
        assert_eq!(sys_svcs[0].pid, Some(1327));
        assert_eq!(sys_svcs[0].uptime_secs, Some(300));
        assert_eq!(sys_svcs[0].restarts, Some(2));
        assert_eq!(sys_svcs[0].detail.as_deref(), Some("active (running)"));
        assert_eq!(sys_svcs[1].state, ServiceState::Failed);
        assert_eq!(sys_svcs[1].pid, None);

        let user_svcs = parse_systemd_show_user_services(&show_services, now);
        assert_eq!(user_svcs.len(), 2);
        assert!(user_svcs.iter().all(|s| s.kind == "systemd-user"));
        assert_eq!(user_svcs[0].name, "agent-board-watch.service");
        assert_eq!(user_svcs[0].state, ServiceState::Running);
        assert_eq!(user_svcs[1].name, "wayvnc.service");
        assert_eq!(user_svcs[1].state, ServiceState::Failed);

        let units = vec!["agent-board-watch.service".to_owned()];
        let sys_args = build_systemctl_show_service_args(SystemdBus::System, &units);
        assert_eq!(sys_args[0], "show");
        assert_eq!(
            sys_args.last().map(String::as_str),
            Some("agent-board-watch.service")
        );
        let user_args = build_systemctl_show_service_args(SystemdBus::User, &units);
        assert_eq!(user_args[0], "--user");
        assert_eq!(user_args[1], "show");
        assert_eq!(
            user_args.last().map(String::as_str),
            Some("agent-board-watch.service")
        );

        assert_eq!(
            build_systemctl_list_timers_args(SystemdBus::System),
            vec!["list-timers", "--all", "--output=json", "--no-pager"]
        );
        assert_eq!(
            build_systemctl_list_timers_args(SystemdBus::User),
            vec![
                "--user",
                "list-timers",
                "--all",
                "--output=json",
                "--no-pager"
            ]
        );
        assert_eq!(
            build_journalctl_tail_args(SystemdBus::System, "foo.service"),
            vec!["-u", "foo.service", "-n", "20", "--no-pager", "-o", "cat"]
        );
        assert_eq!(
            build_journalctl_tail_args(SystemdBus::User, "foo.service"),
            vec![
                "--user",
                "-u",
                "foo.service",
                "-n",
                "20",
                "--no-pager",
                "-o",
                "cat"
            ]
        );

        let timers_json = r#"[
            {"next":1798728098862460,"last":1798726298861258,"unit":"config-sync.timer","activates":"config-sync.service"},
            {"next":1798727174140439,"last":1798726861697189,"unit":"fleet-hub-collect-host.timer","activates":"fleet-hub-collect-host.service"},
            {"next":1798727419814150,"last":1798726819812948,"unit":"systemd-tmpfiles-clean.timer","activates":"systemd-tmpfiles-clean.service"},
            {"next":0,"last":0,"unit":"omarchy-clock-resync.timer","activates":"omarchy-clock-resync.service"}
        ]"#;
        let show_timers = "\
Id=config-sync.timer
Description=Run dotfiles config-sync every 30 minutes
ActiveState=active
TimersMonotonic={ OnUnitActiveUSec=30min ; next_elapse=30min }

Id=config-sync.service
ActiveState=inactive
Result=success
ExecMainStatus=0

Id=fleet-hub-collect-host.timer
Description=Collect host telemetry
ActiveState=active
TimersMonotonic={ OnUnitActiveUSec=5min ; next_elapse=5min }

Id=fleet-hub-collect-host.service
ActiveState=inactive
Result=success
ExecMainStatus=0

Id=systemd-tmpfiles-clean.timer
Description=Daily Cleanup of User's Temporary Directories
ActiveState=active
TimersMonotonic={ OnUnitActiveUSec=1d ; next_elapse=1d }

Id=systemd-tmpfiles-clean.service
ActiveState=inactive
Result=success
ExecMainStatus=0

Id=omarchy-clock-resync.timer
Description=Resync clock
ActiveState=active
TimersCalendar=OnCalendar=hourly

Id=omarchy-clock-resync.service
ActiveState=inactive
Result=success
ExecMainStatus=0
";
        let mut categories = BTreeMap::new();
        categories.insert(
            "fleet-hub-collect-host".to_owned(),
            ScheduleCategory::Monitoring,
        );
        let cfg = SchedulesConfig {
            os_timer_prefixes: vec!["omarchy-".to_owned()],
            categories,
            ..SchedulesConfig::default()
        };
        let jobs = parse_systemd_user_timers_with_show(timers_json, show_timers, &cfg);
        assert_eq!(jobs.len(), 4);

        let sync = jobs
            .iter()
            .find(|j| j.id == "user:config-sync.timer")
            .unwrap();
        assert_eq!(sync.category, ScheduleCategory::Sync);
        assert_eq!(sync.state, ScheduleState::Ok);
        assert_eq!(sync.schedule_human, "Every 30m");
        assert_eq!(sync.command_preview.as_deref(), Some("config-sync.service"));

        let hub = jobs
            .iter()
            .find(|j| j.id == "user:fleet-hub-collect-host.timer")
            .unwrap();
        assert_eq!(hub.category, ScheduleCategory::Monitoring);

        let tmpfiles = jobs
            .iter()
            .find(|j| j.id == "user:systemd-tmpfiles-clean.timer")
            .unwrap();
        assert_eq!(tmpfiles.category, ScheduleCategory::Os);

        let omarchy = jobs
            .iter()
            .find(|j| j.id == "user:omarchy-clock-resync.timer")
            .unwrap();
        assert_eq!(omarchy.category, ScheduleCategory::Os);
        assert_eq!(omarchy.state, ScheduleState::NeverRun);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn collect_systemd_user_services_and_timers_invoke_user_bus_and_merge_cleanly() {
        let dir = tempfile::tempdir().unwrap();
        let systemctl_log = dir.path().join("systemctl.log");
        let journalctl_log = dir.path().join("journalctl.log");
        let user_fail_flag = dir.path().join("user.fail");
        let systemctl_bin = dir.path().join("fake-systemctl");
        let journalctl_bin = dir.path().join("fake-journalctl");

        let systemctl_script = format!(
            r#"#!/bin/sh
printf '%s\n' "$*" >> "{log}"
bus="system"
if [ "$1" = "--user" ]; then
    bus="user"
    shift
    if [ -f "{fail_flag}" ]; then
        echo "Failed to connect to bus" >&2
        exit 1
    fi
fi
sub="$1"
shift
if [ "$sub" = "show" ]; then
    if [ "$bus" = "system" ]; then
        for arg in "$@"; do
            case "$arg" in
                tailscaled.service)
                    printf 'Id=tailscaled.service\nActiveState=active\nSubState=running\nMainPID=401\nNRestarts=0\n\n'
                    ;;
                systemd-tmpfiles-clean.timer)
                    printf 'Id=systemd-tmpfiles-clean.timer\nDescription=System tmpfiles\nActiveState=active\nTimersMonotonic=OnUnitActiveUSec=1d\n\n'
                    ;;
                systemd-tmpfiles-clean.service)
                    printf 'Id=systemd-tmpfiles-clean.service\nActiveState=inactive\nResult=success\nExecMainStatus=0\n\n'
                    ;;
                sys-check.timer)
                    printf 'Id=sys-check.timer\nDescription=System check\nActiveState=active\nTimersMonotonic=OnUnitActiveUSec=5min\n\n'
                    ;;
                sys-check-worker.service)
                    printf 'Id=sys-check-worker.service\nActiveState=failed\nResult=exit-code\nExecMainStatus=2\n\n'
                    ;;
            esac
        done
        exit 0
    else
        for arg in "$@"; do
            case "$arg" in
                agent-board-watch.service)
                    printf 'Id=agent-board-watch.service\nActiveState=active\nSubState=running\nMainPID=1327\nNRestarts=0\n\n'
                    ;;
                desktopd.service)
                    printf 'Id=desktopd.service\nActiveState=active\nSubState=running\nMainPID=1402\nNRestarts=1\n\n'
                    ;;
                systemd-tmpfiles-clean.timer)
                    printf 'Id=systemd-tmpfiles-clean.timer\nDescription=User tmpfiles\nActiveState=active\nTimersMonotonic=OnUnitActiveUSec=1d\n\n'
                    ;;
                systemd-tmpfiles-clean.service)
                    printf 'Id=systemd-tmpfiles-clean.service\nActiveState=inactive\nResult=success\nExecMainStatus=0\n\n'
                    ;;
                disk-space-alert.timer)
                    printf 'Id=disk-space-alert.timer\nDescription=User disk alert\nActiveState=active\nTimersMonotonic=OnUnitActiveUSec=10min\n\n'
                    ;;
                disk-space-alert-run.service)
                    printf 'Id=disk-space-alert-run.service\nActiveState=failed\nResult=exit-code\nExecMainStatus=1\n\n'
                    ;;
            esac
        done
        exit 0
    fi
elif [ "$sub" = "list-timers" ]; then
    if [ "$bus" = "system" ]; then
        printf '[{{"next":1798728000000000,"last":1798727700000000,"unit":"systemd-tmpfiles-clean.timer","activates":"systemd-tmpfiles-clean.service"}},{{"next":1798728000000000,"last":1798727700000000,"unit":"sys-check.timer","activates":"sys-check-worker.service"}}]\n'
    else
        printf '[{{"next":1798728000000000,"last":1798727700000000,"unit":"systemd-tmpfiles-clean.timer","activates":"systemd-tmpfiles-clean.service"}},{{"next":1798728000000000,"last":1798727700000000,"unit":"disk-space-alert.timer","activates":"disk-space-alert-run.service"}}]\n'
    fi
    exit 0
fi
exit 1
"#,
            log = systemctl_log.display(),
            fail_flag = user_fail_flag.display()
        );
        crate::test_script::write_script(&systemctl_bin, &systemctl_script);

        let journalctl_script = format!(
            r#"#!/bin/sh
printf '%s\n' "$*" >> "{log}"
if [ "$1" = "--user" ]; then
    printf 'user error with token=ghp_1234567890abcdef1234567890abcdef1234\n'
else
    printf 'system error line\n'
fi
"#,
            log = journalctl_log.display()
        );
        crate::test_script::write_script(&journalctl_bin, &journalctl_script);

        let systemctl_str = systemctl_bin.to_string_lossy().into_owned();
        let journalctl_str = journalctl_bin.to_string_lossy().into_owned();
        let now = Utc.with_ymd_and_hms(2026, 12, 31, 14, 0, 0).unwrap();
        let timeout = Duration::from_secs(4);

        // 1. Collect both system and user services concurrently.
        let tel = TelemetryConfig {
            systemd_services: vec!["tailscaled.service".to_owned()],
            systemd_user_services: vec![
                "agent-board-watch.service".to_owned(),
                "desktopd.service".to_owned(),
            ],
            ..TelemetryConfig::default()
        };
        let services = collect_services_with_systemctl(&systemctl_str, &tel, now, timeout).await;
        assert_eq!(services.len(), 3);
        let tailscaled = services
            .iter()
            .find(|s| s.name == "tailscaled.service")
            .unwrap();
        assert_eq!(tailscaled.kind, "systemd");
        assert_eq!(tailscaled.state, ServiceState::Running);
        assert_eq!(tailscaled.pid, Some(401));

        let watch = services
            .iter()
            .find(|s| s.name == "agent-board-watch.service")
            .unwrap();
        assert_eq!(watch.kind, "systemd-user");
        assert_eq!(watch.state, ServiceState::Running);
        assert_eq!(watch.pid, Some(1327));

        let desktopd = services
            .iter()
            .find(|s| s.name == "desktopd.service")
            .unwrap();
        assert_eq!(desktopd.kind, "systemd-user");
        assert_eq!(desktopd.restarts, Some(1));

        // 2. Schedules disabled for both system & user -> None without invoking systemctl.
        let _ = std::fs::remove_file(&systemctl_log);
        let neither_cfg = SchedulesConfig::default();
        assert!(
            collect_systemd_schedule_jobs_with_bins(
                &systemctl_str,
                &journalctl_str,
                &neither_cfg,
                timeout,
            )
            .await
            .is_none()
        );
        assert!(!systemctl_log.exists());

        // 3. User-only timers -> invokes only `--user` for systemctl & journalctl.
        let user_only_cfg = SchedulesConfig {
            enabled: true,
            systemd_timers: false,
            systemd_user_timers: true,
            ..SchedulesConfig::default()
        };
        let user_only_jobs = collect_systemd_schedule_jobs_with_bins(
            &systemctl_str,
            &journalctl_str,
            &user_only_cfg,
            timeout,
        )
        .await
        .expect("user-only timers should produce a systemd batch");
        assert_eq!(user_only_jobs.len(), 2);
        assert_eq!(
            user_only_jobs
                .iter()
                .map(|j| j.id.as_str())
                .collect::<Vec<_>>(),
            vec![
                "user:disk-space-alert.timer",
                "user:systemd-tmpfiles-clean.timer"
            ]
        );
        let user_fail = &user_only_jobs[0];
        assert_eq!(user_fail.state, ScheduleState::Failing);
        let err = user_fail.last_error.as_deref().unwrap();
        assert!(err.contains("user error"));
        assert!(!err.contains("ghp_1234567890"));
        let sc_calls = std::fs::read_to_string(&systemctl_log).unwrap();
        assert!(sc_calls.lines().all(|l| l.starts_with("--user ")));
        let jc_calls = std::fs::read_to_string(&journalctl_log).unwrap();
        assert_eq!(
            jc_calls.trim(),
            "--user -u disk-space-alert-run.service -n 20 --no-pager -o cat"
        );

        // 4. Both system and user timers enabled -> merged with zero ID collision even for
        //    identically named units (`systemd-tmpfiles-clean.timer`), and separate journal buses.
        let _ = std::fs::remove_file(&systemctl_log);
        let _ = std::fs::remove_file(&journalctl_log);
        let both_cfg = SchedulesConfig {
            enabled: true,
            systemd_timers: true,
            systemd_user_timers: true,
            ..SchedulesConfig::default()
        };
        let merged_jobs = collect_systemd_schedule_jobs_with_bins(
            &systemctl_str,
            &journalctl_str,
            &both_cfg,
            timeout,
        )
        .await
        .expect("combined timers should produce a systemd batch");
        assert_eq!(
            merged_jobs
                .iter()
                .map(|j| j.id.as_str())
                .collect::<Vec<_>>(),
            vec![
                "sys-check.timer",
                "systemd-tmpfiles-clean.timer",
                "user:disk-space-alert.timer",
                "user:systemd-tmpfiles-clean.timer",
            ]
        );
        let sys_fail = merged_jobs
            .iter()
            .find(|j| j.id == "sys-check.timer")
            .unwrap();
        assert_eq!(sys_fail.last_error.as_deref(), Some("system error line"));
        let user_fail = merged_jobs
            .iter()
            .find(|j| j.id == "user:disk-space-alert.timer")
            .unwrap();
        assert!(
            user_fail
                .last_error
                .as_deref()
                .unwrap()
                .contains("user error")
        );
        let jc_both = std::fs::read_to_string(&journalctl_log).unwrap();
        assert!(
            jc_both
                .lines()
                .any(|l| l == "-u sys-check-worker.service -n 20 --no-pager -o cat"),
            "expected system journalctl call without --user, got:\n{jc_both}"
        );
        assert!(
            jc_both
                .lines()
                .any(|l| l == "--user -u disk-space-alert-run.service -n 20 --no-pager -o cat"),
            "expected user journalctl call with --user, got:\n{jc_both}"
        );

        // 5. If user bus is unavailable, system timers still succeed cleanly.
        std::fs::write(&user_fail_flag, "1").unwrap();
        let fallback_jobs = collect_systemd_schedule_jobs_with_bins(
            &systemctl_str,
            &journalctl_str,
            &both_cfg,
            timeout,
        )
        .await
        .expect("system timers must still be returned when user bus fails");
        assert_eq!(
            fallback_jobs
                .iter()
                .map(|j| j.id.as_str())
                .collect::<Vec<_>>(),
            vec!["sys-check.timer", "systemd-tmpfiles-clean.timer"]
        );
    }
}
