//! Process-group identity capture and verification for persisted ACP runs (`agent-board-851`).
//!
//! Before reporting a persisted PGID from `daemon.db` as alive or sending `SIGTERM`/`SIGKILL`,
//! we verify that the OS is in the same boot session and that the live process group leader
//! still matches the recorded start time, executable, and argv fingerprint. If identity does
//! not match or cannot be verified (reboot, PID reuse, or legacy `local_runs` rows lacking
//! identity metadata), we fail closed: refuse to signal, treat the persisted run process as
//! gone, and write a durable Trail Rule record to `$BOARD_HOME/state/acp-process-mismatches.jsonl`.

use std::fmt::Write as _;
use std::path::PathBuf;
use std::sync::{Mutex, OnceLock, PoisonError};

use board_proto::Timestamp;
use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};

use crate::config::Home;
use crate::state;

/// Kernel-backed identity snapshot of a spawned ACP process group leader, persisted alongside
/// `local_runs.pid` in `daemon.db`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProcessIdentity {
    /// OS boot session identifier:
    /// - Linux: `/proc/sys/kernel/random/boot_id` UUID (fallback `btime:<secs>` from `/proc/stat`)
    /// - macOS: `sysctl -n kern.bootsessionuuid` UUID (fallback `boottime:<sec>.<usec>`)
    pub boot_session: String,
    /// Process creation time / ticks for the PGID leader:
    /// - Linux: field 22 (`starttime`, clock ticks since boot) of `/proc/<pid>/stat`
    /// - macOS: normalized UTC `ps -o lstart=` string (e.g. `Tue Dec 22 18:01:12 2026`)
    pub start_time: String,
    /// Executable path or command name when readable (`/proc/<pid>/exe` on Linux; `ps -o comm=`
    /// on macOS).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub executable: Option<String>,
    /// SHA-256 hex digest of normalized process argv when readable (`/proc/<pid>/cmdline` on
    /// Linux; `ps -ww -o args=` on macOS).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub argv_fingerprint: Option<String>,
}

/// Live OS observation of a PID, compared against a persisted [`ProcessIdentity`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ObservedProcess {
    pub pid: u32,
    pub pgid: u32,
    pub start_time: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub executable: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub argv_fingerprint: Option<String>,
    pub is_zombie: bool,
}

/// Why a persisted PGID failed identity verification and could not be treated as live or signaled.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProcessMismatchReason {
    MissingProcessIdentity,
    BootSessionUnavailable,
    BootSessionMismatch,
    ProcessNotInspectable,
    PgidMismatch,
    StartTimeMismatch,
    ExecutableMismatch,
    ArgvMismatch,
}

impl ProcessMismatchReason {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::MissingProcessIdentity => "missing_process_identity",
            Self::BootSessionUnavailable => "boot_session_unavailable",
            Self::BootSessionMismatch => "boot_session_mismatch",
            Self::ProcessNotInspectable => "process_not_inspectable",
            Self::PgidMismatch => "pgid_mismatch",
            Self::StartTimeMismatch => "start_time_mismatch",
            Self::ExecutableMismatch => "executable_mismatch",
            Self::ArgvMismatch => "argv_mismatch",
        }
    }
}

/// Details of a failed PGID identity verification, written to the Trail Rule log before refusal.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProcessMismatch {
    pub pgid: u32,
    pub reason: ProcessMismatchReason,
    pub detail: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected: Option<ProcessIdentity>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub observed_boot_session: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub observed: Option<ObservedProcess>,
}

/// Result of verifying a persisted PGID against the live process table.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ProcessVerification {
    /// Live PGID matches the persisted boot session and process identity.
    Verified(ObservedProcess),
    /// No live process group exists for this PGID (`None`, `ESRCH`, or zombie-only group).
    NotRunning,
    /// A live PGID exists (or cannot be proven gone), and identity does not match or cannot be
    /// verified. Callers must refuse to signal, treat the persisted run process as gone, and
    /// write a Trail Rule record.
    Mismatch(ProcessMismatch),
}

/// Context needed to write a Trail Rule record when PGID identity verification fails.
#[derive(Debug, Clone, Copy)]
pub struct ProcessGuardContext<'a> {
    pub home: &'a Home,
    pub now: Timestamp,
    pub run_id: &'a str,
    pub action: &'a str,
}

/// Writes a durable Trail Rule record to `$BOARD_HOME/state/acp-process-mismatches.jsonl`
/// before refusing to report alive or signal a persisted PGID.
pub fn record_process_identity_mismatch(
    ctx: &ProcessGuardContext<'_>,
    mismatch: &ProcessMismatch,
) -> Option<PathBuf> {
    let record = serde_json::json!({
        "at": ctx.now,
        "kind": "acp_process_identity_mismatch",
        "action": ctx.action,
        "run_id": ctx.run_id,
        "pgid": mismatch.pgid,
        "reason": mismatch.reason,
        "detail": mismatch.detail,
        "expected": mismatch.expected,
        "observed_boot_session": mismatch.observed_boot_session,
        "observed": mismatch.observed,
    });
    match state::append_acp_process_mismatch(ctx.home, &record) {
        Ok(path) => Some(path),
        Err(err) => {
            tracing::warn!(
                "failed to record ACP process identity mismatch trail for run {} (pgid {}): {err:#}",
                ctx.run_id,
                mismatch.pgid
            );
            None
        }
    }
}

/// Captures the current OS boot session and live [`ProcessIdentity`] for `pid`.
/// Returns `None` if the process is already gone, is a zombie, or the OS metadata cannot be read.
pub fn capture_process_identity(pid: u32) -> Option<ProcessIdentity> {
    let boot_session = current_boot_session()?;
    let observed = inspect_process(pid)?;
    if observed.is_zombie {
        return None;
    }
    Some(ProcessIdentity {
        boot_session,
        start_time: observed.start_time,
        executable: observed.executable,
        argv_fingerprint: observed.argv_fingerprint,
    })
}

/// Verifies that a persisted `pgid` matches `expected` on the current OS, without writing any
/// Trail Rule record.
pub fn verify_process_group(
    pgid: Option<u32>,
    expected: Option<&ProcessIdentity>,
) -> ProcessVerification {
    verify_process_group_with(
        pgid,
        expected,
        raw_process_group_exists,
        current_boot_session,
        inspect_process,
        pgid_has_non_zombie_member,
    )
}

/// Returns `true` only when `pid` is confirmed no longer running as `expected`:
/// - `pid == 0` or `kill(pid, 0)` reports `ESRCH`,
/// - the live process at `pid` is a zombie, or
/// - when `expected` is `Some`, the OS boot session changed or the live process at `pid`
///   has a different `start_time`, `executable`, or `argv_fingerprint` (PID reuse).
///
/// Fails safe (`false`) on transient inspection errors while `pid` still exists, or when
/// `expected` is `None` and `pid` is still a non-zombie process, so live sessions are never
/// falsely ended.
pub fn is_process_exited(pid: u32, expected: Option<&ProcessIdentity>) -> bool {
    is_process_exited_with(
        pid,
        expected,
        raw_process_exists,
        current_boot_session,
        inspect_process,
    )
}

fn is_process_exited_with<FExists, FBoot, FInspect>(
    pid: u32,
    expected: Option<&ProcessIdentity>,
    pid_exists: FExists,
    boot_session_fn: FBoot,
    inspect_fn: FInspect,
) -> bool
where
    FExists: Fn(u32) -> bool,
    FBoot: FnOnce() -> Option<String>,
    FInspect: FnOnce(u32) -> Option<ObservedProcess>,
{
    if pid == 0 || i32::try_from(pid).is_err() {
        return true;
    }
    if !pid_exists(pid) {
        return true;
    }
    let Some(expected) = expected else {
        return inspect_fn(pid).is_some_and(|obs| obs.is_zombie);
    };
    let Some(current_boot) = boot_session_fn() else {
        return false;
    };
    if current_boot != expected.boot_session {
        return true;
    }
    let Some(observed) = inspect_fn(pid) else {
        return !pid_exists(pid);
    };
    if observed.is_zombie {
        return true;
    }
    if observed.start_time != expected.start_time {
        return true;
    }
    if let Some(exp_exe) = expected.executable.as_deref()
        && observed.executable.as_deref() != Some(exp_exe)
    {
        return true;
    }
    if let Some(exp_argv) = expected.argv_fingerprint.as_deref()
        && observed.argv_fingerprint.as_deref() != Some(exp_argv)
    {
        return true;
    }
    false
}

/// Core verification state machine with injectable probes for deterministic unit testing across
/// all platforms and mismatch branches.
fn verify_process_group_with<FExists, FBoot, FInspect, FHasLive>(
    pgid: Option<u32>,
    expected: Option<&ProcessIdentity>,
    pgid_exists: FExists,
    boot_session_fn: FBoot,
    inspect_fn: FInspect,
    has_non_zombie_member_fn: FHasLive,
) -> ProcessVerification
where
    FExists: FnOnce(u32) -> bool,
    FBoot: FnOnce() -> Option<String>,
    FInspect: FnOnce(u32) -> Option<ObservedProcess>,
    FHasLive: FnOnce(u32) -> bool,
{
    let Some(pg) = pgid.filter(|&p| p > 0 && i32::try_from(p).is_ok()) else {
        return ProcessVerification::NotRunning;
    };

    if !pgid_exists(pg) {
        return ProcessVerification::NotRunning;
    }

    let Some(expected) = expected else {
        if !has_non_zombie_member_fn(pg) {
            return ProcessVerification::NotRunning;
        }
        return ProcessVerification::Mismatch(ProcessMismatch {
            pgid: pg,
            reason: ProcessMismatchReason::MissingProcessIdentity,
            detail: format!(
                "refusing to signal or treat live PGID {pg} as alive: legacy local_runs row \
                 has no persisted process_identity metadata"
            ),
            expected: None,
            observed_boot_session: boot_session_fn(),
            observed: inspect_fn(pg),
        });
    };

    let Some(current_boot) = boot_session_fn() else {
        return ProcessVerification::Mismatch(ProcessMismatch {
            pgid: pg,
            reason: ProcessMismatchReason::BootSessionUnavailable,
            detail: format!(
                "refusing to signal or treat live PGID {pg} as alive: current OS boot session \
                 could not be determined (expected boot_session={})",
                expected.boot_session
            ),
            expected: Some(expected.clone()),
            observed_boot_session: None,
            observed: None,
        });
    };

    if current_boot != expected.boot_session {
        return ProcessVerification::Mismatch(ProcessMismatch {
            pgid: pg,
            reason: ProcessMismatchReason::BootSessionMismatch,
            detail: format!(
                "refusing to signal or treat live PGID {pg} as alive: boot session changed \
                 (expected={}, current={current_boot})",
                expected.boot_session
            ),
            expected: Some(expected.clone()),
            observed_boot_session: Some(current_boot),
            observed: None,
        });
    }

    let Some(observed) = inspect_fn(pg) else {
        if !has_non_zombie_member_fn(pg) {
            return ProcessVerification::NotRunning;
        }
        return ProcessVerification::Mismatch(ProcessMismatch {
            pgid: pg,
            reason: ProcessMismatchReason::ProcessNotInspectable,
            detail: format!(
                "refusing to signal or treat live PGID {pg} as alive: process leader PID {pg} \
                 could not be inspected"
            ),
            expected: Some(expected.clone()),
            observed_boot_session: Some(current_boot),
            observed: None,
        });
    };

    if observed.is_zombie {
        if !has_non_zombie_member_fn(pg) {
            return ProcessVerification::NotRunning;
        }
        if observed.pgid != pg {
            return ProcessVerification::Mismatch(ProcessMismatch {
                pgid: pg,
                reason: ProcessMismatchReason::PgidMismatch,
                detail: format!(
                    "refusing to signal or treat live PGID {pg} as alive: leader PID {pg} \
                     belongs to PGID {}",
                    observed.pgid
                ),
                expected: Some(expected.clone()),
                observed_boot_session: Some(current_boot),
                observed: Some(observed),
            });
        }
        if observed.start_time != expected.start_time {
            return ProcessVerification::Mismatch(ProcessMismatch {
                pgid: pg,
                reason: ProcessMismatchReason::StartTimeMismatch,
                detail: format!(
                    "refusing to signal or treat live PGID {pg} as alive: leader start_time \
                     mismatch (expected={:?}, observed={:?})",
                    expected.start_time, observed.start_time
                ),
                expected: Some(expected.clone()),
                observed_boot_session: Some(current_boot),
                observed: Some(observed),
            });
        }
        return ProcessVerification::Verified(observed);
    }

    if observed.pgid != pg {
        return ProcessVerification::Mismatch(ProcessMismatch {
            pgid: pg,
            reason: ProcessMismatchReason::PgidMismatch,
            detail: format!(
                "refusing to signal or treat live PGID {pg} as alive: PID {pg} belongs to \
                 different PGID {}",
                observed.pgid
            ),
            expected: Some(expected.clone()),
            observed_boot_session: Some(current_boot),
            observed: Some(observed),
        });
    }

    if observed.start_time != expected.start_time {
        return ProcessVerification::Mismatch(ProcessMismatch {
            pgid: pg,
            reason: ProcessMismatchReason::StartTimeMismatch,
            detail: format!(
                "refusing to signal or treat live PGID {pg} as alive: process start_time \
                 mismatch (expected={:?}, observed={:?})",
                expected.start_time, observed.start_time
            ),
            expected: Some(expected.clone()),
            observed_boot_session: Some(current_boot),
            observed: Some(observed),
        });
    }

    if let Some(exp_exe) = expected.executable.as_deref()
        && observed.executable.as_deref() != Some(exp_exe)
    {
        return ProcessVerification::Mismatch(ProcessMismatch {
            pgid: pg,
            reason: ProcessMismatchReason::ExecutableMismatch,
            detail: format!(
                "refusing to signal or treat live PGID {pg} as alive: executable mismatch \
                 (expected={exp_exe:?}, observed={:?})",
                observed.executable
            ),
            expected: Some(expected.clone()),
            observed_boot_session: Some(current_boot),
            observed: Some(observed),
        });
    }

    if let Some(exp_argv) = expected.argv_fingerprint.as_deref()
        && observed.argv_fingerprint.as_deref() != Some(exp_argv)
    {
        return ProcessVerification::Mismatch(ProcessMismatch {
            pgid: pg,
            reason: ProcessMismatchReason::ArgvMismatch,
            detail: format!(
                "refusing to signal or treat live PGID {pg} as alive: argv fingerprint mismatch \
                 (expected={exp_argv:?}, observed={:?})",
                observed.argv_fingerprint
            ),
            expected: Some(expected.clone()),
            observed_boot_session: Some(current_boot),
            observed: Some(observed),
        });
    }

    ProcessVerification::Verified(observed)
}

/// Returns whether the OS currently has a live process with `pid` (ignoring identity
/// verification; use [`is_process_exited`] for persisted PID records).
#[cfg(unix)]
pub(crate) fn raw_process_exists(pid: u32) -> bool {
    let Some(raw) = i32::try_from(pid).ok().filter(|&p| p > 0) else {
        return false;
    };
    let Some(pid) = rustix::process::Pid::from_raw(raw) else {
        return false;
    };
    match rustix::process::test_kill_process(pid) {
        Ok(()) => true,
        Err(rustix::io::Errno::SRCH) => false,
        Err(_) => true,
    }
}

#[cfg(not(unix))]
pub(crate) fn raw_process_exists(_pid: u32) -> bool {
    false
}

/// Returns whether the OS currently has any process in Unix process group `pgid` (ignoring
/// identity verification; use [`verify_process_group`] for persisted PGIDs).
#[cfg(unix)]
pub(crate) fn raw_process_group_exists(pgid: u32) -> bool {
    let Some(raw) = i32::try_from(pgid).ok().filter(|&p| p > 0) else {
        return false;
    };
    let Some(pid) = rustix::process::Pid::from_raw(raw) else {
        return false;
    };
    match rustix::process::test_kill_process_group(pid) {
        Ok(()) => true,
        Err(rustix::io::Errno::SRCH) => false,
        Err(_) => true,
    }
}

#[cfg(not(unix))]
pub(crate) fn raw_process_group_exists(_pgid: u32) -> bool {
    false
}

/// Returns the current OS boot session identifier, cached in-process once successfully read.
pub fn current_boot_session() -> Option<String> {
    static CACHE: OnceLock<Mutex<Option<String>>> = OnceLock::new();
    let lock = CACHE.get_or_init(|| Mutex::new(None));
    {
        let guard = lock.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(ref cached) = *guard {
            return Some(cached.clone());
        }
    }
    let detected = detect_boot_session()?;
    let mut guard = lock.lock().unwrap_or_else(PoisonError::into_inner);
    *guard = Some(detected.clone());
    Some(detected)
}

#[cfg(target_os = "linux")]
fn detect_boot_session() -> Option<String> {
    if let Ok(raw) = std::fs::read_to_string("/proc/sys/kernel/random/boot_id")
        && let Some(id) = parse_linux_boot_id(&raw)
    {
        return Some(id);
    }
    let stat = std::fs::read_to_string("/proc/stat").ok()?;
    parse_linux_btime(&stat)
}

#[cfg(target_os = "macos")]
fn detect_boot_session() -> Option<String> {
    if let Some(raw) = run_probe("/usr/sbin/sysctl", &["-n", "kern.bootsessionuuid"])
        && let Some(id) = parse_macos_boot_uuid(&raw)
    {
        return Some(id);
    }
    let raw = run_probe("/usr/sbin/sysctl", &["-n", "kern.boottime"])?;
    parse_macos_boottime_identity(&raw)
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
fn detect_boot_session() -> Option<String> {
    None
}

/// Inspects a single live process `pid` using OS-native safe interfaces (`/proc` on Linux,
/// `/bin/ps` on macOS).
pub fn inspect_process(pid: u32) -> Option<ObservedProcess> {
    #[cfg(target_os = "linux")]
    {
        inspect_linux_process(pid)
    }
    #[cfg(target_os = "macos")]
    {
        inspect_macos_process(pid)
    }
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    {
        let _ = pid;
        None
    }
}

/// Returns whether Unix process group `pgid` currently has at least one non-zombie member.
pub(crate) fn pgid_has_non_zombie_member(pgid: u32) -> bool {
    if !raw_process_group_exists(pgid) {
        return false;
    }
    #[cfg(target_os = "linux")]
    {
        linux_pgid_has_non_zombie_member(pgid)
    }
    #[cfg(target_os = "macos")]
    {
        macos_pgid_has_non_zombie_member(pgid)
    }
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    {
        false
    }
}

#[cfg(target_os = "linux")]
fn inspect_linux_process(pid: u32) -> Option<ObservedProcess> {
    let dir = PathBuf::from(format!("/proc/{pid}"));
    let stat_raw = std::fs::read_to_string(dir.join("stat")).ok()?;
    let parsed = parse_linux_proc_stat(&stat_raw)?;
    if parsed.pid != pid {
        return None;
    }
    let cmdline_bytes = std::fs::read(dir.join("cmdline")).ok();
    let exe_from_link = std::fs::read_link(dir.join("exe"))
        .ok()
        .and_then(|p| normalize_linux_exe(&p.to_string_lossy()));
    let exe_from_cmdline = cmdline_bytes
        .as_deref()
        .and_then(first_cmdline_arg)
        .filter(|s| !s.is_empty());
    let executable = exe_from_link.or(exe_from_cmdline).or_else(|| {
        let trimmed = parsed.comm.trim();
        (!trimmed.is_empty()).then(|| trimmed.to_owned())
    });
    let argv_fingerprint = cmdline_bytes.as_deref().and_then(fingerprint_cmdline_bytes);
    Some(ObservedProcess {
        pid: parsed.pid,
        pgid: parsed.pgid,
        start_time: parsed.start_time,
        executable,
        argv_fingerprint,
        is_zombie: parsed.state == 'Z',
    })
}

#[cfg(target_os = "linux")]
fn linux_pgid_has_non_zombie_member(pgid: u32) -> bool {
    let Ok(entries) = std::fs::read_dir("/proc") else {
        // If `/proc` cannot be enumerated, conservatively treat as alive so a verifier
        // fails closed rather than falsely assuming an empty group.
        return true;
    };
    let mut saw_any_proc = false;
    for entry in entries.flatten() {
        let name = entry.file_name();
        let Some(name_str) = name.to_str() else {
            continue;
        };
        if !name_str.bytes().all(|b| b.is_ascii_digit()) {
            continue;
        }
        saw_any_proc = true;
        let Ok(stat_raw) = std::fs::read_to_string(entry.path().join("stat")) else {
            continue;
        };
        if let Some(parsed) = parse_linux_proc_stat(&stat_raw)
            && parsed.pgid == pgid
            && parsed.state != 'Z'
        {
            return true;
        }
    }
    !saw_any_proc
}

#[cfg(target_os = "macos")]
fn inspect_macos_process(pid: u32) -> Option<ObservedProcess> {
    let pid_arg = pid.to_string();
    let line = run_probe(
        "/bin/ps",
        &[
            "-ww",
            "-o",
            "pid=,pgid=,stat=,lstart=,comm=",
            "-p",
            &pid_arg,
        ],
    )?;
    let parsed = parse_macos_ps_line(&line)?;
    if parsed.pid != pid {
        return None;
    }
    let args_raw = run_probe("/bin/ps", &["-ww", "-o", "args=", "-p", &pid_arg]);
    let argv_fingerprint = args_raw.as_deref().and_then(fingerprint_args_str);
    Some(ObservedProcess {
        pid: parsed.pid,
        pgid: parsed.pgid,
        start_time: parsed.start_time,
        executable: (!parsed.comm.is_empty()).then_some(parsed.comm),
        argv_fingerprint,
        is_zombie: parsed.is_zombie,
    })
}

#[cfg(target_os = "macos")]
fn macos_pgid_has_non_zombie_member(pgid: u32) -> bool {
    let pg_arg = pgid.to_string();
    let Some(out) = run_probe("/bin/ps", &["-ww", "-o", "pid=,pgid=,stat=", "-g", &pg_arg]) else {
        return false;
    };
    parse_macos_pgid_has_non_zombie(&out, pgid)
}

#[cfg(target_os = "macos")]
fn run_probe(program: &str, args: &[&str]) -> Option<String> {
    let out = std::process::Command::new(program)
        .args(args)
        .env("LC_ALL", "C")
        .env("TZ", "UTC")
        .stdin(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .output()
        .ok()?;
    if !out.status.success() {
        return None;
    }
    let text = String::from_utf8_lossy(&out.stdout).into_owned();
    let trimmed = text.trim();
    (!trimmed.is_empty()).then(|| trimmed.to_owned())
}

// -----------------------------------------------------------------------------
// Pure parsers (compiled and unit-tested on all platforms)
// -----------------------------------------------------------------------------

#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
#[derive(Debug, Clone, PartialEq, Eq)]
struct LinuxProcStat {
    pid: u32,
    comm: String,
    state: char,
    pgid: u32,
    start_time: String,
}

#[cfg_attr(not(target_os = "macos"), allow(dead_code))]
#[derive(Debug, Clone, PartialEq, Eq)]
struct MacosPsLine {
    pid: u32,
    pgid: u32,
    is_zombie: bool,
    start_time: String,
    comm: String,
}

#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
fn parse_linux_boot_id(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    (!trimmed.is_empty()).then(|| trimmed.to_owned())
}

#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
fn parse_linux_btime(proc_stat: &str) -> Option<String> {
    for line in proc_stat.lines() {
        if let Some(rest) = line.strip_prefix("btime ") {
            let secs: u64 = rest.trim().parse().ok()?;
            return Some(format!("btime:{secs}"));
        }
    }
    None
}

#[cfg_attr(not(target_os = "macos"), allow(dead_code))]
fn parse_macos_boot_uuid(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    (!trimmed.is_empty()).then(|| trimmed.to_owned())
}

#[cfg_attr(not(target_os = "macos"), allow(dead_code))]
fn parse_macos_boottime_identity(raw: &str) -> Option<String> {
    let after_sec = raw.split("sec =").nth(1)?;
    let sec: i64 = after_sec.split(',').next()?.trim().parse().ok()?;
    let usec: i64 = raw
        .split("usec =")
        .nth(1)
        .and_then(|rest| rest.split('}').next())
        .and_then(|s| s.trim().parse().ok())
        .unwrap_or(0);
    Some(format!("boottime:{sec}.{usec}"))
}

/// Parses one `/proc/<pid>/stat` line (`pid (comm) state ppid pgrp ... starttime ...`),
/// handling arbitrary spaces and parentheses inside `comm`.
#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
fn parse_linux_proc_stat(raw: &str) -> Option<LinuxProcStat> {
    let trimmed = raw.trim();
    let (before_end_comm, after_comm) = trimmed.rsplit_once(')')?;
    let (pid_str, comm) = before_end_comm.split_once('(')?;
    let pid: u32 = pid_str.trim().parse().ok()?;
    let mut fields = after_comm.split_whitespace();
    // Field 3 (index 0 after ')') = state
    let state = fields.next()?.chars().next()?;
    // Field 4 (index 1) = ppid
    let _ppid = fields.next()?;
    // Field 5 (index 2) = pgrp (PGID)
    let pgid: u32 = fields.next()?.parse().ok()?;
    // Field 22 (index 19 after ')') = starttime (16 fields after pgrp: indices 3..=18 skipped)
    let start_ticks_str = fields.nth(16)?;
    let start_ticks: u64 = start_ticks_str.parse().ok()?;
    Some(LinuxProcStat {
        pid,
        comm: comm.to_owned(),
        state,
        pgid,
        start_time: start_ticks.to_string(),
    })
}

#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
fn normalize_linux_exe(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    let stripped = trimmed.strip_suffix(" (deleted)").unwrap_or(trimmed).trim();
    (!stripped.is_empty()).then(|| stripped.to_owned())
}

#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
fn first_cmdline_arg(cmdline: &[u8]) -> Option<String> {
    let first = cmdline.split(|&b| b == 0).next()?;
    let text = String::from_utf8_lossy(first).trim().to_owned();
    (!text.is_empty()).then_some(text)
}

#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
fn fingerprint_cmdline_bytes(cmdline: &[u8]) -> Option<String> {
    let end = cmdline
        .iter()
        .rposition(|&b| b != 0)
        .map_or(0, |idx| idx + 1);
    let slice = &cmdline[..end];
    if slice.is_empty() {
        return None;
    }
    Some(sha256_hex(slice))
}

#[cfg_attr(not(target_os = "macos"), allow(dead_code))]
fn fingerprint_args_str(args: &str) -> Option<String> {
    let trimmed = args.trim();
    if trimmed.is_empty() {
        return None;
    }
    Some(sha256_hex(trimmed.as_bytes()))
}

#[cfg_attr(not(any(target_os = "linux", target_os = "macos")), allow(dead_code))]
fn sha256_hex(bytes: &[u8]) -> String {
    let digest = Sha256::digest(bytes);
    let mut out = String::with_capacity(digest.len() * 2);
    for b in digest {
        let _ = write!(&mut out, "{b:02x}");
    }
    out
}

/// Parses one line of `LC_ALL=C TZ=UTC /bin/ps -ww -o pid=,pgid=,stat=,lstart=,comm=`.
#[cfg_attr(not(target_os = "macos"), allow(dead_code))]
fn parse_macos_ps_line(raw: &str) -> Option<MacosPsLine> {
    let line = raw.lines().find(|l| !l.trim().is_empty())?;
    let mut rest = line;
    let take_token = |s: &mut &str| -> Option<String> {
        let trimmed = s.trim_start();
        if trimmed.is_empty() {
            return None;
        }
        match trimmed.find(char::is_whitespace) {
            Some(idx) => {
                let tok = &trimmed[..idx];
                *s = &trimmed[idx..];
                Some(tok.to_owned())
            }
            None => {
                let tok = trimmed;
                *s = "";
                Some(tok.to_owned())
            }
        }
    };
    let pid: u32 = take_token(&mut rest)?.parse().ok()?;
    let pgid: u32 = take_token(&mut rest)?.parse().ok()?;
    let stat = take_token(&mut rest)?;
    // `LC_ALL=C TZ=UTC lstart` is always 5 tokens: `Day Mon DD HH:MM:SS YYYY`.
    let mut lstart_parts = Vec::with_capacity(5);
    for _ in 0..5 {
        lstart_parts.push(take_token(&mut rest)?);
    }
    let start_time = lstart_parts.join(" ");
    let comm = rest.trim().to_owned();
    Some(MacosPsLine {
        pid,
        pgid,
        is_zombie: stat.starts_with('Z'),
        start_time,
        comm,
    })
}

#[cfg_attr(not(target_os = "macos"), allow(dead_code))]
fn parse_macos_pgid_has_non_zombie(raw: &str, target_pgid: u32) -> bool {
    raw.lines().any(|line| {
        let mut parts = line.split_whitespace();
        let Some(_pid) = parts.next().and_then(|s| s.parse::<u32>().ok()) else {
            return false;
        };
        let Some(pgid) = parts.next().and_then(|s| s.parse::<u32>().ok()) else {
            return false;
        };
        let Some(stat) = parts.next() else {
            return false;
        };
        pgid == target_pgid && !stat.starts_with('Z')
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_identity() -> ProcessIdentity {
        ProcessIdentity {
            boot_session: "boot-uuid-1".to_owned(),
            start_time: "123456".to_owned(),
            executable: Some("/usr/local/bin/acp-agent".to_owned()),
            argv_fingerprint: Some(sha256_hex(b"/usr/local/bin/acp-agent --stdio")),
        }
    }

    fn sample_observed(pgid: u32) -> ObservedProcess {
        ObservedProcess {
            pid: pgid,
            pgid,
            start_time: "123456".to_owned(),
            executable: Some("/usr/local/bin/acp-agent".to_owned()),
            argv_fingerprint: Some(sha256_hex(b"/usr/local/bin/acp-agent --stdio")),
            is_zombie: false,
        }
    }

    #[test]
    fn parses_linux_proc_stat_with_spaces_and_parens_in_comm() {
        // Real Linux /proc/<pid>/stat format: fields 1..=22+
        let raw = "4242 (my (acp) worker) S 1 4242 4242 0 -1 4194304 10 0 0 0 1 2 0 0 20 0 4 0 987654321 1000 50";
        let parsed = parse_linux_proc_stat(raw).expect("valid linux stat");
        assert_eq!(parsed.pid, 4242);
        assert_eq!(parsed.comm, "my (acp) worker");
        assert_eq!(parsed.state, 'S');
        assert_eq!(parsed.pgid, 4242);
        assert_eq!(parsed.start_time, "987654321");

        assert_eq!(
            parse_linux_boot_id("  550e8400-e29b-41d4-a716-446655440000\n").as_deref(),
            Some("550e8400-e29b-41d4-a716-446655440000")
        );
        assert_eq!(
            parse_linux_btime("cpu 1 2 3\nbtime 1765000000\nprocesses 10\n").as_deref(),
            Some("btime:1765000000")
        );
        assert_eq!(
            normalize_linux_exe("/usr/local/bin/agy-run (deleted)").as_deref(),
            Some("/usr/local/bin/agy-run")
        );
        assert_eq!(
            first_cmdline_arg(b"/usr/bin/python3\0/tmp/agent.py\0").as_deref(),
            Some("/usr/bin/python3")
        );
        assert_eq!(
            fingerprint_cmdline_bytes(b"/bin/sh\0-c\0sleep 1\0"),
            fingerprint_cmdline_bytes(b"/bin/sh\0-c\0sleep 1")
        );
        assert_eq!(fingerprint_cmdline_bytes(b"\0\0"), None);
    }

    #[test]
    fn parses_macos_ps_and_sysctl_outputs() {
        let line = "  90213 90213 SN+  Sat Dec  5 18:04:10 2026     /Applications/My App.app/Contents/MacOS/agent\n";
        let parsed = parse_macos_ps_line(line).expect("valid macos ps line");
        assert_eq!(parsed.pid, 90213);
        assert_eq!(parsed.pgid, 90213);
        assert!(!parsed.is_zombie);
        assert_eq!(parsed.start_time, "Sat Dec 5 18:04:10 2026");
        assert_eq!(parsed.comm, "/Applications/My App.app/Contents/MacOS/agent");

        let zombie = " 90213 90213 Z+ Tue Dec 22 18:04:10 2026 (agent)";
        let parsed_z = parse_macos_ps_line(zombie).expect("zombie ps line");
        assert!(parsed_z.is_zombie);

        assert_eq!(
            parse_macos_boot_uuid("DC4BDB45-BC3E-489A-8ACD-8FA9E02F2A17\n").as_deref(),
            Some("DC4BDB45-BC3E-489A-8ACD-8FA9E02F2A17")
        );
        assert_eq!(
            parse_macos_boottime_identity(
                "{ sec = 1797311307, usec = 62685 } Tue Dec 15 14:08:27 2026"
            )
            .as_deref(),
            Some("boottime:1797311307.62685")
        );
        assert!(parse_macos_pgid_has_non_zombie(
            "90213 90213 Z+\n90214 90213 S+\n",
            90213
        ));
        assert!(!parse_macos_pgid_has_non_zombie("90213 90213 Z+\n", 90213));
    }

    #[test]
    fn verify_accepts_exact_match_and_rejects_every_mismatch_class() {
        let exp = sample_identity();

        // 1. Exact match -> Verified
        let res = verify_process_group_with(
            Some(500),
            Some(&exp),
            |_| true,
            || Some("boot-uuid-1".to_owned()),
            |pg| Some(sample_observed(pg)),
            |_| true,
        );
        assert!(matches!(res, ProcessVerification::Verified(_)));

        // 2. Non-existent PGID -> NotRunning (even for legacy row without identity)
        let res = verify_process_group_with(
            Some(500),
            None,
            |_| false,
            || Some("boot-uuid-1".to_owned()),
            |_| None,
            |_| false,
        );
        assert_eq!(res, ProcessVerification::NotRunning);

        // 3. Legacy row without identity on live PGID -> MissingProcessIdentity
        let res = verify_process_group_with(
            Some(500),
            None,
            |_| true,
            || Some("boot-uuid-1".to_owned()),
            |pg| Some(sample_observed(pg)),
            |_| true,
        );
        match res {
            ProcessVerification::Mismatch(m) => {
                assert_eq!(m.reason, ProcessMismatchReason::MissingProcessIdentity);
                assert_eq!(m.pgid, 500);
            }
            other => panic!("expected MissingProcessIdentity mismatch, got {other:?}"),
        }

        // 4. Boot session mismatch -> BootSessionMismatch
        let res = verify_process_group_with(
            Some(500),
            Some(&exp),
            |_| true,
            || Some("boot-uuid-2".to_owned()),
            |pg| Some(sample_observed(pg)),
            |_| true,
        );
        match res {
            ProcessVerification::Mismatch(m) => {
                assert_eq!(m.reason, ProcessMismatchReason::BootSessionMismatch);
                assert_eq!(m.observed_boot_session.as_deref(), Some("boot-uuid-2"));
            }
            other => panic!("expected BootSessionMismatch, got {other:?}"),
        }

        // 5. Start time mismatch -> StartTimeMismatch
        let res = verify_process_group_with(
            Some(500),
            Some(&exp),
            |_| true,
            || Some("boot-uuid-1".to_owned()),
            |pg| {
                let mut obs = sample_observed(pg);
                obs.start_time = "999999".to_owned();
                Some(obs)
            },
            |_| true,
        );
        match res {
            ProcessVerification::Mismatch(m) => {
                assert_eq!(m.reason, ProcessMismatchReason::StartTimeMismatch);
            }
            other => panic!("expected StartTimeMismatch, got {other:?}"),
        }

        // 6. Executable mismatch -> ExecutableMismatch
        let res = verify_process_group_with(
            Some(500),
            Some(&exp),
            |_| true,
            || Some("boot-uuid-1".to_owned()),
            |pg| {
                let mut obs = sample_observed(pg);
                obs.executable = Some("/bin/sleep".to_owned());
                Some(obs)
            },
            |_| true,
        );
        match res {
            ProcessVerification::Mismatch(m) => {
                assert_eq!(m.reason, ProcessMismatchReason::ExecutableMismatch);
            }
            other => panic!("expected ExecutableMismatch, got {other:?}"),
        }

        // 7. Argv fingerprint mismatch -> ArgvMismatch
        let res = verify_process_group_with(
            Some(500),
            Some(&exp),
            |_| true,
            || Some("boot-uuid-1".to_owned()),
            |pg| {
                let mut obs = sample_observed(pg);
                obs.argv_fingerprint = Some(sha256_hex(b"/usr/local/bin/acp-agent --different"));
                Some(obs)
            },
            |_| true,
        );
        match res {
            ProcessVerification::Mismatch(m) => {
                assert_eq!(m.reason, ProcessMismatchReason::ArgvMismatch);
            }
            other => panic!("expected ArgvMismatch, got {other:?}"),
        }

        // 8. Zombie-only PGID (no live grandchildren) -> NotRunning
        let res = verify_process_group_with(
            Some(500),
            Some(&exp),
            |_| true,
            || Some("boot-uuid-1".to_owned()),
            |pg| {
                let mut obs = sample_observed(pg);
                obs.is_zombie = true;
                Some(obs)
            },
            |_| false,
        );
        assert_eq!(res, ProcessVerification::NotRunning);

        // 9. Leader uninspectable while live PGID exists -> ProcessNotInspectable
        let res = verify_process_group_with(
            Some(500),
            Some(&exp),
            |_| true,
            || Some("boot-uuid-1".to_owned()),
            |_| None,
            |_| true,
        );
        match res {
            ProcessVerification::Mismatch(m) => {
                assert_eq!(m.reason, ProcessMismatchReason::ProcessNotInspectable);
            }
            other => panic!("expected ProcessNotInspectable, got {other:?}"),
        }
    }

    #[test]
    fn is_process_exited_distinguishes_live_dead_zombie_mismatch_and_transient_errors() {
        let exp = sample_identity();

        // Live matching process -> not exited.
        assert!(!is_process_exited_with(
            500,
            Some(&exp),
            |_| true,
            || Some("boot-uuid-1".to_owned()),
            |p| Some(sample_observed(p)),
        ));

        // Dead process (ESRCH) -> exited.
        assert!(is_process_exited_with(
            500,
            Some(&exp),
            |_| false,
            || Some("boot-uuid-1".to_owned()),
            |_| None,
        ));

        // Zombie -> exited.
        assert!(is_process_exited_with(
            500,
            Some(&exp),
            |_| true,
            || Some("boot-uuid-1".to_owned()),
            |p| {
                let mut obs = sample_observed(p);
                obs.is_zombie = true;
                Some(obs)
            },
        ));

        // Boot session mismatch (rebooted) -> exited.
        assert!(is_process_exited_with(
            500,
            Some(&exp),
            |_| true,
            || Some("boot-uuid-after-reboot".to_owned()),
            |p| Some(sample_observed(p)),
        ));

        // Start time / executable / argv mismatch (PID reused) -> exited.
        assert!(is_process_exited_with(
            500,
            Some(&exp),
            |_| true,
            || Some("boot-uuid-1".to_owned()),
            |p| {
                let mut obs = sample_observed(p);
                obs.start_time = "Wed Dec 23 00:00:00 2026".to_owned();
                Some(obs)
            },
        ));
        assert!(is_process_exited_with(
            500,
            Some(&exp),
            |_| true,
            || Some("boot-uuid-1".to_owned()),
            |p| {
                let mut obs = sample_observed(p);
                obs.executable = Some("vim".to_owned());
                Some(obs)
            },
        ));
        assert!(is_process_exited_with(
            500,
            Some(&exp),
            |_| true,
            || Some("boot-uuid-1".to_owned()),
            |p| {
                let mut obs = sample_observed(p);
                obs.argv_fingerprint = Some("different-argv".to_owned());
                Some(obs)
            },
        ));

        // Transient boot-session or inspect failure while PID still exists -> fail safe (false).
        assert!(!is_process_exited_with(
            500,
            Some(&exp),
            |_| true,
            || None,
            |p| Some(sample_observed(p)),
        ));
        assert!(!is_process_exited_with(
            500,
            Some(&exp),
            |_| true,
            || Some("boot-uuid-1".to_owned()),
            |_| None,
        ));

        // Legacy record (expected = None): live non-zombie -> false; dead -> true; zombie -> true.
        assert!(!is_process_exited_with(
            500,
            None,
            |_| true,
            || Some("boot-uuid-1".to_owned()),
            |p| Some(sample_observed(p)),
        ));
        assert!(is_process_exited_with(
            500,
            None,
            |_| false,
            || Some("boot-uuid-1".to_owned()),
            |_| None,
        ));
        assert!(is_process_exited_with(
            500,
            None,
            |_| true,
            || Some("boot-uuid-1".to_owned()),
            |p| {
                let mut obs = sample_observed(p);
                obs.is_zombie = true;
                Some(obs)
            },
        ));
    }

    #[cfg(any(target_os = "macos", target_os = "linux"))]
    #[test]
    fn live_os_captures_current_boot_session_and_current_process() {
        let boot = current_boot_session().expect("boot session must be detectable on host OS");
        assert!(!boot.is_empty());
        let pid = std::process::id();
        let identity =
            capture_process_identity(pid).expect("current process identity must be capturable");
        assert_eq!(identity.boot_session, boot);
        assert!(!identity.start_time.is_empty());
        assert!(identity.executable.is_some());
    }
}
