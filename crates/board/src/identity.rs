//! Who is calling (agent id and runtime) and where (repo key, branch, cwd).

use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};

use anyhow::{Context, Result};
use board_proto::{AgentId, Runtime, local_repo_key, normalize_remote_repo};

/// Environment variable T3 Code sets in its threads.
pub const T3_THREAD_ENV: &str = "T3CODE_THREAD_ID";
/// Environment variable Orca sets in its interactive agent sessions (`orca:<uuid>`).
pub const ORCA_SESSION_ENV: &str = "ORCA_AGENT_SESSION_ID";
/// Optional prefix Orca CLI uses for agent session selectors (`orca_session_id:<uuid>`).
pub const ORCA_SESSION_ID_PREFIX: &str = "orca_session_id:";

/// Strips whitespace and any leading `orca_session_id:` selector prefix from an Orca
/// session identifier so board identities always store the canonical `<uuid>` form.
pub fn normalize_orca_session_id(raw: &str) -> &str {
    let trimmed = raw.trim();
    trimmed
        .strip_prefix(ORCA_SESSION_ID_PREFIX)
        .unwrap_or(trimmed)
}
/// Environment variable injected by a runner (such as [`crate::acp_runner::AcpRunner`]) so
/// `board` CLI and `board mcp` resolve the run's pre-assigned board agent identity.
pub const BOARD_AGENT_ENV: &str = "BOARD_AGENT";
/// Generic environment variable naming the parent agent (`<source>:<native id>`) when a
/// session or harness spawns a child session. Any inherited session env var matching this id
/// is ignored so nested children never impersonate their parent.
pub const BOARD_PARENT_AGENT_ENV: &str = "BOARD_PARENT_AGENT";
/// Environment variable Claude Code sets in its sessions.
pub const CLAUDE_SESSION_ENV: &str = "CLAUDE_CODE_SESSION_ID";
/// Environment variable the opencode board plugin sets in its sessions.
pub const OPENCODE_SESSION_ENV: &str = "OPENCODE_SESSION_ID";
/// Environment variable Antigravity sets in its session shells.
pub const ANTIGRAVITY_CONVERSATION_ENV: &str = "ANTIGRAVITY_CONVERSATION_ID";
/// Environment variable an ACP harness sets for its session id (`acp:<id>`).
pub const ACP_SESSION_ENV: &str = "ACP_SESSION_ID";
/// Environment variable a Pi harness sets for its session id (`pi:<id>`).
pub const PI_SESSION_ENV: &str = "PI_SESSION_ID";
/// Environment variable a Herder harness sets for its session id (`herder:<id>`).
pub const HERDER_SESSION_ENV: &str = "HERDER_SESSION_ID";

fn parent_agent_raw(env: &impl Fn(&str) -> Option<String>) -> Option<String> {
    env(BOARD_PARENT_AGENT_ENV)
        .map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty())
}

/// Reads the generic `BOARD_PARENT_AGENT` lineage env var (`<source>:<native id>`),
/// returning `None` when absent, blank, or not a valid [`AgentId`].
pub fn resolve_parent_agent(env: impl Fn(&str) -> Option<String>) -> Option<AgentId> {
    parent_agent_raw(&env).and_then(|s| s.parse().ok())
}

/// Resolves the highest-precedence proven harness identity candidate from the environment:
/// `T3CODE_THREAD_ID` (`t3:<id>`, skipped under a non-T3 `BOARD_PARENT_AGENT`),
/// `ORCA_AGENT_SESSION_ID` (`orca:<id>`, skipped under a non-Orca `BOARD_PARENT_AGENT`),
/// `BOARD_AGENT` (`<source>:<id>`), `ACP_SESSION_ID` (`acp:<id>`), `HERDER_SESSION_ID`
/// (`herder:<id>`), `PI_SESSION_ID` (`pi:<id>`), and `OPENCODE_SESSION_ID`
/// (`opencode:<id>`). Any candidate matching `BOARD_PARENT_AGENT` is skipped as inherited
/// from the parent session.
///
/// Shared by [`resolve_agent`] and [`proven_identity_in`] so a proven identity always
/// matches what `resolve_agent(None, env, None, nested)` resolves.
fn proven_harness_candidate(env: &impl Fn(&str) -> Option<String>, nested: bool) -> Option<String> {
    if nested {
        return None;
    }
    let non_empty = |name: &str| env(name).filter(|v| !v.trim().is_empty());
    let parent = parent_agent_raw(env);
    let is_parent = |candidate: &str| parent.as_deref() == Some(candidate);
    non_empty(T3_THREAD_ENV)
        .map(|s| format!("t3:{}", s.trim()))
        .filter(|candidate| {
            !is_parent(candidate) && parent.as_deref().is_none_or(|p| p.starts_with("t3:"))
        })
        .or_else(|| {
            non_empty(ORCA_SESSION_ENV)
                .map(|s| normalize_orca_session_id(&s).to_owned())
                .filter(|id| !id.is_empty())
                .map(|id| format!("orca:{id}"))
                .filter(|candidate| {
                    !is_parent(candidate)
                        && parent.as_deref().is_none_or(|p| p.starts_with("orca:"))
                })
        })
        .or_else(|| {
            non_empty(BOARD_AGENT_ENV)
                .map(|s| s.trim().to_owned())
                .filter(|c| !is_parent(c))
        })
        .or_else(|| {
            non_empty(ACP_SESSION_ENV)
                .map(|s| format!("acp:{}", s.trim()))
                .filter(|c| !is_parent(c))
        })
        .or_else(|| {
            non_empty(HERDER_SESSION_ENV)
                .map(|s| format!("herder:{}", s.trim()))
                .filter(|c| !is_parent(c))
        })
        .or_else(|| {
            non_empty(PI_SESSION_ENV)
                .map(|s| format!("pi:{}", s.trim()))
                .filter(|c| !is_parent(c))
        })
        .or_else(|| {
            non_empty(OPENCODE_SESSION_ENV)
                .map(|s| format!("opencode:{}", s.trim()))
                .filter(|c| !is_parent(c))
        })
}

/// Resolves the calling agent's id.
///
/// An explicit id wins; then outside a `nested` session, proven harness env vars in strict
/// precedence (`T3CODE_THREAD_ID` unless under a non-T3 `BOARD_PARENT_AGENT`, then
/// `BOARD_AGENT`, `ACP_SESSION_ID`, `HERDER_SESSION_ID`, `PI_SESSION_ID`,
/// `OPENCODE_SESSION_ID`), then unproven CLI session env vars (`CLAUDE_CODE_SESSION_ID`,
/// `ANTIGRAVITY_CONVERSATION_ID`), and last the session id from a hook's input
/// (`<runtime>:<id>` by the hook's runtime). Any env identity equal to `BOARD_PARENT_AGENT`
/// is skipped as inherited from the parent session. A `nested` session (see [`is_nested`])
/// inherited the enclosing harness's env from the session it runs inside, so enclosing
/// harness session env vars are skipped and the hook's own session id comes before fallback
/// env vars (`BOARD_AGENT`, `CLAUDE_CODE_SESSION_ID`, `ANTIGRAVITY_CONVERSATION_ID`).
pub fn resolve_agent(
    explicit: Option<&str>,
    env: impl Fn(&str) -> Option<String>,
    hook_session: Option<(Runtime, &str)>,
    nested: bool,
) -> Result<Option<AgentId>> {
    if let Some(id) = explicit {
        let parsed: AgentId = id.parse().context("--agent")?;
        parsed.check_known_source().context("--agent")?;
        return Ok(Some(parsed));
    }
    let non_empty = |name: &str| env(name).filter(|v| !v.trim().is_empty());
    let parent = parent_agent_raw(&env);
    let is_parent = |candidate: &str| parent.as_deref() == Some(candidate);
    let cli_session = || {
        non_empty(CLAUDE_SESSION_ENV)
            .map(|s| format!("claude:{}", s.trim()))
            .filter(|c| !is_parent(c))
            .or_else(|| {
                non_empty(ANTIGRAVITY_CONVERSATION_ENV)
                    .map(|s| format!("antigravity:{}", s.trim()))
                    .filter(|c| !is_parent(c))
            })
    };
    let nested_fallback_env = || {
        non_empty(BOARD_AGENT_ENV)
            .map(|s| s.trim().to_owned())
            .filter(|c| !is_parent(c))
            .or_else(cli_session)
    };
    let hook = || {
        hook_session
            .filter(|(runtime, s)| !s.is_empty() && *runtime != Runtime::Unknown)
            .map(|(runtime, session)| format!("{}:{session}", runtime.as_str()))
    };
    let raw = if nested {
        hook().or_else(nested_fallback_env)
    } else {
        proven_harness_candidate(&env, false)
            .or_else(cli_session)
            .or_else(hook)
    };
    let Some(raw) = raw else {
        return Ok(None);
    };
    let parsed: AgentId = raw
        .parse()
        .with_context(|| format!("agent id from the environment: {raw:?}"))?;
    parsed
        .check_known_source()
        .with_context(|| format!("agent id from the environment: {raw:?}"))?;
    Ok(Some(parsed))
}

/// True when the identity would come from `T3CODE_THREAD_ID`, so whether this process runs
/// nested decides it.
pub fn t3_identity_applies(explicit: Option<&str>, env: impl Fn(&str) -> Option<String>) -> bool {
    explicit.is_none() && env(T3_THREAD_ENV).is_some_and(|v| !v.trim().is_empty())
}

/// True when a harness-assigned identity env var (`T3CODE_THREAD_ID`,
/// `ORCA_AGENT_SESSION_ID`, `BOARD_AGENT`, `ACP_SESSION_ID`, `PI_SESSION_ID`,
/// `OPENCODE_SESSION_ID`, or `HERDER_SESSION_ID`) is set and no explicit `--agent` override
/// is given.
pub fn harness_identity_applies(
    explicit: Option<&str>,
    env: impl Fn(&str) -> Option<String>,
) -> bool {
    explicit.is_none()
        && [
            T3_THREAD_ENV,
            ORCA_SESSION_ENV,
            BOARD_AGENT_ENV,
            ACP_SESSION_ENV,
            PI_SESSION_ENV,
            OPENCODE_SESSION_ENV,
            HERDER_SESSION_ENV,
        ]
        .into_iter()
        .any(|name| env(name).is_some_and(|v| !v.trim().is_empty()))
}

/// True when any runtime session environment variable (`T3CODE_THREAD_ID`,
/// `ORCA_AGENT_SESSION_ID`, `BOARD_AGENT`, `CLAUDE_CODE_SESSION_ID`, `OPENCODE_SESSION_ID`,
/// `ANTIGRAVITY_CONVERSATION_ID`, `ACP_SESSION_ID`, `PI_SESSION_ID`, or `HERDER_SESSION_ID`)
/// would decide the identity unless this process runs nested inside another runtime.
pub fn env_identity_applies(explicit: Option<&str>, env: impl Fn(&str) -> Option<String>) -> bool {
    explicit.is_none()
        && [
            T3_THREAD_ENV,
            ORCA_SESSION_ENV,
            BOARD_AGENT_ENV,
            CLAUDE_SESSION_ENV,
            OPENCODE_SESSION_ENV,
            ANTIGRAVITY_CONVERSATION_ENV,
            ACP_SESSION_ENV,
            PI_SESSION_ENV,
            HERDER_SESSION_ENV,
        ]
        .into_iter()
        .any(|name| env(name).is_some_and(|v| !v.trim().is_empty()))
}

fn agent_from_env_with<T: ProcessTable>(
    explicit: Option<&str>,
    env: impl Fn(&str) -> Option<String>,
    read_processes: impl FnOnce() -> Result<T>,
) -> Result<Option<AgentId>> {
    let nested = harness_identity_applies(explicit, &env)
        && nested_from_read(read_processes(), std::process::id(), &env);
    resolve_agent(explicit, env, None, nested)
}

/// Resolves the agent from the process environment, checking the process ancestry only
/// when a harness identity env var or `BOARD_PARENT_AGENT` could decide the identity.
pub fn agent_from_env(explicit: Option<&str>) -> Result<Option<AgentId>> {
    agent_from_env_with(
        explicit,
        |name| std::env::var(name).ok(),
        SystemProcesses::read,
    )
}

/// One process in a [`ProcessTable`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProcessEntry {
    pub ppid: u32,
    /// The executable as it was started (`argv[0]`), such as `claude` or `/bin/zsh`.
    pub name: String,
}

/// Parent and name of processes by pid.
pub trait ProcessTable {
    fn entry(&self, pid: u32) -> Option<ProcessEntry>;
}

impl ProcessTable for std::collections::HashMap<u32, ProcessEntry> {
    fn entry(&self, pid: u32) -> Option<ProcessEntry> {
        self.get(&pid).cloned()
    }
}

/// Antigravity CLI/runtime executables (`agy` or `antigravity`).
fn is_antigravity_runtime(name: &str) -> bool {
    let base = name.rsplit('/').next().unwrap_or(name);
    matches!(base, "agy" | "antigravity")
}

/// Agent runtimes whose sessions may run inside one another.
///
/// Outer supervisor harnesses such as T3 Code or `herder` spawn one of these runtimes as
/// their worker child, so they are intentionally excluded here to avoid false nesting;
/// self-contained CLI runtimes (`claude`, `codex`, `opencode`, `pi`, `agy`, `antigravity`)
/// count as one runtime level each.
fn is_runtime(name: &str) -> bool {
    let base = name.rsplit('/').next().unwrap_or(name);
    matches!(base, "claude" | "codex" | "opencode" | "pi") || is_antigravity_runtime(base)
}

/// Nearest ancestor `agy` / `antigravity` process id for `pid` before any other agent
/// runtime, or `None` when `pid` is not running directly under Antigravity.
pub fn ancestor_antigravity_pid(table: &impl ProcessTable, pid: u32) -> Option<u32> {
    let mut current = pid;
    let mut seen = Vec::new();
    while !seen.contains(&current) {
        seen.push(current);
        let entry = table.entry(current)?;
        if current != pid {
            if is_antigravity_runtime(&entry.name) {
                return Some(current);
            }
            if is_runtime(&entry.name) {
                return None;
            }
        }
        if entry.ppid == 0 {
            return None;
        }
        current = entry.ppid;
    }
    None
}

/// Is `pid` part of a session nested in another agent session? Walks up from `pid`'s
/// parent: the first `claude` or `codex` is the process's own runtime; another one above
/// it means the runtime was started from inside a session (a `claude -p` or `codex exec`
/// run from a thread's shell), so it inherited that thread's environment.
pub fn is_nested(table: &impl ProcessTable, pid: u32) -> bool {
    let mut own_runtime = false;
    let mut current = pid;
    let mut seen = Vec::new();
    // A table read mid-change may hold a cycle: stop at a pid seen before.
    while !seen.contains(&current) {
        seen.push(current);
        let Some(entry) = table.entry(current) else {
            return false;
        };
        if current != pid && is_runtime(&entry.name) {
            if own_runtime {
                return true;
            }
            own_runtime = true;
        }
        if entry.ppid == 0 {
            return false;
        }
        current = entry.ppid;
    }
    false
}

/// Pure core of [`proven_identity`], given an environment lookup and whether the process
/// runs nested inside another agent runtime ([`is_nested`]).
///
/// Recognizes T3 (`T3CODE_THREAD_ID`), generic runner-assigned (`BOARD_AGENT`), and non-T3
/// harness session env vars (`ACP_SESSION_ID`, `HERDER_SESSION_ID`, `PI_SESSION_ID`,
/// `OPENCODE_SESSION_ID`) in the exact same precedence as [`resolve_agent`], outside a
/// nested session. Any candidate matching `BOARD_PARENT_AGENT` (or `T3CODE_THREAD_ID` under
/// a non-T3 `BOARD_PARENT_AGENT`) is treated as inherited from the parent and skipped. A
/// Claude Code or Antigravity session id may be inherited from a parent session of another
/// runtime, and an unreadable value proves nothing, so both give `None`.
pub fn proven_identity_in(env: impl Fn(&str) -> Option<String>, nested: bool) -> Option<AgentId> {
    proven_harness_candidate(&env, nested).and_then(|raw| raw.parse().ok())
}

/// True when `pid` runs nested inside another agent session, either by process ancestry
/// ([`is_nested`]) or because `BOARD_PARENT_AGENT` is set without a distinct child harness
/// identity of its own.
///
/// Fails closed when `table` is `None` (the process table could not be read), treating the
/// process as nested so a child process never silently inherits a parent session's harness
/// identity.
pub fn is_nested_in_env(
    table: Option<&impl ProcessTable>,
    pid: u32,
    env: impl Fn(&str) -> Option<String>,
) -> bool {
    let Some(table) = table else {
        return true;
    };
    if is_nested(table, pid) {
        return true;
    }
    parent_agent_raw(&env).is_some() && proven_identity_in(env, false).is_none()
}

fn proven_identity_with<T: ProcessTable>(
    env: impl Fn(&str) -> Option<String>,
    read_processes: impl FnOnce() -> Result<T>,
) -> Option<AgentId> {
    if !harness_identity_applies(None, &env) {
        return None;
    }
    let nested = nested_from_read(read_processes(), std::process::id(), &env);
    proven_identity_in(env, nested)
}

/// The identity this process can prove from its environment: its T3 thread id or non-T3
/// harness session id (`BOARD_AGENT`, `ACP_SESSION_ID`, `PI_SESSION_ID`,
/// `OPENCODE_SESSION_ID`, `HERDER_SESSION_ID`), outside a nested session and distinct from
/// `BOARD_PARENT_AGENT`. A Claude Code or Antigravity session id may be inherited from a
/// parent session of another runtime, and an unreadable value proves nothing, so both give
/// `None`.
pub fn proven_identity() -> Option<AgentId> {
    proven_identity_with(|name| std::env::var(name).ok(), SystemProcesses::read)
}

/// Refuses an explicit agent (`flag`) other than the one this process proves (`own`): an
/// agent acts only as itself. Without a proven identity, any agent may be named.
pub fn refuse_borrowed(own: Option<&AgentId>, named: &AgentId, flag: &str) -> Result<()> {
    match own {
        Some(own) if own != named => anyhow::bail!(
            "{flag} names {named}, but this session is {own}: drop {flag} to act as yourself \
             (to give another agent a task, hand it over with owner=)"
        ),
        _ => Ok(()),
    }
}

/// Converts a process-table read result into `Option<T>`, logging failures at `warn` so
/// callers fail closed instead of silently treating an unreadable table as non-nested.
fn warn_on_process_table_err<T>(table: Result<T>) -> Option<T> {
    match table {
        Ok(table) => Some(table),
        Err(err) => {
            tracing::warn!("reading the process table (failing closed as nested): {err:#}");
            None
        }
    }
}

/// Reads the system process table, logging at `warn` and returning `None` on failure so
/// callers fail closed as nested.
pub(crate) fn read_process_table() -> Option<SystemProcesses> {
    warn_on_process_table_err(SystemProcesses::read())
}

fn nested_from_read<T: ProcessTable>(
    table: Result<T>,
    pid: u32,
    env: impl Fn(&str) -> Option<String>,
) -> bool {
    let table = warn_on_process_table_err(table);
    is_nested_in_env(table.as_ref(), pid, env)
}

/// [`is_nested`] for this process, from one read of the process table, plus
/// `BOARD_PARENT_AGENT` nesting detection. When the process table cannot be read, logs a
/// warning and fails closed (`true`) so a nested process never inherits its parent
/// session's harness identity.
pub fn nested_here() -> bool {
    let env = |name: &str| std::env::var(name).ok();
    nested_from_read(SystemProcesses::read(), std::process::id(), env)
}

/// [`ancestor_antigravity_pid`] for this process, from one read of the process table. A
/// table that cannot be read logs a warning and yields `None`.
pub fn ancestor_antigravity_pid_here() -> Option<u32> {
    match SystemProcesses::read() {
        Ok(table) => ancestor_antigravity_pid(&table, std::process::id()),
        Err(err) => {
            tracing::warn!("reading the process table: {err:#}");
            None
        }
    }
}

/// The process table: one `ps -A` read, or on Linux `/proc/<pid>` read for each process
/// asked about.
pub struct SystemProcesses(
    #[cfg(not(target_os = "linux"))] std::collections::HashMap<u32, ProcessEntry>,
);

impl SystemProcesses {
    #[cfg(target_os = "linux")]
    pub fn read() -> Result<Self> {
        Ok(Self())
    }

    #[cfg(not(target_os = "linux"))]
    pub fn read() -> Result<Self> {
        let out = Command::new("ps")
            .args(["-A", "-o", "pid=,ppid=,comm="])
            .stdin(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .output()
            .context("running ps")?;
        anyhow::ensure!(out.status.success(), "ps failed: {}", out.status);
        Ok(Self(parse_ps(&String::from_utf8_lossy(&out.stdout))))
    }
}

impl ProcessTable for SystemProcesses {
    #[cfg(not(target_os = "linux"))]
    fn entry(&self, pid: u32) -> Option<ProcessEntry> {
        self.0.get(&pid).cloned()
    }

    #[cfg(target_os = "linux")]
    fn entry(&self, pid: u32) -> Option<ProcessEntry> {
        let dir = std::path::PathBuf::from(format!("/proc/{pid}"));
        let stat = std::fs::read_to_string(dir.join("stat")).ok()?;
        // `pid (comm) state ppid ...`; comm may contain spaces and parentheses.
        let (comm_part, rest) = stat.rsplit_once(')')?;
        let comm = comm_part.split_once('(').map_or("", |(_, c)| c);
        let ppid = rest.split_whitespace().nth(1)?.parse().ok()?;
        let argv0 = std::fs::read(dir.join("cmdline"))
            .ok()
            .and_then(|c| String::from_utf8(c.split(|b| *b == 0).next()?.to_vec()).ok())
            .filter(|a| !a.is_empty());
        let name = argv0.unwrap_or_else(|| comm.to_owned());
        Some(ProcessEntry { ppid, name })
    }
}

/// Parses `ps -o pid=,ppid=,comm=` lines; the name is the rest of the line (macOS gives
/// `argv[0]`, which may contain spaces).
#[cfg_attr(target_os = "linux", allow(dead_code))]
fn parse_ps(text: &str) -> std::collections::HashMap<u32, ProcessEntry> {
    text.lines()
        .filter_map(|line| {
            let mut parts = line.trim_start().splitn(2, char::is_whitespace);
            let pid = parts.next()?.parse().ok()?;
            let rest = parts.next()?.trim_start();
            let mut parts = rest.splitn(2, char::is_whitespace);
            let ppid = parts.next()?.parse().ok()?;
            let name = parts.next().unwrap_or_default().trim().to_owned();
            Some((pid, ProcessEntry { ppid, name }))
        })
        .collect()
}

/// The working copy the agent runs in.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RepoInfo {
    pub cwd: PathBuf,
    /// Normalized repo key: `origin`'s remote key when present, else `local://<name>`
    /// derived from the git repository's common directory name.
    pub key: Option<String>,
    /// Top level of the working tree.
    pub root: Option<PathBuf>,
    pub branch: Option<String>,
}

/// Parses the two lines of `git rev-parse --show-toplevel --git-common-dir`.
pub(crate) fn parse_rev_parse(out: &str) -> (Option<PathBuf>, Option<PathBuf>) {
    let mut lines = out.lines();
    let root = lines.next().filter(|s| !s.is_empty()).map(PathBuf::from);
    let common = lines.next().filter(|s| !s.is_empty()).map(PathBuf::from);
    (root, common)
}

fn resolve_lexical(base: &Path, path: &Path) -> PathBuf {
    let joined = if path.is_absolute() {
        path.to_path_buf()
    } else {
        base.join(path)
    };
    let mut out = PathBuf::new();
    for comp in joined.components() {
        match comp {
            std::path::Component::CurDir => {}
            std::path::Component::ParentDir => {
                if !out.pop() {
                    out.push(comp);
                }
            }
            other => out.push(other),
        }
    }
    out
}

/// Derives a `local://<name>` key for a git checkout without an `origin` remote.
///
/// Uses the parent folder of the repository's `.git` common directory (or the common
/// directory's own name stripped of `.git` for bare-backed worktrees and submodules), so
/// linked worktrees resolve to the same local repo key as the main checkout. Falls back
/// to `root`'s folder name when `common_dir` is unavailable.
pub(crate) fn derive_local_repo_key(
    cwd: &Path,
    root: &Path,
    common_dir: Option<&Path>,
) -> Option<String> {
    let common_name = common_dir.and_then(|common| {
        let resolved = if common.is_absolute() {
            resolve_lexical(cwd, common)
        } else {
            cwd.join(common)
                .canonicalize()
                .unwrap_or_else(|_| resolve_lexical(cwd, common))
        };
        if resolved.file_name().is_some_and(|n| n == ".git") {
            resolved
                .parent()
                .and_then(|p| p.file_name())
                .map(std::ffi::OsStr::to_os_string)
        } else {
            resolved.file_name().map(std::ffi::OsStr::to_os_string)
        }
    });
    let name = common_name.or_else(|| root.file_name().map(std::ffi::OsStr::to_os_string))?;
    local_repo_key(name.to_str()?)
}

/// Derives the repo key for a git checkout: if `origin` is present, normalizes it strictly
/// as a remote URL (preserving existing keys and never returning a local key); if there is
/// no `origin` remote, derives `local://<name>` via [`derive_local_repo_key`].
pub(crate) fn derive_repo_key(
    cwd: &Path,
    root: &Path,
    common_dir: Option<&Path>,
    origin: Option<&str>,
) -> Option<String> {
    match origin.filter(|u| !u.trim().is_empty()) {
        Some(url) => normalize_remote_repo(url),
        None => derive_local_repo_key(cwd, root, common_dir),
    }
}

impl RepoInfo {
    /// Reads repo key, root and branch with `git`; outside a repo only `cwd` is set.
    pub fn detect(cwd: &Path) -> Self {
        if cwd.as_os_str().is_empty() {
            return Self::default();
        }
        // The three reads do not depend on each other, so they run at once: a hook waits
        // for the slowest one, not for their sum.
        let spawn = |args: &[&str]| {
            Command::new("git")
                .arg("-C")
                .arg(cwd)
                .args(args)
                .stdin(Stdio::null())
                .stdout(Stdio::piped())
                .stderr(Stdio::null())
                .spawn()
                .ok()
        };
        // Waits for every child, so none is left a zombie even outside a repo.
        let read = |child: Option<Child>| -> Option<String> {
            let out = child?.wait_with_output().ok()?;
            out.status
                .success()
                .then(|| String::from_utf8_lossy(&out.stdout).into_owned())
        };
        let rev_parse = spawn(&["rev-parse", "--show-toplevel", "--git-common-dir"]);
        // `symbolic-ref` also names the branch of a repo without commits; detached HEAD
        // has none.
        let branch = spawn(&["symbolic-ref", "--short", "-q", "HEAD"]);
        let origin = spawn(&["remote", "get-url", "origin"]);
        let (root, common_dir) = read(rev_parse)
            .map(|out| parse_rev_parse(&out))
            .unwrap_or((None, None));
        let branch = read(branch);
        let origin = read(origin);
        let in_repo = root.is_some();
        let key = root
            .as_deref()
            .and_then(|r| derive_repo_key(cwd, r, common_dir.as_deref(), origin.as_deref()));
        Self {
            cwd: cwd.to_path_buf(),
            key,
            branch: branch
                .filter(|_| in_repo)
                .map(|out| out.trim().to_owned())
                .filter(|b| !b.is_empty()),
            root,
        }
    }

    /// `path` relative to the repo root, with `/` separators; `None` outside the repo.
    pub fn relative(&self, path: &Path) -> Option<String> {
        let root = self.root.as_ref()?;
        let absolute = if path.is_absolute() {
            path.to_path_buf()
        } else {
            self.cwd.join(path)
        };
        let rel = match absolute.strip_prefix(root) {
            Ok(rel)
                if !rel
                    .components()
                    .any(|c| matches!(c, std::path::Component::ParentDir)) =>
            {
                rel.to_path_buf()
            }
            _ => {
                // Paths through symlinks (macOS /var → /private/var) or `..` compare
                // canonically, walking up past non-existent directories without following a
                // symlink at the file itself.
                let canon_root = root.canonicalize().ok()?;
                let mut tail = vec![absolute.file_name()?.to_os_string()];
                let mut cur = absolute.parent()?;
                let mut canon = loop {
                    if let Ok(resolved) = cur.canonicalize() {
                        break resolved;
                    }
                    tail.push(cur.file_name()?.to_os_string());
                    cur = cur.parent()?;
                };
                for part in tail.into_iter().rev() {
                    canon.push(part);
                }
                canon.strip_prefix(&canon_root).ok()?.to_path_buf()
            }
        };
        let parts: Vec<String> = rel
            .components()
            .map(|c| c.as_os_str().to_string_lossy().into_owned())
            .collect();
        (!parts.is_empty()).then(|| parts.join("/"))
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use super::*;

    fn env(pairs: &[(&str, &str)]) -> impl Fn(&str) -> Option<String> {
        let map: HashMap<String, String> = pairs
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect();
        move |name| map.get(name).cloned()
    }

    fn agent(
        explicit: Option<&str>,
        pairs: &[(&str, &str)],
        hook: Option<(Runtime, &str)>,
    ) -> Option<String> {
        resolve_agent(explicit, env(pairs), hook, false)
            .unwrap()
            .map(String::from)
    }

    #[test]
    fn identity_prefers_explicit_then_t3_then_claude_then_hook_session() {
        let all = [(T3_THREAD_ENV, "thread-1"), (CLAUDE_SESSION_ENV, "sess-1")];
        let hook = Some((Runtime::Codex, "codex-sess"));
        assert_eq!(
            agent(Some("claude:x"), &all, hook).as_deref(),
            Some("claude:x")
        );
        assert_eq!(agent(None, &all, hook).as_deref(), Some("t3:thread-1"));
        assert_eq!(
            agent(None, &all[1..], hook).as_deref(),
            Some("claude:sess-1")
        );
        assert_eq!(agent(None, &[], hook).as_deref(), Some("codex:codex-sess"));
        assert_eq!(
            agent(None, &[], Some((Runtime::Claude, "abc"))).as_deref(),
            Some("claude:abc")
        );
        assert_eq!(agent(None, &[(T3_THREAD_ENV, " ")], None), None);
    }

    #[test]
    fn opencode_session_beats_unproven_cli_vars_and_hook_session() {
        let hook = Some((Runtime::Opencode, "hook-sess"));
        let open = (OPENCODE_SESSION_ENV, " ses_1 ");
        assert_eq!(
            agent(None, &[open], hook).as_deref(),
            Some("opencode:ses_1")
        );
        // `OPENCODE_SESSION_ID` is a proven harness env var, so it beats unproven CLI
        // session vars (`CLAUDE_CODE_SESSION_ID`) and matches `proven_identity_in`.
        assert_eq!(
            agent(None, &[(CLAUDE_SESSION_ENV, "c"), open], hook).as_deref(),
            Some("opencode:ses_1")
        );
        assert_eq!(
            proven_identity_in(env(&[(CLAUDE_SESSION_ENV, "c"), open]), false)
                .map(String::from)
                .as_deref(),
            Some("opencode:ses_1")
        );
        assert_eq!(
            agent(None, &[(T3_THREAD_ENV, "t"), open], hook).as_deref(),
            Some("t3:t")
        );
        assert_eq!(
            agent(None, &[], hook).as_deref(),
            Some("opencode:hook-sess")
        );
    }

    #[test]
    fn antigravity_conversation_env_resolves_after_claude_and_opencode_and_before_hook() {
        let hook = Some((Runtime::Antigravity, "hook-conv"));
        let ag = (ANTIGRAVITY_CONVERSATION_ENV, " conv-123 ");
        assert_eq!(
            agent(None, &[ag], hook).as_deref(),
            Some("antigravity:conv-123")
        );
        assert_eq!(
            agent(None, &[ag], None).as_deref(),
            Some("antigravity:conv-123")
        );
        assert_eq!(
            agent(None, &[(OPENCODE_SESSION_ENV, "o1"), ag], hook).as_deref(),
            Some("opencode:o1")
        );
        assert_eq!(
            agent(None, &[(CLAUDE_SESSION_ENV, "c1"), ag], hook).as_deref(),
            Some("claude:c1")
        );
        assert_eq!(
            agent(None, &[(T3_THREAD_ENV, "t1"), ag], hook).as_deref(),
            Some("t3:t1")
        );
        assert_eq!(
            agent(None, &[(ANTIGRAVITY_CONVERSATION_ENV, "   ")], None),
            None
        );
        assert_eq!(
            agent(None, &[], hook).as_deref(),
            Some("antigravity:hook-conv")
        );
    }

    #[test]
    fn board_agent_env_beats_runtime_session_envs_without_breaking_t3_or_nested() {
        let board_agent = (BOARD_AGENT_ENV, " antigravity:run-42 ");
        let ag = (ANTIGRAVITY_CONVERSATION_ENV, "conv-acp-uuid");
        let claude = (CLAUDE_SESSION_ENV, "c-sess");
        let hook = Some((Runtime::Antigravity, "conv-acp-uuid"));

        // In a dispatched ACP session, BOARD_AGENT keeps MCP and shell CLI on one agent id
        // even when Antigravity also sets ANTIGRAVITY_CONVERSATION_ID in the shell.
        assert_eq!(
            agent(None, &[board_agent, ag], hook).as_deref(),
            Some("antigravity:run-42")
        );
        assert_eq!(
            agent(None, &[board_agent, claude, ag], None).as_deref(),
            Some("antigravity:run-42")
        );
        // Explicit --agent still wins.
        assert_eq!(
            agent(Some("antigravity:manual"), &[board_agent, ag], hook).as_deref(),
            Some("antigravity:manual")
        );
        // Inside a non-nested T3 thread, T3CODE_THREAD_ID keeps its proven identity.
        assert_eq!(
            agent(None, &[(T3_THREAD_ENV, "t-1"), board_agent, ag], hook).as_deref(),
            Some("t3:t-1")
        );
        // Inside a nested session, the hook's own session id beats inherited BOARD_AGENT /
        // ANTIGRAVITY_CONVERSATION_ID; without a hook session, BOARD_AGENT still resolves.
        assert_eq!(
            resolve_agent(
                None,
                env(&[(T3_THREAD_ENV, "t-1"), board_agent, ag]),
                Some((Runtime::Codex, "nested-codex")),
                true,
            )
            .unwrap()
            .map(String::from)
            .as_deref(),
            Some("codex:nested-codex")
        );
        assert_eq!(
            resolve_agent(
                None,
                env(&[(T3_THREAD_ENV, "t-1"), board_agent, ag]),
                None,
                true
            )
            .unwrap()
            .map(String::from)
            .as_deref(),
            Some("antigravity:run-42")
        );
        assert_eq!(
            resolve_agent(None, env(&[(T3_THREAD_ENV, "t-1"), ag]), None, true)
                .unwrap()
                .map(String::from)
                .as_deref(),
            Some("antigravity:conv-acp-uuid")
        );
        // Malformed BOARD_AGENT is rejected rather than silently ignored.
        assert!(resolve_agent(None, env(&[(BOARD_AGENT_ENV, "not-an-id")]), None, false).is_err());
        assert!(
            resolve_agent(None, env(&[(BOARD_AGENT_ENV, "   "), ag]), None, false)
                .unwrap()
                .map(String::from)
                .as_deref()
                == Some("antigravity:conv-acp-uuid")
        );
    }

    #[test]
    fn identity_accepts_t3_child_thread_ids_and_rejects_bad_ones() {
        let id = agent(
            None,
            &[(T3_THREAD_ENV, "thread:delegated-task:command%3Amcp%3A47f9")],
            None,
        );
        assert_eq!(
            id.as_deref(),
            Some("t3:thread:delegated-task:command%3Amcp%3A47f9")
        );
        assert!(resolve_agent(None, env(&[(T3_THREAD_ENV, "a b")]), None, false).is_err());
        assert!(resolve_agent(Some("gpt:1"), env(&[]), None, false).is_err());
    }

    #[test]
    fn nested_sessions_are_identified_as_outside_t3() {
        let all = [(T3_THREAD_ENV, "thread-1"), (CLAUDE_SESSION_ENV, "sess-2")];
        let nested = |pairs: &[(&str, &str)], hook| {
            resolve_agent(None, env(pairs), hook, true)
                .unwrap()
                .map(String::from)
        };
        assert_eq!(nested(&all, None).as_deref(), Some("claude:sess-2"));
        // A Codex session started from a Claude Code thread inherits its session id.
        assert_eq!(
            nested(&all, Some((Runtime::Codex, "codex-sess"))).as_deref(),
            Some("codex:codex-sess")
        );
        assert_eq!(
            nested(&all, Some((Runtime::Claude, "sess-2"))).as_deref(),
            Some("claude:sess-2")
        );
        assert_eq!(nested(&all[..1], None), None);
        // An explicit id still wins.
        assert_eq!(
            resolve_agent(Some("t3:x"), env(&all), None, true)
                .unwrap()
                .map(String::from)
                .as_deref(),
            Some("t3:x")
        );
        assert!(t3_identity_applies(None, env(&all)));
        assert!(!t3_identity_applies(Some("t3:x"), env(&all)));
        assert!(!t3_identity_applies(None, env(&[(T3_THREAD_ENV, " ")])));
        assert!(!t3_identity_applies(None, env(&all[1..])));
    }

    fn table(rows: &[(u32, u32, &str)]) -> HashMap<u32, ProcessEntry> {
        rows.iter()
            .map(|&(pid, ppid, name)| {
                let name = name.to_owned();
                (pid, ProcessEntry { ppid, name })
            })
            .collect()
    }

    const T3: &str = "/Applications/T3 Code (Nightly).app/Contents/MacOS/T3 Code (Nightly)";

    #[test]
    fn a_runtime_above_the_own_runtime_means_nested() {
        // A T3 thread's hook: hook -> sh -> claude -> T3.
        let thread = table(&[
            (1, 0, "/sbin/launchd"),
            (10, 1, T3),
            (20, 10, "claude"),
            (30, 20, "/bin/sh"),
            (40, 30, "/Users/me/.cargo/bin/board"),
        ]);
        assert!(!is_nested(&thread, 40));
        // `board mcp` started by the runtime directly.
        assert!(!is_nested(&thread, 30));

        // `claude -p` from the thread's shell: hook -> claude -> zsh -> claude -> T3.
        let mut run = thread.clone();
        run.extend(table(&[
            (50, 20, "/bin/zsh"),
            (60, 50, "claude"),
            (70, 60, "/Users/me/.cargo/bin/board"),
        ]));
        assert!(is_nested(&run, 70));
        // Codex inside Claude Code, by full path, through a wrapper shell.
        run.extend(table(&[
            (80, 50, "/opt/homebrew/bin/codex"),
            (90, 80, "/bin/sh"),
            (95, 90, "board"),
        ]));
        assert!(is_nested(&run, 95));
        // `agy` inside Claude Code, by full path, and `claude` inside `agy`.
        run.extend(table(&[
            (100, 50, "/Users/me/.local/bin/agy"),
            (105, 100, "/Users/me/.cargo/bin/board"),
        ]));
        assert!(is_nested(&run, 105));
        let agy_host = table(&[
            (1, 0, "/sbin/launchd"),
            (20, 1, "/Users/me/.local/bin/agy"),
            (30, 20, "/bin/zsh"),
            (40, 30, "claude"),
            (50, 40, "board"),
        ]);
        assert!(!is_nested(&agy_host, 30));
        assert!(is_nested(&agy_host, 50));

        // No runtime at all (a script or the daemon), a missing parent, or a cycle.
        let plain = table(&[(1, 0, "/sbin/launchd"), (5, 1, "/bin/zsh"), (6, 5, "board")]);
        assert!(!is_nested(&plain, 6));
        assert!(!is_nested(&table(&[(6, 99, "board")]), 6));
        let cycle = table(&[(6, 7, "board"), (7, 8, "claude"), (8, 7, "zsh")]);
        assert!(!is_nested(&cycle, 6));
        // The process's own name never counts as a runtime.
        assert!(!is_nested(&table(&[(6, 7, "claude"), (7, 1, "claude")]), 6));
        // Names that merely contain a runtime's name do not count.
        let lookalike = table(&[(6, 7, "board"), (7, 8, "claude"), (8, 1, "claude-helper")]);
        assert!(!is_nested(&lookalike, 6));
        let agy_lookalike = table(&[(6, 7, "board"), (7, 8, "agy"), (8, 1, "agy-run")]);
        assert!(!is_nested(&agy_lookalike, 6));

        // Standalone `agy` under T3 is not nested, while `agy` inside `agy` or `claude`
        // (and `claude`/`codex` inside `agy`) is nested.
        let agy_thread = table(&[
            (1, 0, "/sbin/launchd"),
            (10, 1, T3),
            (20, 10, "/Users/me/.local/bin/agy"),
            (30, 20, "/bin/sh"),
            (40, 30, "/Users/me/.cargo/bin/board"),
        ]);
        assert!(!is_nested(&agy_thread, 40));
        assert!(!is_nested(&agy_thread, 30));

        let mut agy_nested = agy_thread.clone();
        agy_nested.extend(table(&[
            (50, 20, "/bin/zsh"),
            (60, 50, "/Users/me/.local/bin/agy"),
            (70, 60, "/Users/me/.cargo/bin/board"),
            (80, 50, "claude"),
            (90, 80, "board"),
        ]));
        assert!(is_nested(&agy_nested, 70));
        assert!(is_nested(&agy_nested, 90));
    }

    #[test]
    fn is_nested_recognizes_opencode_and_pi_without_flagging_herder_host() {
        // Standalone `pi` and `opencode` are one runtime level (not nested).
        let pi_host = table(&[
            (1, 0, "/sbin/launchd"),
            (10, 1, "/bin/zsh"),
            (20, 10, "/usr/local/bin/pi"),
            (30, 20, "/bin/sh"),
            (40, 30, "board"),
        ]);
        assert!(!is_nested(&pi_host, 40));

        // Nested `claude` inside `pi`, and `pi` inside `claude`.
        let mut pi_nested = pi_host.clone();
        pi_nested.extend(table(&[(50, 30, "claude"), (60, 50, "board")]));
        assert!(is_nested(&pi_nested, 60));

        let oc_in_agy = table(&[
            (1, 0, "/sbin/launchd"),
            (10, 1, "/Users/me/.local/bin/agy"),
            (20, 10, "/bin/zsh"),
            (30, 20, "/opt/homebrew/bin/opencode"),
            (40, 30, "board"),
        ]);
        assert!(is_nested(&oc_in_agy, 40));
        assert_eq!(ancestor_antigravity_pid(&oc_in_agy, 40), None);

        // Outer supervisor `herder` hosting one runtime (`claude` or `pi`) is NOT nested;
        // a second runtime spawned inside that worker IS nested.
        let herder_worker = table(&[
            (1, 0, "/sbin/launchd"),
            (10, 1, "/usr/local/bin/herder"),
            (20, 10, "claude"),
            (30, 20, "/bin/sh"),
            (40, 30, "board"),
            (50, 30, "pi"),
            (60, 50, "board"),
        ]);
        assert!(!is_nested(&herder_worker, 40));
        assert!(is_nested(&herder_worker, 60));

        // Lookalike names never match as runtimes.
        let lookalike = table(&[
            (1, 0, "/sbin/launchd"),
            (2, 1, "pi-helper"),
            (3, 2, "opencode"),
            (4, 3, "board"),
        ]);
        assert!(!is_nested(&lookalike, 4));
    }

    #[test]
    fn non_t3_harness_env_vars_and_board_parent_agent_resolve_and_prove_identity() {
        // Non-T3 harness env vars resolve and prove identity when not nested.
        for (var, val, expected) in [
            (ACP_SESSION_ENV, "run-1", "acp:run-1"),
            (PI_SESSION_ENV, "sess-2", "pi:sess-2"),
            (OPENCODE_SESSION_ENV, "ses_3", "opencode:ses_3"),
            (HERDER_SESSION_ENV, "w-4", "herder:w-4"),
            (BOARD_AGENT_ENV, "pi:assigned-5", "pi:assigned-5"),
            (T3_THREAD_ENV, "t-6", "t3:t-6"),
        ] {
            let pairs = [(var, val)];
            assert_eq!(
                agent(None, &pairs, None).as_deref(),
                Some(expected),
                "{var}"
            );
            assert_eq!(
                proven_identity_in(env(&pairs), false)
                    .map(String::from)
                    .as_deref(),
                Some(expected),
                "{var}"
            );
            assert_eq!(proven_identity_in(env(&pairs), true), None, "{var}");
            assert!(harness_identity_applies(None, env(&pairs)), "{var}");
            assert!(env_identity_applies(None, env(&pairs)), "{var}");
        }

        // Hook sessions for new runtimes map cleanly; Runtime::Unknown is ignored.
        assert_eq!(
            agent(None, &[], Some((Runtime::Acp, "a1"))).as_deref(),
            Some("acp:a1")
        );
        assert_eq!(
            agent(None, &[], Some((Runtime::Pi, "p1"))).as_deref(),
            Some("pi:p1")
        );
        assert_eq!(
            agent(None, &[], Some((Runtime::Herder, "h1"))).as_deref(),
            Some("herder:h1")
        );
        assert_eq!(agent(None, &[], Some((Runtime::Unknown, "u1"))), None);

        // Claude / Antigravity session env vars resolve, but do not prove identity on their own.
        assert_eq!(
            proven_identity_in(env(&[(CLAUDE_SESSION_ENV, "c1")]), false),
            None
        );
        assert_eq!(
            proven_identity_in(env(&[(ANTIGRAVITY_CONVERSATION_ENV, "ag1")]), false),
            None
        );

        // `BOARD_PARENT_AGENT` parses valid parent ids and ignores blanks/malformed values.
        assert_eq!(
            resolve_parent_agent(env(&[(BOARD_PARENT_AGENT_ENV, " pi:parent-1 ")]))
                .map(String::from)
                .as_deref(),
            Some("pi:parent-1")
        );
        assert_eq!(
            resolve_parent_agent(env(&[(BOARD_PARENT_AGENT_ENV, "not-an-id")])),
            None
        );

        // Inherited parent env var matching `BOARD_PARENT_AGENT` is skipped in both
        // `resolve_agent` and `proven_identity_in`, and marks the process nested when no
        // distinct child harness identity is set.
        let plain = table(&[(1, 0, "/sbin/launchd"), (5, 1, "/bin/zsh"), (6, 5, "board")]);
        let inherited_t3 = [
            (BOARD_PARENT_AGENT_ENV, "t3:parent-1"),
            (T3_THREAD_ENV, "parent-1"),
        ];
        assert_eq!(agent(None, &inherited_t3, None), None);
        assert_eq!(proven_identity_in(env(&inherited_t3), false), None);
        assert!(is_nested_in_env(Some(&plain), 6, env(&inherited_t3)));
        assert_eq!(
            agent(None, &inherited_t3, Some((Runtime::Pi, "child-1"))).as_deref(),
            Some("pi:child-1")
        );

        let inherited_pi = [
            (BOARD_PARENT_AGENT_ENV, "pi:parent-1"),
            (PI_SESSION_ENV, "parent-1"),
        ];
        assert_eq!(agent(None, &inherited_pi, None), None);
        assert_eq!(proven_identity_in(env(&inherited_pi), false), None);
        assert!(is_nested_in_env(Some(&plain), 6, env(&inherited_pi)));

        // Dedicated child session with its own distinct identity under `BOARD_PARENT_AGENT`:
        // resolves and proves the child's own id, and is NOT treated as nested.
        let child_t3 = [
            (BOARD_PARENT_AGENT_ENV, "t3:parent-1"),
            (T3_THREAD_ENV, "child-2"),
        ];
        assert_eq!(agent(None, &child_t3, None).as_deref(), Some("t3:child-2"));
        assert_eq!(
            proven_identity_in(env(&child_t3), false)
                .map(String::from)
                .as_deref(),
            Some("t3:child-2")
        );
        assert!(!is_nested_in_env(Some(&plain), 6, env(&child_t3)));

        // Non-T3 parent (`pi:parent-1`) suppresses leaked grandparent `T3CODE_THREAD_ID`,
        // allowing the child's own `BOARD_AGENT` to resolve and prove cleanly.
        let child_under_pi_with_leaked_t3 = [
            (BOARD_PARENT_AGENT_ENV, "pi:parent-1"),
            (T3_THREAD_ENV, "grandparent-t3"),
            (BOARD_AGENT_ENV, "acp:child-3"),
        ];
        assert_eq!(
            agent(None, &child_under_pi_with_leaked_t3, None).as_deref(),
            Some("acp:child-3")
        );
        assert_eq!(
            proven_identity_in(env(&child_under_pi_with_leaked_t3), false)
                .map(String::from)
                .as_deref(),
            Some("acp:child-3")
        );
        assert!(!is_nested_in_env(
            Some(&plain),
            6,
            env(&child_under_pi_with_leaked_t3)
        ));
    }

    #[test]
    fn resolve_agent_and_proven_identity_agree_for_mixed_harness_and_cli_envs() {
        // Non-nested supervisor/harness topologies hosting CLI runtimes must resolve and
        // prove the exact same harness identity so `refuse_borrowed` never rejects the
        // agent's own resolved id.
        let cases: &[(&[(&str, &str)], &str)] = &[
            (
                &[(HERDER_SESSION_ENV, "w-1"), (CLAUDE_SESSION_ENV, "c-1")],
                "herder:w-1",
            ),
            (
                &[
                    (ACP_SESSION_ENV, "r-1"),
                    (ANTIGRAVITY_CONVERSATION_ENV, "ag-1"),
                ],
                "acp:r-1",
            ),
            (
                &[(ACP_SESSION_ENV, "r-2"), (OPENCODE_SESSION_ENV, "oc-2")],
                "acp:r-2",
            ),
            (
                &[(HERDER_SESSION_ENV, "h-3"), (PI_SESSION_ENV, "p-3")],
                "herder:h-3",
            ),
            (
                &[(HERDER_SESSION_ENV, "h-4"), (OPENCODE_SESSION_ENV, "oc-4")],
                "herder:h-4",
            ),
            (
                &[(PI_SESSION_ENV, "p-5"), (CLAUDE_SESSION_ENV, "c-5")],
                "pi:p-5",
            ),
            (
                &[
                    (PI_SESSION_ENV, "p-6"),
                    (ANTIGRAVITY_CONVERSATION_ENV, "ag-6"),
                ],
                "pi:p-6",
            ),
            (
                &[(OPENCODE_SESSION_ENV, "oc-7"), (CLAUDE_SESSION_ENV, "c-7")],
                "opencode:oc-7",
            ),
            (
                &[
                    (OPENCODE_SESSION_ENV, "oc-8"),
                    (ANTIGRAVITY_CONVERSATION_ENV, "ag-8"),
                ],
                "opencode:oc-8",
            ),
            (
                &[
                    (BOARD_AGENT_ENV, "herder:assigned-9"),
                    (ACP_SESSION_ENV, "r-9"),
                    (CLAUDE_SESSION_ENV, "c-9"),
                ],
                "herder:assigned-9",
            ),
            (
                &[
                    (T3_THREAD_ENV, "t-10"),
                    (HERDER_SESSION_ENV, "h-10"),
                    (CLAUDE_SESSION_ENV, "c-10"),
                ],
                "t3:t-10",
            ),
        ];

        for &(pairs, expected) in cases {
            let resolved = resolve_agent(None, env(pairs), None, false)
                .unwrap()
                .expect("resolved agent");
            let proven = proven_identity_in(env(pairs), false).expect("proven identity");
            assert_eq!(resolved.as_str(), expected, "resolve_agent for {pairs:?}");
            assert_eq!(proven.as_str(), expected, "proven_identity for {pairs:?}");
            assert_eq!(resolved, proven, "mismatch for {pairs:?}");
            refuse_borrowed(Some(&proven), &resolved, "--agent").unwrap();
        }

        // When nested, outer harness session env vars (`HERDER_SESSION_ID`, `ACP_SESSION_ID`,
        // `PI_SESSION_ID`, `OPENCODE_SESSION_ID`) are skipped just like `T3CODE_THREAD_ID`,
        // and `proven_identity_in` returns `None`.
        let nested_herder_claude = [(HERDER_SESSION_ENV, "w-1"), (CLAUDE_SESSION_ENV, "c-sub")];
        assert_eq!(proven_identity_in(env(&nested_herder_claude), true), None);
        assert_eq!(
            resolve_agent(None, env(&nested_herder_claude), None, true)
                .unwrap()
                .map(String::from)
                .as_deref(),
            Some("claude:c-sub")
        );
        assert_eq!(
            resolve_agent(
                None,
                env(&nested_herder_claude),
                Some((Runtime::Codex, "codex-sub")),
                true
            )
            .unwrap()
            .map(String::from)
            .as_deref(),
            Some("codex:codex-sub")
        );
        assert_eq!(
            resolve_agent(None, env(&[(HERDER_SESSION_ENV, "w-1")]), None, true).unwrap(),
            None
        );
    }

    #[test]
    fn ancestor_antigravity_pid_finds_nearest_agy_before_other_runtimes() {
        let tree = table(&[
            (1, 0, "/sbin/launchd"),
            (10, 1, "/Users/me/.local/bin/agy"),
            (20, 10, "/Users/me/.cargo/bin/board"),
            (21, 10, "/bin/sh"),
            (22, 21, "/Users/me/.cargo/bin/board"),
            (30, 10, "/bin/zsh"),
            (31, 30, "agy"),
            (32, 31, "board"),
            (40, 30, "claude"),
            (41, 40, "board"),
            (50, 1, "/usr/local/bin/antigravity"),
            (51, 50, "board"),
            (60, 1, "/bin/zsh"),
            (61, 60, "board"),
        ]);
        // Direct child (`board mcp`) and shell-wrapped hook under `agy` both find PID 10.
        assert_eq!(ancestor_antigravity_pid(&tree, 20), Some(10));
        assert_eq!(ancestor_antigravity_pid(&tree, 22), Some(10));
        // Nested `agy` resolves to the inner `agy` (PID 31), not the outer one (PID 10).
        assert_eq!(ancestor_antigravity_pid(&tree, 32), Some(31));
        // Nested `claude` inside `agy` stops at `claude` and never claims outer `agy`.
        assert_eq!(ancestor_antigravity_pid(&tree, 41), None);
        // Legacy `antigravity` binary name also resolves.
        assert_eq!(ancestor_antigravity_pid(&tree, 51), Some(50));
        // Outside Antigravity yields None, and the process's own name never counts.
        assert_eq!(ancestor_antigravity_pid(&tree, 61), None);
        assert_eq!(ancestor_antigravity_pid(&tree, 10), None);
        // Cycles and missing parents terminate cleanly with None.
        let cycle = table(&[(6, 7, "board"), (7, 8, "zsh"), (8, 7, "sh")]);
        assert_eq!(ancestor_antigravity_pid(&cycle, 6), None);
        assert_eq!(
            ancestor_antigravity_pid(&table(&[(6, 99, "board")]), 6),
            None
        );
        // Lookalike names that merely contain `agy` do not match.
        let lookalike = table(&[
            (1, 0, "/sbin/launchd"),
            (2, 1, "agy-helper"),
            (3, 2, "board"),
        ]);
        assert_eq!(ancestor_antigravity_pid(&lookalike, 3), None);
    }

    #[test]
    fn ps_output_parses_with_spaces_in_names() {
        let parsed = parse_ps(&format!(
            "    1     0 /sbin/launchd\n 8581  8534 {T3}\n39263  8581 claude\nbad line\n"
        ));
        assert_eq!(parsed.len(), 3);
        assert_eq!(parsed[&8581].name, T3);
        assert_eq!(parsed[&8581].ppid, 8534);
        assert_eq!(parsed[&39263].name, "claude");
    }

    #[test]
    fn the_system_table_knows_this_process() {
        let table = SystemProcesses::read().unwrap();
        let me = table
            .entry(std::process::id())
            .expect("this process is listed");
        assert!(table.entry(me.ppid).is_some(), "its parent is listed");
    }

    #[test]
    fn repo_detection_reads_origin_branch_and_relative_paths() {
        let dir = tempfile::tempdir().unwrap();
        let run = |args: &[&str]| {
            let ok = Command::new("git")
                .arg("-C")
                .arg(dir.path())
                .args(args)
                .output()
                .unwrap()
                .status
                .success();
            assert!(ok, "git {args:?}");
        };
        run(&["init", "-q", "-b", "feature/x"]);
        run(&["remote", "add", "origin", "git@github.com:o/r.git"]);
        std::fs::create_dir(dir.path().join("src")).unwrap();
        let info = RepoInfo::detect(&dir.path().join("src"));
        assert_eq!(info.key.as_deref(), Some("github.com/o/r"));
        assert_eq!(info.branch.as_deref(), Some("feature/x"));
        assert_eq!(
            info.relative(&dir.path().join("src/lib.rs")).as_deref(),
            Some("src/lib.rs")
        );
        assert_eq!(
            info.relative(Path::new("main.rs")).as_deref(),
            Some("src/main.rs")
        );
        assert_eq!(info.relative(Path::new("/elsewhere/x")), None);
        // `..` escaping the repo must not match lexically; `..` staying inside resolves.
        assert_eq!(info.relative(Path::new("../../elsewhere/x")), None);
        assert_eq!(
            info.relative(Path::new("../src/lib.rs")).as_deref(),
            Some("src/lib.rs")
        );
        // A path whose parent directory does not yet exist still maps through symlinks.
        assert_eq!(
            info.relative(&dir.path().join("newdir/sub/file.rs"))
                .as_deref(),
            Some("newdir/sub/file.rs")
        );

        let outside = tempfile::tempdir().unwrap();
        let none = RepoInfo::detect(outside.path());
        assert_eq!(none.key, None);
        assert_eq!(none.root, None);
    }

    #[test]
    fn repo_detect_returns_empty_without_spawning_git_for_empty_cwd() {
        // `git -C ""` treats an empty path as a no-op and inherits the process cwd, so
        // running inside a git checkout would populate `root`/`key`/`branch` if `detect`
        // spawned `git`. Returning early keeps everything empty.
        assert_eq!(RepoInfo::detect(Path::new("")), RepoInfo::default());
    }

    #[test]
    fn originless_repo_and_worktree_derive_local_key_while_origin_keeps_remote_key() {
        let dir = tempfile::tempdir().unwrap();
        let main_repo = dir.path().join("Docs");
        std::fs::create_dir(&main_repo).unwrap();
        let run = |at: &Path, args: &[&str]| {
            let out = Command::new("git")
                .arg("-C")
                .arg(at)
                .args(args)
                .output()
                .unwrap();
            assert!(
                out.status.success(),
                "git {args:?}: {}",
                String::from_utf8_lossy(&out.stderr)
            );
        };
        run(&main_repo, &["init", "-q", "-b", "main"]);
        run(&main_repo, &["config", "user.email", "test@example.com"]);
        run(&main_repo, &["config", "user.name", "Test"]);
        std::fs::create_dir(main_repo.join("notes")).unwrap();
        std::fs::write(main_repo.join("notes/a.md"), "hi\n").unwrap();
        run(&main_repo, &["add", "."]);
        run(&main_repo, &["commit", "-q", "-m", "init"]);

        // Root and subdirectory of an origin-less checkout both resolve to `local://docs`.
        let root_info = RepoInfo::detect(&main_repo);
        assert_eq!(root_info.key.as_deref(), Some("local://docs"));
        let sub_info = RepoInfo::detect(&main_repo.join("notes"));
        assert_eq!(sub_info.key.as_deref(), Some("local://docs"));

        // A linked worktree in a differently named directory resolves to the main repo's local key.
        let wt_dir = dir.path().join("task-docs-42-wt");
        run(
            &main_repo,
            &[
                "worktree",
                "add",
                "-q",
                "-b",
                "task/docs-42",
                wt_dir.to_str().unwrap(),
            ],
        );
        let wt_info = RepoInfo::detect(&wt_dir);
        assert_eq!(wt_info.key.as_deref(), Some("local://docs"));
        assert_eq!(wt_info.branch.as_deref(), Some("task/docs-42"));

        // Adding an origin switches the checkout to its remote key (even for scp `local:docs`).
        run(&main_repo, &["remote", "add", "origin", "local:docs"]);
        assert_eq!(
            RepoInfo::detect(&main_repo).key.as_deref(),
            Some("local/docs")
        );
        run(
            &main_repo,
            &[
                "remote",
                "set-url",
                "origin",
                "git@github.com:acme/docs.git",
            ],
        );
        assert_eq!(
            RepoInfo::detect(&main_repo).key.as_deref(),
            Some("github.com/acme/docs")
        );
        assert_eq!(
            RepoInfo::detect(&wt_dir).key.as_deref(),
            Some("github.com/acme/docs")
        );

        // An origin-less repo whose folder name contains whitespace yields no local key.
        let spaced = dir.path().join("My Course Work");
        std::fs::create_dir(&spaced).unwrap();
        run(&spaced, &["init", "-q", "-b", "main"]);
        let spaced_info = RepoInfo::detect(&spaced);
        assert!(spaced_info.root.is_some());
        assert_eq!(spaced_info.key, None);
    }

    #[test]
    fn orca_agent_session_env_resolves_proves_and_handles_lineage_and_nesting() {
        let uuid = "3540ecf3-47c3-4876-b825-81bf5d6b3595";
        let expected = format!("orca:{uuid}");

        // Resolves from bare UUID or `orca_session_id:<uuid>` and beats unproven CLI vars + hook.
        for raw in [
            uuid,
            &format!("orca_session_id:{uuid}"),
            &format!(" {uuid} "),
        ] {
            let pairs = [
                (ORCA_SESSION_ENV, raw),
                (ANTIGRAVITY_CONVERSATION_ENV, "conv-ag-1"),
                (CLAUDE_SESSION_ENV, "claude-1"),
            ];
            assert_eq!(
                agent(None, &pairs, Some((Runtime::Antigravity, "hook-1"))).as_deref(),
                Some(expected.as_str())
            );
            assert_eq!(
                proven_identity_in(env(&pairs), false)
                    .map(String::from)
                    .as_deref(),
                Some(expected.as_str())
            );
            assert!(harness_identity_applies(None, env(&pairs)));
            assert!(env_identity_applies(None, env(&pairs)));
        }

        // Direct `agy` inside Orca.app is NOT nested; a second runtime spawned inside is nested.
        let orca_agy = table(&[
            (1, 0, "/sbin/launchd"),
            (10, 1, "/Applications/Orca.app/Contents/MacOS/Orca"),
            (20, 10, "/Users/me/.local/bin/agy"),
            (30, 20, "/bin/sh"),
            (40, 30, "board"),
            (50, 30, "claude"),
            (60, 50, "board"),
        ]);
        assert!(!is_nested(&orca_agy, 40));
        assert!(is_nested(&orca_agy, 60));

        // Nested session skips inherited `ORCA_AGENT_SESSION_ID`.
        let nested_pairs = [
            (ORCA_SESSION_ENV, uuid),
            (CLAUDE_SESSION_ENV, "nested-claude"),
        ];
        assert_eq!(
            resolve_agent(None, env(&nested_pairs), None, true)
                .unwrap()
                .map(String::from)
                .as_deref(),
            Some("claude:nested-claude")
        );
        assert_eq!(proven_identity_in(env(&nested_pairs), true), None);

        // `BOARD_PARENT_AGENT` matching inherited `ORCA_AGENT_SESSION_ID` is skipped & marked nested.
        let plain = table(&[(1, 0, "/sbin/launchd"), (5, 1, "/bin/zsh"), (6, 5, "board")]);
        let inherited = [
            (BOARD_PARENT_AGENT_ENV, expected.as_str()),
            (ORCA_SESSION_ENV, uuid),
        ];
        assert_eq!(agent(None, &inherited, None), None);
        assert_eq!(proven_identity_in(env(&inherited), false), None);
        assert!(is_nested_in_env(Some(&plain), 6, env(&inherited)));

        // Distinct child `ORCA_AGENT_SESSION_ID` under `orca:` parent resolves & proves cleanly.
        let child_uuid = "99999999-47c3-4876-b825-81bf5d6b3595";
        let child_pairs = [
            (BOARD_PARENT_AGENT_ENV, expected.as_str()),
            (ORCA_SESSION_ENV, child_uuid),
        ];
        assert_eq!(
            agent(None, &child_pairs, None).as_deref(),
            Some(format!("orca:{child_uuid}").as_str())
        );
        assert_eq!(
            proven_identity_in(env(&child_pairs), false)
                .map(String::from)
                .as_deref(),
            Some(format!("orca:{child_uuid}").as_str())
        );
        assert!(!is_nested_in_env(Some(&plain), 6, env(&child_pairs)));

        // Non-Orca parent suppresses leaked grandparent `ORCA_AGENT_SESSION_ID`.
        let under_pi = [
            (BOARD_PARENT_AGENT_ENV, "pi:parent-1"),
            (ORCA_SESSION_ENV, uuid),
            (BOARD_AGENT_ENV, "acp:child-9"),
        ];
        assert_eq!(agent(None, &under_pi, None).as_deref(), Some("acp:child-9"));
        assert_eq!(
            proven_identity_in(env(&under_pi), false)
                .map(String::from)
                .as_deref(),
            Some("acp:child-9")
        );
    }

    #[test]
    fn failed_process_table_read_warns_and_fails_closed_without_parent_identity() {
        use crate::daemon::reachability::test_capture::LogCapture;
        use tracing::Level;

        let fail_read =
            || -> Result<HashMap<u32, ProcessEntry>> { anyhow::bail!("ps failed: exit status: 1") };

        // `is_nested_in_env(None, ...)` fails closed even when the environment alone looks
        // non-nested (including under a `BOARD_PARENT_AGENT` with a distinct child id).
        let no_table: Option<&HashMap<u32, ProcessEntry>> = None;
        assert!(is_nested_in_env(
            no_table,
            42,
            env(&[(T3_THREAD_ENV, "parent-thread")])
        ));
        assert!(is_nested_in_env(
            no_table,
            42,
            env(&[
                (BOARD_PARENT_AGENT_ENV, "t3:grandparent"),
                (T3_THREAD_ENV, "parent-thread"),
            ])
        ));

        // `nested_from_read` logs at `tracing::warn!` (never `debug!`) and returns `true`.
        let (capture, subscriber) = LogCapture::new();
        let nested = tracing::subscriber::with_default(subscriber, || {
            nested_from_read(fail_read(), 42, env(&[(T3_THREAD_ENV, "parent-thread")]))
        });
        assert!(nested, "failed process-table read must fail closed");
        assert_eq!(
            capture.count_level(Level::DEBUG),
            0,
            "failed process-table read must not log at debug: {:?}",
            capture.events()
        );
        let warns = capture.messages_at(Level::WARN);
        assert_eq!(
            warns.len(),
            1,
            "failed process-table read must emit one warn: {:?}",
            capture.events()
        );
        assert!(
            warns[0].contains("ps failed: exit status: 1"),
            "warn should include the read error: {:?}",
            warns[0]
        );

        // End-to-end: a failed process-table read never yields any parent harness session id
        // from `agent_from_env_with` or `proven_identity_with`, while still letting a nested
        // child's own CLI session id or explicit `--agent` resolve.
        for (var, val) in [
            (T3_THREAD_ENV, "parent-t3"),
            (ORCA_SESSION_ENV, "3540ecf3-47c3-4876-b825-81bf5d6b3595"),
            (ACP_SESSION_ENV, "parent-acp"),
            (HERDER_SESSION_ENV, "parent-herder"),
            (PI_SESSION_ENV, "parent-pi"),
            (OPENCODE_SESSION_ENV, "parent-oc"),
        ] {
            let pairs = [(var, val)];
            let (capture, subscriber) = LogCapture::new();
            let (resolved, proven) = tracing::subscriber::with_default(subscriber, || {
                (
                    agent_from_env_with(None, env(&pairs), fail_read).unwrap(),
                    proven_identity_with(env(&pairs), fail_read),
                )
            });
            assert_eq!(
                resolved, None,
                "{var} must not yield parent session id on failed process read"
            );
            assert_eq!(
                proven, None,
                "{var} must not prove parent session id on failed process read"
            );
            assert_eq!(capture.count_level(Level::WARN), 2, "{var}");
            assert_eq!(capture.count_level(Level::DEBUG), 0, "{var}");
        }

        // `BOARD_AGENT` also cannot be proven when the process-table read fails.
        let (capture, subscriber) = LogCapture::new();
        let proven_board_agent = tracing::subscriber::with_default(subscriber, || {
            proven_identity_with(env(&[(BOARD_AGENT_ENV, "antigravity:parent-1")]), fail_read)
        });
        assert_eq!(proven_board_agent, None);
        assert_eq!(capture.count_level(Level::WARN), 1);
        assert_eq!(capture.count_level(Level::DEBUG), 0);

        // Explicit `--agent` bypasses the process-table read and still resolves without warning.
        let (capture, subscriber) = LogCapture::new();
        let explicit = tracing::subscriber::with_default(subscriber, || {
            agent_from_env_with(
                Some("claude:explicit"),
                env(&[(T3_THREAD_ENV, "parent-t3")]),
                fail_read,
            )
            .unwrap()
            .map(String::from)
        });
        assert_eq!(explicit.as_deref(), Some("claude:explicit"));
        assert_eq!(capture.count_level(Level::WARN), 0);
        assert_eq!(capture.count_level(Level::DEBUG), 0);

        // A nested `claude -p` under T3 resolves to its own CLI session rather than T3.
        let nested_claude = [
            (T3_THREAD_ENV, "parent-t3"),
            (CLAUDE_SESSION_ENV, "child-claude"),
        ];
        let (capture, subscriber) = LogCapture::new();
        let resolved = tracing::subscriber::with_default(subscriber, || {
            agent_from_env_with(None, env(&nested_claude), fail_read)
                .unwrap()
                .map(String::from)
        });
        assert_eq!(resolved.as_deref(), Some("claude:child-claude"));
        assert_eq!(capture.count_level(Level::WARN), 1);
        assert_eq!(capture.count_level(Level::DEBUG), 0);

        // Successful non-nested read emits no warning and still yields the harness identity.
        let plain = table(&[(1, 0, "/sbin/launchd"), (5, 1, "/bin/zsh"), (6, 5, "board")]);
        let (capture, subscriber) = LogCapture::new();
        let nested = tracing::subscriber::with_default(subscriber, || {
            nested_from_read(Ok(plain), 6, env(&[(T3_THREAD_ENV, "parent-t3")]))
        });
        assert!(!nested);
        assert_eq!(capture.count_level(Level::WARN), 0);
        assert_eq!(capture.count_level(Level::DEBUG), 0);
    }
}
