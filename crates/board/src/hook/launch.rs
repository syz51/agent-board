//! The launch check (`docs/DESIGN.md`, "Daemon dispatch", Device limit): before an agent
//! starts a thread through T3, the `PreToolUse` hook counts the turns that run on the
//! device (reading local `$BOARD_HOME/state/daemon.db`'s `resource_ledger` / `local_runs`
//! directly, falling back to optional T3 thread enumeration only when `daemon.db` is absent
//! and T3 is configured and active) and refuses the launch when it would pass the device's
//! limit.
//!
//! A refusal loses nothing. The whole call is kept in a file on the device before the
//! hook answers, and a note on the task the agent works on records the time, the cause,
//! the thread and that file. The agent reads both places in the refusal. The same call,
//! refused again, adds its time and cause to the same file and no second note.
//!
//! A thread the call starts in another T3 environment runs on another device and is not
//! counted here; this device's environment is known from the session thread's T3 link.
//!
//! The check fails open, since a hook that blocks stops an interactive agent: with no
//! limit, no T3 answer in time, a project T3 could not list or a record it could not
//! write, the launch runs. A launch that runs while T3 could not count the device's turns
//! leaves a line in `state/unchecked-launches.jsonl` and a note on the agent's task that
//! names that file. A turn the user starts is no tool call and so never comes here.

use std::path::Path;
use std::time::Duration;

use anyhow::Result;
use board_proto::{
    AddNote, AgentId, Board, BoardSlug, BoardStatus, NoteKind, Runtime, TaskId, TaskStatus,
    Timestamp,
};
use chrono::Utc;
use serde::Serialize;
use serde_json::Value;

use super::{HookEvent, Reply, direct_client, nested_session, spawn_token};
use crate::client::{Client, TaskQuery};
use crate::config::{Config, Home};
use crate::daemon::device;
use crate::identity::{RepoInfo, T3_THREAD_ENV, resolve_agent};
use crate::state;

/// The interactive-host / T3 tools that start a session/thread, as their MCP servers name them.
const T3_LAUNCH_TOOLS: [&str; 4] = [
    "delegate_task",
    "t3_thread_launch",
    "create_threads",
    "host_session_launch",
];

/// Subagent launch tools (Claude Code `Agent`, Antigravity `invoke_subagent`). Refused on a
/// paused board; never counted against the T3 device run limit.
const SUBAGENT_LAUNCH_TOOLS: [&str; 2] = ["Agent", "invoke_subagent"];

/// What the hook of a launch may take in all: [`PAUSE_CHECK_BUDGET`], [`device::COUNT_BUDGET`],
/// [`NOTE_BUDGET`] and the local steps. `board install` gives the hook more than this.
pub(super) const BUDGET: Duration = Duration::from_secs(8);

/// How long the server has to answer the paused-board check before the check fails open.
const PAUSE_CHECK_BUDGET: Duration = Duration::from_secs(2);

/// How long git has to resolve the caller's repo when checking whether its board is paused.
const REPO_CHECK_BUDGET: Duration = Duration::from_millis(500);

/// How long T3 has to list the running threads; later, the launch runs unchecked, with a
/// record.
const COUNT_BUDGET: Duration = device::COUNT_BUDGET;

/// A session whose launches run unchecked gets one note in this time; the file has each
/// launch.
const UNCHECKED_NOTE_EVERY: chrono::TimeDelta = chrono::TimeDelta::hours(1);

/// How long the server has to take the note of a refusal; later, the file is the record.
pub(crate) const NOTE_BUDGET: Duration = Duration::from_secs(2);

/// Strips an MCP server prefix (`mcp__<server>__<tool>`, `mcp_t3-code_<tool>`,
/// `mcp_board_<tool>`, or `mcp_copilot_<tool>`) when present.
fn strip_mcp_prefix(tool: &str) -> Option<&str> {
    tool.strip_prefix("mcp__")
        .and_then(|t| t.rsplit_once("__"))
        .map(|(_, name)| name)
        .or_else(|| tool.strip_prefix("mcp_t3-code_"))
        .or_else(|| tool.strip_prefix("mcp_board_"))
        .or_else(|| tool.strip_prefix("mcp_copilot_"))
}

/// Parses `val` as a JSON object when it is already an object or a JSON-stringified object.
fn parse_object_arg(val: Option<&Value>) -> Option<Value> {
    match val? {
        v @ Value::Object(_) => Some(v.clone()),
        Value::String(s) => match serde_json::from_str::<Value>(s).ok()? {
            v @ Value::Object(_) => Some(v),
            _ => None,
        },
        _ => None,
    }
}

/// Unwraps a `tool_call({ name, arguments })` payload into `(inner_tool, inner_args)` when
/// the inner tool is one of [`T3_LAUNCH_TOOLS`].
fn unwrap_tool_call_launch(args: &Value) -> Option<(String, Value)> {
    let raw_inner = ["name", "tool_name", "ToolName"]
        .iter()
        .find_map(|k| args[*k].as_str())?
        .trim()
        .trim_matches('"');
    let inner = strip_mcp_prefix(raw_inner).unwrap_or(raw_inner);
    if !T3_LAUNCH_TOOLS.contains(&inner) {
        return None;
    }
    let inner_args = parse_object_arg(args.get("arguments").or_else(|| args.get("Arguments")))
        .unwrap_or_else(|| Value::Object(serde_json::Map::new()));
    Some((inner.to_owned(), inner_args))
}

/// Unwraps a T3 thread-launch tool call — direct MCP (`mcp__<server>__<tool>`,
/// `mcp_t3-code_<tool>`), `tool_call`, or Antigravity `call_mcp_tool` (including nested
/// `call_mcp_tool` -> `tool_call`) — into `(launch_tool_name, unwrapped_args)`.
///
/// Bare unprefixed launch names (`delegate_task` without MCP prefix or wrapper) return `None`.
fn unwrap_t3_launch(input: &Value) -> Option<(String, Value)> {
    let tool = input["tool_name"].as_str()?.trim().trim_matches('"');
    let tool_input = &input["tool_input"];
    if let Some(name) = strip_mcp_prefix(tool) {
        if T3_LAUNCH_TOOLS.contains(&name) {
            return Some((name.to_owned(), tool_input.clone()));
        }
        if name == "tool_call" {
            return unwrap_tool_call_launch(tool_input);
        }
        return None;
    }
    if tool == "tool_call" {
        return unwrap_tool_call_launch(tool_input);
    }
    if tool == "call_mcp_tool" {
        let raw_outer = ["ToolName", "tool_name", "name"]
            .iter()
            .find_map(|k| tool_input[*k].as_str())?
            .trim()
            .trim_matches('"');
        let outer = strip_mcp_prefix(raw_outer).unwrap_or(raw_outer);
        let outer_args = parse_object_arg(
            tool_input
                .get("Arguments")
                .or_else(|| tool_input.get("arguments")),
        )
        .unwrap_or_else(|| Value::Object(serde_json::Map::new()));
        if T3_LAUNCH_TOOLS.contains(&outer) {
            return Some((outer.to_owned(), outer_args));
        }
        if outer == "tool_call" {
            return unwrap_tool_call_launch(&outer_args);
        }
    }
    None
}

/// Whether the tool call of `input` starts a T3 thread (subject to both paused-board and
/// device-limit checks).
fn is_t3_launch(input: &Value) -> bool {
    unwrap_t3_launch(input).is_some()
}

/// Whether the tool call of `input` starts a subagent (`Agent`, `invoke_subagent`), subject
/// to the paused-board check only.
fn is_subagent_launch(input: &Value) -> bool {
    input["tool_name"]
        .as_str()
        .is_some_and(|tool| SUBAGENT_LAUNCH_TOOLS.contains(&tool))
}

/// Whether the tool call of `input` starts a T3 thread or a subagent.
pub(super) fn is_launch(input: &Value) -> bool {
    is_t3_launch(input) || is_subagent_launch(input)
}

/// The T3 environment a call or one thread of its list names, when it names one.
fn environment(of: &Value) -> Option<&str> {
    [&of["environmentId"], &of["target"]["environmentId"]]
        .into_iter()
        .find_map(|v| v.as_str().filter(|s| !s.is_empty()))
}

/// How many threads the call starts on this device: each of `create_threads`' list, else
/// one. A thread that names an environment starts there: it counts when that environment is
/// `local`, this device's. With `local` unknown it is not counted, since it may start on
/// another device, which this one cannot count for.
fn threads_asked(call: &Value, local: Option<&str>) -> usize {
    let here = |named: Option<&str>| named.is_none_or(|env| local == Some(env));
    match call["threads"].as_array() {
        Some(threads) => threads
            .iter()
            .filter(|t| here(environment(t).or_else(|| environment(call))))
            .count(),
        None => usize::from(here(environment(call))),
    }
}

/// The T3 environment of this device, read from the link T3 gave the session's thread
/// (`…/threads/<environment>/<thread>`), which the session's hooks cache.
fn local_environment(home: &Home, runtime: Runtime, session: Option<&str>) -> Option<String> {
    let link = state::load_session(home, runtime, session?)?.t3_link?;
    let (_, rest) = link.split_once("/threads/")?;
    let (environment, _) = rest.split_once('/')?;
    (!environment.is_empty()).then(|| environment.to_owned())
}

/// The name of the record of a refused call: the same call of the same session has the
/// same name, so that its repeats add to one record.
pub(crate) fn record_name(session: Option<&str>, tool: &str, call: &Value) -> String {
    use sha2::{Digest as _, Sha256};
    let mut hash = Sha256::new();
    for part in [session.unwrap_or_default(), tool, &call.to_string()] {
        hash.update(part.as_bytes());
        hash.update([0]);
    }
    let digest = hash.finalize();
    digest[..12].iter().map(|b| format!("{b:02x}")).collect()
}

/// One more refusal of a call whose record is kept already.
#[derive(Debug, Serialize)]
struct Again<'a> {
    at: Timestamp,
    cause: &'a str,
    running: &'a std::collections::BTreeSet<String>,
    tool_use: Option<&'a str>,
}

/// The record of a launch that ran while the device's turns could not be counted.
#[derive(Debug, Serialize)]
struct Unchecked<'a> {
    at: Timestamp,
    cause: &'a str,
    device: &'a str,
    limit: usize,
    /// The threads T3 did list with a turn in progress: a lower bound.
    running: &'a std::collections::BTreeSet<String>,
    asked: usize,
    thread: Option<&'a str>,
    session: Option<&'a str>,
    tool: &'a str,
    tool_use: Option<&'a str>,
    title: &'a str,
}

/// The record of a refused launch, as the file keeps it.
#[derive(Debug, Serialize)]
struct Refused<'a> {
    at: Timestamp,
    cause: &'a str,
    device: &'a str,
    limit: usize,
    /// The threads with a turn in progress when the launch was refused.
    running: Vec<&'a str>,
    /// How many threads the call asked for.
    asked: usize,
    /// The T3 thread that asked, when the hook ran in one.
    thread: Option<&'a str>,
    session: Option<&'a str>,
    tool: &'a str,
    tool_use: Option<&'a str>,
    /// The call as the agent made it: the brief, the title and every option.
    input: &'a Value,
}

/// The record of a launch refused because a board is paused, as the file keeps it.
#[derive(Debug, Serialize)]
struct PauseRefused<'a> {
    at: Timestamp,
    cause: &'a str,
    board: &'a str,
    device: &'a str,
    thread: Option<&'a str>,
    session: Option<&'a str>,
    tool: &'a str,
    tool_use: Option<&'a str>,
    input: &'a Value,
}

/// One more refusal for a paused board of a call whose record is kept already.
#[derive(Debug, Serialize)]
struct PauseAgain<'a> {
    at: Timestamp,
    cause: &'a str,
    board: &'a str,
    tool_use: Option<&'a str>,
}

/// Shared inputs for paused-board and device-run-limit launch guardrails, used by both
/// `PreToolUse` hooks (`hook/launch.rs`) and in-process stdio `board mcp` (`host_tools.rs`).
pub(crate) struct LaunchGuardContext<'a> {
    pub home: &'a Home,
    pub config: &'a Config,
    pub device_name: &'a str,
    pub client: Option<&'a Client>,
    pub agent: Option<&'a AgentId>,
    pub at: Timestamp,
    pub thread: Option<&'a str>,
    pub session: Option<&'a str>,
    pub tool: &'a str,
    pub tool_use: Option<&'a str>,
    pub raw_input: &'a Value,
    pub call_args: &'a Value,
    pub cwd: &'a Path,
    pub target_project: Option<&'a str>,
    pub target_project_path: Option<&'a Path>,
}

/// Decides the launch of `input`: refuses it on a paused board (for T3/host sessions and
/// subagents) or past the device run limit (for local T3/host sessions), writing its
/// Trail Rule record before refusing.
pub(super) async fn check(
    home: &Home,
    runtime: Runtime,
    explicit_agent: Option<&str>,
    input: &Value,
) -> Result<Reply> {
    let config = Config::load(home)?;
    let Ok((server, device_name)) = config.require_login() else {
        return Ok(Reply::Nothing);
    };
    let session = input["session_id"].as_str().filter(|s| !s.is_empty());
    #[allow(clippy::disallowed_methods)] // hook wall-clock boundary
    let at = Utc::now();
    let thread = std::env::var(T3_THREAD_ENV).ok();
    let thread = thread.as_deref().map(str::trim).filter(|t| !t.is_empty());
    let tool = input["tool_name"].as_str().unwrap_or_default();
    let tool_use = input["tool_use_id"].as_str().filter(|s| !s.is_empty());

    let unwrapped_t3 = unwrap_t3_launch(input);
    let call_args = unwrapped_t3
        .as_ref()
        .map_or(&input["tool_input"], |(_, args)| args);
    let nested = nested_session(
        home,
        HookEvent::PreToolUse,
        runtime,
        session,
        explicit_agent,
    )
    .await?;
    let env = |name: &str| std::env::var(name).ok();
    let agent = resolve_agent(explicit_agent, env, session.map(|s| (runtime, s)), nested)?;
    let client = client_opt(home, server, agent.as_ref()).await?;
    let cwd = super::input_cwd(input);
    let target_project = unwrapped_t3.as_ref().and_then(|(name, args)| {
        (name == "host_session_launch")
            .then(|| {
                args["project"]
                    .as_str()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
            })
            .flatten()
    });
    let guard = LaunchGuardContext {
        home,
        config: &config,
        device_name: device_name.as_str(),
        client: client.as_ref(),
        agent: agent.as_ref(),
        at,
        thread,
        session,
        tool,
        tool_use,
        raw_input: &input["tool_input"],
        call_args,
        cwd: &cwd,
        target_project,
        target_project_path: None,
    };

    if let Some(msg) = check_paused_launch(&guard).await? {
        return Ok(Reply::Deny(msg));
    }

    // Subagents (`Agent`, `invoke_subagent`) run inside this session and are subject to the
    // paused-board check only, not the device run limit.
    let Some((launch_name, _)) = unwrapped_t3.as_ref() else {
        return Ok(Reply::Nothing);
    };

    let asked = if launch_name == "host_session_launch" {
        let target_device = call_args["device"]
            .as_str()
            .map(str::trim)
            .filter(|s| !s.is_empty());
        usize::from(target_device.is_none_or(|d| d == device_name.as_str()))
    } else {
        let local = local_environment(home, runtime, session);
        threads_asked(call_args, local.as_deref())
    };
    if let Some(msg) = check_device_run_limit(&guard, asked).await? {
        return Ok(Reply::Deny(msg));
    }
    Ok(Reply::Nothing)
}

/// Checks the local device run limit (reading local `$BOARD_HOME/state/daemon.db`'s
/// `resource_ledger`/`local_runs` or optional T3 fallback), writing a Trail Rule refusal
/// record under `$BOARD_HOME/state/refused-launches/` and a note on the caller's `doing`
/// task before returning `Some(refusal_message)`.
pub(crate) async fn check_device_run_limit(
    ctx: &LaunchGuardContext<'_>,
    asked: usize,
) -> Result<Option<String>> {
    if asked == 0 {
        return Ok(None);
    }
    let limit = device::effective_run_limit(ctx.config);
    let counted = tokio::time::timeout(
        COUNT_BUDGET,
        device::active_runs(ctx.home, ctx.config, ctx.at),
    )
    .await;
    // What could not be counted: everything when the check timed out, else an unreadable
    // `daemon.db` or T3 projects that could not be listed.
    let (running, unknown) = match counted {
        Ok(load) => (load.running, load.unknown),
        Err(_) => {
            let cause = if crate::local_db::LocalDb::path_for(ctx.home).exists() {
                format!("reading local daemon.db timed out within {COUNT_BUDGET:?}")
            } else {
                format!("T3 listed no threads within {COUNT_BUDGET:?}")
            };
            (std::collections::BTreeSet::new(), Some(cause))
        }
    };
    if device::fits(running.len(), asked, limit) {
        let Some(cause) = unknown else {
            return Ok(None);
        };
        // The launch runs: the turns counted leave it room. Its record comes first.
        let title = title(ctx.call_args);
        let record = Unchecked {
            at: ctx.at,
            cause: &cause,
            device: ctx.device_name,
            limit,
            running: &running,
            asked,
            thread: ctx.thread,
            session: ctx.session,
            tool: ctx.tool,
            tool_use: ctx.tool_use,
            title: &title,
        };
        // A note in the last hour names the file already: this launch adds its line only.
        let noted = ctx.session.is_some_and(|session| {
            state::unchecked_launch_since(ctx.home, session, ctx.at - UNCHECKED_NOTE_EVERY)
        });
        let file = match state::append_unchecked_launch(ctx.home, &record) {
            Ok(file) => file,
            Err(err) => {
                tracing::warn!("launch check: no record of an unchecked launch ({cause}): {err:#}");
                return Ok(None);
            }
        };
        if noted {
            return Ok(None);
        }
        let text = unchecked_note(&cause, ctx.tool, title, ctx.thread, &file);
        let noted =
            tokio::time::timeout(NOTE_BUDGET, note_doing_task(ctx.client, ctx.agent, text)).await;
        match noted {
            Ok(Ok(_)) => {}
            Ok(Err(err)) => {
                tracing::debug!("launch check: no note of the unchecked launch: {err:#}");
            }
            Err(_) => {
                tracing::debug!("launch check: no note of the unchecked launch in {NOTE_BUDGET:?}");
            }
        }
        return Ok(None);
    }
    let mut load = load(ctx.device_name, limit, running.len(), asked);
    // A count that is not whole says so: more turns may run than it names.
    if let Some(unknown) = &unknown {
        load.push_str(&format!(
            "; {}, so more turns may run than these",
            cut(unknown, CAUSE_CHARS)
        ));
    }
    let advice = advice(asked, limit);
    let name = record_name(ctx.session, ctx.tool, ctx.raw_input);
    // The same call, refused before: its record takes this refusal too, and the task has
    // its note already.
    let again = Again {
        at: ctx.at,
        cause: &load,
        running: &running,
        tool_use: ctx.tool_use,
    };
    if let Some(file) = state::repeat_refused_launch(ctx.home, &name, &again)? {
        return Ok(Some(format!(
            "The device limit refused this launch again: {load}. Nothing is lost: the whole \
             call is kept in {}, and this refusal is added to it. {advice} Do not start the \
             thread another way.",
            file.display()
        )));
    }
    let record = Refused {
        at: ctx.at,
        cause: &load,
        device: ctx.device_name,
        limit,
        running: running.iter().map(String::as_str).collect(),
        asked,
        thread: ctx.thread,
        session: ctx.session,
        tool: ctx.tool,
        tool_use: ctx.tool_use,
        input: ctx.raw_input,
    };
    // Before the refusal: a call that is not kept is not refused.
    let file = state::save_refused_launch(ctx.home, &name, &record)?;
    let text = note_text(&load, ctx.tool, title(ctx.call_args), ctx.thread, &file);
    let noted =
        tokio::time::timeout(NOTE_BUDGET, note_doing_task(ctx.client, ctx.agent, text)).await;
    let noted = match noted {
        Ok(Ok(noted)) => noted,
        Ok(Err(err)) => {
            tracing::debug!("launch check: no note of the refusal: {err:#}");
            None
        }
        Err(_) => {
            tracing::debug!("launch check: no note of the refusal within {NOTE_BUDGET:?}");
            None
        }
    };
    Ok(Some(refusal(&load, &file, noted.as_ref(), &advice)))
}

/// What the agent of a refused launch does next. The device runs `limit` turns at most and
/// the agent's own turn is one of them, so a call for `limit` threads or more never fits.
fn advice(asked: usize, limit: usize) -> String {
    let wait_timeout = device::DEFAULT_WAIT_TIMEOUT.as_secs();
    if asked >= limit {
        let fewer = if asked > 1 {
            "Ask for fewer threads, or do the work in this thread."
        } else {
            "Do the work in this thread."
        };
        format!(
            "This call can never run as it is: it asks for {asked} and the device runs \
             {limit} at most, your own turn among them. {fewer}"
        )
    } else if asked > 1 {
        format!(
            "Do the work in this thread, ask for fewer threads, or wait for free slots with \
             `board device wait --slots {asked} --timeout {wait_timeout}` and make the same \
             call again."
        )
    } else {
        format!(
            "Do the work in this thread, or wait for a free slot with `board device wait \
             --timeout {wait_timeout}` and make the same call again."
        )
    }
}

/// The cause of a refusal, in one sentence.
fn load(device: &str, limit: usize, running: usize, asked: usize) -> String {
    let asks = if asked == 1 {
        "this launch asks for 1 more".to_owned()
    } else {
        format!("this launch asks for {asked} more")
    };
    format!("device {device} has {running} of {limit} agent turns running and {asks}")
}

/// Checks whether a paused board holds this launcher (or the target project), refusing
/// the launch with a Trail Rule file under `$BOARD_HOME/state/refused-launches/` and a
/// note on the launcher's `doing` task. Fails open if the server is unreachable or times out.
pub(crate) async fn check_paused_launch(ctx: &LaunchGuardContext<'_>) -> Result<Option<String>> {
    let local_agent = ctx.agent.map(|a| state::load_agent(ctx.home, a));
    // T3 scheduled-task threads are exempt from board pause holds (`docs/DESIGN.md`).
    let scheduled = local_agent.as_ref().is_some_and(|l| l.scheduled_thread)
        || ctx
            .thread
            .map(str::to_owned)
            .or_else(|| {
                ctx.agent
                    .and_then(|a| a.as_str().strip_prefix("t3:").map(str::to_owned))
            })
            .zip(super::t3_state_db_path(ctx.config))
            .is_some_and(|(tid, db)| {
                crate::interactive_host::t3::is_t3_scheduled_thread(&db, &tid)
            });
    if scheduled {
        return Ok(None);
    }
    let Some(client) = ctx.client else {
        return Ok(None);
    };
    let boards = match tokio::time::timeout(PAUSE_CHECK_BUDGET, client.boards()).await {
        Ok(Ok(boards)) => boards,
        Ok(Err(err)) => {
            tracing::debug!("launch pause check: failed to list boards: {err:#}");
            return Ok(None);
        }
        Err(_) => {
            tracing::debug!(
                "launch pause check: listing boards timed out after {PAUSE_CHECK_BUDGET:?}"
            );
            return Ok(None);
        }
    };
    let paused_boards: Vec<&Board> = boards
        .iter()
        .filter(|b| b.status == BoardStatus::Paused)
        .collect();
    if paused_boards.is_empty() {
        return Ok(None);
    }
    let doing = match ctx.agent {
        Some(agent) => match tokio::time::timeout(
            PAUSE_CHECK_BUDGET,
            client.tasks(&TaskQuery {
                owner: Some(agent.clone()),
                status: Some(TaskStatus::Doing),
                ..TaskQuery::default()
            }),
        )
        .await
        {
            Ok(Ok(tasks)) => tasks,
            _ => Vec::new(),
        },
        None => Vec::new(),
    };
    let paused = find_paused_board(
        &boards,
        &paused_boards,
        ctx.config,
        ctx.agent,
        local_agent.as_ref(),
        &doing,
        ctx.cwd,
        ctx.target_project,
        ctx.target_project_path,
    )
    .await;
    let Some(paused) = paused else {
        return Ok(None);
    };
    let since = paused
        .paused_at
        .map(|t| format!(" since {}", t.format("%Y-%m-%d %H:%MZ")))
        .unwrap_or_default();
    let cause = format!("board {} is paused{since}", paused.slug);
    let name = record_name(ctx.session, ctx.tool, ctx.raw_input);
    let again = PauseAgain {
        at: ctx.at,
        cause: &cause,
        board: paused.slug.as_str(),
        tool_use: ctx.tool_use,
    };
    if let Some(file) = state::repeat_refused_launch(ctx.home, &name, &again)? {
        return Ok(Some(format!(
            "Board {} is paused, so this launch was refused again: {cause}. Nothing is lost: the \
             whole call is kept in {}, and this refusal is added to it. Wait until the board \
             resumes (`board resume {}`) and make the same call again. Do not start the thread \
             or subagent another way.",
            paused.slug,
            file.display(),
            paused.slug
        )));
    }
    let record = PauseRefused {
        at: ctx.at,
        cause: &cause,
        board: paused.slug.as_str(),
        device: ctx.device_name,
        thread: ctx.thread,
        session: ctx.session,
        tool: ctx.tool,
        tool_use: ctx.tool_use,
        input: ctx.raw_input,
    };
    // Before the refusal: a call that is not kept is not refused.
    let file = state::save_refused_launch(ctx.home, &name, &record)?;
    let note_task = doing
        .iter()
        .find(|t| t.board == paused.slug)
        .or_else(|| doing.first());
    let noted = if let (Some(agent), Some(task)) = (ctx.agent, note_task) {
        let text = pause_note_text(&cause, ctx.tool, title(ctx.call_args), ctx.thread, &file);
        let body = AddNote {
            agent: agent.clone(),
            kind: NoteKind::Note,
            text,
        };
        match tokio::time::timeout(NOTE_BUDGET, client.add_note(&task.id, &body)).await {
            Ok(Ok(note)) => Some((task.id.clone(), note.id)),
            Ok(Err(err)) => {
                tracing::debug!("launch pause check: no note of the refusal: {err:#}");
                None
            }
            Err(_) => {
                tracing::debug!(
                    "launch pause check: no note of the refusal within {NOTE_BUDGET:?}"
                );
                None
            }
        }
    } else {
        None
    };
    Ok(Some(pause_refusal(
        &paused.slug,
        &cause,
        &file,
        noted.as_ref(),
    )))
}

/// Identifies the paused board holding this launcher, if any:
/// 1. the board of a task the agent currently has in `doing`,
/// 2. a paused board the agent coordinates,
/// 3. a paused board that held the agent on its latest snapshot (covering delegated children),
/// 4. a paused board resolved from an explicit target project (board slug, repo key, or path),
/// 5. a paused board covering the caller's git repository (when no active board covers it).
#[allow(clippy::too_many_arguments)]
async fn find_paused_board<'a>(
    all_boards: &'a [Board],
    paused_boards: &[&'a Board],
    config: &Config,
    agent: Option<&AgentId>,
    local_agent: Option<&state::AgentLocal>,
    doing: &[board_proto::Task],
    cwd: &Path,
    target_project: Option<&str>,
    target_project_path: Option<&Path>,
) -> Option<&'a Board> {
    for task in doing {
        if let Some(&board) = paused_boards.iter().find(|b| b.slug == task.board) {
            return Some(board);
        }
    }
    if let Some(agent) = agent
        && let Some(&board) = paused_boards
            .iter()
            .find(|b| b.coordinator.as_ref() == Some(agent))
    {
        return Some(board);
    }
    if let Some(local) = local_agent {
        for slug in &local.held_by {
            if let Some(&board) = paused_boards.iter().find(|b| &b.slug == slug) {
                return Some(board);
            }
        }
    }
    if let Some(project) = target_project.map(str::trim).filter(|s| !s.is_empty()) {
        // Direct board slug match (for board_projects or slug queries).
        if let Some(board) = all_boards
            .iter()
            .find(|b| b.slug.as_str().eq_ignore_ascii_case(project))
            && board.status == BoardStatus::Paused
        {
            return Some(board);
        }
        // Repo key match from config.projects or board.repos (exact or short repo name).
        let mut candidate_repo: Option<String> = config
            .projects
            .iter()
            .find(|(k, p)| {
                k.eq_ignore_ascii_case(project)
                    || k.rsplit('/')
                        .next()
                        .is_some_and(|short| short.eq_ignore_ascii_case(project))
                    || (Path::new(project).is_absolute() && p.as_path() == Path::new(project))
            })
            .map(|(k, _)| k.clone());
        if candidate_repo.is_none() {
            candidate_repo = all_boards
                .iter()
                .flat_map(|b| b.repos.iter())
                .find(|r| {
                    r.eq_ignore_ascii_case(project)
                        || r.rsplit('/')
                            .next()
                            .is_some_and(|short| short.eq_ignore_ascii_case(project))
                })
                .cloned();
        }
        if candidate_repo.is_none() {
            let local_path = target_project_path.map(Path::to_path_buf).or_else(|| {
                let p = Path::new(project);
                (p.is_absolute() && p.is_dir()).then(|| p.to_path_buf())
            });
            if let Some(path) = local_path {
                candidate_repo = tokio::time::timeout(
                    REPO_CHECK_BUDGET,
                    tokio::task::spawn_blocking(move || RepoInfo::detect(&path).key),
                )
                .await
                .ok()
                .and_then(std::result::Result::ok)
                .flatten();
            }
        }
        if let Some(key) = candidate_repo {
            let has_active = all_boards
                .iter()
                .any(|b| b.status == BoardStatus::Active && b.repos.contains(&key));
            if !has_active
                && let Some(&board) = paused_boards.iter().find(|b| b.repos.contains(&key))
            {
                return Some(board);
            }
        }
    }
    let cwd_owned = cwd.to_path_buf();
    let repo_key = tokio::time::timeout(
        REPO_CHECK_BUDGET,
        tokio::task::spawn_blocking(move || RepoInfo::detect(&cwd_owned).key),
    )
    .await
    .ok()
    .and_then(std::result::Result::ok)
    .flatten();
    if let Some(key) = repo_key {
        let has_active = all_boards
            .iter()
            .any(|b| b.status == BoardStatus::Active && b.repos.contains(&key));
        if !has_active && let Some(&board) = paused_boards.iter().find(|b| b.repos.contains(&key)) {
            return Some(board);
        }
    }
    None
}

/// The title the call gives its thread or subagent, or the titles of `create_threads`' list.
fn title(call: &Value) -> String {
    match call["threads"].as_array() {
        Some(threads) => threads
            .iter()
            .filter_map(|t| t["title"].as_str())
            .collect::<Vec<_>>()
            .join("; "),
        None => call["title"]
            .as_str()
            .or_else(|| call["description"].as_str())
            .or_else(|| call["Role"].as_str())
            .unwrap_or_default()
            .to_owned(),
    }
}

/// How much of a launch's title the note of its refusal quotes; the file has all of it.
const TITLE_CHARS: usize = 120;

/// `text` cut to `chars` characters, with a mark when it was longer.
fn cut(text: &str, chars: usize) -> String {
    if text.chars().count() > chars {
        let cut: String = text.chars().take(chars).collect();
        format!("{cut}…")
    } else {
        text.to_owned()
    }
}

/// How much of the cause the note of an unchecked launch quotes; the file has all of it.
const CAUSE_CHARS: usize = 300;

fn unchecked_note(
    cause: &str,
    tool: &str,
    title: String,
    thread: Option<&str>,
    file: &Path,
) -> String {
    let title = cut(&title, TITLE_CHARS);
    let cause = cut(cause, CAUSE_CHARS);
    let thread = thread.map_or_else(String::new, |t| format!(" from thread {t}"));
    format!(
        "A launch{thread} ran without the device limit's check: {cause}. Tool {tool}, title \
         \"{title}\". The device keeps each such launch in {}; further ones of this session \
         in the next hour add a line there and no note.",
        file.display()
    )
}

fn note_text(load: &str, tool: &str, title: String, thread: Option<&str>, file: &Path) -> String {
    let title = cut(&title, TITLE_CHARS);
    let thread = thread.map_or_else(String::new, |t| format!(" from thread {t}"));
    format!(
        "The device limit refused a launch{thread}: {load}. Tool {tool}, title \"{title}\". \
         The whole call is kept on the device in {}.",
        file.display()
    )
}

fn pause_note_text(
    cause: &str,
    tool: &str,
    title: String,
    thread: Option<&str>,
    file: &Path,
) -> String {
    let title = cut(&title, TITLE_CHARS);
    let thread = thread.map_or_else(String::new, |t| format!(" from thread {t}"));
    format!(
        "A paused board refused a launch{thread}: {cause}. Tool {tool}, title \"{title}\". \
         The whole call is kept on the device in {}.",
        file.display()
    )
}

fn pause_refusal(
    board: &BoardSlug,
    cause: &str,
    file: &Path,
    noted: Option<&(TaskId, i64)>,
) -> String {
    let noted = noted.map_or_else(String::new, |(task, note)| {
        format!(" Note #{note} on {task} records the refusal.")
    });
    format!(
        "Board {board} is paused, so this launch was refused: {cause}. Nothing is lost: the \
         whole call is kept in {}.{noted} Wait until the board resumes (`board resume {board}`) \
         and make the same call again. Do not start the thread or subagent another way.",
        file.display()
    )
}

fn refusal(load: &str, file: &Path, noted: Option<&(TaskId, i64)>, advice: &str) -> String {
    let noted = noted.map_or_else(String::new, |(task, note)| {
        format!(" Note #{note} on {task} records the refusal.")
    });
    format!(
        "The device limit refused this launch: {load}. Nothing is lost: the whole call is \
         kept in {}.{noted} {advice} Do not start the thread another way.",
        file.display()
    )
}

/// Records a refusal or unchecked-launch note on the task `agent` currently has in `doing`,
/// when available, and returns `(task_id, note_id)`.
async fn note_doing_task(
    client: Option<&Client>,
    agent: Option<&AgentId>,
    text: String,
) -> Result<Option<(TaskId, i64)>> {
    let (Some(client), Some(agent)) = (client, agent) else {
        return Ok(None);
    };
    let doing = client
        .tasks(&TaskQuery {
            owner: Some(agent.clone()),
            status: Some(TaskStatus::Doing),
            ..TaskQuery::default()
        })
        .await?;
    let Some(task) = doing.first() else {
        return Ok(None);
    };
    let body = AddNote {
        agent: agent.clone(),
        kind: NoteKind::Note,
        text,
    };
    let note = client.add_note(&task.id, &body).await?;
    Ok(Some((task.id.clone(), note.id)))
}

/// The hook's client for `agent` (or anonymous device client when `agent` is `None`):
/// through the device daemon's relay, else with the device token; none when the device has
/// no token.
async fn client_opt(home: &Home, server: &str, agent: Option<&AgentId>) -> Result<Option<Client>> {
    let socket = std::env::var_os("BOARD_TOKEN")
        .is_none_or(|t| t.is_empty())
        .then(|| crate::relay::safe_socket(home))
        .flatten();
    if let Some(socket) = &socket
        && let Some(client) = crate::relay::connect(socket, server).await
    {
        return Ok(Some(client.with_agent(agent.cloned())));
    }
    let Some(token) = spawn_token(home).await?? else {
        return Ok(None);
    };
    let connects = std::sync::Arc::default();
    let client = direct_client(server, token, agent.cloned(), &connects)?;
    Ok(Some(client.with_timeout(NOTE_BUDGET)))
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn the_tools_that_start_a_thread_are_launches() {
        let call = |tool: &str, input: Value| json!({"tool_name": tool, "tool_input": input});
        for tool in ["delegate_task", "t3_thread_launch", "create_threads"] {
            let tool = format!("mcp__t3-code__{tool}");
            assert!(is_t3_launch(&call(&tool, json!({"title": "x"}))), "{tool}");
            assert!(is_launch(&call(&tool, json!({"title": "x"}))), "{tool}");
        }
        // Any name of the T3 server counts; other tools and other servers' tools do not.
        assert!(is_t3_launch(&call("mcp__t3__delegate_task", json!({}))));
        assert!(is_t3_launch(&call(
            "mcp_t3-code_t3_thread_launch",
            json!({})
        )));
        assert!(!is_launch(&call("mcp__t3-code__t3_thread_send", json!({}))));
        assert!(!is_launch(&call("delegate_task", json!({}))));
        // Subagent launch tools are checked for board pause, not the T3 device run limit.
        assert!(is_launch(&call("Agent", json!({}))));
        assert!(!is_t3_launch(&call("Agent", json!({}))));
        assert!(is_launch(&call("invoke_subagent", json!({}))));
        assert!(!is_t3_launch(&call("invoke_subagent", json!({}))));
        assert!(!is_launch(&json!({})));
    }

    #[test]
    fn call_mcp_tool_and_tool_call_wrappers_are_recognized_and_unwrapped() {
        let call = |tool: &str, input: Value| json!({"tool_name": tool, "tool_input": input});

        // Antigravity `call_mcp_tool` wrapping each T3 launch tool.
        for tool in ["t3_thread_launch", "delegate_task", "create_threads"] {
            let input = call(
                "call_mcp_tool",
                json!({
                    "ServerName": "t3-code",
                    "ToolName": tool,
                    "Arguments": { "title": format!("Launch {tool}") }
                }),
            );
            assert!(is_t3_launch(&input), "{tool}");
            assert!(is_launch(&input), "{tool}");
            let (inner, args) = unwrap_t3_launch(&input).expect("unwrapped");
            assert_eq!(inner, tool);
            assert_eq!(title(&args), format!("Launch {tool}"));
        }

        // `tool_call` (direct, `mcp__*__tool_call`, `mcp_t3-code_tool_call`, and nested inside `call_mcp_tool`).
        for wrapper in [
            call(
                "tool_call",
                json!({
                    "name": "delegate_task",
                    "arguments": { "title": "Direct tool_call", "environmentId": "env-2" }
                }),
            ),
            call(
                "mcp__t3-code__tool_call",
                json!({
                    "name": "t3_thread_launch",
                    "arguments": { "title": "MCP tool_call", "environmentId": "env-2" }
                }),
            ),
            call(
                "mcp_t3-code_tool_call",
                json!({
                    "name": "t3_thread_launch",
                    "arguments": { "title": "Underscore tool_call", "environmentId": "env-2" }
                }),
            ),
            call(
                "call_mcp_tool",
                json!({
                    "ToolName": "tool_call",
                    "Arguments": "{\"name\":\"create_threads\",\"arguments\":{\"threads\":[{\"title\":\"A\"},{\"title\":\"B\",\"environmentId\":\"env-2\"}]}}"
                }),
            ),
        ] {
            assert!(is_t3_launch(&wrapper), "{wrapper}");
            let (_, args) = unwrap_t3_launch(&wrapper).expect("unwrapped");
            assert!(!title(&args).is_empty(), "{wrapper}: {args}");
        }

        // Unwrapped `threads_asked` and `title` work on `call_mcp_tool` -> `create_threads`.
        let wrapped_create = call(
            "call_mcp_tool",
            json!({
                "tool_name": "create_threads",
                "arguments": {
                    "threads": [
                        { "title": "Local 1" },
                        { "title": "Remote", "target": { "environmentId": "env-2" } },
                        { "title": "Local 2", "target": { "environmentId": "env-1" } }
                    ]
                }
            }),
        );
        let (inner, args) = unwrap_t3_launch(&wrapped_create).expect("unwrapped");
        assert_eq!(inner, "create_threads");
        assert_eq!(threads_asked(&args, Some("env-1")), 2);
        assert_eq!(title(&args), "Local 1; Remote; Local 2");

        // Non-launch tools inside wrappers are NOT treated as launches.
        assert!(!is_launch(&call(
            "call_mcp_tool",
            json!({"ToolName": "task_add", "Arguments": {"title": "x"}})
        )));
        assert!(!is_launch(&call(
            "tool_call",
            json!({"name": "t3_thread_send", "arguments": {"threadId": "t1"}})
        )));
    }

    #[test]
    fn a_thread_for_another_environment_is_not_counted_here() {
        let here = Some("env-1");
        assert_eq!(threads_asked(&json!({"task": "x"}), here), 1);
        assert_eq!(threads_asked(&json!({"task": "x"}), None), 1);
        assert_eq!(threads_asked(&json!({"environmentId": ""}), None), 1);
        // This device's environment, named, is this device.
        for call in [
            json!({"environmentId": "env-1"}),
            json!({"target": {"environmentId": "env-1", "model": "m"}}),
        ] {
            assert_eq!(threads_asked(&call, here), 1, "{call}");
            // Unknown here: it may be another device's.
            assert_eq!(threads_asked(&call, None), 0, "{call}");
            assert_eq!(threads_asked(&call, Some("env-2")), 0, "{call}");
        }
    }

    #[test]
    fn create_threads_asks_for_each_local_thread_of_its_list() {
        let here = Some("env-1");
        assert_eq!(threads_asked(&json!({"threads": [{}, {}, {}]}), here), 3);
        assert_eq!(threads_asked(&json!({"threads": []}), here), 0);
        // One thread for another device does not take the others out of the count.
        let mixed = json!({"threads": [
            {"title": "a"},
            {"target": {"environmentId": "env-2"}},
            {"target": {"environmentId": "env-1"}},
        ]});
        assert_eq!(threads_asked(&mixed, here), 2);
        assert_eq!(threads_asked(&mixed, None), 1);
        // The call's environment holds for the threads that name none.
        let all = json!({"environmentId": "env-2", "threads": [{}, {"environmentId": "env-1"}]});
        assert_eq!(threads_asked(&all, here), 1);
    }

    #[test]
    fn the_same_call_of_a_session_has_one_record_name() {
        let call = json!({"title": "a", "task": "b"});
        let name = record_name(Some("s1"), "mcp__t3-code__delegate_task", &call);
        assert_eq!(name.len(), 24);
        assert_eq!(
            name,
            record_name(Some("s1"), "mcp__t3-code__delegate_task", &call)
        );
        assert_ne!(
            name,
            record_name(Some("s2"), "mcp__t3-code__delegate_task", &call)
        );
        assert_ne!(
            name,
            record_name(Some("s1"), "mcp__t3-code__t3_thread_launch", &call)
        );
        let other = json!({"title": "a", "task": "c"});
        assert_ne!(
            name,
            record_name(Some("s1"), "mcp__t3-code__delegate_task", &other)
        );
    }

    #[test]
    fn the_advice_of_a_refusal_fits_what_was_asked() {
        let single = advice(1, 4);
        assert!(single.contains("make the same call again"), "{single}");
        assert!(
            single.contains("board device wait --timeout 300"),
            "{single}"
        );
        let multi = advice(2, 4);
        assert!(multi.contains("ask for fewer threads"), "{multi}");
        assert!(
            multi.contains("board device wait --slots 2 --timeout 300"),
            "{multi}"
        );
        let never = advice(4, 4);
        assert!(never.contains("can never run as it is"), "{never}");
        assert!(never.contains("Ask for fewer threads"), "{never}");
        assert!(!never.contains("again"), "{never}");
        assert!(!never.contains("board device wait"), "{never}");
        let one = advice(1, 1);
        assert!(one.contains("can never run"), "{one}");
        assert!(!one.contains("fewer"), "{one}");
        assert!(!one.contains("board device wait"), "{one}");
    }

    #[test]
    fn the_note_of_a_refusal_fits_a_note_and_names_the_file() {
        let file = Path::new("/home/me/.local/share/agent-board/state/refused-launches/x.json");
        let cause = load("air", 4, 4, 1);
        assert_eq!(
            cause,
            "device air has 4 of 4 agent turns running and this launch asks for 1 more"
        );
        let text = note_text(
            &cause,
            "mcp__t3-code__delegate_task",
            "t".repeat(500),
            Some("thread-1"),
            file,
        );
        assert!(text.chars().count() <= 800, "{}", text.chars().count());
        assert!(text.contains("from thread thread-1"), "{text}");
        assert!(text.contains(&format!("\"{}…\"", "t".repeat(TITLE_CHARS))));
        assert!(text.ends_with(&format!("in {}.", file.display())), "{text}");
        let told = refusal(
            &cause,
            file,
            Some(&("factory-4".parse().unwrap(), 12)),
            &advice(1, 4),
        );
        assert!(told.contains("Note #12 on factory-4 records the refusal."));
        assert!(told.contains(&file.display().to_string()));
        assert_eq!(
            title(&json!({"threads": [{"title": "a"}, {"title": "b"}]})),
            "a; b"
        );
    }

    #[test]
    fn host_session_launch_recognized_and_unwrapped_across_all_prefixes() {
        let call = |tool: &str, input: Value| json!({"tool_name": tool, "tool_input": input});

        for tool in [
            "mcp__board__host_session_launch",
            "mcp__copilot__host_session_launch",
            "mcp_board_host_session_launch",
            "mcp_copilot_host_session_launch",
        ] {
            let input = call(tool, json!({"project": "agent-board", "title": "Fix"}));
            assert!(is_t3_launch(&input), "{tool}");
            assert!(is_launch(&input), "{tool}");
            let (inner, args) = unwrap_t3_launch(&input).expect("unwrapped");
            assert_eq!(inner, "host_session_launch");
            assert_eq!(args["project"], "agent-board");
            assert_eq!(title(&args), "Fix");
        }

        // `call_mcp_tool` and `tool_call` wrappers for `host_session_launch`.
        for wrapper in [
            call(
                "call_mcp_tool",
                json!({
                    "ServerName": "board",
                    "ToolName": "host_session_launch",
                    "Arguments": {"project": "agent-board", "title": "Wrapped board"}
                }),
            ),
            call(
                "call_mcp_tool",
                json!({
                    "ServerName": "copilot",
                    "ToolName": "mcp_copilot_host_session_launch",
                    "Arguments": "{\"project\":\"agent-board\",\"title\":\"Wrapped copilot\"}"
                }),
            ),
            call(
                "mcp_board_tool_call",
                json!({
                    "name": "host_session_launch",
                    "arguments": {"project": "agent-board", "title": "Board tool_call"}
                }),
            ),
            call(
                "mcp_copilot_tool_call",
                json!({
                    "name": "host_session_launch",
                    "arguments": {"project": "agent-board", "title": "Copilot tool_call"}
                }),
            ),
            call(
                "call_mcp_tool",
                json!({
                    "ToolName": "tool_call",
                    "Arguments": {"name": "mcp_board_host_session_launch", "arguments": {"project": "agent-board", "title": "Nested"}}
                }),
            ),
        ] {
            assert!(is_t3_launch(&wrapper), "{wrapper}");
            let (inner, args) = unwrap_t3_launch(&wrapper).expect("unwrapped");
            assert_eq!(inner, "host_session_launch");
            assert!(!title(&args).is_empty(), "{wrapper}");
        }

        // Bare unprefixed `host_session_launch` and non-launch host_* tools are NOT launches.
        assert!(!is_launch(&call("host_session_launch", json!({}))));
        for non_launch in [
            "mcp__board__host_session_send",
            "mcp__board__host_sessions_list",
            "mcp_board_host_session_send",
            "mcp_board_host_session_read",
            "mcp_copilot_host_projects_list",
            "mcp_copilot_host_session_send",
        ] {
            assert!(!is_launch(&call(non_launch, json!({}))), "{non_launch}");
        }
    }
}
