//! Command-line interface.

use std::io::Read as _;
use std::path::PathBuf;

use anyhow::{Context, Result, bail};
use board_proto::{
    ASK_OPTION_CHARS_MAX, AdminUpdateDevice, ApprovedDeviceUpdate, AskKind, BoardSlug, BoardStatus,
    CreateBoard, CreateFeedback, DeviceName, DeviceRole, EVIDENCE_ITEMS_MAX,
    EVIDENCE_VALUE_CHARS_MAX, EventType, FEEDBACK_ABOUT_MAX, FEEDBACK_SIGNATURE_MAX,
    FeedbackActivity, FeedbackSource, NoteKind, Priority, RESOLUTION_REASON_CHARS_MAX,
    RUN_CANCEL_REASON_CHARS_MAX, RUN_EVENTS_LIMIT_MAX, RUN_STEER_MESSAGE_CHARS_MAX, RUNS_LIMIT_MAX,
    ResolutionKind, ResolveFeedback, RunFilter, RunId, RunKind, RunOrigin, RunState,
    SUMMARY_CHARS_MAX, SnapshotFormat, SnapshotKind, Taint, TaintEffect, TaskId, TaskStatus,
    UpdateBoard,
};
use clap::builder::TypedValueParser as _;
use clap::{Args, Parser, Subcommand, ValueEnum};

use crate::client::TaskQuery;
use crate::config::{Config, Home, StoredToken, TokenStore, store_token};
use crate::identity::{agent_from_env, proven_identity};
use crate::ops::{
    self, BODY_AIM_CHARS, Ctx, HANDOFF_FIELD_AIM_CHARS, HANDOFF_NOW_AIM_CHARS, NOTE_AIM_CHARS,
    Output, SUMMARY_AIM_CHARS, TITLE_AIM_CHARS, check_chars, limits, parse_enum,
};

#[derive(Debug, Parser)]
#[command(
    name = "board",
    version = crate::BUILD,
    about = "Shared work board for coding-agent threads"
)]
pub struct Cli {
    /// Act as this agent id instead of the one from the environment. In a T3 thread, only
    /// the thread's own id is accepted. A command that acts as the agent refuses an id the
    /// server does not know, unless --register is given too.
    #[arg(long, global = true)]
    pub agent: Option<String>,
    /// Register the --agent id when the server does not know it yet, before a command that
    /// acts as it (also `board mcp`): for a script that acts under its own fixed id.
    /// Sessions register through their hooks instead.
    #[arg(long, global = true)]
    pub register: bool,
    /// Print JSON instead of text. Each command's --help names the shape it prints.
    #[arg(long, global = true)]
    pub json: bool,
    #[command(subcommand)]
    pub command: Command,
}

/// What `--json` prints at the top level, per command path, for its `--help`. Every
/// command has an entry: a CLI test walks the command tree.
const JSON_SHAPES: &[(&str, &str)] = &[
    (
        "status",
        "{board, agents} for a board, or {boards: [...]} when none resolves",
    ),
    (
        "ls",
        "a JSON array of task objects [{id, board, title, status, priority, owner, ready, ...}] (optional/zero fields like child_count, rank, summary are omitted unless set)",
    ),
    (
        "show",
        "one id: {task: {id, title, status, ...}, notes, evidence, blocks, children, child_tasks?, history, handles?} (task fields are under .task); several ids or --list: {tasks: [{task, notes, ...}], not_shown: [{id, reason}]}",
    ),
    ("add", "the task object {id, status, owner, ...}"),
    ("claim", "the task object {id, status, owner, ...}"),
    ("release", "the task object {id, status, owner, ...}"),
    ("take", "the task object {id, status, owner, ...}"),
    ("update", "the task object {id, status, owner, ...}"),
    (
        "rank",
        "{tasks: [...]}, the ranked tasks in the order named",
    ),
    ("done", "the task object {id, status, owner, ...}"),
    ("note", "the note object {id, task, agent, kind, text, at}"),
    (
        "handoff",
        "the handoff object {agent, now, next, blockers, version, ...}, or null when there is none",
    ),
    (
        "lease",
        "{leases: [...], conflicts: [...], warning?}, or {released: [...]} with `--release` or `lease release`",
    ),
    (
        "leases",
        "a JSON array of active lease objects [{id, agent, task, repo, glob, expires_at, created_at?}]",
    ),
    ("unlease", "{released: [...]}"),
    (
        "ask",
        "the ask object {id, status, question, ..., warning?}",
    ),
    ("asks", "a JSON array of asks"),
    (
        "secrets",
        "a JSON array of pending secret prompt metadata [{request_id, device, agent?, label, reason, fields, url?, sudo_scope?, ttl_secs, status, created_at, expires_at, web_url?}] (never carries secret bytes)",
    ),
    ("withdraw", "the ask object {id, status, question, ...}"),
    ("answer", "the ask object {id, status, question, ...}"),
    ("join", "the board object {slug, title, status, ...}"),
    ("boards", "a JSON array of boards"),
    ("pause", "a JSON array of the boards it paused"),
    ("resume", "a JSON array of the boards it resumed"),
    (
        "usage",
        "the reading {five_hour?, seven_day?, read_at, device}, or null when none",
    ),
    ("board", "see each subcommand's --help"),
    (
        "board create",
        "the board object {slug, title, status, ...}",
    ),
    (
        "board update",
        "the board object {slug, title, status, ...}",
    ),
    ("board delete", "{deleted: slug}"),
    ("device", "see each subcommand's --help"),
    (
        "device wait",
        "{device?, running, limit, slots, free, waited_secs}",
    ),
    ("devices", "a JSON array of devices"),
    ("runs", "a JSON array of runs"),
    (
        "logs",
        "a JSON array of run events (or one event object per line with --follow)",
    ),
    ("steer", "{wake_id, run_id, device}"),
    ("cancel", "{run_id, device, state, wake_id?}"),
    (
        "attach",
        "{run_id, device, local, runner, state, workdir?, branch?, t3_link?, command, commands}",
    ),
    ("admin", "see each subcommand's --help"),
    (
        "admin device-update",
        "the device object {name, role, status, ...}",
    ),
    (
        "admin usage-delete",
        "{provider, account, deleted_anchors, deleted_samples}",
    ),
    (
        "admin replay-schedule",
        "{since, until, days, historical_tasks, historical_runs, baseline, candidate?}",
    ),
    ("approved", "see each subcommand's --help"),
    (
        "approved board",
        "the board object {slug, title, status, ...}",
    ),
    (
        "approved board update",
        "the board object {slug, title, status, ...}",
    ),
    (
        "approved usage",
        "UsageBucket {provider, account, reserve?, reserve_until?, reserve_prev?, ...} for non-legacy buckets, or {reserve, until?, previous?} for legacy anthropic/default",
    ),
    (
        "approved answer",
        "the ask object {id, status, answer, ...}",
    ),
    ("approved take", "the task object {id, status, owner, ...}"),
    (
        "approved accept",
        "the task object {id, status, priority, auto, ...}",
    ),
    (
        "approved expedite",
        "the task object {id, status, expedited, ...}",
    ),
    ("approved drop", "the task object {id, status, ...}"),
    (
        "approved device-drain",
        "the device object {name, role, status, drain, ...}",
    ),
    (
        "approved device-update",
        "the device object {name, role, status, preference, drain, ...}",
    ),
    (
        "log",
        "{events: [{seq, at, actor, board, task, type, payload}], next_since} (see --type for event types and docs/API.md for payloads)",
    ),
    (
        "stats",
        "{days, tasks_created, tasks_done, ..., boards: [...]} (or SchedulerStats with --scheduler)",
    ),
    (
        "holds",
        "{since, holds: [{id, at, board?, task_id?, device?, reason, detail?, conflict_key?, policy_version?}], total, retention_days}",
    ),
    ("errors", "{signatures: [...], since, retention_days}"),
    (
        "health",
        "{generated_at, days, posture, posture_reasons, incidents, server, factory, tokens, hosts, storage, backups, certs, alerts, vault, ci, version_skews, devices, usage_buckets} (or {triggered, failed: [{device, error}]} with --refresh)",
    ),
    (
        "schedules",
        "{generated_at, summary: {total, failing, overdue, running, ok, never_run, disabled, os_hidden}, hosts, jobs: [{job_key, host, source, id, name, category, state, ...}]} (or {job_key, entries: [{id, at, state, exit_code?, duration_ms?, error_summary?, run_count?}]} with --history)",
    ),
    ("snapshot", "{kind, text, seq, at}"),
    ("feedback", "{task, duplicate, reports}"),
    ("resolve", "the task object {id, status, owner, ...}"),
    (
        "report-host",
        "{host, collector, health_pushed, schedule_sources, total_jobs} (or {health, schedules} with --dry-run)",
    ),
    ("host", "see each subcommand's --help"),
    (
        "host info",
        "{kind, device?, available, capabilities: {supports_steer, supports_interrupt, supports_pr_link, supports_worktree_create}}",
    ),
    (
        "host projects",
        "a JSON array of project objects [{id, name, root_path, default_branch?}]",
    ),
    (
        "host sessions",
        "a JSON array of normalized session objects [{session_id, agent_id?, host_kind?, project, cwd?, title, status, updated_at, deep_link?}]",
    ),
    (
        "host launch",
        "{session_id, agent_id?, host_kind?, project?, cwd?, title?, status, deep_link?, device?, reply?}",
    ),
    (
        "host send",
        "{session_id, delivered, status, host_kind?, title?, last_message?, reply?, device?}",
    ),
    (
        "host read",
        "{session_id, agent_id?, host_kind?, status, title, cwd?, branch?, deep_link?, updated_at?, last_message?, messages: [{role, text}], device?}",
    ),
    (
        "host interrupt",
        "{session_id, interrupted, status, title?, host_kind?, device?}",
    ),
    ("pr", "see each subcommand's --help"),
    (
        "pr watch",
        "{pr_url, session_id, status, max_cycles, cycle_count, host_kind?, task_id?, ...}",
    ),
    ("pr unwatch", "{pr_url, stopped, watches: [...]}"),
    (
        "pr list",
        "a JSON array of PR watch objects [{pr_url, session_id, status, cycle_count, max_cycles, pause_reason?, ...}]",
    ),
    (
        "pr poll",
        "{checked, woken, paused, stopped, filtered_bots, errors}",
    ),
    (
        "pr notify",
        "{checked, woken, paused, stopped, filtered_bots, errors}",
    ),
    ("task", "see each subcommand's --help"),
    (
        "task surface",
        "{task, device, host_kind, session_id, agent_id, deep_link?, project?, worktree?, branch?, transcript_path?, ask_id?, note_id?, previous_owner?}",
    ),
];

/// Commands that print no JSON and ignore `--json`, with their subcommands.
const JSON_IGNORED: &[&str] = &[
    "login",
    "mcp",
    "mcp-http",
    "hook",
    "read-thread",
    "install",
    "brief",
    "watch",
    "serve",
    "admin",
];

/// The `--json` help for a command path, such as `board create`.
fn json_help(path: &str) -> Option<String> {
    if let Some((_, shape)) = JSON_SHAPES.iter().find(|(p, _)| *p == path) {
        return Some(format!("Print JSON instead of text: {shape}"));
    }
    let top = path.split(' ').next().unwrap_or(path);
    JSON_IGNORED
        .contains(&top)
        .then(|| "Ignored: this command prints no JSON".to_owned())
}

/// The command line, with each command's `--json` help naming the shape it prints.
pub fn command() -> clap::Command {
    use clap::CommandFactory as _;
    let mut cmd = Cli::command();
    // Copies the global --json into every subcommand, so each copy can get its own help.
    cmd.build();
    describe_json(cmd, "")
}

fn describe_json(mut cmd: clap::Command, path: &str) -> clap::Command {
    let names: Vec<String> = cmd
        .get_subcommands()
        .map(|sub| sub.get_name().to_owned())
        .collect();
    for name in names {
        let path = if path.is_empty() {
            name.clone()
        } else {
            format!("{path} {name}")
        };
        cmd = cmd.mut_subcommand(&name, |sub| {
            let sub = match json_help(&path) {
                // Not `mut_arg`: it moves the arg to the end, which breaks the built key
                // index, so `--help` would parse as `--json`. `mut_args` keeps the order.
                Some(help) => sub.mut_args(|a| {
                    if a.get_id() == "json" {
                        a.help(help.clone())
                    } else {
                        a
                    }
                }),
                None => sub,
            };
            describe_json(sub, &path)
        });
    }
    cmd
}

/// Parses the process arguments like [`Parser::parse`], with [`command`]'s help.
pub fn parse() -> Cli {
    try_parse_from(std::env::args_os()).unwrap_or_else(|err| err.exit())
}

/// Parses an explicit argument vector like [`Parser::try_parse_from`], with [`command`]'s help,
/// `board add --proposal <BOOL>` space-separated normalization, and `board done` positional exit
/// code normalization.
pub fn try_parse_from<I, T>(itr: I) -> std::result::Result<Cli, clap::Error>
where
    I: IntoIterator<Item = T>,
    T: Into<std::ffi::OsString> + Clone,
{
    use clap::FromArgMatches as _;
    let mut cmd = command();
    let args = normalize_add_proposal_args(&cmd, itr.into_iter().map(Into::into).collect());
    let args = normalize_done_check_exit_args(&cmd, args);
    let mut matches = cmd.try_get_matches_from_mut(args)?;
    Cli::from_arg_matches_mut(&mut matches).map_err(|err| err.format(&mut command()))
}

fn value_taking_flags(
    cmd: &clap::Command,
) -> (
    std::collections::HashSet<String>,
    std::collections::HashSet<char>,
) {
    let mut longs = std::collections::HashSet::new();
    let mut shorts = std::collections::HashSet::new();
    for arg in cmd.get_arguments() {
        if !arg.get_action().takes_values() || arg.is_require_equals_set() {
            continue;
        }
        if let Some(long) = arg.get_long() {
            longs.insert(long.to_owned());
        }
        if let Some(aliases) = arg.get_all_aliases() {
            longs.extend(aliases.into_iter().map(str::to_owned));
        }
        if let Some(short) = arg.get_short() {
            shorts.insert(short);
        }
        if let Some(aliases) = arg.get_all_short_aliases() {
            shorts.extend(aliases);
        }
    }
    (longs, shorts)
}

fn short_consumes_next(rest: &str, shorts: &std::collections::HashSet<char>) -> bool {
    let mut chars = rest.chars();
    while let Some(c) = chars.next() {
        if shorts.contains(&c) {
            return chars.next().is_none();
        }
    }
    false
}

fn find_subcommand_index(
    cmd: &clap::Command,
    args: &[std::ffi::OsString],
    target: &str,
) -> Option<usize> {
    let (root_longs, root_shorts) = value_taking_flags(cmd);
    let mut i = 1;
    while i < args.len() {
        let Some(token) = args[i].to_str() else {
            break;
        };
        if token == "--" {
            break;
        }
        if let Some(rest) = token.strip_prefix("--") {
            if !rest.contains('=') && root_longs.contains(rest) {
                i += 2;
            } else {
                i += 1;
            }
            continue;
        }
        if let Some(rest) = token.strip_prefix('-')
            && !rest.is_empty()
        {
            if short_consumes_next(rest, &root_shorts) {
                i += 2;
            } else {
                i += 1;
            }
            continue;
        }
        return (token == target).then_some(i);
    }
    None
}

/// Rewrites `board add ... --proposal <BOOL>` into `--proposal=<BOOL>` when the token
/// immediately following `--proposal` parses as a `BoolishValueParser` value. Keeps bare
/// `--proposal <TITLE>` working without consuming non-boolean positional titles, and skips
/// tokens after `--` or consumed as values of other options (such as `--body --proposal`).
fn normalize_add_proposal_args(
    cmd: &clap::Command,
    args: Vec<std::ffi::OsString>,
) -> Vec<std::ffi::OsString> {
    let Some(add_idx) = find_subcommand_index(cmd, &args, "add") else {
        return args;
    };
    let Some(add_cmd) = cmd.find_subcommand("add") else {
        return args;
    };
    let (add_longs, add_shorts) = value_taking_flags(add_cmd);
    let boolish = clap::builder::BoolishValueParser::new();

    let mut out = Vec::with_capacity(args.len());
    out.extend_from_slice(&args[..=add_idx]);
    let mut i = add_idx + 1;
    while i < args.len() {
        if args[i] == "--" {
            out.extend_from_slice(&args[i..]);
            break;
        }
        if args[i] == "--proposal"
            && let Some(next) = args.get(i + 1)
            && boolish.parse_ref(add_cmd, None, next).is_ok()
        {
            let mut combined = std::ffi::OsString::from("--proposal=");
            combined.push(next);
            out.push(combined);
            i += 2;
            continue;
        }
        if let Some(token) = args[i].to_str() {
            if let Some(rest) = token.strip_prefix("--") {
                if !rest.contains('=') && add_longs.contains(rest) {
                    out.push(args[i].clone());
                    if let Some(val) = args.get(i + 1) {
                        out.push(val.clone());
                        i += 2;
                    } else {
                        i += 1;
                    }
                    continue;
                }
            } else if let Some(rest) = token.strip_prefix('-')
                && !rest.is_empty()
                && short_consumes_next(rest, &add_shorts)
            {
                out.push(args[i].clone());
                if let Some(val) = args.get(i + 1) {
                    out.push(val.clone());
                    i += 2;
                } else {
                    i += 1;
                }
                continue;
            }
        }
        out.push(args[i].clone());
        i += 1;
    }
    out
}

fn parse_i32_os(arg: &std::ffi::OsStr) -> Option<i32> {
    arg.to_str()?.parse::<i32>().ok()
}

fn is_exit_flag_name(name: &str) -> bool {
    matches!(name, "exit" | "exit-code" | "exit_code")
}

/// Rewrites positional integer exit codes on `board done` into `--exit=<N>` so callers can
/// pass `--check "<cmd>" 0` (or a trailing positional integer for an unpaired `--check`) in
/// addition to `--check "<cmd>" --exit 0`. Leaves tokens after `--`, values consumed by other
/// options, and positionals when every `--check` already has an `--exit` untouched.
fn normalize_done_check_exit_args(
    cmd: &clap::Command,
    args: Vec<std::ffi::OsString>,
) -> Vec<std::ffi::OsString> {
    let Some(done_idx) = find_subcommand_index(cmd, &args, "done") else {
        return args;
    };
    let Some(done_cmd) = cmd.find_subcommand("done") else {
        return args;
    };
    let (done_longs, done_shorts) = value_taking_flags(done_cmd);

    let mut out = Vec::with_capacity(args.len());
    out.extend_from_slice(&args[..=done_idx]);

    let mut check_count = 0usize;
    let mut exit_count = 0usize;
    let mut positional_int_indices = Vec::new();

    let mut i = done_idx + 1;
    while i < args.len() {
        if args[i] == "--" {
            out.extend_from_slice(&args[i..]);
            break;
        }
        if let Some(token) = args[i].to_str() {
            if let Some(rest) = token.strip_prefix("--") {
                let flag_name = rest.split_once('=').map_or(rest, |(name, _)| name);
                let has_equals = rest.contains('=');
                if flag_name == "check" {
                    out.push(args[i].clone());
                    let has_value = if has_equals {
                        i += 1;
                        true
                    } else if let Some(val) = args.get(i + 1) {
                        out.push(val.clone());
                        i += 2;
                        true
                    } else {
                        i += 1;
                        false
                    };
                    if has_value {
                        check_count += 1;
                        if let Some(next) = args.get(i)
                            && next != "--"
                            && parse_i32_os(next).is_some()
                        {
                            let mut combined = std::ffi::OsString::from("--exit=");
                            combined.push(next);
                            out.push(combined);
                            exit_count += 1;
                            i += 1;
                        }
                    }
                    continue;
                }
                if is_exit_flag_name(flag_name) {
                    out.push(args[i].clone());
                    if has_equals {
                        exit_count += 1;
                        i += 1;
                    } else if let Some(val) = args.get(i + 1) {
                        out.push(val.clone());
                        exit_count += 1;
                        i += 2;
                    } else {
                        i += 1;
                    }
                    continue;
                }
                if !has_equals && done_longs.contains(flag_name) {
                    out.push(args[i].clone());
                    if let Some(val) = args.get(i + 1) {
                        out.push(val.clone());
                        i += 2;
                    } else {
                        i += 1;
                    }
                    continue;
                }
                out.push(args[i].clone());
                i += 1;
                continue;
            }
            if parse_i32_os(&args[i]).is_some() {
                positional_int_indices.push(out.len());
                out.push(args[i].clone());
                i += 1;
                continue;
            }
            if let Some(rest) = token.strip_prefix('-')
                && !rest.is_empty()
            {
                out.push(args[i].clone());
                if short_consumes_next(rest, &done_shorts)
                    && let Some(val) = args.get(i + 1)
                {
                    out.push(val.clone());
                    i += 2;
                } else {
                    i += 1;
                }
                continue;
            }
        }
        out.push(args[i].clone());
        i += 1;
    }

    for idx in positional_int_indices {
        if exit_count >= check_count {
            break;
        }
        let mut combined = std::ffi::OsString::from("--exit=");
        combined.push(&out[idx]);
        out[idx] = combined;
        exit_count += 1;
    }

    out
}

#[derive(Debug, Subcommand)]
pub enum Command {
    /// Store the server URL and device name; reads the device token from stdin.
    Login {
        #[arg(long)]
        server: String,
        #[arg(long)]
        device: DeviceName,
    },
    /// Who you are, and where the board for this repo stands.
    Status {
        /// Board slug, or "all" to list every board.
        #[arg(long)]
        board: Option<BoardSlug>,
        /// Every agent of the last 7 days, including stale idle and older ended ones.
        #[arg(long)]
        detailed: bool,
    },
    /// List tasks.
    #[command(visible_alias = "list")]
    Ls(LsArgs),
    /// Show a task with its evidence, every finding and decision note, and the latest plain
    /// notes (--detailed for all and the history).
    /// With several ids, shows each task in a compact form in one call: state, evidence,
    /// text, findings and decisions (at most 20; --detailed shows up to 5 ids in full).
    /// The text of one task ends with a number: pass it as --since when you read the task
    /// again, to see only what changed.
    Show {
        #[arg(required = true)]
        ids: Vec<TaskId>,
        /// Optional board check: task ids already carry their board, so this is refused only
        /// when it does not match a task id's board.
        #[arg(long)]
        board: Option<BoardSlug>,
        /// Show all notes and full history (up to 5 unique ids; not with --since).
        #[arg(long)]
        detailed: bool,
        /// Only what changed on one task after this: the number the last show ended with,
        /// a time, or a duration back such as 2h.
        #[arg(long)]
        since: Option<String>,
        /// With `--json`, always print `{tasks, not_shown}` even for one id.
        #[arg(long)]
        list: bool,
    },
    /// Add a task.
    Add(AddArgs),
    /// Claim a task: it moves to doing with you as owner. Hold at most your doing limit
    /// (default 1 task in doing at a time): finish, resolve, or park (`review`, `blocked`)
    /// the current doing task before claiming another, and claim one at a time (never batch
    /// or chain claims). Also resumes your own or nobody's task in review or blocked,
    /// clearing a blocked_reason you set, unless an open ask or another's holds it. Pending
    /// proposals (the snapshot's "proposals to review") are not work and cannot be claimed
    /// directly: a reviewer (not the proposer) can accept and claim a single-judge proposal in
    /// one call with `--accept --verdict "<reason>"` (records one accept; proposals needing
    /// two judges must not use it), or write a `verdict:` decision note and set `--auto true`
    /// (`board update <id> --auto true`) first. If the user explicitly approved a proposal in
    /// chat, run `board approved accept <id> --said "<their words>" --claim`.
    Claim {
        id: TaskId,
        /// Optional board check: task ids already carry their board, so this is refused only
        /// when it does not match the task id's board.
        #[arg(long)]
        board: Option<BoardSlug>,
        /// Accept a pending proposal and claim it in one transaction (non-proposers only;
        /// requires --verdict; records one accept, so proposals needing two judges must not
        /// use it).
        #[arg(long, requires = "verdict")]
        accept: bool,
        /// Verdict reasoning for --accept (stored as a `verdict: accept` decision note).
        #[arg(long, requires = "accept", allow_hyphen_values = true)]
        verdict: Option<String>,
        /// User-token-only override: allow this one claim to pass over the board's
        /// `parallel_tasks` / pace limit or paused state.
        #[arg(long)]
        override_limit: bool,
    },
    /// Release a task you own back to open. First add a note that says which steps are
    /// done, and file what is not in the task (follow-up tasks, proposals).
    Release {
        id: TaskId,
        /// Optional board check: task ids already carry their board, so this is refused only
        /// when it does not match the task id's board.
        #[arg(long)]
        board: Option<BoardSlug>,
    },
    /// Take a task whose owner is stale, whose owner's session ended when you created
    /// the task, or whose owner's session is idle or ended when you delegated that owner.
    Take {
        id: TaskId,
        /// Optional board check: task ids already carry their board, so this is refused only
        /// when it does not match the task id's board.
        #[arg(long)]
        board: Option<BoardSlug>,
    },
    /// Change a task's fields or status.
    Update(UpdateArgs),
    /// Order tasks inside their priority levels: the tasks named start in this order, each
    /// before the unranked tasks of its level. One board per call, at most 500 tasks.
    Rank {
        /// Task ids, first to start first.
        #[arg(required = true)]
        ids: Vec<TaskId>,
        /// Optional board check: task ids already carry their board, so this is refused only
        /// when it does not match a task id's board.
        #[arg(long)]
        board: Option<BoardSlug>,
        /// Clear the rank of every task of the board that is not named.
        #[arg(long)]
        clear_others: bool,
    },
    #[command(about = format!(
        "Mark a task done with evidence (1-{EVIDENCE_ITEMS_MAX} items total across --check, \
         --commit, --pr and --artifact), only when every acceptance check passes; file what \
         remains first (sub-tasks, proposals)."
    ))]
    Done(DoneArgs),
    /// Add a note to a task.
    Note {
        id: TaskId,
        #[arg(help = at_most(
            &format!(
                "The note: cite evidence. Split longer text across notes, \
                 or put it in the task body or task_done evidence. Aim for about {NOTE_AIM_CHARS} characters"
            ),
            limits().note_chars,
        ))]
        text: String,
        /// Optional board check: task ids already carry their board, so this is refused only
        /// when it does not match the task id's board.
        #[arg(long)]
        board: Option<BoardSlug>,
        /// Ignored: task ids already carry their board, so notes do not depend on a checkout
        /// directory.
        #[arg(long)]
        dir: Option<std::path::PathBuf>,
        #[arg(long, default_value = "note", value_parser = enum_arg_hiding::<NoteKind>(&["feedback"]))]
        kind: NoteKind,
    },
    /// Show your handoff, or replace it with --now and --next. Handoffs are per-agent, not
    /// per-board or per-task.
    Handoff {
        /// Ignored optional `set` alias and/or task id; validated by `parse_handoff_args` so
        /// `board handoff set [TASK] --now ... --next ...` works and invalid or extra positionals
        /// report a clear per-agent handoff error.
        #[arg(value_name = "ARGS", hide = true)]
        args: Vec<String>,
        /// Ignored: handoffs are per-agent, not per-board.
        #[arg(long, hide = true)]
        board: Option<BoardSlug>,
        #[arg(long, requires = "next", allow_hyphen_values = true, help = at_most(
            &format!("Where the work stands. Aim for about {HANDOFF_NOW_AIM_CHARS} characters"),
            limits().handoff_now_max(),
        ))]
        now: Option<String>,
        #[arg(long, requires = "now", allow_hyphen_values = true, help = at_most(
            &format!("The first concrete action. Aim for about {HANDOFF_FIELD_AIM_CHARS} characters"),
            limits().handoff_field_chars,
        ))]
        next: Option<String>,
        #[arg(long, default_value = "", allow_hyphen_values = true, help = at_most(
            &format!("What blocks you, if anything. Aim for about {HANDOFF_FIELD_AIM_CHARS} characters"),
            limits().handoff_field_chars,
        ))]
        blockers: String,
        /// Show another agent's handoff.
        #[arg(long, conflicts_with = "now")]
        of: Option<board_proto::AgentId>,
    },
    /// Lease files (globs relative to the repo root) to warn peers, or release your own
    /// leases with `board lease release <id|glob>...` or `--release` (same as `board unlease`).
    #[command(visible_alias = "lease-paths")]
    Lease {
        #[arg(required_unless_present = "release")]
        globs: Vec<String>,
        /// Check that the checkout or task belongs to this board, or resolve its sole repo
        /// when outside a git checkout.
        #[arg(long, conflicts_with = "release")]
        board: Option<BoardSlug>,
        /// The task the work is for; infers the target repo from the task (or its sole board
        /// repo) when not in that checkout, and ends the leases when the task moves to done,
        /// dropped or open.
        #[arg(long, conflicts_with = "release")]
        task: Option<TaskId>,
        /// Directory in the git checkout to lease in (overrides `--task` repo inference, or
        /// disambiguates a glob on `release` / `--release`); defaults to the current checkout.
        #[arg(long)]
        dir: Option<std::path::PathBuf>,
        #[arg(long, conflicts_with = "release")]
        ttl_secs: Option<u32>,
        /// Release your own active lease(s) by id (e.g. 42 or #42) or glob (also
        /// `board lease release <id|glob>...` or `board unlease <id|glob>...`).
        #[arg(
            long,
            num_args = 1..,
            value_name = "ID_OR_GLOB",
            conflicts_with_all = ["globs", "board", "task", "ttl_secs", "force"]
        )]
        release: Vec<String>,
        /// Allow leasing a glob that looks like a subcommand word (e.g. `list`, `release`)
        /// even when no matching path exists in the checkout.
        #[arg(long)]
        force: bool,
    },
    /// List active file leases, with holder, task, glob and expiry.
    Leases {
        /// Filter to leases on this board (by its repos or tasks).
        #[arg(long)]
        board: Option<BoardSlug>,
        /// Only leases held by you.
        #[arg(long)]
        mine: bool,
        /// Filter to leases naming this task.
        #[arg(long)]
        task: Option<TaskId>,
        /// Filter to leases in this repository (URL or key such as github.com/owner/name or local://<name>).
        #[arg(long)]
        repo: Option<String>,
    },
    /// Release one or more of your own active leases by id (e.g. 42 or #42) or glob.
    Unlease {
        #[arg(required = true, value_name = "ID_OR_GLOB")]
        targets: Vec<String>,
        /// Checkout directory to disambiguate a glob held in multiple repos; defaults to cwd.
        #[arg(long)]
        dir: Option<std::path::PathBuf>,
    },
    /// Ask the user for a decision or an action.
    Ask {
        #[arg(help = at_most(
            "The question; it stands alone. Put background in the task body and name the task",
            limits().question_chars,
        ))]
        question: String,
        /// Board slug (default: task's board or this checkout's board; a repo with no
        /// remote must pass `--board` unless an active board lists its `local://<name>` key).
        #[arg(long)]
        board: Option<BoardSlug>,
        #[arg(long)]
        task: Option<TaskId>,
        #[arg(long, default_value = "decision", value_parser = enum_arg::<AskKind>())]
        kind: AskKind,
        #[arg(long = "option", allow_hyphen_values = true, help = at_most(
            "A suggested answer, recommended first; repeat for more",
            ASK_OPTION_CHARS_MAX,
        ))]
        options: Vec<String>,
        /// Attach a change to the board: the server puts the option that applies it first
        /// and applies it when the user picks that option, so no step of yours follows.
        /// For the settings only the user may raise: how many tasks run at once (1 to 4).
        #[arg(long, value_parser = clap::value_parser!(u32).range(1..=i64::from(board_proto::PARALLEL_TASKS_MAX)))]
        set_parallel_tasks: Option<u32>,
        /// Attach a change to the board's usage stop percent (1 to 100), applied as above.
        #[arg(long, value_parser = clap::value_parser!(u32).range(1..=100))]
        set_usage_stop_at: Option<u32>,
        /// Attach a change to whether the board is temporary, applied as above.
        #[arg(long, value_parser = clap::builder::BoolishValueParser::new())]
        set_temporary: Option<bool>,
        /// Attach a change to whether the board is exempt from the account weekly usage
        /// reserve hard hold and weekly pace throttling, applied as above.
        #[arg(long, value_parser = clap::builder::BoolishValueParser::new())]
        set_reserve_exempt: Option<bool>,
        /// Attach a server-applied drop to `--task`: the server puts `Apply: drop <task>`
        /// first and drops the task atomically when the user picks that option (including
        /// `origin=user` tasks), so no step of yours follows.
        #[arg(
            long,
            requires = "task",
            conflicts_with_all = [
                "set_parallel_tasks",
                "set_usage_stop_at",
                "set_temporary",
                "set_reserve_exempt",
            ]
        )]
        drop: bool,
        /// Optional reason recorded as a decision note and on the drop event when `--drop`
        /// is approved.
        #[arg(long, requires = "drop", allow_hyphen_values = true, help = at_most(
            "Why the task should be dropped (recorded when approved)",
            limits().note_chars,
        ))]
        drop_reason: Option<String>,
    },
    /// List asks, the newest when more match than the limit.
    Asks {
        /// open, answered, withdrawn or all.
        #[arg(long, default_value = "open")]
        status: String,
        #[arg(long)]
        board: Option<BoardSlug>,
        /// The most asks to list, the newest. Default: every open ask, or 50 of another
        /// status; --json then holds the same cut list.
        #[arg(long, value_parser = clap::value_parser!(u32).range(1..).map(|n| n as usize))]
        limit: Option<usize>,
    },
    /// List active pending ephemeral secret requests (metadata only, user tokens only).
    Secrets,
    /// Withdraw an open ask you made, such as a duplicate or one you no longer need.
    Withdraw { id: i64 },
    /// Answer an ask (user tokens only).
    #[command(group(clap::ArgGroup::new("answer_value").required(true)))]
    Answer {
        id: i64,
        #[arg(
            value_name = "ANSWER",
            group = "answer_value",
            help = at_most("The answer (same as --answer)", limits().question_chars)
        )]
        answer_pos: Option<String>,
        #[arg(
            long = "answer",
            value_name = "ANSWER",
            group = "answer_value",
            allow_hyphen_values = true,
            help = at_most(
                "The answer (same as positional <ANSWER>)",
                limits().question_chars,
            )
        )]
        answer: Option<String>,
    },
    /// Apply a change the user approved in their own words, with the user's login on this
    /// device. Use it only after the user approved this exact change; otherwise ask them
    /// (`board ask --set-...`). The event log records who ran it and the words quoted.
    #[command(subcommand)]
    Approved(ApprovedCommand),
    /// Join a board (default: the one for this repo; a repo with no remote must pass
    /// `BOARD` unless an active board lists its `local://<name>` key).
    Join { board: Option<BoardSlug> },
    /// List boards.
    Boards {
        /// Only the boards that cover this repository: its URL, or its key such as
        /// github.com/owner/name or local://<name>.
        #[arg(long)]
        repo: Option<String>,
    },
    /// Pause all your work: every active board, or only those named. The workers
    /// and judges the daemon started and the agents on their tasks stop at their next hook, and
    /// the daemon starts nothing on them. `board resume` undoes it. The feedback board always
    /// stays active: the server keeps it so, and the output lists it as kept active.
    Pause {
        /// Boards to pause. Default: every active board.
        boards: Vec<BoardSlug>,
    },
    /// Resume every paused board, or only those named; the daemon dispatches them again.
    Resume {
        /// Boards to resume. Default: every paused board.
        boards: Vec<BoardSlug>,
    },
    /// Show the account's latest usage reading, which daemons report, the boards it stops
    /// from starting new work (`board board update --usage-stop-at`) and the weekly pace.
    Usage {
        /// Keep this weekly percent for your own use and pace board work to the rest
        /// (0 to below 100), or `off`. Only the user may lower it or turn it off.
        #[arg(long, value_parser = parse_reserve)]
        reserve: Option<Reserve>,
        /// Revert the reserve to its earlier value at this time (RFC 3339, YYYY-MM-DD, or
        /// duration ahead such as 2h or 1d). Requires `--reserve`.
        #[arg(long, requires = "reserve", conflicts_with = "until_reset")]
        until: Option<String>,
        /// Revert the reserve at the current usage reading's reset time. Requires `--reserve`.
        #[arg(long, requires = "reserve", conflicts_with = "until")]
        until_reset: bool,
    },
    /// Create or change a board.
    #[command(subcommand)]
    Board(BoardCommand),
    /// Device-level turn limit commands.
    #[command(subcommand)]
    Device(DeviceCommand),
    /// Layer-3-agnostic interactive host commands (local or remote via --device).
    Host(crate::host_cli::HostArgs),
    /// Layer-4 PR watch reactor commands (`watch`, `unwatch`, `list`, `poll`, `notify`).
    Pr(crate::pr_cli::PrArgs),
    /// Task lifecycle helpers (`surface`).
    #[command(subcommand)]
    Task(crate::task_surface::TaskCommand),
    /// List active devices in the fleet registry with live status, capacity, role, and taints.
    Devices,
    /// List unified runs (managed and interactive) across all devices.
    Runs(RunsArgs),
    /// Show structured live events for a run, or follow them live with -f/--follow.
    Logs(LogsArgs),
    /// Send a steering message to an active run via its owning device's sticky queue.
    Steer {
        /// Run id to steer.
        id: RunId,
        #[arg(help = at_most("Steering message to deliver to the run", RUN_STEER_MESSAGE_CHARS_MAX))]
        message: String,
    },
    /// Request cancellation of a queued or active run.
    Cancel {
        /// Run id to cancel.
        id: RunId,
        #[arg(long, allow_hyphen_values = true, help = at_most("Why the run is being cancelled", RUN_CANCEL_REASON_CHARS_MAX))]
        reason: Option<String>,
    },
    /// Attach to a local run (worktree/T3/tmux/shell) or print SSH and checkout commands for a remote run.
    Attach {
        /// Run id to attach to.
        id: RunId,
        /// Print the resolved attach commands without opening a shell, tmux, or browser link.
        #[arg(long)]
        dry_run: bool,
    },
    /// Show the event log (most recent events by default; oldest-first from `--since`).
    Log {
        /// Only events for this board (omit for events across all boards).
        #[arg(long)]
        board: Option<BoardSlug>,
        /// Only events from this point: an event sequence number (`next_since` from an earlier
        /// page or the snapshot's `seq`), an RFC 3339 time, a date (`YYYY-MM-DD`, UTC), or a
        /// duration back from now (`30m`, `2h`, `14d`). Omit to show the most recent events.
        #[arg(long)]
        since: Option<String>,
        /// Only events of this type; repeat or comma-separate for several (e.g. `board_updated`
        /// for board pause/resume changes).
        #[arg(
            long = "type",
            value_name = "TYPE",
            value_delimiter = ',',
            value_parser = enum_arg_excluding::<EventType>(&["unknown"]),
        )]
        types: Vec<EventType>,
        /// Maximum number of events to return (`GET /v1/events` caps each request at 1000;
        /// larger limits page automatically through `next_since` or `before`).
        #[arg(long, default_value_t = 50)]
        limit: u32,
    },
    /// Feedback-loop counts (or scheduler telemetry with --scheduler) for the last N days.
    /// Without --scheduler, per-board counts are printed one line per board and in the JSON
    /// `boards` field (`board stats --json`).
    Stats {
        /// Days to count back from now, 1 to 365.
        #[arg(long, default_value_t = 7, value_parser = clap::value_parser!(u32).range(1..=365))]
        days: u32,
        /// Show quantitative scheduler telemetry from GET /v1/stats/scheduler.
        #[arg(long)]
        scheduler: bool,
        /// Limit scheduler telemetry to one board (requires --scheduler; without --scheduler,
        /// per-board counts are in the per-board lines and JSON `boards` field).
        #[arg(long, requires = "scheduler")]
        board: Option<BoardSlug>,
        /// Limit scheduler telemetry to one policy_version cohort (requires --scheduler).
        #[arg(long, requires = "scheduler")]
        policy_version: Option<String>,
    },
    /// Show recent scheduler holds (GET /v1/scheduler/holds), newest first.
    Holds {
        /// Only holds for this board (omit for holds across all boards).
        #[arg(long)]
        board: Option<BoardSlug>,
        /// Only holds for this task.
        #[arg(long)]
        task: Option<TaskId>,
        /// Only holds recorded by this device.
        #[arg(long)]
        device: Option<DeviceName>,
        /// Only holds with this reason (e.g. quota, capacity, conflict_key, requires, load_spread, tier_yield).
        #[arg(
            long,
            value_parser = enum_arg_excluding::<board_proto::DispatchHoldReason>(&["unknown"]),
        )]
        reason: Option<board_proto::DispatchHoldReason>,
        /// Only holds recorded under this scheduler policy version.
        #[arg(long)]
        policy_version: Option<String>,
        /// From when: an RFC 3339 time, a date (YYYY-MM-DD) or a duration back from now
        /// (30m, 12h, 7d). Default: last 24h.
        #[arg(long)]
        since: Option<String>,
        /// Maximum number of holds to list, 1 to 500.
        #[arg(
            long,
            default_value_t = board_proto::SCHEDULER_HOLDS_LIMIT_DEFAULT,
            value_parser = clap::value_parser!(u32).range(1..=i64::from(board_proto::SCHEDULER_HOLDS_LIMIT_MAX))
        )]
        limit: u32,
    },
    /// API errors the server recorded, one line per signature, most first. Counts errors
    /// under the signal threshold, such as those since a fix deployed.
    Errors {
        /// From when: an RFC 3339 time, a date (YYYY-MM-DD) or a duration back from now
        /// (30m, 12h, 14d). Default: the server's signal window (signal_window_days).
        #[arg(long)]
        since: Option<String>,
        /// Only this error code, such as invalid.
        #[arg(long, value_parser = enum_arg::<board_proto::ErrorCode>())]
        code: Option<board_proto::ErrorCode>,
        /// Only this route, such as "POST /v1/tasks/{id}/notes".
        #[arg(long)]
        route: Option<String>,
        /// Only messages that contain this text, ignoring case.
        #[arg(long, allow_hyphen_values = true)]
        grep: Option<String>,
        /// Most signatures to list, 1 to 1000.
        #[arg(
            long,
            default_value_t = board_proto::ERRORS_LIMIT_DEFAULT,
            value_parser = clap::value_parser!(u32).range(1..=i64::from(board_proto::ERRORS_LIMIT_MAX))
        )]
        limit: u32,
    },
    /// Fleet health overview (GET /v1/health/overview) or live host refresh (POST /v1/health/refresh
    /// with --refresh).
    Health(HealthArgs),
    /// Cross-machine scheduled jobs (GET /v1/schedules) or one job's run history
    /// (GET /v1/schedules/{job_key}/history with --history).
    Schedules(SchedulesArgs),
    /// Print your board snapshot.
    Snapshot {
        #[arg(long, default_value = "full", value_parser = enum_arg::<SnapshotKind>())]
        kind: SnapshotKind,
        #[arg(long, default_value = "lines", value_parser = enum_arg::<SnapshotFormat>())]
        format: SnapshotFormat,
        /// Only changes after this event sequence number (the `seq` from an earlier snapshot
        /// header, used with `--kind delta`).
        #[arg(long)]
        since: Option<i64>,
        /// Board slug to snapshot instead of your default board.
        #[arg(long)]
        board: Option<BoardSlug>,
    },
    /// Report something in a setup that cost a step: the server files a feedback item, or
    /// adds the report to the live one with the same signature.
    Feedback {
        #[arg(long, help = at_most(
            "The setup it is about, such as board, skills:rust or t3 (default: other)",
            FEEDBACK_ABOUT_MAX,
        ))]
        about: Option<String>,
        /// What you were doing.
        #[arg(long, value_parser = enum_arg_excluding::<FeedbackActivity>(&["unknown"]))]
        activity: Option<FeedbackActivity>,
        /// Default agent; signal is the server's own.
        #[arg(long, value_parser = enum_arg_hiding::<FeedbackSource>(&["signal"]))]
        source: Option<FeedbackSource>,
        #[arg(long, help = at_most(
            "Reports with equal signatures are one item (default: from about and the title)",
            FEEDBACK_SIGNATURE_MAX,
        ))]
        signature: Option<String>,
        #[arg(help = at_most("The first line becomes the title", limits().body_chars))]
        text: String,
    },
    /// Resolve a feedback item you own or an open one nobody owns, or re-resolve a done routed/duplicate/declined item in one call.
    #[command(group(clap::ArgGroup::new("resolution").required(true)))]
    Resolve {
        id: TaskId,
        /// Optional board check: task ids already carry their board, so this is refused only
        /// when it does not match the task id's board.
        #[arg(long)]
        board: Option<BoardSlug>,
        /// A task now does the work.
        #[arg(long, group = "resolution", value_name = "TASK")]
        routed: Option<TaskId>,
        /// The same as an earlier item, which takes later reports.
        #[arg(long, group = "resolution", value_name = "TASK")]
        duplicate: Option<TaskId>,
        #[arg(long, group = "resolution", value_name = "REASON", allow_hyphen_values = true, help = at_most(
            "Handed on outside the board: say where",
            RESOLUTION_REASON_CHARS_MAX,
        ))]
        forwarded: Option<String>,
        #[arg(long, group = "resolution", value_name = "REASON", allow_hyphen_values = true, help = at_most(
            "Not acted on: say why",
            RESOLUTION_REASON_CHARS_MAX,
        ))]
        declined: Option<String>,
        #[arg(long, group = "resolution", value_name = "WHAT CHANGED", allow_hyphen_values = true, help = at_most(
            "You fixed the cause yourself: say what changed",
            RESOLUTION_REASON_CHARS_MAX,
        ))]
        fixed: Option<String>,
    },
    /// Run the MCP server on stdio.
    Mcp,
    /// Run the remote Streamable HTTP fleet-ops MCP + OAuth 2.1 gateway.
    McpHttp {
        /// Gateway configuration (TOML; see docs/DEPLOY.md).
        #[arg(long, env = "BOARD_MCP_HTTP_CONFIG")]
        config: std::path::PathBuf,
    },
    /// Handle a Claude Code or Codex hook event (reads its JSON from stdin).
    Hook {
        /// The event, such as post-tool-use or PostToolUse. An event this version does
        /// not know is ignored: exit code 2 would block the tool call on some events.
        event: String,
        #[arg(long, value_enum)]
        runtime: RuntimeArg,
    },
    /// Read a T3 thread's title, link and parent for a session's later hooks. The hooks
    /// start it when T3 answers too slowly for them.
    #[command(hide = true)]
    ReadThread {
        #[arg(long, value_enum)]
        runtime: RuntimeArg,
        session: String,
        thread: String,
    },
    /// Print or write runtime and service configuration.
    #[command(subcommand)]
    Install(crate::install::InstallCommand),
    /// Print the brief the daemon starts a worker or a judge of the board with.
    #[command(group(clap::ArgGroup::new("board_target").required(true)))]
    Brief {
        /// Board slug (same as `--board`).
        #[arg(value_name = "BOARD", group = "board_target")]
        board_pos: Option<BoardSlug>,
        /// Board slug (same as the positional `<BOARD>`).
        #[arg(long = "board", value_name = "BOARD", group = "board_target")]
        board: Option<BoardSlug>,
        /// Which brief: a worker's, or a judge's.
        #[arg(long, value_enum)]
        kind: BriefKind,
        /// The task the brief is for: exactly one for a worker, at least one for a review,
        /// verdict or triage judge, optionally one (the last finished task) for a goal judge,
        /// none for curate. Repeat it for more.
        #[arg(long = "task")]
        tasks: Vec<TaskId>,
    },
    /// Run the device daemon: dispatch (workers, judges, merges) and wake-ups.
    Watch {
        /// Run one reconcile pass and exit.
        #[arg(long)]
        once: bool,
    },
    /// Collect and report this host's health telemetry and scheduled jobs (`[telemetry]` and `[schedules]`).
    ReportHost {
        /// Optional standalone TOML config file (defaults to `$BOARD_HOME/config.toml`).
        #[arg(long)]
        config: Option<std::path::PathBuf>,
        /// Override the host/device name reported to the server.
        #[arg(long)]
        host: Option<DeviceName>,
        /// Collect locally and print the JSON payload without calling the server.
        #[arg(long)]
        dry_run: bool,
    },
    /// Run the board server (on the server host).
    Serve {
        /// Server configuration (TOML; see docs/DEPLOY.md).
        #[arg(long, env = "BOARD_SERVER_CONFIG")]
        config: std::path::PathBuf,
    },
    /// Server administration on the server host, against the database file.
    #[command(subcommand)]
    Admin(AdminCommand),
}

/// Help for a text argument, with the server's limit.
fn at_most(what: &str, max: usize) -> String {
    format!("{what}. At most {max} characters")
}

/// Parses an enum flag the way the wire format spells it, listing its values in `--help`
/// and in the error for an unknown one.
fn enum_arg<T>() -> impl clap::builder::TypedValueParser<Value = T>
where
    T: serde::de::DeserializeOwned + Clone + Send + Sync + 'static,
{
    enum_arg_hiding(&[])
}

/// [`enum_arg`] that accepts but does not list the `hidden` values, which are kept only
/// for older callers.
fn enum_arg_hiding<T>(hidden: &[&str]) -> impl clap::builder::TypedValueParser<Value = T>
where
    T: serde::de::DeserializeOwned + Clone + Send + Sync + 'static,
{
    let values = ops::enum_values::<T>();
    // Holds for unit-variant enums with derived `Deserialize`; the CLI test builds every
    // command, so a flag of another kind of type fails there.
    debug_assert!(
        !values.is_empty() && values.iter().all(|v| parse_enum::<T>(v).is_ok()),
        "{} is not a unit-variant enum with derived Deserialize",
        std::any::type_name::<T>()
    );
    let values = values
        .iter()
        .map(|value| clap::builder::PossibleValue::new(*value).hide(hidden.contains(value)));
    clap::builder::PossibleValuesParser::new(values)
        .map(|value| parse_enum::<T>(&value).expect("a listed value parses"))
}

/// [`enum_arg`] that omits `excluded` values completely (used for open enums' `unknown`).
fn enum_arg_excluding<T>(excluded: &[&str]) -> impl clap::builder::TypedValueParser<Value = T>
where
    T: serde::de::DeserializeOwned + Clone + Send + Sync + 'static,
{
    let values: Vec<&str> = ops::enum_values::<T>()
        .iter()
        .copied()
        .filter(|v| !excluded.contains(v))
        .collect();
    debug_assert!(
        !values.is_empty() && values.iter().all(|v| parse_enum::<T>(v).is_ok()),
        "{} is not a unit-variant enum with derived Deserialize",
        std::any::type_name::<T>()
    );
    clap::builder::PossibleValuesParser::new(values)
        .map(|value| parse_enum::<T>(&value).expect("a listed value parses"))
}

/// Parses `--priority`, accepting canonical `p1|p2|p3` as well as numeric aliases `1|2|3`
/// (and uppercase `P1|P2|P3`), while keeping `[possible values: p1, p2, p3]` in help.
fn priority_arg() -> impl clap::builder::TypedValueParser<Value = Priority> {
    clap::builder::PossibleValuesParser::new([
        clap::builder::PossibleValue::new("p1").aliases(["1", "P1"]),
        clap::builder::PossibleValue::new("p2").aliases(["2", "P2"]),
        clap::builder::PossibleValue::new("p3").aliases(["3", "P3"]),
    ])
    .map(|value| match value.as_str() {
        "p1" | "1" | "P1" => Priority::P1,
        "p2" | "2" | "P2" => Priority::P2,
        "p3" | "3" | "P3" => Priority::P3,
        other => {
            unreachable!("PossibleValuesParser only yields listed values or aliases: {other:?}")
        }
    })
}

/// Parses `board ls --status`, accepting stored [`TaskStatus`] values plus `"ready"` as a
/// hidden alias for `--ready` so `[possible values: ...]` lists only stored statuses.
fn ls_status_arg() -> impl clap::builder::TypedValueParser<Value = crate::client::StatusFilterArg> {
    let mut values: Vec<clap::builder::PossibleValue> = ops::enum_values::<TaskStatus>()
        .iter()
        .map(|value| clap::builder::PossibleValue::new(*value))
        .collect();
    values.push(clap::builder::PossibleValue::new("ready").hide(true));
    clap::builder::PossibleValuesParser::new(values).map(|value| {
        if value == "ready" {
            crate::client::StatusFilterArg::Ready
        } else {
            crate::client::StatusFilterArg::Status(
                parse_enum::<TaskStatus>(&value).expect("a listed value parses"),
            )
        }
    })
}

/// Validates optional positional arguments on `board handoff`: an optional leading `set` alias
/// (requiring `--now` and `--next`) and/or an optional ignored `TaskId`, emitting a clear
/// per-agent usage error for missing `--now`/`--next` on `set` or any invalid/extra positionals.
fn parse_handoff_args(args: &[String], has_now_and_next: bool) -> Result<Option<TaskId>> {
    let (used_set, rest) = match args.first() {
        Some(first) if first.eq_ignore_ascii_case("set") => (true, &args[1..]),
        _ => (false, args),
    };

    let task = match rest {
        [] => None,
        [only] => match only.parse::<TaskId>() {
            Ok(task) => Some(task),
            Err(_) => bail!(
                "unexpected positional argument `{only}`: handoffs are per-agent, not per-task; \
                 omit positional arguments and pass `--now <text> --next <text>` to update your \
                 handoff or `--of <agent>` to show another agent's handoff"
            ),
        },
        _ => {
            let extra = rest.join(" ");
            bail!(
                "unexpected positional arguments `{extra}`: handoffs are per-agent, not per-task; \
                 omit positional arguments and pass `--now <text> --next <text>` to update your \
                 handoff or `--of <agent>` to show another agent's handoff"
            );
        }
    };

    if used_set && !has_now_and_next {
        bail!(
            "`board handoff set` requires `--now <text> --next <text>` (handoffs are per-agent, \
             not per-task; omit `set` to show your handoff, or pass `--of <agent>` to show \
             another agent's handoff)"
        );
    }

    Ok(task)
}

/// Bare single-word arguments that look like a mistaken subcommand on `board feedback`.
const FEEDBACK_SUBCOMMAND_WORDS: &[&str] = &[
    "list", "ls", "show", "status", "view", "get", "open", "live", "resolve", "add", "new",
    "create", "help",
];

fn check_feedback_subcommand_guard(
    about: Option<&str>,
    activity: Option<FeedbackActivity>,
    source: Option<FeedbackSource>,
    signature: Option<&str>,
    text: &str,
) -> Result<()> {
    if about.is_some() || activity.is_some() || source.is_some() || signature.is_some() {
        return Ok(());
    }
    let trimmed = text.trim();
    let lower = trimmed.to_ascii_lowercase();
    if !FEEDBACK_SUBCOMMAND_WORDS.contains(&lower.as_str()) {
        return Ok(());
    }
    let hint = match lower.as_str() {
        "show" | "view" | "get" => {
            "to inspect feedback items, run `board ls --board board-feedback` or `board show <id>`"
        }
        "resolve" => {
            "to resolve a feedback item, run `board resolve <id> --routed|--duplicate|--forwarded|--declined|--fixed ...` (or `board ls --board board-feedback` to list them)"
        }
        "add" | "new" | "create" => {
            "to file feedback, pass the description directly: `board feedback --about <setup> \"<what happened>\"` (or `board ls --board board-feedback` to list items)"
        }
        "help" => {
            "run `board feedback --help` for usage, or `board ls --board board-feedback` to list feedback items"
        }
        _ => {
            "to list feedback items, run `board ls --board board-feedback` (add `--live` for open/active items)"
        }
    };
    bail!(
        "`board feedback` files a new feedback report and has no `{trimmed}` subcommand (not sent); \
         {hint}. To intentionally file a report with that text, pass `--about <setup>` or include details."
    );
}

#[derive(Debug, Args)]
pub struct RunsArgs {
    /// Only runs on this board.
    #[arg(long)]
    board: Option<BoardSlug>,
    /// Only runs for this task.
    #[arg(long)]
    task: Option<TaskId>,
    /// Only runs on this device.
    #[arg(long)]
    device: Option<DeviceName>,
    /// Only runs of this kind.
    #[arg(long, value_parser = enum_arg_excluding::<RunKind>(&["unknown"]))]
    kind: Option<RunKind>,
    /// Only runs with this origin (`managed` or `interactive`).
    #[arg(long, value_parser = enum_arg_excluding::<RunOrigin>(&["unknown"]))]
    origin: Option<RunOrigin>,
    /// Only runs in this state.
    #[arg(long, value_parser = enum_arg_excluding::<RunState>(&["unknown"]))]
    state: Option<RunState>,
    /// Only non-terminal active runs (`queued`, `leased`, `starting`, `running`, `waiting_external`).
    #[arg(long)]
    active: bool,
    /// Maximum runs to return (1 to 500).
    #[arg(long, value_parser = clap::value_parser!(u32).range(1..=i64::from(RUNS_LIMIT_MAX)))]
    limit: Option<u32>,
}

#[derive(Debug, Args)]
pub struct LogsArgs {
    /// Run id whose structured events or transcript to read.
    id: RunId,
    /// Tail live events over SSE until Ctrl-C or the run finishes.
    #[arg(short = 'f', long, conflicts_with_all = ["transcript", "entry", "raw"])]
    follow: bool,
    /// Return only events with `seq` strictly greater than this value (paginating forward;
    /// omit to return the newest `--limit` events).
    #[arg(long, conflicts_with_all = ["transcript", "entry", "raw"])]
    after_seq: Option<i64>,
    /// Maximum events to return in non-follow mode (1 to 200; newest events when `--after-seq`
    /// is omitted).
    #[arg(long, value_parser = clap::value_parser!(u32).range(1..=i64::from(RUN_EVENTS_LIMIT_MAX)), conflicts_with_all = ["transcript", "entry", "raw"])]
    limit: Option<u32>,
    /// Read the ACP run transcript coalesced into numbered bounded entries (fetches archived
    /// `transcript_uri` via `[archive] fetch_command` when absent locally).
    #[arg(long)]
    transcript: bool,
    /// Print one coalesced transcript entry (`#N`, 1-based) completely unclipped (implies
    /// `--transcript`).
    #[arg(long, value_name = "N", conflicts_with = "raw")]
    entry: Option<std::num::NonZeroUsize>,
    /// Print the raw JSONL transcript verbatim (implies `--transcript`).
    #[arg(long, conflicts_with = "entry")]
    raw: bool,
}

/// The briefs `board brief` prints.
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum BriefKind {
    Worker,
    Review,
    AfterMerge,
    Verdict,
    Goal,
    Curate,
    Triage,
}

/// Resolves any local repo keys associated with `board` from `config.toml` for offline
/// `[board_deploy_rules]` lookup without contacting the server.
fn brief_repos_for_board(config: &Config, board: &BoardSlug) -> Vec<String> {
    if config.board_deploy_rules.is_empty() {
        return Vec::new();
    }
    let Some(board_path) = config.board_projects.get(board) else {
        return Vec::new();
    };
    let canonical_board = std::fs::canonicalize(board_path).ok();
    let mut repos = Vec::new();
    for (repo_key, proj_path) in &config.projects {
        let same_path = proj_path == board_path
            || canonical_board.as_deref().is_some_and(|canon| {
                std::fs::canonicalize(proj_path).ok().as_deref() == Some(canon)
            });
        if same_path && !repos.iter().any(|r| r == repo_key) {
            repos.push(repo_key.clone());
        }
    }
    if board_path.is_dir()
        && let Some(detected) = crate::identity::RepoInfo::detect(board_path).key
        && !repos.iter().any(|r| {
            r == &detected || board_proto::normalize_repo(r).as_deref() == Some(detected.as_str())
        })
    {
        repos.push(detected);
    }
    repos
}

/// The brief `board brief` prints for `kind` on `board`, or what to pass instead.
fn brief(config: &Config, board: &BoardSlug, kind: BriefKind, tasks: &[TaskId]) -> Result<String> {
    use crate::brief::{
        JudgeKind, append_judge_board_deploy_rules, append_worker_board_deploy_rules, judge_brief,
        worker_brief,
    };
    let repos = brief_repos_for_board(config, board);
    let judge = match kind {
        BriefKind::Worker => {
            let [task] = tasks else {
                bail!("a worker brief is for one task: pass --task <id> once");
            };
            let mut out = worker_brief(board, task, crate::brief::WORKER_CLOSER);
            let rules = config.worker_board_deploy_rules(board, &repos);
            append_worker_board_deploy_rules(&mut out, rules.as_deref());
            return Ok(out);
        }
        BriefKind::Review => JudgeKind::Review,
        BriefKind::AfterMerge => JudgeKind::AfterMerge,
        BriefKind::Verdict => JudgeKind::Verdict,
        BriefKind::Goal => JudgeKind::Goal,
        BriefKind::Curate => JudgeKind::Curate,
        BriefKind::Triage => JudgeKind::Triage,
    };
    if judge == JudgeKind::Goal {
        if tasks.len() > 1 {
            bail!(
                "a goal judge brief names at most one task (the last finished task): pass --task <id> at most once"
            );
        }
        let mut out = judge_brief(judge, board, tasks);
        let rules = config.judge_board_deploy_rules(board, &repos, judge);
        append_judge_board_deploy_rules(&mut out, rules.as_deref());
        return Ok(out);
    }
    if judge.takes_tasks() && tasks.is_empty() {
        bail!(
            "a {} judge brief names its tasks: pass --task <id>, once per task",
            judge.as_str()
        );
    }
    if !judge.takes_tasks() && !tasks.is_empty() {
        bail!(
            "a {} judge brief names no task: leave out --task",
            judge.as_str()
        );
    }
    let mut out = judge_brief(judge, board, tasks);
    let rules = config.judge_board_deploy_rules(board, &repos, judge);
    append_judge_board_deploy_rules(&mut out, rules.as_deref());
    Ok(out)
}

#[derive(Debug, Clone, Copy, ValueEnum)]
pub enum RuntimeArg {
    Claude,
    Codex,
    /// The opencode board plugin, which sends and reads Claude Code's hook JSON.
    Opencode,
    /// Google Antigravity (Gemini 4 Neon) via T3 Code or standalone CLI.
    Antigravity,
}

impl From<RuntimeArg> for board_proto::Runtime {
    fn from(value: RuntimeArg) -> Self {
        match value {
            RuntimeArg::Claude => Self::Claude,
            RuntimeArg::Codex => Self::Codex,
            RuntimeArg::Opencode => Self::Opencode,
            RuntimeArg::Antigravity => Self::Antigravity,
        }
    }
}

#[derive(Debug, Args)]
pub struct LsArgs {
    /// Board slug (same as `--board`).
    #[arg(value_name = "BOARD", conflicts_with = "board")]
    board_pos: Option<BoardSlug>,
    /// Only tasks you own.
    #[arg(long)]
    mine: bool,
    /// Only ready tasks.
    #[arg(long)]
    ready: bool,
    /// Only pending proposals, which wait for another agent's verdict.
    #[arg(long)]
    proposals: bool,
    /// Only tasks on this board (same as positional `[BOARD]`).
    #[arg(long, value_name = "BOARD", conflicts_with = "board_pos")]
    board: Option<BoardSlug>,
    /// List tasks across all boards (the default when no board is named; conflicts with
    /// `--board` and positional `[BOARD]`).
    #[arg(long)]
    all_boards: bool,
    /// Only tasks with one of these statuses (or `ready` as an alias for `--ready`). Accepts
    /// comma-separated lists or repeated flags (`--status open,doing,blocked`); use `--open` to
    /// list all non-closed statuses or `--done` for done tasks.
    #[arg(long, value_delimiter = ',', value_parser = ls_status_arg())]
    status: Vec<crate::client::StatusFilterArg>,
    #[arg(long)]
    owner: Option<board_proto::AgentId>,
    /// Only the direct children of this task.
    #[arg(long)]
    parent: Option<TaskId>,
    /// Leave out the done and dropped tasks.
    #[arg(long, conflicts_with = "status")]
    open: bool,
    /// Only done tasks (shorthand for `--status done`).
    #[arg(long, conflicts_with_all = ["open", "status"])]
    done: bool,
    /// List Icebox (cooled) tasks instead of active ones.
    #[arg(long)]
    icebox: bool,
    /// Only feedback items that still take reports, whatever their status: unresolved and
    /// not closed, declined, or routed to (or a duplicate of) work that is not closed.
    #[arg(long)]
    live: bool,
    /// Only tasks whose id, title, body, acceptance checks or notes hold every one of
    /// these words (uses the first 8 words and drops the rest with a notice; at most 200
    /// characters), in any letter case, best match first: `--search "usage cap"`. When no
    /// task holds every word, lists those with any; pass `--any-word` to include partial
    /// matches even when all-words matches exist.
    /// Use it instead of listing a whole board as JSON to filter it.
    #[arg(long, visible_alias = "grep", allow_hyphen_values = true)]
    search: Option<String>,
    /// With `--search`, list tasks holding any of the search words instead of requiring
    /// every word first.
    #[arg(long, requires = "search")]
    any_word: bool,
    /// Only tasks changed after this point: an event sequence number (the snapshot's
    /// `seq`), an RFC 3339 time, a date, or a duration back from now (`30m`, `12h`, `2d`).
    #[arg(long)]
    since: Option<String>,
    /// Continue a cut list: only the tasks that follow this one in list order.
    #[arg(long)]
    after: Option<TaskId>,
    /// How many tasks to list at most (default 200, at most 1000).
    #[arg(long)]
    limit: Option<u32>,
    /// With `--json`, print only these fields of each task: `--fields id,title,status`.
    /// Use it instead of piping whole tasks to a filter.
    #[arg(long, value_delimiter = ',')]
    fields: Option<Vec<String>>,
    /// Include bodies and acceptance checks.
    #[arg(long)]
    detailed: bool,
}

#[derive(Debug, Args)]
#[command(group(clap::ArgGroup::new("add_title").required(true)))]
pub struct AddArgs {
    #[arg(
        value_name = "TITLE",
        group = "add_title",
        help = at_most(
            &format!(
                "Imperative title, no status or ids; put detail in --body (same as --title). \
                 Aim for about {TITLE_AIM_CHARS} characters"
            ),
            limits().title_chars,
        )
    )]
    title_pos: Option<String>,
    #[arg(
        long = "title",
        value_name = "TITLE",
        group = "add_title",
        allow_hyphen_values = true,
        help = at_most(
            &format!(
                "Imperative title, no status or ids; put detail in --body (same as positional <TITLE>). \
                 Aim for about {TITLE_AIM_CHARS} characters"
            ),
            limits().title_chars,
        )
    )]
    title: Option<String>,
    /// Board slug (default: parent's board, repo's board, or this checkout's board;
    /// a repo with no remote must pass `--board` unless an active board lists its
    /// `local://<name>` key).
    #[arg(long)]
    board: Option<BoardSlug>,
    /// Target repository URL or key; sets task.repo and also resolves the board when --board is omitted.
    #[arg(long)]
    repo: Option<String>,
    #[arg(long, default_value = "", allow_hyphen_values = true, help = at_most(
        &format!("Markdown that stands alone. Aim for about {BODY_AIM_CHARS} characters"),
        limits().body_chars,
    ))]
    body: String,
    #[arg(
        long = "accept",
        visible_alias = "acceptance",
        allow_hyphen_values = true,
        help = at_most(
            "How done is checked: one observable check per line (repeat for more, or join with newlines)",
            limits().body_chars,
        )
    )]
    acceptance: Vec<String>,
    /// Parent task id (same board only; for a task on another board, mention it in --body
    /// or use blockers).
    #[arg(long)]
    parent: Option<TaskId>,
    /// Tasks that must be done first, on any board (comma-separated and/or repeated).
    #[arg(long = "blocker", visible_alias = "blockers")]
    blockers: Vec<String>,
    /// Hard capability predicate a runner device must advertise (e.g. custody:vps-operator);
    /// repeat for more.
    #[arg(long = "requires", value_name = "CAPABILITY")]
    requires: Vec<String>,
    /// Task priority (also accepts 1, 2, 3).
    #[arg(long, value_parser = priority_arg())]
    priority: Option<Priority>,
    /// May the coordinator start it without the user? Default: the board's autopilot. Set
    /// false only when the user must act or decide; waiting on a task is a blocker. Proposals
    /// are always stored not auto until another agent accepts them.
    #[arg(long, value_parser = clap::builder::BoolishValueParser::new())]
    auto: Option<bool>,
    /// Mark as a proposal (`--proposal`, `--proposal true|false`, or `--proposal=true|false`;
    /// bare `--proposal` means `true`, `--no-proposal` means `false`). Proposals are stored with
    /// `auto=false` until accepted; omitted infers `true` when title or body starts with
    /// `Proposal:`.
    #[arg(
        long,
        num_args = 0..=1,
        require_equals = true,
        default_missing_value = "true",
        value_parser = clap::builder::BoolishValueParser::new()
    )]
    proposal: Option<bool>,
    /// Create an ordinary non-proposal task (same as `--proposal false`, even if title or body
    /// starts with `Proposal:`).
    #[arg(long, conflicts_with = "proposal")]
    no_proposal: bool,
    /// Not ready before this date (YYYY-MM-DD, UTC) or RFC 3339 time.
    #[arg(long)]
    not_before: Option<String>,
    /// Park the task waiting for this device to come online via heartbeat (excluded from ready
    /// until that device heartbeats online, or cleared explicitly).
    #[arg(long = "wait-for-device", value_name = "DEVICE")]
    wait_for_device: Option<DeviceName>,
    /// Create it in doing, owned by you, so no other agent starts it first.
    #[arg(long)]
    claim: bool,
    /// Place at "top" (rank 1, shifting existing ranks down) or a whole number inside its priority level.
    #[arg(long)]
    rank: Option<String>,
    /// Place directly before this task inside the same priority level.
    #[arg(long)]
    before: Option<TaskId>,
    /// Place directly after this task inside the same priority level.
    #[arg(long)]
    after: Option<TaskId>,
    /// Task size estimate for WSJF ordering (xs, s, m, l).
    #[arg(long, value_parser = enum_arg_hiding::<board_proto::TaskSize>(&["unknown"]))]
    size: Option<board_proto::TaskSize>,
    /// Task origin (user, agent, feedback). User origin defaults to rank 1 when unranked.
    #[arg(long, value_parser = enum_arg_hiding::<board_proto::TaskOrigin>(&["unknown"]))]
    origin: Option<board_proto::TaskOrigin>,
    /// Fast-lane this task through soft daily usage pace holds (user-only).
    #[arg(long, value_parser = clap::builder::BoolishValueParser::new())]
    expedite: Option<bool>,
}

#[derive(Debug, Args)]
pub struct UpdateArgs {
    id: TaskId,
    /// Optional board check: task ids already carry their board, so this is refused only
    /// when it does not match the task id's board.
    #[arg(long)]
    board: Option<BoardSlug>,
    /// Done goes through `board done`, with evidence; `open` to `doing` uses `board claim`
    /// (`open` to `review` claims for you if claimable); park a waiting `doing` task as
    /// `blocked` with `--blocked-reason` to keep the owner and avoid idle "away" wakes.
    #[arg(long, value_parser = enum_arg_hiding::<TaskStatus>(&["done"]))]
    status: Option<TaskStatus>,
    #[arg(long, allow_hyphen_values = true, help = at_most(
        &format!("New title. Aim for about {TITLE_AIM_CHARS} characters"),
        limits().title_chars,
    ))]
    title: Option<String>,
    #[arg(long, allow_hyphen_values = true, help = at_most(
        &format!("New body. Aim for about {BODY_AIM_CHARS} characters"),
        limits().body_chars,
    ))]
    body: Option<String>,
    #[arg(
        long = "accept",
        visible_alias = "acceptance",
        allow_hyphen_values = true,
        help = at_most(
            "New acceptance checks, one per line (repeat for more, or join with newlines)",
            limits().body_chars,
        )
    )]
    acceptance: Option<Vec<String>>,
    /// Task priority (also accepts 1, 2, 3).
    #[arg(long, value_parser = priority_arg())]
    priority: Option<Priority>,
    /// Replace the task's blockers (comma-separated and/or repeated); an empty value clears them.
    #[arg(long = "blockers", visible_alias = "blocker")]
    blockers: Option<Vec<String>>,
    /// Replace the task's required runner capabilities (e.g. custody:vps-operator);
    /// repeat for more. Pass `--clear-requires` (or `--requires ""`) to clear them.
    #[arg(
        long = "requires",
        value_name = "CAPABILITY",
        conflicts_with = "clear_requires"
    )]
    requires: Vec<String>,
    /// Clear all required runner capabilities from the task.
    #[arg(long, conflicts_with = "requires")]
    clear_requires: bool,
    // With `--status dropped`, why it is dropped, kept as a decision note (required to drop
    // a task whose owner has left, on a board nobody runs); otherwise why it is blocked.
    #[arg(
        long,
        visible_alias = "blocked-reason",
        alias = "blocked_reason",
        allow_hyphen_values = true,
        help = at_most(
            "Why it is blocked, only with --status blocked or on a blocked task (leave it out \
             otherwise), or with --status dropped why it is dropped. Park a doing task waiting \
             on an external event, schedule, or launched top-level t3_thread_launch thread \
             (name its link here) as --status blocked with --blocked-reason: keeps the owner \
             and gets no idle \"away\" wake. A blocked reason blocks other agents from claiming \
             even after blockers complete; use --status open with --blockers if waiting only \
             on blockers",
            limits().note_chars,
        )
    )]
    reason: Option<String>,
    /// May the coordinator start it? Set false only when the user must act or decide, or for
    /// a pending proposal; set a proposal true only on an accept verdict.
    #[arg(long, value_parser = clap::builder::BoolishValueParser::new())]
    auto: Option<bool>,
    /// Not ready before this date (YYYY-MM-DD, UTC) or RFC 3339 time; none clears it.
    #[arg(long)]
    not_before: Option<String>,
    /// Wait for this device to come online via heartbeat (auto-resumes to open/review on
    /// heartbeat online without filing an ask_user); none clears it.
    #[arg(long = "wait-for-device", value_name = "DEVICE|none")]
    wait_for_device: Option<String>,
    /// The task's place inside its priority level, lower first; none clears it. `board rank`
    /// orders many tasks in one call.
    #[arg(long)]
    rank: Option<String>,
    /// Hand the task to this agent id (owner, the board's coordinator or the user only;
    /// also the task's creator once the owner's session ended, or an agent that delegated
    /// the owner once its session is idle or ended).
    #[arg(long)]
    owner: Option<board_proto::AgentId>,
    /// Task size estimate (xs, s, m, l), or none to clear it.
    #[arg(long)]
    size: Option<String>,
    /// Place directly before this task inside the same priority level.
    #[arg(long)]
    before: Option<TaskId>,
    /// Place directly after this task inside the same priority level.
    #[arg(long)]
    after: Option<TaskId>,
    /// Cool an open task into the Icebox (excluded from ready & default lists).
    #[arg(long, conflicts_with = "revive")]
    cool: bool,
    /// Revive an Icebox task back into the active open backlog.
    #[arg(long, conflicts_with = "cool")]
    revive: bool,
    /// Fast-lane this task through soft daily usage pace holds (`true` or `false`; user-only).
    #[arg(long, value_parser = clap::builder::BoolishValueParser::new())]
    expedite: Option<bool>,
    /// Set or clear proposal status (`true` or `false`; clearing an unaccepted proposal requires a user session or a non-proposer `verdict: accept` decision note).
    #[arg(long, value_parser = clap::builder::BoolishValueParser::new())]
    proposal: Option<bool>,
    /// Target repository URL or key (overrides board.repos on multi-repo boards); none clears it.
    #[arg(long)]
    repo: Option<String>,
    /// Move this task under a parent task on the same board; none clears it.
    #[arg(long, value_name = "TASK_ID|none")]
    parent: Option<String>,
    /// Skip the pre-review git checks (`git diff --check` and `git merge-tree --write-tree`
    /// against `origin/<base>`) when setting `--status review`, for non-code or offline edge
    /// cases.
    #[arg(long)]
    skip_git_check: bool,
}

impl LsArgs {
    fn resolved_board(&self) -> Option<BoardSlug> {
        self.board.clone().or_else(|| self.board_pos.clone())
    }
}

impl AddArgs {
    fn resolved_title(&self) -> &str {
        self.title
            .as_deref()
            .or(self.title_pos.as_deref())
            .expect("clap requires <TITLE> or --title")
    }

    fn resolved_acceptance(&self) -> String {
        self.acceptance.join("\n")
    }

    fn parsed_blockers(&self) -> Result<Vec<TaskId>> {
        parse_task_lists(&self.blockers)
    }

    fn effective_proposal(&self) -> Option<bool> {
        if self.no_proposal {
            Some(false)
        } else {
            self.proposal
        }
    }
}

impl UpdateArgs {
    fn resolved_acceptance(&self) -> Option<String> {
        self.acceptance.as_ref().map(|lines| lines.join("\n"))
    }

    fn parsed_blockers(&self) -> Result<Option<Vec<TaskId>>> {
        self.blockers.as_deref().map(parse_task_lists).transpose()
    }
}

#[derive(Debug, Args)]
pub struct DoneArgs {
    id: TaskId,
    #[arg(
        value_name = "SUMMARY",
        conflicts_with = "summary",
        help = at_most(
            &format!(
                "For the user: what changed and what they should know (same as --summary). \
                 Aim for about {SUMMARY_AIM_CHARS} characters"
            ),
            SUMMARY_CHARS_MAX,
        )
    )]
    summary_pos: Option<String>,
    /// Optional board check: task ids already carry their board, so this is refused only
    /// when it does not match the task id's board.
    #[arg(long)]
    board: Option<BoardSlug>,
    /// Ignored: task ids already carry their board, so done does not depend on a checkout
    /// directory.
    #[arg(long)]
    dir: Option<std::path::PathBuf>,
    #[arg(long = "check", help = at_most(
        "A check command that was run; pair each with --exit <code> (or a positional integer exit code right after --check <cmd> <code>)",
        EVIDENCE_VALUE_CHARS_MAX,
    ))]
    checks: Vec<String>,
    /// Exit code of the matching --check (or pass it positionally after `--check <cmd> <code>`).
    #[arg(
        long = "exit",
        visible_alias = "exit-code",
        alias = "exit_code",
        allow_negative_numbers = true
    )]
    exits: Vec<i32>,
    #[arg(long = "commit", help = at_most("A commit SHA", EVIDENCE_VALUE_CHARS_MAX))]
    commits: Vec<String>,
    #[arg(long = "pr", help = at_most("A pull request URL", EVIDENCE_VALUE_CHARS_MAX))]
    prs: Vec<String>,
    #[arg(long = "artifact", help = at_most(
        "An artifact link or path, such as a log",
        EVIDENCE_VALUE_CHARS_MAX,
    ))]
    artifacts: Vec<String>,
    #[arg(
        long,
        visible_alias = "note",
        conflicts_with = "summary_pos",
        allow_hyphen_values = true,
        help = at_most(
            &format!(
                "For the user: what changed and what they should know. Aim for about {SUMMARY_AIM_CHARS} characters"
            ),
            SUMMARY_CHARS_MAX,
        )
    )]
    summary: Option<String>,
    /// Close a task in review whose owner is stale, whose managed worker finished or review
    /// passed, or whose owner has left a board that nobody runs (its session ended, or stopped
    /// without an end), in one step and outside your doing limit. Needs a --pr or a --check.
    #[arg(long)]
    take: bool,
}

impl DoneArgs {
    fn resolved_summary(&self) -> Option<&str> {
        self.summary.as_deref().or(self.summary_pos.as_deref())
    }

    fn check_evidence(&self) -> Result<()> {
        if self.checks.len() != self.exits.len() {
            bail!("pair every --check with an --exit code");
        }
        if self.checks.is_empty()
            && self.commits.is_empty()
            && self.prs.is_empty()
            && self.artifacts.is_empty()
        {
            bail!(
                "done needs evidence: a check with its exit code (--check <cmd> --exit <code>), \
                 a commit (--commit <sha>), a PR (--pr <url>) or an artifact (--artifact <path>). \
                 The summary is for the user, not evidence."
            );
        }
        Ok(())
    }
}

#[derive(Debug, Subcommand)]
pub enum BoardCommand {
    /// Create a board.
    Create {
        slug: BoardSlug,
        #[arg(long, allow_hyphen_values = true, help = at_most("The board's title", limits().title_chars))]
        title: String,
        #[arg(long, default_value = "", allow_hyphen_values = true, help = at_most("What the board is for", limits().body_chars))]
        goal: String,
        /// A repo key such as github.com/owner/repo or local://<name>; repeat for more.
        #[arg(long = "repo")]
        repos: Vec<String>,
        #[arg(long)]
        autopilot: bool,
        /// A device allowed to dispatch the board, in order of preference.
        #[arg(long = "home-device")]
        home_devices: Vec<DeviceName>,
        /// For a test or a one-off: the server closes the board once idle (a day by
        /// default; never while paused) and deletes it later (a week after closing by
        /// default).
        #[arg(long)]
        temporary: bool,
    },
    /// Change a board (also `board board set`).
    #[command(visible_alias = "set")]
    Update {
        slug: BoardSlug,
        #[arg(long, allow_hyphen_values = true, help = at_most("New title", limits().title_chars))]
        title: Option<String>,
        #[arg(long, allow_hyphen_values = true, help = at_most("New goal", limits().body_chars))]
        goal: Option<String>,
        #[arg(long, value_parser = enum_arg::<BoardStatus>())]
        status: Option<BoardStatus>,
        /// Replace the repos; repeat for more.
        #[arg(long = "repo")]
        repos: Option<Vec<String>>,
        #[arg(long, value_parser = clap::builder::BoolishValueParser::new())]
        autopilot: Option<bool>,
        /// Replace the home devices; repeat for more.
        #[arg(long = "home-device")]
        home_devices: Option<Vec<DeviceName>>,
        /// Whether the server closes the board once idle (never while paused) and deletes
        /// it later. Only the user may turn it on for an existing board.
        #[arg(long, value_parser = clap::builder::BoolishValueParser::new())]
        temporary: Option<bool>,
        /// How many tasks the board may have in progress at
        /// once (1 to 4). Only the user may raise it.
        #[arg(long, value_parser = clap::value_parser!(u32).range(1..=i64::from(board_proto::PARALLEL_TASKS_MAX)))]
        parallel_tasks: Option<u32>,
        /// The usage percent (1 to 100) of the 5-hour or weekly window at which the board
        /// starts no new task. Only the user may raise it.
        #[arg(long, value_parser = clap::value_parser!(u32).range(1..=100))]
        usage_stop_at: Option<u32>,
        /// Exempt this board from the account weekly usage reserve hard hold and weekly
        /// pace throttling (its own `usage_stop_at` still applies). Only the user may turn
        /// it on.
        #[arg(long, value_parser = clap::builder::BoolishValueParser::new())]
        reserve_exempt: Option<bool>,
        /// Whether a home device daemon starts automatic verdict judges for pending proposals
        /// when autopilot is off.
        #[arg(long, value_parser = clap::builder::BoolishValueParser::new())]
        verdict_judges: Option<bool>,
        /// Revert `parallel_tasks` / `usage_stop_at` to their earlier values at this time
        /// (RFC 3339, YYYY-MM-DD, or duration ahead such as 2h or 1d).
        #[arg(long, conflicts_with = "until_reset")]
        until: Option<String>,
        /// Revert `parallel_tasks` / `usage_stop_at` at the current usage reading's reset time.
        #[arg(long, conflicts_with = "until")]
        until_reset: bool,
        /// Minimum gap between goal reviews (e.g. 6h, 30m, 3600s, 1d; 1m to 7d), "0" to disable, or "none" to clear.
        #[arg(long)]
        goal_review_every: Option<String>,
        /// Board kind (project or inbox). Inbox boards disable goal review.
        #[arg(long, value_parser = enum_arg_hiding::<board_proto::BoardKind>(&["unknown"]))]
        kind: Option<board_proto::BoardKind>,
        /// Minimum gap between curate judge passes (e.g. 1d, 24h; 1h to 30d), "0" to disable, or "none" to clear.
        #[arg(long)]
        curate_every: Option<String>,
        /// Post-merge deploy handling: auto (default: run after-merge checks/deploy train)
        /// or manual (merge PRs and close tasks immediately; skip per-PR deploys).
        #[arg(long, value_parser = enum_arg_hiding::<board_proto::DeployMode>(&["unknown"]))]
        deploy_mode: Option<board_proto::DeployMode>,
        /// Replace the board's required runner capabilities (e.g. os:macos), enforced on all
        /// tasks/runs alongside task-level requires; repeat for more. Pass `--clear-requires`
        /// (or `--requires ""`) to clear them.
        #[arg(
            long = "requires",
            value_name = "CAPABILITY",
            conflicts_with = "clear_requires"
        )]
        requires: Vec<String>,
        /// Clear all required runner capabilities from the board.
        #[arg(long, conflicts_with = "requires")]
        clear_requires: bool,
    },
    /// Delete a closed board without open asks, with its tasks, notes, asks and history.
    /// User tokens only; it cannot be undone.
    Delete { slug: BoardSlug },
}

#[derive(Debug, Subcommand)]
pub enum DeviceCommand {
    /// Wait until this device has enough free agent-turn slots for a launch, counted the
    /// same way as the launch hook, or exit nonzero at the timeout.
    Wait(DeviceWaitArgs),
}

#[derive(Debug, Args)]
pub struct HealthArgs {
    /// Days of token/run history to aggregate, 1 to 365 (server default: 7).
    #[arg(long, value_parser = clap::value_parser!(u32).range(1..=365), conflicts_with = "refresh")]
    pub days: Option<u32>,
    /// Trigger online heartbeat devices to report health now (POST /v1/health/refresh, user only).
    #[arg(long, conflicts_with = "days")]
    pub refresh: bool,
}

#[derive(Debug, Args)]
pub struct SchedulesArgs {
    /// Only scheduled jobs reported by this host.
    #[arg(long)]
    pub host: Option<DeviceName>,
    /// Only jobs from this scheduler source.
    #[arg(
        long,
        value_parser = enum_arg_excluding::<board_proto::ScheduleSource>(&["unknown"]),
    )]
    pub source: Option<board_proto::ScheduleSource>,
    /// Only jobs in this category.
    #[arg(
        long,
        value_parser = enum_arg_excluding::<board_proto::ScheduleCategory>(&["unknown"]),
    )]
    pub category: Option<board_proto::ScheduleCategory>,
    /// Only jobs in this state.
    #[arg(
        long,
        value_parser = enum_arg_excluding::<board_proto::ScheduleState>(&["unknown"]),
    )]
    pub status: Option<board_proto::ScheduleState>,
    /// Include OS-level system jobs (hidden by default).
    #[arg(long)]
    pub include_os: bool,
    /// Only jobs matching this text in id, name, schedule, command, or error (case-insensitive).
    #[arg(long, allow_hyphen_values = true)]
    pub search: Option<String>,
    /// Show recent run history for one scheduled job (`job_key` from `board schedules --json`).
    #[arg(
        long,
        value_name = "JOB_KEY",
        value_parser = parse_job_key,
        conflicts_with_all = ["host", "source", "category", "status", "include_os", "search"],
    )]
    pub history: Option<String>,
}

#[derive(Debug, Args)]
pub struct DeviceWaitArgs {
    /// How long to wait before exiting nonzero: seconds such as 300, or a duration such
    /// as 30s or 5m (0 checks once without waiting).
    #[arg(long, default_value = "300", value_parser = parse_timeout)]
    pub timeout: std::time::Duration,
    /// How many free agent-turn slots to wait for.
    #[arg(long, default_value_t = 1, value_parser = clap::value_parser!(u32).range(1..).map(|n| n as usize))]
    pub slots: usize,
}

#[derive(Debug, Subcommand)]
pub enum ApprovedCommand {
    /// A board's settings that only the user may raise or turn on.
    #[command(subcommand)]
    Board(ApprovedBoardCommand),
    /// Lower or turn off the account's weekly usage reserve, as the user approved.
    Usage {
        /// Keep this weekly percent for the user (0 to below 100), or `off`.
        #[arg(long, value_parser = parse_reserve)]
        reserve: Reserve,
        /// Target quota provider (defaults to the active configured quota bucket, e.g.
        /// `antigravity`).
        #[arg(long)]
        provider: Option<String>,
        /// Target quota account (defaults to the active configured quota bucket, e.g.
        /// `default`).
        #[arg(long)]
        account: Option<String>,
        /// Revert the reserve to its earlier value at this time (RFC 3339, YYYY-MM-DD, or
        /// duration ahead such as 2h or 1d).
        #[arg(long, conflicts_with = "until_reset")]
        until: Option<String>,
        /// Revert the reserve at the current usage reading's reset time.
        #[arg(long, conflicts_with = "until")]
        until_reset: bool,
        #[arg(long, allow_hyphen_values = true, help = at_most(
            "The user's words that approve this change, quoted",
            board_proto::APPROVAL_SAID_CHARS_MAX,
        ))]
        said: String,
    },
    /// Answer an open ask on the user's behalf, quoting the user's words.
    #[command(group(clap::ArgGroup::new("answer_value").required(true)))]
    Answer {
        id: i64,
        /// The answer (same as `--answer`).
        #[arg(value_name = "ANSWER", group = "answer_value")]
        answer_pos: Option<String>,
        /// The answer (same as positional `<ANSWER>`).
        #[arg(
            long = "answer",
            value_name = "ANSWER",
            group = "answer_value",
            allow_hyphen_values = true
        )]
        answer: Option<String>,
        #[arg(long, allow_hyphen_values = true, help = at_most(
            "The user's words that approve this answer, quoted",
            board_proto::APPROVAL_SAID_CHARS_MAX,
        ))]
        said: String,
    },
    /// Take a task into doing as the user approved, quoting the user's words.
    Take {
        id: TaskId,
        /// Optional board check: task ids already carry their board, so this is refused only
        /// when it does not match the task id's board.
        #[arg(long)]
        board: Option<BoardSlug>,
        #[arg(long, allow_hyphen_values = true, help = at_most(
            "The user's words that approve taking this task, quoted",
            board_proto::APPROVAL_SAID_CHARS_MAX,
        ))]
        said: String,
    },
    /// Accept/promote a pending proposal as the user approved, quoting the user's words.
    Accept {
        id: TaskId,
        /// Optional board check: task ids already carry their board, so this is refused only
        /// when it does not match the task id's board.
        #[arg(long)]
        board: Option<BoardSlug>,
        /// Priority to set when promoting the proposal (also accepts 1, 2, 3).
        #[arg(long, value_parser = priority_arg())]
        priority: Option<Priority>,
        /// Place at rank 1 inside its priority level, shifting existing ranked tasks down.
        #[arg(long)]
        rank_top: bool,
        /// Atomically claim the accepted proposal into doing.
        #[arg(long)]
        claim: bool,
        #[arg(long, allow_hyphen_values = true, help = at_most(
            "The user's words that approve accepting this proposal, quoted",
            board_proto::APPROVAL_SAID_CHARS_MAX,
        ))]
        said: String,
    },
    /// Set or clear `expedited` on a task as the user approved, quoting the user's words.
    Expedite {
        id: TaskId,
        /// Optional board check: task ids already carry their board, so this is refused only
        /// when it does not match the task id's board.
        #[arg(long)]
        board: Option<BoardSlug>,
        /// Clear `expedited` instead of setting it.
        #[arg(long, conflicts_with = "expedite")]
        clear: bool,
        /// Explicitly set `expedited` (`true` or `false`); defaults to `true` (use `--clear` or
        /// `--expedite false` to clear).
        #[arg(
            long,
            value_parser = clap::builder::BoolishValueParser::new(),
            conflicts_with = "clear",
        )]
        expedite: Option<bool>,
        #[arg(long, allow_hyphen_values = true, help = at_most(
            "The user's words that approve setting or clearing expedited, quoted",
            board_proto::APPROVAL_SAID_CHARS_MAX,
        ))]
        said: String,
    },
    /// Drop a task (including `origin=user` tasks) as the user approved, quoting the user's words.
    Drop {
        id: TaskId,
        /// Optional board check: task ids already carry their board, so this is refused only
        /// when it does not match the task id's board.
        #[arg(long)]
        board: Option<BoardSlug>,
        /// Optional reason why the task is dropped, stored as a decision note and on the drop event.
        #[arg(long, allow_hyphen_values = true, help = at_most(
            "Why the task is dropped (optional; stored as a decision note)",
            limits().note_chars,
        ))]
        reason: Option<String>,
        #[arg(long, allow_hyphen_values = true, help = at_most(
            "The user's words that approve dropping this task, quoted",
            board_proto::APPROVAL_SAID_CHARS_MAX,
        ))]
        said: String,
    },
    /// Drain or undrain a fleet device as the user approved, quoting the user's words.
    DeviceDrain {
        name: DeviceName,
        /// Whether to drain (`true`) or undrain (`false`) the device.
        #[arg(
            long,
            action = clap::ArgAction::Set,
            value_parser = clap::builder::BoolishValueParser::new(),
        )]
        drain: bool,
        #[arg(long, allow_hyphen_values = true, help = at_most(
            "The user's words that approve draining or undraining this device, quoted",
            board_proto::APPROVAL_SAID_CHARS_MAX,
        ))]
        said: String,
    },
    /// Update a fleet device's plane governance metadata as the user approved, quoting the
    /// user's words.
    DeviceUpdate {
        name: DeviceName,
        /// Fleet plane role (`control`, `runner`, `service_host`).
        #[arg(long, value_enum)]
        role: Option<DeviceRoleArg>,
        /// Scheduling preference weight (-1000 to 1000; higher is preferred).
        #[arg(long, allow_negative_numbers = true, value_parser = clap::value_parser!(i32).range(-1000..=1000))]
        preference: Option<i32>,
        /// Stop scheduling new work on this device when true.
        #[arg(
            long,
            action = clap::ArgAction::Set,
            value_parser = clap::builder::BoolishValueParser::new(),
        )]
        drain: Option<bool>,
        /// Mark this device as an intermittent/laptop host expected to sleep offline.
        #[arg(
            long,
            action = clap::ArgAction::Set,
            value_parser = clap::builder::BoolishValueParser::new(),
        )]
        sleepable: Option<bool>,
        /// Replace the device's taints (`key[=value]:no_schedule|prefer_no_schedule`); repeat
        /// for more.
        #[arg(long = "taint", value_parser = parse_taint, conflicts_with = "clear_taints")]
        taints: Vec<Taint>,
        /// Remove all taints from the device.
        #[arg(long)]
        clear_taints: bool,
        #[arg(long, allow_hyphen_values = true, help = at_most(
            "The user's words that approve updating this device, quoted",
            board_proto::APPROVAL_SAID_CHARS_MAX,
        ))]
        said: String,
    },
}

#[derive(Debug, Subcommand)]
pub enum ApprovedBoardCommand {
    /// Apply the approved settings to a board. It takes only these settings: change any
    /// other with `board board update`.
    Update {
        slug: BoardSlug,
        /// How many tasks the board may have in progress at once (1 to 4).
        #[arg(long, value_parser = clap::value_parser!(u32).range(1..=i64::from(board_proto::PARALLEL_TASKS_MAX)))]
        parallel_tasks: Option<u32>,
        /// The usage percent (1 to 100) at which the board starts no new task.
        #[arg(long, value_parser = clap::value_parser!(u32).range(1..=100))]
        usage_stop_at: Option<u32>,
        /// Whether the server closes the board once idle and deletes it later.
        #[arg(long, value_parser = clap::builder::BoolishValueParser::new())]
        temporary: Option<bool>,
        /// Exempt this board from the account weekly usage reserve hard hold and weekly
        /// pace throttling (its own `usage_stop_at` still applies).
        #[arg(long, value_parser = clap::builder::BoolishValueParser::new())]
        reserve_exempt: Option<bool>,
        /// Revert `parallel_tasks` / `usage_stop_at` to their earlier values at this time
        /// (RFC 3339, YYYY-MM-DD, or duration ahead such as 2h or 1d).
        #[arg(long, conflicts_with = "until_reset")]
        until: Option<String>,
        /// Revert `parallel_tasks` / `usage_stop_at` at the current usage reading's reset time.
        #[arg(long, conflicts_with = "until")]
        until_reset: bool,
        #[arg(long, allow_hyphen_values = true, help = at_most(
            "The user's words that approve this change, quoted",
            board_proto::APPROVAL_SAID_CHARS_MAX,
        ))]
        said: String,
    },
}

#[derive(Debug, Subcommand)]
pub enum AdminCommand {
    /// Create a device and print its token once. List and revoke devices through
    /// `/v1/admin/devices` as the user.
    Device {
        name: DeviceName,
        /// The token acts as the user (answers asks, administers devices).
        #[arg(long, conflicts_with = "approver")]
        user: bool,
        /// The token may only call the approved-change endpoints (`board approved ...`).
        #[arg(long, conflicts_with = "user")]
        approver: bool,
        /// The server's database file.
        #[arg(long, env = "BOARD_DB")]
        db: std::path::PathBuf,
    },
    /// Create a one-time code (valid 15 minutes) that pairs a Telegram chat: send the bot
    /// `/start <code>` in a private chat. Not needed when server.toml sets `[telegram]
    /// chat_id`, which always wins.
    TelegramPair {
        /// Allow the code to replace the paired chat; it stays paired until the code is used.
        #[arg(long)]
        replace: bool,
        /// The server's database file.
        #[arg(long, env = "BOARD_DB")]
        db: std::path::PathBuf,
    },
    /// Write a consistent copy of the database (`VACUUM INTO`) to a new file.
    Backup {
        /// The server's database file.
        #[arg(long, env = "BOARD_DB")]
        db: std::path::PathBuf,
        /// The copy to write; must not exist.
        #[arg(long)]
        out: std::path::PathBuf,
        /// How long to wait if another backup holds the lock beside the database: seconds
        /// such as 300, or a duration such as 30s or 5m (0 fails immediately without waiting).
        #[arg(long, default_value = "300", value_parser = parse_timeout)]
        lock_timeout: std::time::Duration,
    },
    /// Update a device's plane governance metadata over HTTP (requires a --user token).
    DeviceUpdate {
        name: DeviceName,
        /// Fleet plane role (`control`, `runner`, `service_host`).
        #[arg(long, value_enum)]
        role: Option<DeviceRoleArg>,
        /// Scheduling preference weight (-1000 to 1000; higher is preferred).
        #[arg(long, allow_negative_numbers = true, value_parser = clap::value_parser!(i32).range(-1000..=1000))]
        preference: Option<i32>,
        /// Stop scheduling new work on this device when true.
        #[arg(long, value_parser = clap::builder::BoolishValueParser::new())]
        drain: Option<bool>,
        /// Mark this device as an intermittent/laptop host expected to sleep offline.
        #[arg(long, value_parser = clap::builder::BoolishValueParser::new())]
        sleepable: Option<bool>,
        /// Replace the device's taints (`key[=value]:no_schedule|prefer_no_schedule`); repeat for more.
        #[arg(long = "taint", value_parser = parse_taint, conflicts_with = "clear_taints")]
        taints: Vec<Taint>,
        /// Remove all taints from the device.
        #[arg(long)]
        clear_taints: bool,
    },
    /// Delete a retired `(provider, account)` usage bucket over HTTP (requires a --user token).
    UsageDelete {
        /// Usage provider key (e.g. `anthropic`, `antigravity`, `openai`).
        provider: String,
        /// Usage account key (e.g. `default`).
        account: String,
    },
    /// Deterministically replay historical tasks/runs from a read-only SQLite database
    /// under the active baseline policy and an optional candidate policy file (TOML or JSON).
    ReplaySchedule {
        /// The server's database file (opened strictly read-only).
        #[arg(long, env = "BOARD_DB")]
        db: std::path::PathBuf,
        /// Candidate policy file (TOML or JSON) to compare against the active baseline policy.
        #[arg(long)]
        policy: Option<std::path::PathBuf>,
        /// Days to replay back from now, 1 to 365 (ignored when --since is passed).
        #[arg(long, default_value_t = 7, value_parser = clap::value_parser!(u32).range(1..=365))]
        days: u32,
        /// Replay start time: an RFC 3339 timestamp, date (YYYY-MM-DD), or duration back (e.g. 7d, 48h).
        #[arg(long)]
        since: Option<String>,
    },
}

#[derive(Debug, Clone, Copy, ValueEnum)]
pub enum DeviceRoleArg {
    Control,
    Runner,
    #[value(name = "service_host")]
    ServiceHost,
}

impl From<DeviceRoleArg> for DeviceRole {
    fn from(value: DeviceRoleArg) -> Self {
        match value {
            DeviceRoleArg::Control => Self::Control,
            DeviceRoleArg::Runner => Self::Runner,
            DeviceRoleArg::ServiceHost => Self::ServiceHost,
        }
    }
}

fn report(result: anyhow::Result<()>) -> i32 {
    match result {
        Ok(()) => 0,
        Err(err) => {
            eprintln!("board: {err:#}");
            1
        }
    }
}

async fn serve(path: &std::path::Path) -> anyhow::Result<()> {
    let mut config = board_server::ServerConfig::load(path)?;
    config.commit = crate::COMMIT.to_owned();
    config.built = crate::BUILT.to_owned();
    board_server::serve(config).await?;
    Ok(())
}

#[allow(clippy::disallowed_methods)] // CLI wall-clock boundary
fn admin(cmd: AdminCommand, json: bool) -> anyhow::Result<()> {
    match cmd {
        AdminCommand::Device {
            name,
            user,
            approver,
            db,
        } => {
            let kind = if approver {
                board_server::DeviceTokenKind::Approver
            } else if user {
                board_server::DeviceTokenKind::User
            } else {
                board_server::DeviceTokenKind::Device
            };
            let token = board_server::create_device_with_kind(&db, &name, kind)?;
            crate::stdout::write_line(&token)?;
            if approver {
                eprintln!(
                    "board: approver device {name} created; this token is shown once and is \
                     accepted only on `board approved` routes. In the device's user home run \
                     `BOARD_HOME=<user-home> board login --server <url> --device {name}` and \
                     paste it."
                );
            } else {
                eprintln!(
                    "board: device {name} created; this token is shown once. On the device run \
                     `board login --server <url> --device {name}` and paste it."
                );
            }
        }
        AdminCommand::TelegramPair { replace, db } => {
            let code = board_server::telegram_pair(&db, replace)?;
            crate::stdout::write_line(&code)?;
            eprintln!(
                "board: pairing code created; it works once, within 15 minutes. In Telegram, \
                 open a private chat with your bot and send: /start {code}"
            );
        }
        AdminCommand::Backup {
            db,
            out,
            lock_timeout,
        } => {
            board_server::backup_with_timeout(&db, &out, lock_timeout)?;
            eprintln!("board: wrote {}", out.display());
        }
        AdminCommand::ReplaySchedule {
            db,
            policy,
            days,
            since,
        } => {
            let now = chrono::Utc::now();
            let since = since
                .as_deref()
                .map(|s| ops::parse_since(s, now))
                .transpose()?;
            let candidate = policy
                .as_deref()
                .map(board_server::load_policy_config)
                .transpose()?;
            let cmp = board_server::replay_schedule(
                &db,
                board_server::ReplayOptions {
                    since,
                    until: now,
                    days,
                    candidate,
                },
            )?;
            if json {
                crate::stdout::write_line(&serde_json::to_string_pretty(&cmp)?)?;
            } else {
                use std::io::Write as _;
                let fmt_runs = |runs: &std::collections::BTreeMap<board_proto::DeviceName, u32>| {
                    runs.iter()
                        .map(|(d, n)| format!("{d}={n}"))
                        .collect::<Vec<_>>()
                        .join(", ")
                };
                let fmt_opt_s = |v: Option<f64>| match v {
                    Some(s) => format!("{s:.1}s"),
                    None => "-".to_owned(),
                };
                crate::stdout::with_locked(|out| {
                    writeln!(out, "{}", ops::render_replay_comparison(&cmp))?;
                    if let Some(ref c) = cmp.candidate {
                        writeln!(
                            out,
                            "{:<18} {:>15.1}% {:>15.1}% {:>+11.1}%",
                            "primary_tier_share",
                            cmp.baseline.primary_tier_share * 100.0,
                            c.primary_tier_share * 100.0,
                            (c.primary_tier_share - cmp.baseline.primary_tier_share) * 100.0
                        )?;
                        writeln!(
                            out,
                            "{:<18} {:>16} {:>16} {:>+12}",
                            "spillover_runs",
                            cmp.baseline.spillover_runs,
                            c.spillover_runs,
                            i64::from(c.spillover_runs) - i64::from(cmp.baseline.spillover_runs)
                        )?;
                        writeln!(
                            out,
                            "{:<18} {:>16} {:>16} {:>12}",
                            "spillover_p90",
                            fmt_opt_s(cmp.baseline.spillover_p90_wait_secs),
                            fmt_opt_s(c.spillover_p90_wait_secs),
                            match (
                                cmp.baseline.spillover_p90_wait_secs,
                                c.spillover_p90_wait_secs
                            ) {
                                (Some(b), Some(x)) => format!("{:+.1}s", x - b),
                                _ => "-".to_owned(),
                            }
                        )?;
                        writeln!(
                            out,
                            "{:<18} {:>16.4} {:>16.4} {:>+12.4}",
                            "primary_tier_gini",
                            cmp.baseline.primary_tier_utilization_gini,
                            c.primary_tier_utilization_gini,
                            c.primary_tier_utilization_gini
                                - cmp.baseline.primary_tier_utilization_gini
                        )?;
                        writeln!(
                            out,
                            "{:<18} {:>16.4} {:>16.4} {:>+12.4}",
                            "device_util_gini",
                            cmp.baseline.device_utilization_gini,
                            c.device_utilization_gini,
                            c.device_utilization_gini - cmp.baseline.device_utilization_gini
                        )?;
                        if !cmp.baseline.device_runs.is_empty() || !c.device_runs.is_empty() {
                            writeln!(
                                out,
                                "device_runs ({}): {}",
                                cmp.baseline.policy_version,
                                fmt_runs(&cmp.baseline.device_runs)
                            )?;
                            writeln!(
                                out,
                                "device_runs ({}): {}",
                                c.policy_version,
                                fmt_runs(&c.device_runs)
                            )?;
                        }
                    } else {
                        writeln!(
                            out,
                            "  primary_tier_share: {:.1}% ({}/{})",
                            cmp.baseline.primary_tier_share * 100.0,
                            cmp.baseline.primary_tier_runs,
                            cmp.baseline.tasks_scheduled
                        )?;
                        writeln!(
                            out,
                            "  spillover_runs:     {} (p50 {}, p90 {})",
                            cmp.baseline.spillover_runs,
                            fmt_opt_s(cmp.baseline.spillover_p50_wait_secs),
                            fmt_opt_s(cmp.baseline.spillover_p90_wait_secs)
                        )?;
                        writeln!(
                            out,
                            "  primary_tier_gini:  {:.4}",
                            cmp.baseline.primary_tier_utilization_gini
                        )?;
                        writeln!(
                            out,
                            "  device_util_gini:   {:.4}",
                            cmp.baseline.device_utilization_gini
                        )?;
                        if !cmp.baseline.device_runs.is_empty() {
                            writeln!(
                                out,
                                "  device_runs:        {}",
                                fmt_runs(&cmp.baseline.device_runs)
                            )?;
                        }
                    }
                    Ok(())
                })?;
            }
        }
        AdminCommand::DeviceUpdate { .. } | AdminCommand::UsageDelete { .. } => {
            unreachable!("handled over HTTP in dispatch")
        }
    }
    Ok(())
}

impl Command {
    /// Refuses text over fixed protocol-level limits before any request is sent.
    ///
    /// Server-configurable `[defaults]` text fields (`title_chars`, `body_chars`, `note_chars`,
    /// `handoff_now_chars`, `handoff_field_chars`, `question_chars`) are NOT pre-rejected here:
    /// the server is the single source of truth so `[defaults]` overrides take effect without
    /// rebuilding clients, and server-side `record_errors` middleware records violations.
    fn check_text_limits(&self) -> Result<()> {
        let check_all = |field, values: &[String], max| {
            values
                .iter()
                .try_for_each(|value| check_chars(field, value, max))
        };
        let check_opt = |field, value: &Option<String>, max| {
            value
                .as_deref()
                .map_or(Ok(()), |value| check_chars(field, value, max))
        };
        match self {
            Self::Done(a) => {
                for values in [&a.checks, &a.commits, &a.prs, &a.artifacts] {
                    check_all("evidence value", values, EVIDENCE_VALUE_CHARS_MAX)?;
                }
                if let Some(summary) = a.resolved_summary() {
                    check_chars("summary", summary, SUMMARY_CHARS_MAX)?;
                }
            }
            Self::Ask { options, .. } => {
                check_all("option", options, ASK_OPTION_CHARS_MAX)?;
            }
            Self::Errors { grep, .. } => check_opt("q", grep, board_proto::ERRORS_Q_CHARS_MAX)?,
            Self::Ls(a) => check_opt("q", &a.search, board_proto::TASKS_Q_CHARS_MAX)?,
            Self::Feedback {
                about, signature, ..
            } => {
                // A plain error, not reported: the server answers an over-long about
                // with `about "…" is not a setup name`, under another signature.
                if let Some(about) = about {
                    check_chars("about", about, FEEDBACK_ABOUT_MAX)
                        .map_err(|err| anyhow::anyhow!("{err}"))?;
                }
                check_opt("signature", signature, FEEDBACK_SIGNATURE_MAX)?;
            }
            Self::Resolve {
                forwarded,
                declined,
                fixed,
                ..
            } => {
                check_opt("reason", forwarded, RESOLUTION_REASON_CHARS_MAX)?;
                check_opt("reason", declined, RESOLUTION_REASON_CHARS_MAX)?;
                check_opt("reason", fixed, RESOLUTION_REASON_CHARS_MAX)?;
            }
            Self::Steer { message, .. } => {
                check_chars(
                    "message",
                    message.trim(),
                    board_proto::RUN_STEER_MESSAGE_CHARS_MAX,
                )?;
            }
            Self::Cancel {
                reason: Some(reason),
                ..
            } => {
                check_chars(
                    "reason",
                    reason.trim(),
                    board_proto::RUN_CANCEL_REASON_CHARS_MAX,
                )?;
            }
            _ => {}
        }
        Ok(())
    }

    /// The route template of the request whose text [`Self::check_text_limits`] checks, as
    /// the server records its errors.
    fn checked_route(&self) -> Option<&'static str> {
        Some(match self {
            Self::Done(_) => "POST /v1/tasks/{id}/done",
            Self::Ask { .. } => "POST /v1/asks",
            Self::Errors { .. } => "GET /v1/errors",
            Self::Feedback { .. } => "POST /v1/feedback",
            Self::Resolve { .. } => "POST /v1/feedback/{id}/resolve",
            Self::Steer { .. } => "POST /v1/runs/{id}/steer",
            Self::Cancel { .. } => "POST /v1/runs/{id}/cancel",
            _ => return None,
        })
    }

    /// Refuses accidental CLI misuse (such as `board feedback list`, invalid `board handoff`
    /// positional arguments, mismatched `--board` on task-id commands, or invalid blocker task
    /// ids) before any request is sent.
    fn check_cli_guards(&self) -> Result<()> {
        match self {
            Self::Ls(a) => {
                if a.all_boards && a.resolved_board().is_some() {
                    let flag = if a.board.is_some() {
                        "--board"
                    } else {
                        "a board argument"
                    };
                    bail!("{flag} and --all-boards name different lists: pass one of them");
                }
            }
            Self::Show { ids, board, .. } | Self::Rank { ids, board, .. } => {
                check_task_board(board.as_ref(), ids)?;
            }
            Self::Claim { id, board, .. }
            | Self::Release { id, board }
            | Self::Take { id, board }
            | Self::Note { id, board, .. }
            | Self::Resolve { id, board, .. }
            | Self::Approved(
                ApprovedCommand::Take { id, board, .. }
                | ApprovedCommand::Accept { id, board, .. }
                | ApprovedCommand::Expedite { id, board, .. }
                | ApprovedCommand::Drop { id, board, .. },
            ) => {
                check_task_board(board.as_ref(), std::slice::from_ref(id))?;
            }
            Self::Add(a) => {
                if let (Some(board), Some(parent)) = (a.board.as_ref(), a.parent.as_ref()) {
                    ops::check_parent_board(board, parent)?;
                }
                a.parsed_blockers()?;
            }
            Self::Update(a) => {
                check_task_board(a.board.as_ref(), std::slice::from_ref(&a.id))?;
                a.parsed_blockers()?;
            }
            Self::Done(a) => {
                check_task_board(a.board.as_ref(), std::slice::from_ref(&a.id))?;
                a.check_evidence()?;
            }
            Self::Feedback {
                about,
                activity,
                source,
                signature,
                text,
            } => check_feedback_subcommand_guard(
                about.as_deref(),
                *activity,
                *source,
                signature.as_deref(),
                text,
            )?,
            Self::Handoff {
                args, now, next, ..
            } => {
                parse_handoff_args(args, now.is_some() && next.is_some())?;
            }
            Self::Lease {
                globs,
                board,
                task,
                ttl_secs,
                release,
                force,
                ..
            } if release.is_empty()
                && !force
                && globs
                    .first()
                    .is_some_and(|w| w.eq_ignore_ascii_case("release"))
                && globs.len() > 1
                && (board.is_some() || task.is_some() || ttl_secs.is_some()) =>
            {
                bail!(
                    "`board lease release` releases your own leases by id or glob and \
                     cannot be combined with --board, --task, or --ttl-secs: run \
                     `board lease release <id|glob>...` (or `board unlease <id|glob>...`, \
                     or `board leases --mine` to see your active leases). If you really \
                     want to lease a path named {:?}, pass --force",
                    globs[0]
                );
            }
            _ => {}
        }
        Ok(())
    }

    /// Commands that act as the calling agent, which must then be registered.
    fn acts_as_agent(&self) -> bool {
        matches!(
            self,
            Self::Status { .. }
                | Self::Add(_)
                | Self::Claim { .. }
                | Self::Release { .. }
                | Self::Take { .. }
                | Self::Update(_)
                | Self::Rank { .. }
                | Self::Done(_)
                | Self::Note { .. }
                | Self::Handoff { .. }
                | Self::Lease { .. }
                | Self::Leases { mine: true, .. }
                | Self::Unlease { .. }
                | Self::Ask { .. }
                | Self::Join { .. }
                | Self::Snapshot { .. }
                | Self::Feedback { .. }
                | Self::Resolve { .. }
        )
    }
}

/// Runs the CLI and returns the process exit code.
pub async fn run(cli: Cli) -> i32 {
    match cli.command {
        // Hooks never fail the turn.
        Command::Hook { event, runtime } => {
            match <crate::hook::HookEvent as ValueEnum>::from_str(&event, false) {
                Ok(event) => crate::hook::run(event, runtime.into(), cli.agent.as_deref()).await,
                Err(_) => tracing::debug!("hook {event}: unknown event, ignored"),
            }
            return 0;
        }
        Command::ReadThread {
            runtime,
            session,
            thread,
        } => {
            crate::hook::read_thread(runtime.into(), &session, &thread).await;
            return 0;
        }
        Command::Serve { config } => {
            return report(serve(&config).await);
        }
        Command::McpHttp { config } => {
            return report(crate::mcp_http::serve(&config).await);
        }
        Command::Admin(cmd)
            if !matches!(
                cmd,
                AdminCommand::DeviceUpdate { .. } | AdminCommand::UsageDelete { .. }
            ) =>
        {
            return report(admin(cmd, cli.json));
        }
        Command::Host(args) => {
            return crate::host_cli::run_cli(args, cli.json).await;
        }
        Command::Pr(args) => {
            return crate::pr_cli::run_cli(args, cli.json).await;
        }
        Command::Task(cmd) => {
            return crate::task_surface::run_cli(cmd, cli.json).await;
        }
        _ => {}
    }
    let code = match dispatch(cli).await {
        Ok(()) => 0,
        Err(err) => {
            eprintln!("board: {err:#}");
            1
        }
    };
    if let Some(warning) = crate::client::take_skew_warning(crate::client::Reporter::Cli) {
        eprintln!("board: warning: {warning}");
    }
    code
}

/// How long a refused command waits for the server to record the refusal.
const REFUSAL_REPORT_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(2);

/// Records a refusal made before sending, so the server's signals count it like its own
/// (`POST /v1/errors`). Best effort: a failure is logged at debug level only, so the
/// command's output and exit code stay as they were.
async fn report_refusal(ctx: &Ctx, route: &str, refused: &ops::Refused) {
    if ctx.client.agent().is_none() {
        return;
    }
    let body = board_proto::ClientError {
        code: board_proto::ErrorCode::Invalid,
        route: route.to_owned(),
        message: refused.message.clone(),
    };
    if let Err(err) = ctx
        .client
        .report_refusal(&body, REFUSAL_REPORT_TIMEOUT)
        .await
    {
        tracing::debug!("recording the refusal on the server failed: {err:#}");
    }
}

/// Debug builds only: milliseconds for the CLI's total HTTP request timeout instead of
/// [`crate::client::REQUEST_TIMEOUT`], so integration tests can exercise stalled servers
/// without waiting 20s. Release builds ignore this variable.
#[cfg(debug_assertions)]
pub const CLI_TIMEOUT_ENV: &str = "BOARD_CLI_TIMEOUT_MS";

#[cfg(any(debug_assertions, test))]
fn parse_cli_timeout_override(raw: Option<&str>) -> std::time::Duration {
    let default = crate::client::REQUEST_TIMEOUT;
    raw.and_then(|v| v.trim().parse::<u64>().ok())
        .filter(|&ms| ms > 0)
        .map(std::time::Duration::from_millis)
        .map_or(default, |override_timeout| override_timeout.min(default))
}

fn cli_request_timeout() -> std::time::Duration {
    #[cfg(debug_assertions)]
    {
        parse_cli_timeout_override(std::env::var(CLI_TIMEOUT_ENV).ok().as_deref())
    }
    #[cfg(not(debug_assertions))]
    {
        crate::client::REQUEST_TIMEOUT
    }
}

/// Configures a one-shot CLI [`crate::client::Client`] to retry safe reads/idempotent calls
/// across reverse-proxy restart blips and fast transient DNS/connect failures (before any TCP
/// connection or HTTP bytes are sent) with bounded backoff.
fn with_cli_retries(client: crate::client::Client) -> crate::client::Client {
    client
        .with_read_retries(crate::client::READ_RETRY_DELAYS)
        .with_connect_retries(crate::client::CONNECT_RETRY_DELAYS)
}

#[allow(clippy::disallowed_methods)] // CLI wall-clock boundary
async fn dispatch(cli: Cli) -> Result<()> {
    let home = Home::from_env()?;
    let json = cli.json;
    if cli.register && cli.agent.is_none() {
        bail!("--register registers the --agent id: pass --agent <id> with it");
    }
    let agent = || agent_from_env(cli.agent.as_deref());
    let request_timeout = cli_request_timeout();
    let load_user_ctx = || -> Result<Ctx> {
        let mut ctx = Ctx::load_user_login(agent()?, Some(request_timeout))?;
        ctx.client = with_cli_retries(ctx.client);
        Ok(ctx)
    };
    // --agent naming the identity the environment proves acts as that identity.
    let named_own = std::cell::Cell::new(false);
    let loaded = std::cell::OnceCell::new();
    // The agent's record, once this command has read it.
    let known = std::cell::OnceCell::new();
    let ctx = || -> Result<Ctx> {
        if let Some(ctx) = loaded.get() {
            let mut ctx = Ctx::clone(ctx);
            ctx.known = known.get().cloned();
            return Ok(ctx);
        }
        if let Some(named) = &cli.agent {
            let named: board_proto::AgentId = named.parse().context("--agent")?;
            let own = proven_identity();
            crate::identity::refuse_borrowed(own.as_ref(), &named, "--agent")?;
            named_own.set(own.is_some());
        }
        let mut ctx = Ctx::load(home.clone(), agent()?, Some(request_timeout))?;
        ctx.client = with_cli_retries(ctx.client);
        Ok(loaded.get_or_init(|| ctx).clone())
    };
    cli.command.check_cli_guards()?;
    if let Err(err) = cli.command.check_text_limits() {
        if let (Some(refused), Some(route)) = (
            err.downcast_ref::<ops::Refused>(),
            cli.command.checked_route(),
        ) {
            match ctx() {
                Ok(ctx) => report_refusal(&ctx, route, refused).await,
                Err(err) => tracing::debug!("not recording the refusal on the server: {err:#}"),
            }
        }
        return Err(err);
    }
    if cli.command.acts_as_agent() {
        let ctx = ctx()?;
        let named = cli.agent.is_some() && !cli.register && !named_own.get();
        let registered = ctx
            .ensure_registered(named.then_some(ops::NamedAgent::CliFlag))
            .await?;
        if let Some(agent) = registered {
            // Just set: nothing else fills the cell.
            let _ = known.set(agent);
        }
    }
    let out: Output = match cli.command {
        Command::Login { server, device } => return login(&home, server, device),
        Command::Install(cmd) => return crate::install::run(cmd),
        Command::Mcp => return crate::mcp::serve(home, cli.agent, cli.register).await,
        Command::Watch { once } => {
            crate::rlimit::ensure_nofile_soft_limit_for_watch();
            return crate::daemon::run(home, once).await;
        }
        Command::ReportHost {
            config,
            host,
            dry_run,
        } => {
            return crate::host_report::run_cli(&home, config.as_deref(), host, dry_run, json)
                .await;
        }
        Command::Brief {
            board_pos,
            board,
            kind,
            tasks,
        } => {
            let Some(board) = board.or(board_pos) else {
                unreachable!("clap requires <BOARD> or --board");
            };
            let config = Config::load(&home)?;
            crate::stdout::write_line(&brief(&config, &board, kind, &tasks)?)?;
            return Ok(());
        }
        Command::Device(DeviceCommand::Wait(a)) => device_wait(&home, a).await?,
        Command::Devices => ops::devices(&ctx()?).await?,
        Command::Runs(a) => {
            let filter = RunFilter {
                board: a.board,
                task: a.task,
                device: a.device,
                agent: None,
                kind: a.kind,
                origin: a.origin,
                state: a.state,
                active: a.active.then_some(true),
                limit: a.limit,
            };
            ops::runs(&ctx()?, &filter, chrono::Utc::now()).await?
        }
        Command::Logs(a) => {
            if a.raw {
                return ops::run_logs_transcript_raw(&ctx()?, &a.id).await;
            }
            if a.transcript || a.entry.is_some() {
                ops::run_logs_transcript(&ctx()?, &a.id, a.entry.map(std::num::NonZeroUsize::get))
                    .await?
            } else if a.follow {
                return ops::run_logs_follow(&ctx()?, &a.id, a.after_seq, a.limit, json).await;
            } else {
                ops::run_logs(&ctx()?, &a.id, a.after_seq, a.limit).await?
            }
        }
        Command::Steer { id, message } => ops::steer_run(&ctx()?, &id, message).await?,
        Command::Cancel { id, reason } => ops::cancel_run(&ctx()?, &id, reason).await?,
        Command::Attach { id, dry_run } => ops::attach_run(&ctx()?, &id, dry_run, json).await?,
        Command::Admin(AdminCommand::DeviceUpdate {
            name,
            role,
            preference,
            drain,
            sleepable,
            taints,
            clear_taints,
        }) => {
            let taints = if clear_taints {
                Some(Vec::new())
            } else if !taints.is_empty() {
                Some(taints)
            } else {
                None
            };
            let req = AdminUpdateDevice {
                role: role.map(Into::into),
                taints,
                preference,
                drain,
                sleepable,
            };
            ops::admin_update_device(&ctx()?, &name, &req).await?
        }
        Command::Admin(AdminCommand::UsageDelete { provider, account }) => {
            ops::admin_usage_delete(&ctx()?, &provider, &account).await?
        }
        Command::Status { board, detailed } => {
            ops::status(&ctx()?, board, detailed, chrono::Utc::now()).await?
        }
        Command::Ls(a) => {
            let board = a.resolved_board();
            let (statuses, ready_from_status) = if a.done {
                (vec![TaskStatus::Done], false)
            } else {
                let filter = crate::client::resolve_status_filter_args(&a.status)
                    .map_err(anyhow::Error::msg)?;
                (filter.statuses, filter.ready)
            };
            let query = TaskQuery {
                board,
                status: None,
                statuses,
                owner: a.owner,
                ready: (a.ready || ready_from_status).then_some(true),
                proposal: a.proposals.then_some(true),
                mine: a.mine.then_some(true),
                parent: a.parent,
                live: a.live.then_some(true),
                closed: a.open.then_some(false),
                icebox: a.icebox.then_some(true),
                q: a.search,
                any_word: a.any_word.then_some(true),
                since: a
                    .since
                    .map(|s| ops::list_since(&s, chrono::Utc::now()))
                    .transpose()?,
                after: a.after,
                limit: a.limit,
            };
            if a.fields.is_some() && !json {
                bail!("--fields picks the fields that --json prints: pass --json with it");
            }
            let ctx = ctx()?;
            if a.mine {
                ctx.agent()?;
            }
            ops::task_list(&ctx, &query, a.detailed, a.fields.as_deref()).await?
        }
        Command::Show {
            ids,
            board: _,
            detailed,
            since,
            list,
        } => {
            if list && !json {
                bail!(
                    "--list forces the --json list shape ({{tasks, not_shown}}): pass --json with it"
                );
            }
            let since = since
                .map(|s| ops::show_since(&s, chrono::Utc::now()))
                .transpose()?;
            let mut out = ops::tasks_show(&ctx()?, &ids, detailed, since).await?;
            if list && single_unique_id(&ids) {
                out.json = serde_json::json!({ "tasks": [out.json], "not_shown": [] });
            }
            out
        }
        Command::Add(a) => {
            let blockers = a.parsed_blockers()?;
            let (rank, rank_top) = ops::parse_add_rank(a.rank.as_deref())?;
            let proposal = a.effective_proposal();
            let title = a.resolved_title().to_owned();
            let acceptance = a.resolved_acceptance();
            let new = ops::NewTask {
                board: a.board,
                repo: a.repo,
                title,
                body: a.body,
                acceptance,
                parent: a.parent,
                blockers,
                requires: a.requires,
                priority: a.priority,
                auto: a.auto,
                not_before: ops::parse_not_before(a.not_before.as_deref())?.flatten(),
                claim: a.claim,
                rank,
                rank_top,
                before: a.before,
                after: a.after,
                origin: a.origin,
                size: a.size,
                expedited: a.expedite,
                wait_for_device: a.wait_for_device,
                proposal,
            };
            ops::task_add(&ctx()?, new).await?
        }
        Command::Claim {
            id,
            board: _,
            accept,
            verdict,
            override_limit,
        } => ops::task_claim(&ctx()?, &id, accept, verdict, override_limit).await?,
        Command::Release { id, board: _ } => ops::task_action(&ctx()?, &id, "release").await?,
        Command::Take { id, board: _ } => ops::task_action(&ctx()?, &id, "take").await?,
        Command::Update(a) => {
            let blockers = a.parsed_blockers()?;
            let acceptance = a.resolved_acceptance();
            let requires = if a.clear_requires {
                Some(Vec::new())
            } else if a.requires.is_empty() {
                None
            } else if a.requires.len() == 1 && a.requires[0].trim().is_empty() {
                Some(Vec::new())
            } else {
                Some(a.requires)
            };
            let (reason, blocked_reason) = if a.status == Some(TaskStatus::Dropped) {
                (a.reason, None)
            } else {
                (None, a.reason)
            };
            let cooled = if a.cool {
                Some(true)
            } else if a.revive {
                Some(false)
            } else {
                None
            };
            if a.status == Some(TaskStatus::Review) && !a.skip_git_check {
                crate::review_guard::check_before_review(&ctx()?, &a.id).await?;
            }
            let changes = ops::TaskChanges {
                status: a.status,
                title: a.title,
                body: a.body,
                acceptance,
                priority: a.priority,
                blockers,
                requires,
                blocked_reason,
                auto: a.auto,
                not_before: ops::parse_not_before(a.not_before.as_deref())?,
                rank: ops::parse_rank(a.rank.as_deref())?,
                owner: a.owner,
                reason,
                size: ops::parse_size(a.size.as_deref())?,
                cooled,
                before: a.before,
                after: a.after,
                expedited: a.expedite,
                wait_for_device: ops::parse_wait_for_device(a.wait_for_device.as_deref())?,
                repo: ops::parse_repo_change(a.repo.as_deref())?,
                proposal: a.proposal,
                parent: ops::parse_parent_change(a.parent.as_deref())?,
            };
            ops::task_update(&ctx()?, &a.id, changes).await?
        }
        Command::Rank {
            ids,
            board: _,
            clear_others,
        } => ops::task_rank(&ctx()?, ids, clear_others).await?,
        Command::Done(a) => {
            a.check_evidence()?;
            if let Some(dir) = a.dir {
                eprintln!(
                    "board: note: task ids already carry their board; ignoring --dir {}",
                    dir.display()
                );
            }
            let evidence = ops::Evidence {
                checks: a.checks.into_iter().zip(a.exits).collect(),
                commits: a.commits,
                prs: a.prs,
                artifacts: a.artifacts,
            };
            let summary = a.summary.or(a.summary_pos);
            ops::task_done(&ctx()?, &a.id, evidence, summary, a.take).await?
        }
        Command::Note {
            id,
            text,
            board: _,
            dir,
            kind,
        } => {
            if let Some(dir) = dir {
                eprintln!(
                    "board: note: task ids already carry their board; ignoring --dir {}",
                    dir.display()
                );
            }
            ops::task_note(&ctx()?, &id, kind, text).await?
        }
        Command::Handoff {
            args,
            board,
            now,
            next,
            blockers,
            of,
        } => {
            let task = parse_handoff_args(&args, now.is_some() && next.is_some())?;
            let of_hint = if now.is_none() && of.is_none() {
                " (pass --of <agent> to show another agent's handoff)"
            } else {
                ""
            };
            match (board, task) {
                (Some(board), Some(task)) => eprintln!(
                    "board: note: handoffs are per-agent, not per-board or per-task; \
                     ignoring --board {board} and task id {task}{of_hint}"
                ),
                (Some(board), None) => eprintln!(
                    "board: note: handoffs are per-agent, not per-board; \
                     ignoring --board {board}{of_hint}"
                ),
                (None, Some(task)) => eprintln!(
                    "board: note: handoffs are per-agent, not per-task; \
                     ignoring task id {task}{of_hint}"
                ),
                (None, None) => {}
            }
            match (now, next) {
                (Some(now), Some(next)) => ops::handoff_set(&ctx()?, now, next, blockers).await?,
                _ => ops::handoff_show(&ctx()?, of).await?,
            }
        }
        Command::Lease {
            globs,
            board,
            task,
            dir,
            ttl_secs,
            release,
            force,
        } => {
            if !release.is_empty() {
                let targets = release
                    .iter()
                    .map(|raw| ops::LeaseReleaseTarget::parse_cli(raw))
                    .collect();
                ops::release_leases(&ctx()?, targets, dir).await?
            } else if !force
                && globs
                    .first()
                    .is_some_and(|w| w.eq_ignore_ascii_case("release"))
            {
                let release_targets = &globs[1..];
                if !release_targets.is_empty() {
                    let targets = release_targets
                        .iter()
                        .map(|raw| ops::LeaseReleaseTarget::parse_cli(raw))
                        .collect();
                    ops::release_leases(&ctx()?, targets, dir).await?
                } else if board.is_none() && task.is_none() && ttl_secs.is_none() && dir.is_none() {
                    let ctx = ctx()?;
                    if ctx
                        .repo
                        .root
                        .as_deref()
                        .is_some_and(|root| root.join(&globs[0]).exists())
                    {
                        ops::lease_paths(&ctx, globs, board, task, dir, ttl_secs, force).await?
                    } else {
                        bail!(
                            "`board lease release` requires at least one lease id or glob: run \
                             `board lease release <id|glob>...` (or `board unlease <id|glob>...`, \
                             or `board leases --mine` to see your active leases). If you really \
                             want to lease a path named {:?}, pass --force",
                            globs[0]
                        );
                    }
                } else {
                    ops::lease_paths(&ctx()?, globs, board, task, dir, ttl_secs, force).await?
                }
            } else {
                ops::lease_paths(&ctx()?, globs, board, task, dir, ttl_secs, force).await?
            }
        }
        Command::Leases {
            board,
            mine,
            task,
            repo,
        } => ops::leases(&ctx()?, board, mine, task, repo).await?,
        Command::Unlease { targets, dir } => {
            let targets = targets
                .iter()
                .map(|raw| ops::LeaseReleaseTarget::parse_cli(raw))
                .collect();
            ops::release_leases(&ctx()?, targets, dir).await?
        }
        Command::Ask {
            question,
            board,
            task,
            kind,
            options,
            set_parallel_tasks,
            set_usage_stop_at,
            set_temporary,
            set_reserve_exempt,
            drop,
            drop_reason,
        } => {
            let ask = ops::NewAsk {
                board,
                task,
                kind,
                question,
                options,
                change: Some(board_proto::BoardChange {
                    parallel_tasks: set_parallel_tasks,
                    usage_stop_at: set_usage_stop_at,
                    temporary: set_temporary,
                    reserve_exempt: set_reserve_exempt,
                    until: None,
                })
                .filter(|change| !change.is_empty()),
                task_change: drop.then_some(board_proto::TaskChange {
                    drop: true,
                    reason: drop_reason,
                }),
            };
            ops::ask_user(&ctx()?, ask).await?
        }
        Command::Asks {
            status,
            board,
            limit,
        } => {
            let status = (status != "all").then_some(status.as_str());
            ops::asks(&ctx()?, status, board.as_ref(), limit).await?
        }
        Command::Secrets => ops::pending_prompts(&ctx()?).await?,
        Command::Withdraw { id } => ops::ask_withdraw(&ctx()?, id).await?,
        Command::Answer {
            id,
            answer_pos,
            answer,
        } => {
            let answer = answer
                .or(answer_pos)
                .expect("clap requires <ANSWER> or --answer");
            ops::answer(&ctx()?, id, &answer).await?
        }
        Command::Join { board } => ops::join(&ctx()?, board).await?,
        Command::Boards { repo } => ops::boards(&ctx()?, repo.as_deref()).await?,
        Command::Pause { boards } => {
            ops::set_boards_status(&ctx()?, boards, BoardStatus::Active, BoardStatus::Paused)
                .await?
        }
        Command::Resume { boards } => {
            ops::set_boards_status(&ctx()?, boards, BoardStatus::Paused, BoardStatus::Active)
                .await?
        }
        Command::Usage {
            reserve,
            until,
            until_reset,
        } => {
            let ctx = ctx()?;
            let now = chrono::Utc::now();
            let until = ops::resolve_until(&ctx, until.as_deref(), until_reset, now).await?;
            ops::usage(&ctx, reserve.map(|r| r.0), until, now).await?
        }
        Command::Board(BoardCommand::Create {
            slug,
            title,
            goal,
            repos,
            autopilot,
            home_devices,
            temporary,
        }) => {
            let body = CreateBoard {
                slug,
                title,
                goal,
                repos,
                autopilot,
                home_devices,
                temporary,
            };
            ops::board_create(&ctx()?, body).await?
        }
        Command::Board(BoardCommand::Update {
            slug,
            title,
            goal,
            status,
            repos,
            autopilot,
            home_devices,
            temporary,
            parallel_tasks,
            usage_stop_at,
            reserve_exempt,
            verdict_judges,
            until,
            until_reset,
            goal_review_every,
            kind,
            curate_every,
            deploy_mode,
            requires,
            clear_requires,
        }) => {
            let ctx = ctx()?;
            let until =
                ops::resolve_until(&ctx, until.as_deref(), until_reset, chrono::Utc::now()).await?;
            let requires = if clear_requires {
                Some(Vec::new())
            } else if requires.is_empty() {
                None
            } else if requires.len() == 1 && requires[0].trim().is_empty() {
                Some(Vec::new())
            } else {
                Some(requires)
            };
            let body = UpdateBoard {
                title,
                goal,
                status,
                repos,
                autopilot,
                home_devices,
                temporary,
                parallel_tasks,
                dispatch: None,
                usage_stop_at,
                reserve_exempt,
                verdict_judges,
                until,
                goal_review_every_secs: ops::parse_goal_review_every(goal_review_every.as_deref())?,
                kind: ops::parse_board_kind(kind)?,
                curate_every_secs: ops::parse_curate_every(curate_every.as_deref())?,
                deploy_mode: ops::parse_deploy_mode(deploy_mode)?,
                requires,
            };
            ops::board_update(&ctx, &slug, body).await?
        }
        Command::Board(BoardCommand::Delete { slug }) => ops::board_delete(&ctx()?, &slug).await?,
        Command::Approved(ApprovedCommand::Board(ApprovedBoardCommand::Update {
            slug,
            parallel_tasks,
            usage_stop_at,
            temporary,
            reserve_exempt,
            until,
            until_reset,
            said,
        })) => {
            // The user home's approver/user login, not the session's device token; the agent is recorded.
            let user_ctx = load_user_ctx()?;
            let bucket = ops::active_quota_bucket(&home, &user_ctx)?;
            // Resolving `--until-reset` reads usage buckets, which an approver-only token is
            // refused on; use the device's regular login when available.
            let read_ctx = if until_reset { ctx().ok() } else { None };
            let until = ops::resolve_until_for_bucket(
                read_ctx.as_ref().unwrap_or(&user_ctx),
                &bucket,
                false,
                until.as_deref(),
                until_reset,
                chrono::Utc::now(),
            )
            .await?;
            let change = board_proto::BoardChange {
                parallel_tasks,
                usage_stop_at,
                temporary,
                reserve_exempt,
                until,
            };
            ops::board_approved(&user_ctx, &slug, change, said).await?
        }
        Command::Approved(ApprovedCommand::Usage {
            reserve,
            provider,
            account,
            until,
            until_reset,
            said,
        }) => {
            // The user home's approver/user login, not the session's device token; the agent is recorded.
            let user_ctx = load_user_ctx()?;
            let bucket = ops::resolve_usage_bucket(
                ops::active_quota_bucket(&home, &user_ctx)?,
                provider,
                account,
            )?;
            let is_legacy = bucket.provider == board_proto::LEGACY_USAGE_PROVIDER
                && bucket.account == board_proto::LEGACY_USAGE_ACCOUNT;
            // Resolving `--until-reset` reads usage buckets, which an approver-only token is
            // refused on; use the device's regular login when available.
            let read_ctx = if until_reset { ctx().ok() } else { None };
            let until = ops::resolve_until_for_bucket(
                read_ctx.as_ref().unwrap_or(&user_ctx),
                &bucket,
                !is_legacy,
                until.as_deref(),
                until_reset,
                chrono::Utc::now(),
            )
            .await?;
            ops::usage_approved(&user_ctx, &bucket, reserve.0, until, said).await?
        }
        Command::Approved(ApprovedCommand::Answer {
            id,
            answer_pos,
            answer,
            said,
        }) => {
            let answer = answer
                .or(answer_pos)
                .expect("clap requires <ANSWER> or --answer");
            // The user's login, not the session's device token; the agent is recorded.
            let ctx = load_user_ctx()?;
            ops::ask_approved(&ctx, id, answer, said).await?
        }
        Command::Approved(ApprovedCommand::Take { id, board: _, said }) => {
            // The user's login, not the session's device token; the agent is recorded.
            let ctx = load_user_ctx()?;
            ops::task_approved_take(&ctx, &id, said).await?
        }
        Command::Approved(ApprovedCommand::Accept {
            id,
            board: _,
            priority,
            rank_top,
            claim,
            said,
        }) => {
            // The user's login, not the session's device token; the agent is recorded.
            let ctx = load_user_ctx()?;
            ops::task_approved_accept(&ctx, &id, priority, rank_top, claim, said).await?
        }
        Command::Approved(ApprovedCommand::Expedite {
            id,
            board: _,
            clear,
            expedite,
            said,
        }) => {
            // The user's login, not the session's device token; the agent is recorded.
            let ctx = load_user_ctx()?;
            let expedited = if clear {
                false
            } else {
                expedite.unwrap_or(true)
            };
            ops::task_approved_expedite(&ctx, &id, expedited, said).await?
        }
        Command::Approved(ApprovedCommand::Drop {
            id,
            board: _,
            reason,
            said,
        }) => {
            // The user's login, not the session's device token; the agent is recorded.
            let ctx = load_user_ctx()?;
            ops::task_approved_drop(&ctx, &id, reason, said).await?
        }
        Command::Approved(ApprovedCommand::DeviceDrain { name, drain, said }) => {
            // The user's login, not the session's device token; the agent is recorded.
            let ctx = load_user_ctx()?;
            ops::device_approved_drain(&ctx, &name, drain, said).await?
        }
        Command::Approved(ApprovedCommand::DeviceUpdate {
            name,
            role,
            preference,
            drain,
            sleepable,
            taints,
            clear_taints,
            said,
        }) => {
            // The user's login, not the session's device token; the agent is recorded.
            let ctx = load_user_ctx()?;
            let taints = if clear_taints {
                Some(Vec::new())
            } else if !taints.is_empty() {
                Some(taints)
            } else {
                None
            };
            let req = ApprovedDeviceUpdate {
                said,
                role: role.map(Into::into),
                taints,
                preference,
                drain,
                sleepable,
            };
            ops::device_approved_update(&ctx, &name, &req).await?
        }
        Command::Log {
            board,
            since,
            types,
            limit,
        } => {
            let since = since
                .map(|s| ops::list_since(&s, chrono::Utc::now()))
                .transpose()?;
            let res = ops::log(
                &ctx()?,
                since.as_deref(),
                board.as_ref(),
                &types,
                Some(limit),
            )
            .await?;
            if let Some(note) = res.note {
                eprintln!("board: note: {note}");
            }
            res.output
        }
        Command::Snapshot {
            kind,
            format,
            since,
            board,
        } => ops::snapshot(&ctx()?, kind, format, since, board).await?,
        Command::Feedback {
            about,
            activity,
            source,
            signature,
            text,
        } => {
            let req = CreateFeedback {
                about: about.unwrap_or_else(|| "other".to_owned()),
                text,
                activity,
                source,
                signature,
            };
            ops::feedback(&ctx()?, req).await?
        }
        Command::Resolve {
            id,
            board: _,
            routed,
            duplicate,
            forwarded,
            declined,
            fixed,
        } => {
            let (kind, task, reason) = match (routed, duplicate, forwarded, declined, fixed) {
                (Some(task), ..) => (ResolutionKind::Routed, Some(task), None),
                (_, Some(task), ..) => (ResolutionKind::Duplicate, Some(task), None),
                (_, _, Some(reason), ..) => (ResolutionKind::Forwarded, None, Some(reason)),
                (_, _, _, Some(reason), _) => (ResolutionKind::Declined, None, Some(reason)),
                (.., Some(reason)) => (ResolutionKind::Fixed, None, Some(reason)),
                _ => unreachable!("clap requires one resolution"),
            };
            let req = ResolveFeedback { kind, task, reason };
            ops::resolve(&ctx()?, &id, req).await?
        }
        Command::Stats {
            days,
            scheduler,
            board,
            policy_version,
        } => {
            if scheduler {
                ops::scheduler_stats(&ctx()?, days, board.as_ref(), policy_version.as_deref())
                    .await?
            } else {
                ops::stats(&ctx()?, days, chrono::Utc::now()).await?
            }
        }
        Command::Holds {
            board,
            task,
            device,
            reason,
            policy_version,
            since,
            limit,
        } => {
            let now = chrono::Utc::now();
            let since = since.map(|s| ops::parse_since(&s, now)).transpose()?;
            let q = crate::client::SchedulerHoldsQuery {
                board,
                task,
                device,
                reason,
                policy_version,
                since,
                limit,
            };
            ops::scheduler_holds(&ctx()?, &q, now).await?
        }
        Command::Errors {
            since,
            code,
            route,
            grep,
            limit,
        } => {
            let since = since
                .map(|s| ops::parse_since(&s, chrono::Utc::now()))
                .transpose()?;
            let q = crate::client::ErrorsQuery {
                since,
                code,
                route,
                q: grep,
                limit,
            };
            ops::errors(&ctx()?, &q).await?
        }
        Command::Health(a) => {
            if a.refresh {
                ops::health_refresh(&ctx()?).await?
            } else {
                ops::health_overview(&ctx()?, a.days).await?
            }
        }
        Command::Schedules(a) => {
            if let Some(job_key) = a.history {
                ops::schedule_history(&ctx()?, &job_key).await?
            } else {
                let q = crate::client::SchedulesQuery {
                    host: a.host,
                    source: a.source,
                    category: a.category,
                    status: a.status,
                    include_os: a.include_os,
                    q: a.search,
                };
                ops::schedules(&ctx()?, &q).await?
            }
        }
        Command::Hook { .. }
        | Command::ReadThread { .. }
        | Command::McpHttp { .. }
        | Command::Serve { .. }
        | Command::Admin(_)
        | Command::Host(_)
        | Command::Pr(_)
        | Command::Task(_) => {
            unreachable!("handled in run")
        }
    };
    if json {
        crate::stdout::write_line(&serde_json::to_string_pretty(&out.json)?)?;
    } else {
        crate::stdout::write_line(&out.text)?;
    }
    Ok(())
}

/// True when `ids` collapses to a single unique task id, matching `ops::tasks_show`'s
/// single-task branch.
fn single_unique_id(ids: &[TaskId]) -> bool {
    ids.first()
        .is_some_and(|first| ids.iter().all(|id| id == first))
}

fn parse_job_key(value: &str) -> Result<String> {
    let trimmed = value.trim();
    if trimmed.is_empty() {
        bail!("job_key cannot be empty; run `board schedules --json` to list job_key values");
    }
    Ok(trimmed.to_owned())
}

/// A `--reserve` value: a percent, or `off` (`None`).
#[derive(Debug, Clone, Copy)]
pub struct Reserve(pub Option<f64>);

fn parse_reserve(value: &str) -> Result<Reserve> {
    if value == "off" {
        return Ok(Reserve(None));
    }
    let n: f64 = value
        .parse()
        .map_err(|_| anyhow::anyhow!("expected a percent such as 5.5, or off"))?;
    if !board_proto::UsagePace::valid_reserve(n) {
        anyhow::bail!("expected a percent from 0 to below 100, or off");
    }
    Ok(Reserve(Some(n)))
}

pub(crate) fn parse_taint(spec: &str) -> Result<Taint> {
    let (kv, effect) = spec.rsplit_once(':').ok_or_else(|| {
        anyhow::anyhow!(
            "taint {spec:?} must be key[=value]:effect (effect: no_schedule or prefer_no_schedule)"
        )
    })?;
    let effect = match effect {
        "no_schedule" => TaintEffect::NoSchedule,
        "prefer_no_schedule" => TaintEffect::PreferNoSchedule,
        _ => bail!("unknown taint effect {effect:?}: expected no_schedule or prefer_no_schedule"),
    };
    let (key, value) = match kv.split_once('=') {
        Some((k, v)) if !v.is_empty() => (k, Some(v.to_owned())),
        Some(_) => bail!("taint {spec:?} has an empty value after '='"),
        None => (kv, None),
    };
    if key.is_empty() {
        bail!("taint {spec:?} has an empty key");
    }
    Ok(Taint {
        key: key.to_owned(),
        value,
        effect,
    })
}

fn parse_timeout(value: &str) -> Result<std::time::Duration> {
    let trimmed = value.trim();
    if trimmed.is_empty() {
        bail!("expected seconds such as 300, or a duration such as 30s or 5m");
    }
    let (digits, mult) = if let Some(n) = trimmed.strip_suffix('s') {
        (n, 1u64)
    } else if let Some(n) = trimmed.strip_suffix('m') {
        (n, 60u64)
    } else if let Some(n) = trimmed.strip_suffix('h') {
        (n, 3600u64)
    } else {
        (trimmed, 1u64)
    };
    let n: u64 = digits.parse().map_err(|_| {
        anyhow::anyhow!("expected seconds such as 300, or a duration such as 30s or 5m")
    })?;
    let secs = n
        .checked_mul(mult)
        .filter(|&s| s <= crate::daemon::device::MAX_WAIT_TIMEOUT.as_secs())
        .ok_or_else(|| {
            anyhow::anyhow!(
                "timeout {value:?} is too large; pass at most {}s (24h)",
                crate::daemon::device::MAX_WAIT_TIMEOUT.as_secs()
            )
        })?;
    Ok(std::time::Duration::from_secs(secs))
}

fn device_wait_poll() -> std::time::Duration {
    #[cfg(debug_assertions)]
    if let Some(ms) = std::env::var(crate::daemon::device::WAIT_POLL_ENV)
        .ok()
        .and_then(|v| v.parse::<u64>().ok())
        .filter(|&ms| ms > 0)
    {
        return std::time::Duration::from_millis(ms);
    }
    crate::daemon::device::DEFAULT_WAIT_POLL
}

async fn device_wait(home: &Home, args: DeviceWaitArgs) -> Result<Output> {
    use crate::daemon::device;
    let config = Config::load(home)?;
    let limit = device::effective_run_limit(&config);
    let ready = device::wait_for_slot_in_home(
        home,
        &config,
        limit,
        device::WaitOptions {
            slots: args.slots,
            timeout: args.timeout,
            poll: device_wait_poll(),
            count_budget: device::COUNT_BUDGET,
        },
        || {
            #[allow(clippy::disallowed_methods)] // CLI wall-clock boundary
            chrono::Utc::now()
        },
    )
    .await?;
    Ok(Output {
        text: ready.summary(),
        json: serde_json::to_value(&ready)?,
    })
}

/// Verifies an optional `--board` flag matches every task id's embedded board slug.
fn check_task_board(board: Option<&BoardSlug>, ids: &[TaskId]) -> Result<()> {
    let Some(board) = board else {
        return Ok(());
    };
    for id in ids {
        let task_board = id.board();
        if task_board != *board {
            bail!(
                "task {id} belongs to board {task_board}, not --board {board}: \
                 task ids carry their board; drop --board or pass a task on {board}"
            );
        }
    }
    Ok(())
}

fn parse_task_lists(lists: &[String]) -> Result<Vec<TaskId>> {
    lists
        .iter()
        .flat_map(|list| list.split(','))
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|s| s.parse().with_context(|| format!("blocker {s:?}")))
        .collect()
}

/// Persists the login token before writing `config.toml`: the hook relay stamps only
/// `config.toml`'s mtime to trigger a reload, so writing `config.toml` last ensures any
/// reload observes the new token and a failed token write leaves `config.toml` untouched.
fn write_login(
    home: &Home,
    config: &Config,
    token: &str,
    store: impl FnOnce(&Home, &str) -> Result<StoredToken>,
    save: impl FnOnce(&Config, &Home) -> Result<()>,
) -> Result<StoredToken> {
    let stored = store(home, token)?;
    save(config, home)?;
    Ok(stored)
}

fn login(home: &Home, server: String, device: DeviceName) -> Result<()> {
    let server = server.trim().trim_end_matches('/').to_owned();
    if !(server.starts_with("http://") || server.starts_with("https://")) {
        bail!("--server must be an http(s) URL");
    }
    let mut token = String::new();
    std::io::stdin()
        .read_to_string(&mut token)
        .context("reading the token from stdin")?;
    let token = token.trim();
    if token.is_empty() {
        bail!("pipe the device token on stdin, for example: board login ... < token-file");
    }
    let mut config = Config::load(home)?;
    config.server = Some(server.clone());
    config.device = Some(device.clone());
    let stored = write_login(home, &config, token, store_token, Config::save)?;
    let place = match stored.store {
        TokenStore::Keychain => format!(
            "the macOS Keychain and {} (mode 0600)",
            home.token_path().display()
        ),
        TokenStore::File => format!("{} (mode 0600)", home.token_path().display()),
    };
    if let Some(note) = stored.note {
        eprintln!("board: {note}");
    }
    crate::stdout::write_line(&format!(
        "logged in to {server} as device {device}; token stored in {place}"
    ))?;
    Ok(())
}

/// Path argument helper for install commands.
pub fn expand_tilde(path: PathBuf) -> PathBuf {
    match path.strip_prefix("~") {
        Ok(rest) => dirs::home_dir().map_or(path.clone(), |h| h.join(rest)),
        Err(_) => path,
    }
}

#[cfg(test)]
mod tests {
    use clap::CommandFactory as _;

    use super::*;

    #[test]
    fn every_command_builds_with_its_enum_values() {
        // Builds every value parser, which checks each enum flag's values parse.
        Cli::command().debug_assert();
        let update = Cli::command()
            .find_subcommand_mut("update")
            .unwrap()
            .render_help()
            .to_string();
        assert!(
            update.contains("[possible values: open, doing, blocked, review, dropped]"),
            "done goes through board done: {update}"
        );
    }

    #[test]
    fn claim_help_states_pending_proposals_cannot_be_claimed_and_names_accept_route() {
        let mut cmd = command();
        let err = cmd
            .try_get_matches_from_mut(["board", "claim", "--help"])
            .unwrap_err();
        let help = err.to_string();
        assert!(help.contains("Pending proposals"), "{help}");
        assert!(help.contains("proposals to review"), "{help}");
        assert!(help.contains("cannot be claimed"), "{help}");
        assert!(help.contains("--accept"), "{help}");
        assert!(help.contains("--verdict"), "{help}");
        assert!(help.contains("two judges"), "{help}");
        assert!(help.contains("verdict:"), "{help}");
        assert!(help.contains("board update <id> --auto true"), "{help}");
        assert!(help.contains("board approved accept"), "{help}");
    }

    #[test]
    fn every_command_names_its_json_shape_in_help() {
        fn walk(cmd: &clap::Command, path: &str, seen: &mut Vec<String>) {
            for sub in cmd.get_subcommands() {
                let name = sub.get_name();
                let path = if path.is_empty() {
                    name.to_owned()
                } else {
                    format!("{path} {name}")
                };
                // clap's own `help` subcommand, and its mirror of the tree, take no flags.
                if name == "help" {
                    continue;
                }
                let json = sub
                    .get_arguments()
                    .find(|a| a.get_id() == "json")
                    .unwrap_or_else(|| panic!("board {path} has no --json"));
                let help = json.get_help().map(ToString::to_string).unwrap_or_default();
                assert!(
                    help.starts_with("Print JSON instead of text: ")
                        || help.starts_with("Ignored: "),
                    "board {path} --help does not name its --json shape: {help:?}; \
                     add it to JSON_SHAPES or JSON_IGNORED"
                );
                seen.push(path.clone());
                walk(sub, &path, seen);
            }
        }
        let cmd = command();
        let mut seen = Vec::new();
        walk(&cmd, "", &mut seen);
        for (path, _) in JSON_SHAPES {
            assert!(seen.iter().any(|s| s == path), "no command {path:?}");
        }
        for path in JSON_IGNORED {
            assert!(seen.iter().any(|s| s == path), "no command {path:?}");
        }

        let mut cmd = command();
        for (args, shape) in [
            (&["asks"][..], "a JSON array of asks"),
            (
                &["log"],
                "{events: [{seq, at, actor, board, task, type, payload}], next_since}",
            ),
            (&["board", "delete"], "{deleted: slug}"),
            (
                &["approved", "usage"],
                "UsageBucket {provider, account, reserve?, reserve_until?, reserve_prev?, ...}",
            ),
            (&["approved", "usage"], "{reserve, until?, previous?}"),
            (&["approved", "usage"], "anthropic/default"),
        ] {
            let err = cmd
                .try_get_matches_from_mut([&["board"][..], args, &["--help"]].concat())
                .unwrap_err();
            let help = err.to_string();
            assert!(help.contains(shape), "board {args:?} --help: {help}");
        }
    }

    #[test]
    fn every_refusal_names_a_route_the_server_records() {
        let long = "x".repeat(limits().body_chars + 1);
        let long = long.as_str();
        // Fixed protocol-level limits are still checked before sending and name a route.
        let cases: &[&[&str]] = &[
            &["done", "factory-1", "--pr", long],
            &["done", "factory-1", "--pr", "x", "--summary", long],
            &["done", "factory-1", long, "--pr", "x"],
            &["ask", "Which?", "--option", long],
            &["errors", "--grep", long],
            &["feedback", "--signature", long, "x"],
            &["resolve", "board-feedback-1", "--declined", long],
        ];
        let parse = |args: &[&str]| Cli::try_parse_from([&["board"][..], args].concat()).unwrap();
        for args in cases {
            let cli = parse(args);
            let err = cli.command.check_text_limits().unwrap_err();
            let refused = err.downcast_ref::<ops::Refused>().unwrap();
            assert!(
                board_proto::TooLong::parse(&refused.message).is_some(),
                "{args:?}: the server would refuse {refused}"
            );
            let route = cli.command.checked_route().unwrap();
            assert!(
                board_proto::CLIENT_ERROR_ROUTES.contains(&route),
                "{args:?}: {route}"
            );
        }

        // Server-configurable [defaults] fields are NOT pre-rejected by the CLI, so a server
        // with custom [defaults] limits governs writes directly without rebuilding clients.
        let server_governed: &[&[&str]] = &[
            &["add", long],
            &["add", "t", "--body", long],
            &["update", "factory-1", "--title", long],
            &["update", "factory-1", "--body", long],
            &["update", "factory-1", "--reason", long],
            &["note", "factory-1", long],
            &["handoff", "--now", long, "--next", "x"],
            &["handoff", "set", "--now", "x", "--next", long],
            &["handoff", "--blockers", long],
            &["ask", long],
            &["answer", "7", long],
            &["feedback", long],
            &["board", "create", "factory", "--title", long],
            &["board", "update", "factory", "--goal", long],
        ];
        for args in server_governed {
            let cli = parse(args);
            assert!(
                cli.command.check_text_limits().is_ok(),
                "{args:?}: server-configurable field must not be pre-rejected by CLI"
            );
        }

        // Not reported: an over-long `about` (server refuses it with a different message).
        let about = parse(&["feedback", "--about", long, "x"]);
        let err = about.command.check_text_limits().unwrap_err();
        assert!(err.downcast_ref::<ops::Refused>().is_none(), "{err}");
    }

    #[test]
    fn device_wait_parses_seconds_and_durations_and_rejects_zero_slots() {
        assert_eq!(parse_timeout("0").unwrap(), std::time::Duration::ZERO);
        assert_eq!(
            parse_timeout("300").unwrap(),
            std::time::Duration::from_secs(300)
        );
        assert_eq!(
            parse_timeout("30s").unwrap(),
            std::time::Duration::from_secs(30)
        );
        assert_eq!(
            parse_timeout("5m").unwrap(),
            std::time::Duration::from_secs(300)
        );
        assert_eq!(
            parse_timeout("1h").unwrap(),
            std::time::Duration::from_secs(3600)
        );
        for bad in [
            "",
            "-1",
            "abc",
            "5d",
            "100000",
            "25h",
            "18446744073709551615m",
        ] {
            assert!(parse_timeout(bad).is_err(), "{bad:?}");
        }

        let cli = Cli::try_parse_from([
            "board",
            "device",
            "wait",
            "--timeout",
            "120",
            "--slots",
            "2",
        ])
        .unwrap();
        let Command::Device(DeviceCommand::Wait(args)) = cli.command else {
            panic!("expected device wait");
        };
        assert_eq!(args.timeout, std::time::Duration::from_secs(120));
        assert_eq!(args.slots, 2);

        // --slots 0 is refused by clap.
        assert!(Cli::try_parse_from(["board", "device", "wait", "--slots", "0"]).is_err());
    }

    #[test]
    fn device_admin_update_and_devices_commands_parse_cleanly() {
        let cli = Cli::try_parse_from(["board", "devices", "--json"]).unwrap();
        assert!(cli.json);
        assert!(matches!(cli.command, Command::Devices));

        let cli = Cli::try_parse_from([
            "board",
            "admin",
            "device-update",
            "control-host",
            "--role",
            "control",
            "--preference",
            "-10",
            "--drain",
            "true",
            "--sleepable",
            "true",
            "--taint",
            "role=control:no_schedule",
            "--taint",
            "dedicated:prefer_no_schedule",
        ])
        .unwrap();
        let Command::Admin(AdminCommand::DeviceUpdate {
            name,
            role,
            preference,
            drain,
            sleepable,
            taints,
            clear_taints,
        }) = cli.command
        else {
            panic!("expected admin device-update");
        };
        assert_eq!(name.as_str(), "control-host");
        assert!(matches!(role, Some(DeviceRoleArg::Control)));
        assert_eq!(preference, Some(-10));
        assert_eq!(drain, Some(true));
        assert_eq!(sleepable, Some(true));
        assert!(!clear_taints);
        assert_eq!(
            taints,
            vec![
                Taint {
                    key: "role".into(),
                    value: Some("control".into()),
                    effect: TaintEffect::NoSchedule,
                },
                Taint {
                    key: "dedicated".into(),
                    value: None,
                    effect: TaintEffect::PreferNoSchedule,
                },
            ]
        );
        // Invalid taint specs are refused.
        for bad in [
            "missing-effect",
            "k:bad_effect",
            "=v:no_schedule",
            "k=:no_schedule",
            ":no_schedule",
        ] {
            assert!(parse_taint(bad).is_err(), "{bad}");
        }

        let cli = Cli::try_parse_from([
            "board",
            "admin",
            "usage-delete",
            "anthropic",
            "default",
            "--json",
        ])
        .unwrap();
        assert!(cli.json);
        let Command::Admin(AdminCommand::UsageDelete { provider, account }) = cli.command else {
            panic!("expected admin usage-delete");
        };
        assert_eq!(provider, "anthropic");
        assert_eq!(account, "default");
    }

    #[test]
    fn scheduler_stats_and_replay_schedule_commands_parse_cleanly() {
        let cli = Cli::try_parse_from([
            "board",
            "stats",
            "--scheduler",
            "--days",
            "14",
            "--board",
            "factory",
            "--policy-version",
            "v1-default",
            "--json",
        ])
        .unwrap();
        assert!(cli.json);
        let Command::Stats {
            days,
            scheduler,
            board,
            policy_version,
        } = cli.command
        else {
            panic!("expected stats");
        };
        assert_eq!(days, 14);
        assert!(scheduler);
        assert_eq!(board.as_ref().map(BoardSlug::as_str), Some("factory"));
        assert_eq!(policy_version.as_deref(), Some("v1-default"));

        // --board without --scheduler is refused.
        assert!(Cli::try_parse_from(["board", "stats", "--board", "factory"]).is_err());

        // `board stats --help` explains how to get one board's counts (JSON `boards` field
        // and `--board` with `--scheduler`).
        let mut cmd = Cli::command();
        let stats_help = cmd
            .find_subcommand_mut("stats")
            .expect("stats subcommand")
            .render_long_help()
            .to_string();
        assert!(stats_help.contains("--board"), "{stats_help}");
        assert!(stats_help.contains("boards"), "{stats_help}");

        // `board brief --kind goal` accepts 0 or 1 `--task` (naming the last finished task)
        // and refuses more than one.
        let cfg = Config::default();
        let board: BoardSlug = "factory".parse().unwrap();
        let t1: TaskId = "factory-42".parse().unwrap();
        let t2: TaskId = "factory-43".parse().unwrap();
        let goal_no_task = brief(&cfg, &board, BriefKind::Goal, &[]).unwrap();
        assert!(
            !goal_no_task.contains("Last finished task:"),
            "{goal_no_task}"
        );
        let goal_one_task =
            brief(&cfg, &board, BriefKind::Goal, std::slice::from_ref(&t1)).unwrap();
        assert!(
            goal_one_task.contains("Last finished task: factory-42"),
            "{goal_one_task}"
        );
        assert!(brief(&cfg, &board, BriefKind::Goal, &[t1, t2]).is_err());

        let cli = Cli::try_parse_from([
            "board",
            "admin",
            "replay-schedule",
            "--db",
            "/tmp/board.db",
            "--policy",
            "/tmp/candidate.toml",
            "--days",
            "14",
            "--since",
            "7d",
            "--json",
        ])
        .unwrap();
        assert!(cli.json);
        let Command::Admin(AdminCommand::ReplaySchedule {
            db,
            policy,
            days,
            since,
        }) = cli.command
        else {
            panic!("expected admin replay-schedule");
        };
        assert_eq!(db, PathBuf::from("/tmp/board.db"));
        assert_eq!(policy, Some(PathBuf::from("/tmp/candidate.toml")));
        assert_eq!(days, 14);
        assert_eq!(since.as_deref(), Some("7d"));
    }

    #[test]
    fn cockpit_runs_logs_steer_cancel_attach_commands_parse_cleanly() {
        let cli = Cli::try_parse_from([
            "board",
            "runs",
            "--board",
            "factory",
            "--task",
            "factory-12",
            "--device",
            "mac-pro",
            "--kind",
            "worker",
            "--origin",
            "managed",
            "--state",
            "running",
            "--active",
            "--limit",
            "50",
            "--json",
        ])
        .unwrap();
        assert!(cli.json);
        let Command::Runs(args) = cli.command else {
            panic!("expected runs");
        };
        assert_eq!(args.board.as_ref().map(BoardSlug::as_str), Some("factory"));
        assert_eq!(args.task.as_ref().map(TaskId::as_str), Some("factory-12"));
        assert_eq!(
            args.device.as_ref().map(DeviceName::as_str),
            Some("mac-pro")
        );
        assert_eq!(args.kind, Some(RunKind::Worker));
        assert_eq!(args.origin, Some(RunOrigin::Managed));
        assert_eq!(args.state, Some(RunState::Running));
        assert!(args.active);
        assert_eq!(args.limit, Some(50));

        // Open-enum `unknown` is rejected at CLI parse time.
        assert!(Cli::try_parse_from(["board", "runs", "--kind", "unknown"]).is_err());
        assert!(Cli::try_parse_from(["board", "runs", "--origin", "unknown"]).is_err());
        assert!(Cli::try_parse_from(["board", "runs", "--state", "unknown"]).is_err());

        let cli = Cli::try_parse_from([
            "board",
            "logs",
            "run-01a2b3",
            "-f",
            "--after-seq",
            "5",
            "--limit",
            "100",
        ])
        .unwrap();
        let Command::Logs(logs) = cli.command else {
            panic!("expected logs");
        };
        assert_eq!(logs.id.as_str(), "run-01a2b3");
        assert!(logs.follow);
        assert_eq!(logs.after_seq, Some(5));
        assert_eq!(logs.limit, Some(100));
        assert!(!logs.transcript);
        assert_eq!(logs.entry, None);
        assert!(!logs.raw);

        let cli = Cli::try_parse_from([
            "board",
            "logs",
            "run-01a2b3",
            "--transcript",
            "--entry",
            "3",
        ])
        .unwrap();
        let Command::Logs(logs) = cli.command else {
            panic!("expected logs");
        };
        assert!(logs.transcript);
        assert_eq!(logs.entry.map(std::num::NonZeroUsize::get), Some(3));
        assert!(!logs.raw);

        let cli =
            Cli::try_parse_from(["board", "logs", "run-01a2b3", "--transcript", "--raw"]).unwrap();
        let Command::Logs(logs) = cli.command else {
            panic!("expected logs");
        };
        assert!(logs.transcript);
        assert!(logs.raw);

        assert!(
            Cli::try_parse_from([
                "board",
                "logs",
                "run-01a2b3",
                "--transcript",
                "--entry",
                "0"
            ])
            .is_err()
        );
        assert!(
            Cli::try_parse_from(["board", "logs", "run-01a2b3", "-f", "--transcript"]).is_err()
        );
        assert!(
            Cli::try_parse_from(["board", "logs", "run-01a2b3", "--entry", "1", "--raw"]).is_err()
        );

        let cli = Cli::try_parse_from(["board", "steer", "run-01a2b3", "focus on tests"]).unwrap();
        assert!(matches!(cli.command, Command::Steer { .. }));

        let cli = Cli::try_parse_from(["board", "cancel", "run-01a2b3", "--reason", "superseded"])
            .unwrap();
        assert!(matches!(cli.command, Command::Cancel { .. }));

        let cli = Cli::try_parse_from(["board", "attach", "run-01a2b3", "--dry-run"]).unwrap();
        assert!(matches!(cli.command, Command::Attach { dry_run: true, .. }));
    }

    #[test]
    fn add_and_update_requires_flags_parse_and_conflict_cleanly() {
        let cli = Cli::try_parse_from([
            "board",
            "add",
            "Rotate certs",
            "--requires",
            "custody:vps-operator",
            "--requires",
            "os:macos",
        ])
        .unwrap();
        let Command::Add(add) = cli.command else {
            panic!("expected add");
        };
        assert_eq!(add.requires, vec!["custody:vps-operator", "os:macos"]);

        let cli = Cli::try_parse_from([
            "board",
            "update",
            "factory-12",
            "--requires",
            "custody:vps-operator",
            "--requires",
            "os:macos",
        ])
        .unwrap();
        let Command::Update(update) = cli.command else {
            panic!("expected update");
        };
        assert_eq!(update.requires, vec!["custody:vps-operator", "os:macos"]);
        assert!(!update.clear_requires);

        let cli =
            Cli::try_parse_from(["board", "update", "factory-12", "--clear-requires"]).unwrap();
        let Command::Update(update) = cli.command else {
            panic!("expected update");
        };
        assert!(update.requires.is_empty());
        assert!(update.clear_requires);

        let cli = Cli::try_parse_from(["board", "update", "factory-12", "--requires", ""]).unwrap();
        let Command::Update(update) = cli.command else {
            panic!("expected update");
        };
        assert_eq!(update.requires, vec![""]);
        assert!(!update.clear_requires);

        assert!(
            Cli::try_parse_from([
                "board",
                "update",
                "factory-12",
                "--requires",
                "custody:vps-operator",
                "--clear-requires",
            ])
            .is_err()
        );
    }

    #[test]
    fn board_update_requires_flags_parse_and_conflict_cleanly() {
        let cli = Cli::try_parse_from([
            "board",
            "board",
            "update",
            "orca-plugins",
            "--requires",
            "os:macos",
            "--requires",
            "arch:arm64",
        ])
        .unwrap();
        let Command::Board(BoardCommand::Update {
            slug,
            requires,
            clear_requires,
            ..
        }) = cli.command
        else {
            panic!("expected board update");
        };
        assert_eq!(slug.as_str(), "orca-plugins");
        assert_eq!(requires, vec!["os:macos", "arch:arm64"]);
        assert!(!clear_requires);

        let cli = Cli::try_parse_from([
            "board",
            "board",
            "update",
            "orca-plugins",
            "--clear-requires",
        ])
        .unwrap();
        let Command::Board(BoardCommand::Update {
            requires,
            clear_requires,
            ..
        }) = cli.command
        else {
            panic!("expected board update");
        };
        assert!(requires.is_empty());
        assert!(clear_requires);

        assert!(
            Cli::try_parse_from([
                "board",
                "board",
                "update",
                "orca-plugins",
                "--requires",
                "os:macos",
                "--clear-requires",
            ])
            .is_err()
        );
    }

    #[test]
    fn cli_parses_leases_unlease_and_lease_release_and_force_flags() {
        let cli = Cli::try_parse_from([
            "board",
            "leases",
            "--board",
            "agent-board",
            "--mine",
            "--task",
            "agent-board-366",
            "--repo",
            "github.com/syz51/agent-board",
        ])
        .unwrap();
        let Command::Leases {
            board,
            mine,
            task,
            repo,
        } = cli.command
        else {
            panic!("expected leases");
        };
        assert_eq!(board.unwrap().as_str(), "agent-board");
        assert!(mine);
        assert_eq!(task.unwrap().as_str(), "agent-board-366");
        assert_eq!(repo.as_deref(), Some("github.com/syz51/agent-board"));

        let cli = Cli::try_parse_from(["board", "unlease", "42", "main-merge"]).unwrap();
        let Command::Unlease { targets, dir } = cli.command else {
            panic!("expected unlease");
        };
        assert_eq!(targets, vec!["42", "main-merge"]);
        assert!(dir.is_none());

        let cli =
            Cli::try_parse_from(["board", "lease", "--release", "#42", "main-merge"]).unwrap();
        let Command::Lease {
            globs,
            release,
            force,
            ..
        } = cli.command
        else {
            panic!("expected lease");
        };
        assert!(globs.is_empty());
        assert_eq!(release, vec!["#42", "main-merge"]);
        assert!(!force);

        let cli = Cli::try_parse_from(["board", "lease", "--force", "list"]).unwrap();
        let Command::Lease { globs, force, .. } = cli.command else {
            panic!("expected lease");
        };
        assert_eq!(globs, vec!["list"]);
        assert!(force);

        let cli = Cli::try_parse_from(["board", "lease", "--board", "agent-board", "src/lib.rs"])
            .unwrap();
        let Command::Lease { globs, board, .. } = cli.command else {
            panic!("expected lease");
        };
        assert_eq!(globs, vec!["src/lib.rs"]);
        assert_eq!(board.as_ref().map(BoardSlug::as_str), Some("agent-board"));

        assert!(Cli::try_parse_from(["board", "lease"]).is_err());
        assert!(Cli::try_parse_from(["board", "lease", "src/**", "--release", "42"]).is_err());
        assert!(Cli::try_parse_from(["board", "lease", "--release", "42", "--force"]).is_err());
        assert!(
            Cli::try_parse_from([
                "board",
                "lease",
                "--board",
                "agent-board",
                "--release",
                "42"
            ])
            .is_err()
        );
    }

    #[test]
    fn cli_parses_expedite_flag_on_update_and_add() {
        let cli =
            Cli::try_parse_from(["board", "update", "factory-12", "--expedite", "true"]).unwrap();
        let Command::Update(update) = cli.command else {
            panic!("expected update");
        };
        assert_eq!(update.expedite, Some(true));

        let cli =
            Cli::try_parse_from(["board", "update", "factory-12", "--expedite", "false"]).unwrap();
        let Command::Update(update) = cli.command else {
            panic!("expected update");
        };
        assert_eq!(update.expedite, Some(false));

        let cli = Cli::try_parse_from([
            "board",
            "add",
            "Urgent task",
            "--board",
            "factory",
            "--expedite",
            "true",
        ])
        .unwrap();
        let Command::Add(add) = cli.command else {
            panic!("expected add");
        };
        assert_eq!(add.expedite, Some(true));
    }

    #[test]
    fn cli_aliases_and_priority_normalization_parse_cleanly() {
        // `board list` -> `Command::Ls`
        let cli = Cli::try_parse_from(["board", "list", "--ready", "--board", "factory"]).unwrap();
        let Command::Ls(ls) = cli.command else {
            panic!("expected ls");
        };
        assert!(ls.ready);
        assert_eq!(ls.board.as_ref().map(BoardSlug::as_str), Some("factory"));

        // `board lease-paths` -> `Command::Lease`
        let cli = Cli::try_parse_from(["board", "lease-paths", "--task", "factory-12", "src/**"])
            .unwrap();
        let Command::Lease { globs, task, .. } = cli.command else {
            panic!("expected lease");
        };
        assert_eq!(globs, vec!["src/**"]);
        assert_eq!(task.as_ref().map(TaskId::as_str), Some("factory-12"));

        // `board add --acceptance` and `--priority 1|2|3|P1|P2|P3`
        for (raw, expected) in [
            ("p1", Priority::P1),
            ("p2", Priority::P2),
            ("p3", Priority::P3),
            ("1", Priority::P1),
            ("2", Priority::P2),
            ("3", Priority::P3),
            ("P1", Priority::P1),
            ("P2", Priority::P2),
            ("P3", Priority::P3),
        ] {
            let cli = Cli::try_parse_from([
                "board",
                "add",
                "Task",
                "--acceptance",
                "tests pass",
                "--priority",
                raw,
            ])
            .unwrap();
            let Command::Add(add) = cli.command else {
                panic!("expected add");
            };
            assert_eq!(add.resolved_acceptance(), "tests pass");
            assert_eq!(add.priority, Some(expected), "{raw}");

            let cli = Cli::try_parse_from([
                "board",
                "update",
                "factory-12",
                "--acceptance",
                "checks pass",
                "--priority",
                raw,
            ])
            .unwrap();
            let Command::Update(update) = cli.command else {
                panic!("expected update");
            };
            assert_eq!(update.resolved_acceptance().as_deref(), Some("checks pass"));
            assert_eq!(update.priority, Some(expected), "{raw}");
        }

        // Invalid priority values are rejected and still list canonical p1, p2, p3.
        for bad in ["0", "4", "p4", "high"] {
            let err = Cli::try_parse_from(["board", "add", "Task", "--priority", bad])
                .unwrap_err()
                .to_string();
            assert!(
                err.contains("[possible values: p1, p2, p3]"),
                "{bad}: {err}"
            );
        }

        // Alias subcommand help keeps its `--json` shape.
        let mut cmd = command();
        for (alias, shape) in [
            (
                "list",
                "a JSON array of task objects [{id, board, title, status, priority, owner, ready, ...}]",
            ),
            (
                "lease-paths",
                "{leases: [...], conflicts: [...], warning?}, or {released: [...]} with `--release` or `lease release`",
            ),
        ] {
            let err = cmd
                .try_get_matches_from_mut(["board", alias, "--help"])
                .unwrap_err();
            let help = err.to_string();
            assert!(help.contains(shape), "board {alias} --help: {help}");
        }
    }

    #[test]
    fn handoff_parses_optional_set_alias_and_task_id_and_rejects_invalid_positionals() {
        for (argv, expected_task) in [
            (
                &[
                    "board",
                    "handoff",
                    "factory-12",
                    "--now",
                    "editing",
                    "--next",
                    "test",
                ][..],
                Some("factory-12"),
            ),
            (
                &[
                    "board", "handoff", "set", "--now", "editing", "--next", "test",
                ][..],
                None,
            ),
            (
                &[
                    "board",
                    "handoff",
                    "set",
                    "factory-12",
                    "--now",
                    "editing",
                    "--next",
                    "test",
                ][..],
                Some("factory-12"),
            ),
            (&["board", "handoff", "factory-12"][..], Some("factory-12")),
        ] {
            let cli = Cli::try_parse_from(argv).unwrap();
            assert!(cli.command.check_cli_guards().is_ok(), "{argv:?}");
            let Command::Handoff {
                args, now, next, ..
            } = cli.command
            else {
                panic!("expected handoff");
            };
            let task = parse_handoff_args(&args, now.is_some() && next.is_some()).unwrap();
            assert_eq!(task.as_ref().map(TaskId::as_str), expected_task, "{argv:?}");
        }

        // `set` without `--now`/`--next`, non-TaskId positional words, and extra positionals are
        // rejected with a targeted per-agent hint instead of clap's bare unexpected-argument error.
        for bad in [
            &["board", "handoff", "set"][..],
            &["board", "handoff", "set", "factory-12"],
            &["board", "handoff", "set", "--board", "factory"],
            &["board", "handoff", "set", "--of", "t3:7f3a"],
            &["board", "handoff", "not-a-task"],
            &["board", "handoff", "t3:7f3a"],
            &["board", "handoff", "foo", "bar"],
            &[
                "board",
                "handoff",
                "factory-12",
                "extra",
                "--now",
                "a",
                "--next",
                "b",
            ],
            &[
                "board",
                "handoff",
                "set",
                "not-a-task",
                "--now",
                "a",
                "--next",
                "b",
            ],
            &[
                "board",
                "handoff",
                "set",
                "factory-12",
                "extra",
                "--now",
                "a",
                "--next",
                "b",
            ],
            &[
                "board", "handoff", "set", "set", "--now", "a", "--next", "b",
            ],
        ] {
            let cli = Cli::try_parse_from(bad).unwrap();
            let err = cli.command.check_cli_guards().unwrap_err().to_string();
            assert!(
                err.contains("per-agent")
                    && err.contains("--of <agent>")
                    && err.contains("--now")
                    && err.contains("--next"),
                "{bad:?}: {err}"
            );
        }
    }

    #[test]
    fn handoff_parses_ignored_board_flag_without_misleading_tip() {
        for (argv, expected_board, expected_task) in [
            (
                &["board", "handoff", "--board", "factory"][..],
                "factory",
                None,
            ),
            (
                &[
                    "board", "handoff", "--board", "factory", "--now", "editing", "--next", "test",
                ][..],
                "factory",
                None,
            ),
            (
                &[
                    "board", "handoff", "set", "--board", "factory", "--now", "editing", "--next",
                    "test",
                ][..],
                "factory",
                None,
            ),
            (
                &["board", "handoff", "--board", "factory", "--of", "t3:7f3a"][..],
                "factory",
                None,
            ),
            (
                &["board", "handoff", "--board", "factory", "factory-12"][..],
                "factory",
                Some("factory-12"),
            ),
        ] {
            let cli = Cli::try_parse_from(argv).unwrap_or_else(|e| panic!("{argv:?}: {e}"));
            assert!(cli.command.check_cli_guards().is_ok(), "{argv:?}");
            let Command::Handoff {
                args,
                board,
                now,
                next,
                ..
            } = cli.command
            else {
                panic!("expected handoff");
            };
            assert_eq!(
                board.as_ref().map(BoardSlug::as_str),
                Some(expected_board),
                "{argv:?}"
            );
            let task = parse_handoff_args(&args, now.is_some() && next.is_some()).unwrap();
            assert_eq!(task.as_ref().map(TaskId::as_str), expected_task, "{argv:?}");
        }

        // Missing value for `--board` must not emit clap's misleading `-- --board` tip.
        let missing = Cli::try_parse_from(["board", "handoff", "--board"])
            .unwrap_err()
            .to_string();
        assert!(!missing.contains("-- --board"), "{missing}");

        // Invalid board slug is rejected at the CLI boundary.
        assert!(Cli::try_parse_from(["board", "handoff", "--board", "BAD SLUG"]).is_err());
    }

    #[test]
    fn feedback_subcommand_guard_refuses_bare_words_and_allows_real_reports() {
        for word in [
            "list", "ls", "LIST", "  ls ", "show", "status", "view", "get", "open", "live",
            "resolve", "add", "new", "create", "help",
        ] {
            let cli = Cli::try_parse_from(["board", "feedback", word]).unwrap();
            let err = cli.command.check_cli_guards().unwrap_err().to_string();
            assert!(
                err.contains("board ls --board board-feedback") && err.contains("not sent"),
                "{word:?}: {err}"
            );
        }

        // Explicit flags or multi-word text pass the guard.
        for args in [
            &["board", "feedback", "--about", "board", "list"][..],
            &["board", "feedback", "--signature", "sig", "ls"],
            &["board", "feedback", "--activity", "review", "list"],
            &["board", "feedback", "--source", "capture", "ls"],
            &["board", "feedback", "list command is slow"],
            &["board", "feedback", "list\nextra context"],
            &["board", "feedback", "slow"],
        ] {
            let cli = Cli::try_parse_from(args).unwrap();
            assert!(cli.command.check_cli_guards().is_ok(), "{args:?}");
        }
    }

    #[test]
    fn done_accepts_optional_positional_summary_and_rejects_duplicate_summary() {
        for args in [
            &[
                "board",
                "done",
                "factory-12",
                "Shipped it",
                "--commit",
                "abc",
            ][..],
            &[
                "board",
                "done",
                "factory-12",
                "--commit",
                "abc",
                "Shipped it",
            ],
            &[
                "board",
                "done",
                "factory-12",
                "--summary",
                "Shipped it",
                "--commit",
                "abc",
            ],
            &[
                "board",
                "done",
                "factory-12",
                "--note",
                "Shipped it",
                "--commit",
                "abc",
            ],
        ] {
            let cli = Cli::try_parse_from(args).unwrap();
            let Command::Done(done) = cli.command else {
                panic!("expected done");
            };
            assert_eq!(done.id.as_str(), "factory-12");
            assert_eq!(done.resolved_summary(), Some("Shipped it"), "{args:?}");
        }

        let cli = Cli::try_parse_from(["board", "done", "factory-12", "--commit", "abc"]).unwrap();
        let Command::Done(done) = cli.command else {
            panic!("expected done");
        };
        assert_eq!(done.resolved_summary(), None);

        // Passing both positional summary and --summary/--note is refused with a clear conflict.
        for bad in [
            &[
                "board",
                "done",
                "factory-12",
                "pos",
                "--summary",
                "flag",
                "--commit",
                "abc",
            ][..],
            &[
                "board",
                "done",
                "factory-12",
                "--summary",
                "flag",
                "pos",
                "--commit",
                "abc",
            ],
            &[
                "board",
                "done",
                "factory-12",
                "pos",
                "--note",
                "flag",
                "--commit",
                "abc",
            ],
        ] {
            let err = Cli::try_parse_from(bad).unwrap_err().to_string();
            assert!(
                err.contains("cannot be used with") && err.contains("--summary"),
                "{bad:?}: {err}"
            );
        }

        // Passing both --summary and --note is refused as duplicate --summary.
        let err = Cli::try_parse_from([
            "board",
            "done",
            "factory-12",
            "--summary",
            "a",
            "--note",
            "b",
            "--commit",
            "abc",
        ])
        .unwrap_err()
        .to_string();
        assert!(
            err.contains("cannot be used multiple times") && err.contains("--summary"),
            "{err}"
        );

        let mut cmd = command();
        let help = cmd
            .try_get_matches_from_mut(["board", "done", "--help"])
            .unwrap_err()
            .to_string();
        assert!(help.contains("[SUMMARY]"), "{help}");
        assert!(help.contains("--summary"), "{help}");
        assert!(help.contains("note"), "{help}");
        assert!(
            help.contains(&format!("1-{EVIDENCE_ITEMS_MAX} items total")),
            "board done --help must state the 1-{EVIDENCE_ITEMS_MAX} total evidence limit: {help}"
        );
    }

    #[test]
    fn done_guard_requires_evidence_and_names_cli_flags() {
        for bad in [
            &["board", "done", "factory-12"][..],
            &["board", "done", "factory-12", "Shipped it"],
            &["board", "done", "factory-12", "--summary", "Shipped it"],
            &["board", "done", "factory-12", "--take"],
        ] {
            let cli = Cli::try_parse_from(bad).unwrap();
            let err = cli.command.check_cli_guards().unwrap_err().to_string();
            assert!(
                err.contains("done needs evidence")
                    && err.contains("--check <cmd> --exit <code>")
                    && err.contains("--commit <sha>")
                    && err.contains("--pr <url>")
                    && err.contains("--artifact <path>"),
                "{bad:?}: {err}"
            );
        }

        // Unpaired --check or --exit fails locally with the pairing hint.
        for unpaired in [
            &["board", "done", "factory-12", "--check", "cargo test"][..],
            &["board", "done", "factory-12", "--exit", "0"],
        ] {
            let cli = Cli::try_parse_from(unpaired).unwrap();
            let err = cli.command.check_cli_guards().unwrap_err().to_string();
            assert!(
                err.contains("pair every --check with an --exit code"),
                "{unpaired:?}: {err}"
            );
        }

        // Any valid evidence flag passes the local guard.
        for good in [
            &[
                "board",
                "done",
                "factory-12",
                "--check",
                "cargo test",
                "--exit",
                "0",
            ][..],
            &["board", "done", "factory-12", "--commit", "abc1234"],
            &[
                "board",
                "done",
                "factory-12",
                "--pr",
                "https://github.com/syz51/agent-board/pull/1",
            ],
            &[
                "board",
                "done",
                "factory-12",
                "--artifact",
                "docs/report.md",
            ],
        ] {
            let cli = Cli::try_parse_from(good).unwrap();
            assert!(cli.command.check_cli_guards().is_ok(), "{good:?}");
        }
    }

    #[test]
    fn add_and_update_blocker_and_blockers_flags_parse_all_forms_and_show_aliases() {
        let ids = |xs: &[&str]| -> Vec<TaskId> { xs.iter().map(|s| s.parse().unwrap()).collect() };

        // `board add`: omitted, single, repeated, comma-separated, mixed, empty segments, and empty string.
        for (argv, expected) in [
            (&["board", "add", "T"][..], &[][..]),
            (
                &["board", "add", "T", "--blocker", "factory-1"],
                &["factory-1"],
            ),
            (
                &["board", "add", "T", "--blockers", "factory-1"],
                &["factory-1"],
            ),
            (
                &[
                    "board",
                    "add",
                    "T",
                    "--blocker",
                    "factory-1",
                    "--blocker",
                    "factory-2",
                ],
                &["factory-1", "factory-2"],
            ),
            (
                &[
                    "board",
                    "add",
                    "T",
                    "--blockers",
                    "factory-1",
                    "--blockers",
                    "factory-2",
                ],
                &["factory-1", "factory-2"],
            ),
            (
                &["board", "add", "T", "--blocker", "factory-1, factory-2"],
                &["factory-1", "factory-2"],
            ),
            (
                &[
                    "board",
                    "add",
                    "T",
                    "--blockers",
                    "factory-1, , factory-2,",
                    "--blocker",
                    "factory-3",
                ],
                &["factory-1", "factory-2", "factory-3"],
            ),
            (&["board", "add", "T", "--blockers", ""], &[]),
            (&["board", "add", "T", "--blocker", " , "], &[]),
        ] {
            let cli = Cli::try_parse_from(argv).unwrap_or_else(|e| panic!("{argv:?}: {e}"));
            assert!(cli.command.check_cli_guards().is_ok(), "{argv:?}");
            let Command::Add(add) = cli.command else {
                panic!("expected add");
            };
            assert_eq!(add.parsed_blockers().unwrap(), ids(expected), "{argv:?}");
        }

        // `board update`: omitted -> None; empty value clears -> Some([]); single/repeated/comma/mixed.
        let cli = Cli::try_parse_from(["board", "update", "factory-12", "--title", "x"]).unwrap();
        assert!(cli.command.check_cli_guards().is_ok());
        let Command::Update(update) = cli.command else {
            panic!("expected update");
        };
        assert_eq!(update.parsed_blockers().unwrap(), None);

        for (argv, expected) in [
            (
                &["board", "update", "factory-12", "--blockers", ""][..],
                &[][..],
            ),
            (&["board", "update", "factory-12", "--blocker", ""], &[]),
            (&["board", "update", "factory-12", "--blockers", " , "], &[]),
            (
                &["board", "update", "factory-12", "--blockers", "factory-1"],
                &["factory-1"],
            ),
            (
                &["board", "update", "factory-12", "--blocker", "factory-1"],
                &["factory-1"],
            ),
            (
                &[
                    "board",
                    "update",
                    "factory-12",
                    "--blockers",
                    "factory-1, factory-2",
                ],
                &["factory-1", "factory-2"],
            ),
            (
                &[
                    "board",
                    "update",
                    "factory-12",
                    "--blocker",
                    "factory-1, factory-2",
                ],
                &["factory-1", "factory-2"],
            ),
            (
                &[
                    "board",
                    "update",
                    "factory-12",
                    "--blocker",
                    "factory-1",
                    "--blocker",
                    "factory-2",
                ],
                &["factory-1", "factory-2"],
            ),
            (
                &[
                    "board",
                    "update",
                    "factory-12",
                    "--blockers",
                    "factory-1, , factory-2,",
                    "--blocker",
                    "factory-3",
                ],
                &["factory-1", "factory-2", "factory-3"],
            ),
        ] {
            let cli = Cli::try_parse_from(argv).unwrap_or_else(|e| panic!("{argv:?}: {e}"));
            assert!(cli.command.check_cli_guards().is_ok(), "{argv:?}");
            let Command::Update(update) = cli.command else {
                panic!("expected update");
            };
            assert_eq!(
                update.parsed_blockers().unwrap(),
                Some(ids(expected)),
                "{argv:?}"
            );
        }

        // Invalid blocker task ids fail validation before sending any request.
        for bad in [
            &["board", "add", "T", "--blocker", "not_a_task"][..],
            &["board", "add", "T", "--blockers", "factory-1,not_a_task"],
            &["board", "update", "factory-12", "--blocker", "not_a_task"],
            &[
                "board",
                "update",
                "factory-12",
                "--blockers",
                "factory-1,not_a_task",
            ],
        ] {
            let cli = Cli::try_parse_from(bad).unwrap();
            let err = cli.command.check_cli_guards().unwrap_err().to_string();
            assert!(err.contains("blocker \"not_a_task\""), "{bad:?}: {err}");
        }

        // `board add --help` and `board update --help` show the visible aliases.
        let mut cmd = command();
        let add_help = cmd
            .try_get_matches_from_mut(["board", "add", "--help"])
            .unwrap_err()
            .to_string();
        assert!(
            add_help.contains("--blocker <BLOCKERS>") && add_help.contains("[alias: --blockers]"),
            "{add_help}"
        );

        let update_help = cmd
            .try_get_matches_from_mut(["board", "update", "--help"])
            .unwrap_err()
            .to_string();
        assert!(
            update_help.contains("--blockers <BLOCKERS>")
                && update_help.contains("[alias: --blocker]"),
            "{update_help}"
        );
    }

    #[test]
    fn update_reason_accepts_blocked_reason_aliases_and_shows_visible_alias() {
        for argv in [
            &[
                "board",
                "update",
                "factory-12",
                "--status",
                "blocked",
                "--reason",
                "waiting on ask #1",
            ][..],
            &[
                "board",
                "update",
                "factory-12",
                "--status",
                "blocked",
                "--blocked-reason",
                "waiting on ask #1",
            ],
            &[
                "board",
                "update",
                "factory-12",
                "--status",
                "blocked",
                "--blocked-reason=waiting on ask #1",
            ],
            &[
                "board",
                "update",
                "factory-12",
                "--status",
                "blocked",
                "--blocked_reason",
                "waiting on ask #1",
            ],
            &[
                "board",
                "update",
                "factory-12",
                "--status",
                "blocked",
                "--blocked_reason=waiting on ask #1",
            ],
        ] {
            let cli = Cli::try_parse_from(argv).unwrap_or_else(|e| panic!("{argv:?}: {e}"));
            assert!(cli.command.check_cli_guards().is_ok(), "{argv:?}");
            assert!(cli.command.check_text_limits().is_ok(), "{argv:?}");
            let Command::Update(update) = cli.command else {
                panic!("expected update");
            };
            assert_eq!(update.id.as_str(), "factory-12", "{argv:?}");
            assert_eq!(update.status, Some(TaskStatus::Blocked), "{argv:?}");
            assert_eq!(
                update.reason.as_deref(),
                Some("waiting on ask #1"),
                "{argv:?}"
            );
        }

        // Passing the canonical flag alongside an alias (or two aliases) is refused as a duplicate.
        for bad in [
            &[
                "board",
                "update",
                "factory-12",
                "--status",
                "blocked",
                "--reason",
                "a",
                "--blocked-reason",
                "b",
            ][..],
            &[
                "board",
                "update",
                "factory-12",
                "--status",
                "blocked",
                "--blocked-reason",
                "a",
                "--blocked_reason",
                "b",
            ],
        ] {
            let err = Cli::try_parse_from(bad).unwrap_err().to_string();
            assert!(
                err.contains("cannot be used multiple times") && err.contains("--reason"),
                "{bad:?}: {err}"
            );
        }

        // `board update --help` shows `--blocked-reason` as a visible alias on `--reason`,
        // while keeping `--blocked_reason` hidden.
        let mut cmd = command();
        let update_help = cmd
            .try_get_matches_from_mut(["board", "update", "--help"])
            .unwrap_err()
            .to_string();
        assert!(
            update_help.contains("--reason <REASON>")
                && update_help.contains("[alias: --blocked-reason]"),
            "{update_help}"
        );
        assert!(
            !update_help.contains("--blocked_reason"),
            "underscore alias should stay hidden from --help: {update_help}"
        );
        let help_words = update_help.split_whitespace().collect::<Vec<_>>().join(" ");
        assert!(
            help_words.contains(
                "blocks other agents from claiming even after blockers complete; use --status open with --blockers if waiting only on blockers"
            ),
            "{update_help}"
        );
        assert!(
            help_words.contains(
                "`open` to `doing` uses `board claim` (`open` to `review` claims for you if claimable)"
            ),
            "{update_help}"
        );
    }

    #[test]
    fn task_id_commands_accept_matching_board_and_refuse_mismatch() {
        // Matching `--board` (both before and after the task id, including hyphenated board slugs
        // and multi-id commands) parses cleanly and passes CLI guards.
        for argv in [
            &["board", "show", "agent-board-546", "--board", "agent-board"][..],
            &["board", "show", "--board", "agent-board", "agent-board-546"],
            &[
                "board",
                "show",
                "agent-board-546",
                "agent-board-547",
                "--board",
                "agent-board",
            ],
            &[
                "board",
                "show",
                "--board",
                "agent-board",
                "agent-board-546",
                "agent-board-547",
            ],
            &["board", "claim", "factory-12", "--board", "factory"],
            &["board", "claim", "--board", "factory", "factory-12"],
            &["board", "release", "factory-12", "--board", "factory"],
            &["board", "take", "factory-12", "--board", "factory"],
            &[
                "board",
                "update",
                "factory-12",
                "--board",
                "factory",
                "--status",
                "review",
            ],
            &[
                "board",
                "update",
                "--board",
                "factory",
                "factory-12",
                "--status",
                "review",
            ],
            &[
                "board",
                "rank",
                "factory-12",
                "factory-13",
                "--board",
                "factory",
            ],
            &[
                "board",
                "rank",
                "--board",
                "factory",
                "factory-12",
                "factory-13",
            ],
            &[
                "board",
                "rank",
                "--board",
                "factory",
                "--clear-others",
                "factory-12",
                "factory-13",
            ],
            &[
                "board",
                "done",
                "factory-12",
                "--board",
                "factory",
                "--commit",
                "abc1234",
            ],
            &[
                "board",
                "done",
                "--board",
                "factory",
                "factory-12",
                "Shipped it",
                "--commit",
                "abc1234",
            ],
            &[
                "board",
                "note",
                "factory-12",
                "Checked",
                "--board",
                "factory",
            ],
            &[
                "board",
                "note",
                "--board",
                "factory",
                "factory-12",
                "Checked",
            ],
            &[
                "board",
                "note",
                "factory-12",
                "--board",
                "factory",
                "Checked",
            ],
            &[
                "board",
                "resolve",
                "board-feedback-1",
                "--board",
                "board-feedback",
                "--declined",
                "works as designed",
            ],
            &[
                "board",
                "approved",
                "take",
                "factory-12",
                "--board",
                "factory",
                "--said",
                "take it",
            ],
            &[
                "board",
                "approved",
                "accept",
                "factory-12",
                "--board",
                "factory",
                "--said",
                "accept it",
            ],
            &[
                "board",
                "approved",
                "expedite",
                "factory-12",
                "--board",
                "factory",
                "--said",
                "fast lane",
            ],
        ] {
            let cli = Cli::try_parse_from(argv).unwrap_or_else(|e| panic!("{argv:?}: {e}"));
            assert!(cli.command.check_cli_guards().is_ok(), "{argv:?}");
        }

        // Mismatched `--board` fails locally with a clear message naming the task id, its board,
        // the passed `--board`, and stating that task ids carry their board.
        for (argv, bad_id, id_board, passed_board) in [
            (
                &["board", "show", "dotfiles-1", "--board", "agent-board"][..],
                "dotfiles-1",
                "dotfiles",
                "agent-board",
            ),
            (
                &[
                    "board",
                    "show",
                    "factory-1",
                    "other-2",
                    "--board",
                    "factory",
                ],
                "other-2",
                "other",
                "factory",
            ),
            (
                &["board", "claim", "--board", "other", "factory-12"],
                "factory-12",
                "factory",
                "other",
            ),
            (
                &["board", "release", "factory-12", "--board", "other"],
                "factory-12",
                "factory",
                "other",
            ),
            (
                &["board", "take", "factory-12", "--board", "other"],
                "factory-12",
                "factory",
                "other",
            ),
            (
                &[
                    "board",
                    "update",
                    "--board",
                    "other",
                    "factory-12",
                    "--status",
                    "review",
                ],
                "factory-12",
                "factory",
                "other",
            ),
            (
                &[
                    "board",
                    "rank",
                    "factory-1",
                    "other-2",
                    "--board",
                    "factory",
                ],
                "other-2",
                "other",
                "factory",
            ),
            (
                &[
                    "board",
                    "rank",
                    "--board",
                    "other",
                    "factory-1",
                    "factory-2",
                ],
                "factory-1",
                "factory",
                "other",
            ),
            (
                &[
                    "board",
                    "rank",
                    "--board",
                    "factory",
                    "factory-1",
                    "other-2",
                ],
                "other-2",
                "other",
                "factory",
            ),
            (
                &[
                    "board",
                    "done",
                    "factory-12",
                    "--board",
                    "other",
                    "--commit",
                    "abc1234",
                ],
                "factory-12",
                "factory",
                "other",
            ),
            (
                &["board", "note", "factory-12", "hello", "--board", "other"],
                "factory-12",
                "factory",
                "other",
            ),
            (
                &[
                    "board",
                    "resolve",
                    "board-feedback-1",
                    "--board",
                    "factory",
                    "--declined",
                    "no",
                ],
                "board-feedback-1",
                "board-feedback",
                "factory",
            ),
            (
                &[
                    "board",
                    "approved",
                    "take",
                    "factory-12",
                    "--board",
                    "other",
                    "--said",
                    "take it",
                ],
                "factory-12",
                "factory",
                "other",
            ),
            (
                &[
                    "board",
                    "approved",
                    "accept",
                    "factory-12",
                    "--board",
                    "other",
                    "--said",
                    "accept it",
                ],
                "factory-12",
                "factory",
                "other",
            ),
            (
                &[
                    "board",
                    "approved",
                    "expedite",
                    "factory-12",
                    "--board",
                    "other",
                    "--said",
                    "fast lane",
                ],
                "factory-12",
                "factory",
                "other",
            ),
        ] {
            let cli = Cli::try_parse_from(argv).unwrap_or_else(|e| panic!("{argv:?}: {e}"));
            let err = cli
                .command
                .check_cli_guards()
                .expect_err(&format!("{argv:?} should fail"))
                .to_string();
            assert!(
                err.contains(bad_id)
                    && err.contains(&format!("belongs to board {id_board}"))
                    && err.contains(&format!("--board {passed_board}"))
                    && err.contains("task ids carry their board")
                    && err.contains("drop --board"),
                "{argv:?}: {err}"
            );
        }

        // `--board` stays off the top-level options (not every subcommand uses it).
        assert!(
            Cli::try_parse_from(["board", "--board", "factory", "show", "factory-12"]).is_err()
        );
    }

    #[test]
    fn ls_done_parses_and_conflicts_with_open_and_status() {
        for argv in [
            &["board", "ls", "--done"][..],
            &["board", "list", "--done", "--board", "factory"],
        ] {
            let cli = Cli::try_parse_from(argv).unwrap_or_else(|e| panic!("{argv:?}: {e}"));
            let Command::Ls(ls) = cli.command else {
                panic!("expected ls");
            };
            assert!(ls.done, "{argv:?}");
            assert!(!ls.open, "{argv:?}");
            assert!(ls.status.is_empty(), "{argv:?}");
        }

        for (bad, expected_a, expected_b) in [
            (&["board", "ls", "--done", "--open"][..], "--done", "--open"),
            (&["board", "ls", "--open", "--done"], "--open", "--done"),
            (
                &["board", "ls", "--done", "--status", "done"],
                "--done",
                "--status",
            ),
            (
                &["board", "ls", "--status", "done", "--done"],
                "--status",
                "--done",
            ),
            (
                &["board", "ls", "--done", "--status", "open,doing"],
                "--done",
                "--status",
            ),
            (
                &["board", "ls", "--status", "open,doing", "--done"],
                "--status",
                "--done",
            ),
        ] {
            let err = Cli::try_parse_from(bad).unwrap_err().to_string();
            assert!(
                err.contains("cannot be used with")
                    && err.contains(expected_a)
                    && err.contains(expected_b),
                "{bad:?}: {err}"
            );
        }

        let mut cmd = command();
        let help = cmd
            .try_get_matches_from_mut(["board", "ls", "--help"])
            .unwrap_err()
            .to_string();
        assert!(
            help.contains("--done") && help.contains("--status done"),
            "{help}"
        );
    }

    #[test]
    fn free_text_options_accept_hyphen_prefixed_values() {
        // `board add` with Markdown bullets and `--`-prefixed values.
        let cli = Cli::try_parse_from([
            "board",
            "add",
            "Support Markdown bullets",
            "--board",
            "factory",
            "--body",
            "- first bullet\n- second bullet",
            "--accept",
            "- check 1\n- check 2",
            "--priority",
            "p2",
            "--auto",
            "false",
        ])
        .unwrap();
        let Command::Add(add) = cli.command else {
            panic!("expected Add");
        };
        assert_eq!(add.resolved_title(), "Support Markdown bullets");
        assert_eq!(add.body, "- first bullet\n- second bullet");
        assert_eq!(add.resolved_acceptance(), "- check 1\n- check 2");
        assert_eq!(add.priority, Some(Priority::P2));
        assert_eq!(add.auto, Some(false));

        // `--acceptance` alias and `--`-prefixed option values.
        let cli = Cli::try_parse_from([
            "board",
            "add",
            "Flag mention",
            "--body",
            "--body starts with double hyphen",
            "--acceptance",
            "- single check",
        ])
        .unwrap();
        let Command::Add(add) = cli.command else {
            panic!("expected Add");
        };
        assert_eq!(add.body, "--body starts with double hyphen");
        assert_eq!(add.resolved_acceptance(), "- single check");

        // `board update` free-text flags.
        let cli = Cli::try_parse_from([
            "board",
            "update",
            "factory-12",
            "--title",
            "- hyphen title",
            "--body",
            "- body bullet",
            "--accept",
            "- accept bullet",
            "--status",
            "blocked",
            "--reason",
            "- waiting on upstream",
        ])
        .unwrap();
        let Command::Update(upd) = cli.command else {
            panic!("expected Update");
        };
        assert_eq!(upd.title.as_deref(), Some("- hyphen title"));
        assert_eq!(upd.body.as_deref(), Some("- body bullet"));
        assert_eq!(
            upd.resolved_acceptance().as_deref(),
            Some("- accept bullet")
        );
        assert_eq!(upd.reason.as_deref(), Some("- waiting on upstream"));

        // Other free-text value options across commands.
        let cli = Cli::try_parse_from([
            "board",
            "claim",
            "factory-12",
            "--accept",
            "--verdict",
            "- accepted with evidence",
        ])
        .unwrap();
        let Command::Claim { verdict, .. } = cli.command else {
            panic!("expected Claim");
        };
        assert_eq!(verdict.as_deref(), Some("- accepted with evidence"));

        let cli = Cli::try_parse_from([
            "board",
            "done",
            "factory-12",
            "--commit",
            "abc1234",
            "--summary",
            "- fixed parser\n- added tests",
        ])
        .unwrap();
        let Command::Done(done) = cli.command else {
            panic!("expected Done");
        };
        assert_eq!(
            done.summary.as_deref(),
            Some("- fixed parser\n- added tests")
        );

        let cli = Cli::try_parse_from([
            "board",
            "handoff",
            "--now",
            "- step 1 done",
            "--next",
            "- step 2 next",
            "--blockers",
            "- waiting on review",
        ])
        .unwrap();
        let Command::Handoff {
            now,
            next,
            blockers,
            ..
        } = cli.command
        else {
            panic!("expected Handoff");
        };
        assert_eq!(now.as_deref(), Some("- step 1 done"));
        assert_eq!(next.as_deref(), Some("- step 2 next"));
        assert_eq!(blockers, "- waiting on review");

        let cli = Cli::try_parse_from([
            "board",
            "ask",
            "Pick one?",
            "--option",
            "- Option A",
            "--option",
            "--option-b",
        ])
        .unwrap();
        let Command::Ask { options, .. } = cli.command else {
            panic!("expected Ask");
        };
        assert_eq!(options, vec!["- Option A", "--option-b"]);

        let cli = Cli::try_parse_from([
            "board",
            "cancel",
            "run-01a2b3",
            "--reason",
            "- superseded by newer run",
        ])
        .unwrap();
        let Command::Cancel { reason, .. } = cli.command else {
            panic!("expected Cancel");
        };
        assert_eq!(reason.as_deref(), Some("- superseded by newer run"));

        for (flag, value) in [
            ("--forwarded", "- moved to upstream"),
            ("--declined", "- out of scope"),
            ("--fixed", "- enabled allow_hyphen_values"),
        ] {
            let cli =
                Cli::try_parse_from(["board", "resolve", "board-feedback-1", flag, value]).unwrap();
            let Command::Resolve {
                forwarded,
                declined,
                fixed,
                ..
            } = cli.command
            else {
                panic!("expected Resolve");
            };
            let actual = forwarded.or(declined).or(fixed);
            assert_eq!(actual.as_deref(), Some(value));
        }

        let cli = Cli::try_parse_from(["board", "ls", "--search", "--body"]).unwrap();
        let Command::Ls(ls) = cli.command else {
            panic!("expected Ls");
        };
        assert_eq!(ls.search.as_deref(), Some("--body"));

        let cli = Cli::try_parse_from(["board", "errors", "--grep", "- "]).unwrap();
        let Command::Errors { grep, .. } = cli.command else {
            panic!("expected Errors");
        };
        assert_eq!(grep.as_deref(), Some("- "));

        let cli = Cli::try_parse_from([
            "board", "board", "create", "demo", "--title", "- Demo", "--goal", "- Goal 1",
        ])
        .unwrap();
        let Command::Board(BoardCommand::Create { title, goal, .. }) = cli.command else {
            panic!("expected Board::Create");
        };
        assert_eq!(title, "- Demo");
        assert_eq!(goal, "- Goal 1");

        let cli = Cli::try_parse_from([
            "board", "board", "update", "demo", "--title", "- Demo 2", "--goal", "- Goal 2",
        ])
        .unwrap();
        let Command::Board(BoardCommand::Update { title, goal, .. }) = cli.command else {
            panic!("expected Board::Update");
        };
        assert_eq!(title.as_deref(), Some("- Demo 2"));
        assert_eq!(goal.as_deref(), Some("- Goal 2"));

        for argv in [
            &["board", "approved", "take", "factory-12", "--said", "- go"][..],
            &[
                "board",
                "approved",
                "accept",
                "factory-12",
                "--said",
                "- ok",
            ],
            &[
                "board",
                "approved",
                "expedite",
                "factory-12",
                "--said",
                "- fast",
            ],
            &["board", "approved", "answer", "1", "yes", "--said", "- yes"],
            &[
                "board",
                "approved",
                "usage",
                "--reserve",
                "10",
                "--said",
                "- lower",
            ],
            &[
                "board",
                "approved",
                "board",
                "update",
                "factory",
                "--parallel-tasks",
                "2",
                "--said",
                "- bump",
            ],
        ] {
            Cli::try_parse_from(argv).unwrap_or_else(|e| panic!("{argv:?}: {e}"));
        }

        // Unknown flags remain rejected; `--help` after a hyphen-prefixed option value still works.
        assert!(Cli::try_parse_from(["board", "add", "--unknown-flag"]).is_err());
        assert!(Cli::try_parse_from(["board", "update", "factory-12", "--unknown-flag"]).is_err());
        let help_err =
            Cli::try_parse_from(["board", "add", "Title", "--body", "- ok", "--help"]).unwrap_err();
        assert_eq!(help_err.kind(), clap::error::ErrorKind::DisplayHelp);
    }

    #[test]
    fn brief_accepts_positional_and_board_flag() {
        let pos = Cli::try_parse_from([
            "board",
            "brief",
            "factory",
            "--kind",
            "worker",
            "--task",
            "factory-12",
        ])
        .unwrap();
        let Command::Brief {
            board_pos,
            board,
            kind,
            tasks,
        } = pos.command
        else {
            panic!("expected Brief");
        };
        assert_eq!(board_pos.as_ref().map(BoardSlug::as_str), Some("factory"));
        assert!(board.is_none());
        assert_eq!(kind, BriefKind::Worker);
        assert_eq!(tasks, vec!["factory-12".parse::<TaskId>().unwrap()]);
        let cfg = Config::default();
        let pos_brief = brief(&cfg, &board_pos.unwrap(), kind, &tasks).unwrap();

        let flag = Cli::try_parse_from([
            "board",
            "brief",
            "--board",
            "factory",
            "--kind",
            "worker",
            "--task",
            "factory-12",
        ])
        .unwrap();
        let Command::Brief {
            board_pos,
            board,
            kind,
            tasks,
        } = flag.command
        else {
            panic!("expected Brief");
        };
        assert!(board_pos.is_none());
        assert_eq!(board.as_ref().map(BoardSlug::as_str), Some("factory"));
        assert_eq!(kind, BriefKind::Worker);
        assert_eq!(tasks, vec!["factory-12".parse::<TaskId>().unwrap()]);
        let flag_brief = brief(&cfg, &board.unwrap(), kind, &tasks).unwrap();
        assert_eq!(flag_brief, pos_brief);

        // Flag order after `--kind` also works for both forms.
        let after_kind_flag =
            Cli::try_parse_from(["board", "brief", "--kind", "curate", "--board", "factory"])
                .unwrap();
        let Command::Brief {
            board_pos,
            board,
            kind,
            tasks,
        } = after_kind_flag.command
        else {
            panic!("expected Brief");
        };
        assert!(board_pos.is_none());
        assert_eq!(board.as_ref().map(BoardSlug::as_str), Some("factory"));
        assert_eq!(kind, BriefKind::Curate);
        assert!(tasks.is_empty());

        let after_kind_pos =
            Cli::try_parse_from(["board", "brief", "--kind", "curate", "factory"]).unwrap();
        let Command::Brief {
            board_pos,
            board,
            kind,
            tasks,
        } = after_kind_pos.command
        else {
            panic!("expected Brief");
        };
        assert_eq!(board_pos.as_ref().map(BoardSlug::as_str), Some("factory"));
        assert!(board.is_none());
        assert_eq!(kind, BriefKind::Curate);
        assert!(tasks.is_empty());

        // Missing both `<BOARD>` and `--board` is refused.
        let missing = Cli::try_parse_from(["board", "brief", "--kind", "curate"]).unwrap_err();
        assert_eq!(
            missing.kind(),
            clap::error::ErrorKind::MissingRequiredArgument
        );

        // Passing both positional `<BOARD>` and `--board` is refused.
        let conflict = Cli::try_parse_from([
            "board", "brief", "factory", "--board", "factory", "--kind", "curate",
        ])
        .unwrap_err();
        assert_eq!(conflict.kind(), clap::error::ErrorKind::ArgumentConflict);

        // `board brief --help` documents both `<BOARD>` and `--board`.
        let mut cmd = Cli::command();
        let brief_help = cmd
            .find_subcommand_mut("brief")
            .expect("brief subcommand")
            .render_long_help()
            .to_string();
        assert!(brief_help.contains("--board <BOARD>"), "{brief_help}");
        assert!(brief_help.contains("[BOARD]"), "{brief_help}");
    }

    #[test]
    fn add_proposal_accepts_space_separated_bool_equals_bare_and_no_proposal() {
        let parse_add = |args: &[&str]| -> AddArgs {
            let cli = try_parse_from([&["board"][..], args].concat())
                .unwrap_or_else(|e| panic!("{args:?}: {e}"));
            let Command::Add(add) = cli.command else {
                panic!("expected Add for {args:?}");
            };
            add
        };

        // Space-separated `--proposal false` and `--proposal true` before and after `<TITLE>`.
        let a = parse_add(&[
            "add",
            "--auto",
            "true",
            "--proposal",
            "false",
            "Wait for CI",
        ]);
        assert_eq!(a.resolved_title(), "Wait for CI");
        assert_eq!(a.auto, Some(true));
        assert_eq!(a.effective_proposal(), Some(false));

        let a = parse_add(&["add", "--auto", "true", "--proposal", "true", "Idea"]);
        assert_eq!(a.resolved_title(), "Idea");
        assert_eq!(a.auto, Some(true));
        assert_eq!(a.effective_proposal(), Some(true));

        let a = parse_add(&["add", "Wait for CI", "--proposal", "false"]);
        assert_eq!(a.resolved_title(), "Wait for CI");
        assert_eq!(a.effective_proposal(), Some(false));

        let a = parse_add(&["add", "Idea", "--proposal", "yes"]);
        assert_eq!(a.resolved_title(), "Idea");
        assert_eq!(a.effective_proposal(), Some(true));

        // Global flags before `add` still normalize `--proposal <BOOL>`.
        let a = parse_add(&[
            "--json",
            "--agent",
            "antigravity:abcd",
            "add",
            "--proposal",
            "false",
            "Title",
        ]);
        assert_eq!(a.resolved_title(), "Title");
        assert_eq!(a.effective_proposal(), Some(false));

        // Bare `--proposal` still works before or after `<TITLE>`, or before another flag.
        let a = parse_add(&["add", "--proposal", "Fix watch drain race"]);
        assert_eq!(a.resolved_title(), "Fix watch drain race");
        assert_eq!(a.effective_proposal(), Some(true));

        let a = parse_add(&["add", "Fix watch drain race", "--proposal"]);
        assert_eq!(a.resolved_title(), "Fix watch drain race");
        assert_eq!(a.effective_proposal(), Some(true));

        let a = parse_add(&[
            "add",
            "--proposal",
            "--board",
            "factory",
            "Fix watch drain race",
        ]);
        assert_eq!(a.resolved_title(), "Fix watch drain race");
        assert_eq!(a.effective_proposal(), Some(true));

        // Equals syntax still works.
        let a = parse_add(&["add", "--proposal=false", "Proposal: Register domain"]);
        assert_eq!(a.resolved_title(), "Proposal: Register domain");
        assert_eq!(a.effective_proposal(), Some(false));

        let a = parse_add(&["add", "--proposal=true", "Idea"]);
        assert_eq!(a.resolved_title(), "Idea");
        assert_eq!(a.effective_proposal(), Some(true));

        // `--no-proposal` sets `proposal = Some(false)` cleanly.
        let a = parse_add(&["add", "--no-proposal", "Proposal: Register domain"]);
        assert_eq!(a.resolved_title(), "Proposal: Register domain");
        assert_eq!(a.effective_proposal(), Some(false));

        let a = parse_add(&["add", "Proposal: Register domain", "--no-proposal"]);
        assert_eq!(a.resolved_title(), "Proposal: Register domain");
        assert_eq!(a.effective_proposal(), Some(false));

        // `--proposal` appearing as another flag's value or before `--` is not mangled.
        let a = parse_add(&["add", "--body", "--proposal", "false"]);
        assert_eq!(a.body, "--proposal");
        assert_eq!(a.resolved_title(), "false");
        assert_eq!(a.effective_proposal(), None);

        let a = parse_add(&["add", "--accept", "--proposal", "false"]);
        assert_eq!(a.resolved_acceptance(), "--proposal");
        assert_eq!(a.resolved_title(), "false");
        assert_eq!(a.effective_proposal(), None);

        let a = parse_add(&["add", "--acceptance", "--proposal", "false"]);
        assert_eq!(a.resolved_acceptance(), "--proposal");
        assert_eq!(a.resolved_title(), "false");
        assert_eq!(a.effective_proposal(), None);

        let missing_agent_val =
            try_parse_from(["board", "add", "--agent", "--proposal", "false"]).unwrap_err();
        assert!(
            missing_agent_val.to_string().contains("--agent"),
            "{missing_agent_val}"
        );

        let a = parse_add(&["add", "--proposal", "--", "false"]);
        assert_eq!(a.resolved_title(), "false");
        assert_eq!(a.effective_proposal(), Some(true));

        // `--agent add` does not trick the normalizer into treating `update` as `add`.
        let update_cli = try_parse_from([
            "board",
            "--agent",
            "add",
            "update",
            "factory-1",
            "--proposal",
            "false",
        ])
        .unwrap();
        let Command::Update(u) = update_cli.command else {
            panic!("expected Update");
        };
        assert_eq!(u.proposal, Some(false));

        // Conflicting `--proposal` and `--no-proposal` are rejected.
        for bad in [
            &["board", "add", "--proposal", "--no-proposal", "Title"][..],
            &[
                "board",
                "add",
                "--proposal",
                "false",
                "--no-proposal",
                "Title",
            ][..],
            &["board", "add", "--proposal=true", "--no-proposal", "Title"][..],
        ] {
            let err = try_parse_from(bad).unwrap_err();
            assert_eq!(
                err.kind(),
                clap::error::ErrorKind::ArgumentConflict,
                "{bad:?}: {err}"
            );
        }

        // Missing `<TITLE>` after `--proposal false` fails as missing required `<TITLE>`.
        let missing_title = try_parse_from(["board", "add", "--proposal", "false"]).unwrap_err();
        assert_eq!(
            missing_title.kind(),
            clap::error::ErrorKind::MissingRequiredArgument,
            "{missing_title}"
        );

        // `board add --help` documents `--proposal true|false` and `--no-proposal`.
        let mut cmd = command();
        let add_help = cmd
            .find_subcommand_mut("add")
            .expect("add subcommand")
            .render_long_help()
            .to_string();
        assert!(add_help.contains("--proposal true|false"), "{add_help}");
        assert!(add_help.contains("--no-proposal"), "{add_help}");
    }

    #[test]
    fn update_parses_skip_git_check_flag_and_documents_it_in_help() {
        let default_cli =
            try_parse_from(["board", "update", "factory-1", "--status", "review"]).unwrap();
        let Command::Update(default_upd) = default_cli.command else {
            panic!("expected Update");
        };
        assert!(!default_upd.skip_git_check);

        let skipped_cli = try_parse_from([
            "board",
            "update",
            "factory-1",
            "--status",
            "review",
            "--skip-git-check",
        ])
        .unwrap();
        let Command::Update(skipped_upd) = skipped_cli.command else {
            panic!("expected Update");
        };
        assert!(skipped_upd.skip_git_check);

        let mut cmd = command();
        let update_help = cmd
            .find_subcommand_mut("update")
            .expect("update subcommand")
            .render_long_help()
            .to_string();
        assert!(update_help.contains("--skip-git-check"), "{update_help}");
    }

    #[test]
    fn add_accepts_title_flag_alongside_positional_and_proposal_normalization() {
        let parse_add = |args: &[&str]| -> AddArgs {
            let cli = try_parse_from([&["board"][..], args].concat())
                .unwrap_or_else(|e| panic!("{args:?}: {e}"));
            let Command::Add(add) = cli.command else {
                panic!("expected Add for {args:?}");
            };
            add
        };

        // `--title` flag works before/after other flags, with `=`, and with hyphen-prefixed values.
        let a = parse_add(&["add", "--title", "Rotate keys", "--board", "factory"]);
        assert_eq!(a.resolved_title(), "Rotate keys");
        assert!(a.title_pos.is_none());
        assert_eq!(a.title.as_deref(), Some("Rotate keys"));
        assert_eq!(a.board.as_ref().map(BoardSlug::as_str), Some("factory"));

        let a = parse_add(&["add", "--board", "factory", "--title=Rotate keys"]);
        assert_eq!(a.resolved_title(), "Rotate keys");

        let a = parse_add(&["add", "--title", "- Hyphen title", "--body", "- bullet"]);
        assert_eq!(a.resolved_title(), "- Hyphen title");
        assert_eq!(a.body, "- bullet");

        // Interoperates cleanly with `--proposal` normalization in every order.
        let a = parse_add(&["add", "--proposal", "false", "--title", "Ship fix"]);
        assert_eq!(a.resolved_title(), "Ship fix");
        assert_eq!(a.effective_proposal(), Some(false));

        let a = parse_add(&["add", "--title", "Ship fix", "--proposal", "false"]);
        assert_eq!(a.resolved_title(), "Ship fix");
        assert_eq!(a.effective_proposal(), Some(false));

        let a = parse_add(&["add", "--proposal", "--title", "Idea"]);
        assert_eq!(a.resolved_title(), "Idea");
        assert_eq!(a.effective_proposal(), Some(true));

        let a = parse_add(&["add", "--title", "--proposal", "--body", "text"]);
        assert_eq!(a.resolved_title(), "--proposal");
        assert_eq!(a.body, "text");
        assert_eq!(a.effective_proposal(), None);

        // Passing both positional `<TITLE>` and `--title` is refused as a conflict.
        for bad in [
            &["board", "add", "Positional", "--title", "Flag"][..],
            &["board", "add", "--title", "Flag", "Positional"],
            &["board", "add", "--title", "--proposal", "false"],
        ] {
            let err = try_parse_from(bad).unwrap_err();
            assert_eq!(
                err.kind(),
                clap::error::ErrorKind::ArgumentConflict,
                "{bad:?}: {err}"
            );
        }

        // Omitting both `<TITLE>` and `--title` is refused as missing required argument.
        let missing = try_parse_from(["board", "add", "--board", "factory"]).unwrap_err();
        assert_eq!(
            missing.kind(),
            clap::error::ErrorKind::MissingRequiredArgument,
            "{missing}"
        );

        // `board add --help` documents both `[TITLE]` and `--title <TITLE>`.
        let mut cmd = command();
        let help = cmd
            .try_get_matches_from_mut(["board", "add", "--help"])
            .unwrap_err()
            .to_string();
        assert!(help.contains("[TITLE]"), "{help}");
        assert!(help.contains("--title <TITLE>"), "{help}");
    }

    #[test]
    fn add_help_documents_same_board_parent_and_guard_rejects_cross_board() {
        let mut cmd = command();
        let help = cmd
            .try_get_matches_from_mut(["board", "add", "--help"])
            .unwrap_err()
            .to_string();
        assert!(
            help.contains("same board only")
                && help.contains("mention it in --body")
                && help.contains("blockers"),
            "{help}"
        );
        assert!(help.contains("default: parent's board"), "{help}");

        // Cross-board `--board` + `--parent` is refused locally with both board names.
        let cli = try_parse_from([
            "board",
            "add",
            "Child",
            "--board",
            "classics",
            "--parent",
            "research-factory-712",
        ])
        .unwrap();
        let err = cli.command.check_cli_guards().unwrap_err().to_string();
        assert!(
            err.contains("research-factory-712")
                && err.contains("research-factory")
                && err.contains("classics")
                && err.contains("same board")
                && err.contains("body")
                && err.contains("blockers"),
            "{err}"
        );

        // Same-board `--board` + `--parent` and `--parent` without `--board` pass the guard.
        for argv in [
            &[
                "board",
                "add",
                "Child",
                "--board",
                "factory",
                "--parent",
                "factory-12",
            ][..],
            &["board", "add", "Child", "--parent", "factory-12"][..],
        ] {
            let cli = try_parse_from(argv).unwrap();
            assert!(cli.command.check_cli_guards().is_ok(), "{argv:?}");
        }
    }

    #[test]
    fn note_and_done_accept_dir_flag_and_reject_empty_dir() {
        for argv in [
            &["board", "note", "factory-12", "Checked", "--dir", "/tmp/r"][..],
            &["board", "note", "--dir", "/tmp/r", "factory-12", "Checked"],
            &["board", "note", "factory-12", "--dir", "/tmp/r", "Checked"],
            &["board", "note", "factory-12", "Checked", "--dir=/tmp/r"],
            &[
                "board",
                "note",
                "factory-12",
                "Checked",
                "--board",
                "factory",
                "--dir",
                "/tmp/r",
            ],
        ] {
            let cli = try_parse_from(argv).unwrap_or_else(|e| panic!("{argv:?}: {e}"));
            assert!(cli.command.check_cli_guards().is_ok(), "{argv:?}");
            let Command::Note { id, text, dir, .. } = cli.command else {
                panic!("expected Note");
            };
            assert_eq!(id.as_str(), "factory-12");
            assert_eq!(text, "Checked");
            assert_eq!(dir.as_deref(), Some(std::path::Path::new("/tmp/r")));
        }

        // Empty `--dir ""` is rejected by clap's path parser on both `note` and `done`.
        for bad in [
            &["board", "note", "factory-12", "Checked", "--dir", ""][..],
            &[
                "board",
                "done",
                "factory-12",
                "--commit",
                "abc1234",
                "--dir",
                "",
            ],
        ] {
            let err = try_parse_from(bad).unwrap_err();
            assert_eq!(
                err.kind(),
                clap::error::ErrorKind::InvalidValue,
                "{bad:?}: {err}"
            );
        }

        // Mismatched `--board` still fails locally even when `--dir` is passed.
        let cli = try_parse_from([
            "board",
            "note",
            "factory-12",
            "Checked",
            "--board",
            "other",
            "--dir",
            "/tmp/r",
        ])
        .unwrap();
        let err = cli.command.check_cli_guards().unwrap_err().to_string();
        assert!(err.contains("belongs to board factory"), "{err}");

        // `board done --dir` parses cleanly alongside `--check <cmd> 0`.
        let cli = try_parse_from([
            "board",
            "done",
            "factory-12",
            "--dir",
            "/tmp/r",
            "--check",
            "cargo test",
            "0",
        ])
        .unwrap();
        assert!(cli.command.check_cli_guards().is_ok());
        let Command::Done(done) = cli.command else {
            panic!("expected Done");
        };
        assert_eq!(done.dir.as_deref(), Some(std::path::Path::new("/tmp/r")));
        assert_eq!(done.checks, vec!["cargo test"]);
        assert_eq!(done.exits, vec![0]);

        // Help text clearly explains `--dir` on `board note` and `board done`.
        let mut cmd = command();
        let note_help = cmd
            .try_get_matches_from_mut(["board", "note", "--help"])
            .unwrap_err()
            .to_string();
        assert!(
            note_help.contains("--dir <DIR>") && note_help.contains("Ignored:"),
            "{note_help}"
        );
        let done_help = cmd
            .try_get_matches_from_mut(["board", "done", "--help"])
            .unwrap_err()
            .to_string();
        assert!(
            done_help.contains("--dir <DIR>") && done_help.contains("Ignored:"),
            "{done_help}"
        );
    }

    #[test]
    fn done_accepts_positional_exit_code_and_exit_code_alias() {
        let parse_done = |args: &[&str]| -> DoneArgs {
            let cli = try_parse_from([&["board"][..], args].concat())
                .unwrap_or_else(|e| panic!("{args:?}: {e}"));
            assert!(cli.command.check_cli_guards().is_ok(), "{args:?}");
            let Command::Done(done) = cli.command else {
                panic!("expected Done for {args:?}");
            };
            done
        };

        // Adjacent positional exit code after `--check <cmd>` and `--check=<cmd>`.
        let d = parse_done(&["done", "factory-12", "--check", "cargo test", "0"]);
        assert_eq!(d.checks, vec!["cargo test"]);
        assert_eq!(d.exits, vec![0]);
        assert_eq!(d.resolved_summary(), None);

        let d = parse_done(&["done", "factory-12", "--check=cargo test", "0"]);
        assert_eq!(d.checks, vec!["cargo test"]);
        assert_eq!(d.exits, vec![0]);

        // Non-zero and negative exit codes.
        let d = parse_done(&["done", "factory-12", "--check", "cargo test", "1"]);
        assert_eq!(d.exits, vec![1]);
        let d = parse_done(&["done", "factory-12", "--check", "cargo test", "-1"]);
        assert_eq!(d.exits, vec![-1]);

        // With `--summary`, `--note`, or positional `[SUMMARY]`.
        let d = parse_done(&[
            "done",
            "factory-12",
            "--check",
            "cargo test",
            "0",
            "--summary",
            "Shipped it",
        ]);
        assert_eq!(d.checks, vec!["cargo test"]);
        assert_eq!(d.exits, vec![0]);
        assert_eq!(d.resolved_summary(), Some("Shipped it"));

        let d = parse_done(&[
            "done",
            "factory-12",
            "--check",
            "cargo test",
            "0",
            "Shipped it",
        ]);
        assert_eq!(d.checks, vec!["cargo test"]);
        assert_eq!(d.exits, vec![0]);
        assert_eq!(d.resolved_summary(), Some("Shipped it"));

        let d = parse_done(&[
            "done",
            "factory-12",
            "Shipped it",
            "--check",
            "cargo test",
            "0",
        ]);
        assert_eq!(d.checks, vec!["cargo test"]);
        assert_eq!(d.exits, vec![0]);
        assert_eq!(d.resolved_summary(), Some("Shipped it"));

        // Multiple checks with positional exit codes and mixed `--exit` / `--exit-code`.
        let d = parse_done(&[
            "done",
            "factory-12",
            "--check",
            "cargo test",
            "0",
            "--check",
            "cargo clippy",
            "0",
        ]);
        assert_eq!(d.checks, vec!["cargo test", "cargo clippy"]);
        assert_eq!(d.exits, vec![0, 0]);

        let d = parse_done(&[
            "done",
            "factory-12",
            "--check",
            "cargo test",
            "1",
            "--check",
            "cargo clippy",
            "--exit",
            "0",
        ]);
        assert_eq!(d.checks, vec!["cargo test", "cargo clippy"]);
        assert_eq!(d.exits, vec![1, 0]);

        let d = parse_done(&[
            "done",
            "factory-12",
            "--check",
            "cargo test",
            "--exit-code",
            "0",
            "--check",
            "cargo clippy",
            "--exit_code=0",
        ]);
        assert_eq!(d.checks, vec!["cargo test", "cargo clippy"]);
        assert_eq!(d.exits, vec![0, 0]);

        // Non-adjacent positional exit code when a `--check` lacks `--exit`.
        let d = parse_done(&[
            "done",
            "factory-12",
            "--check",
            "cargo test",
            "--summary",
            "Fixed",
            "0",
        ]);
        assert_eq!(d.checks, vec!["cargo test"]);
        assert_eq!(d.exits, vec![0]);
        assert_eq!(d.resolved_summary(), Some("Fixed"));

        let d = parse_done(&[
            "done",
            "factory-12",
            "--check",
            "cargo test",
            "--commit",
            "abc1234",
            "0",
        ]);
        assert_eq!(d.checks, vec!["cargo test"]);
        assert_eq!(d.exits, vec![0]);
        assert_eq!(d.commits, vec!["abc1234"]);

        let d = parse_done(&[
            "--json",
            "--agent",
            "antigravity:abcd",
            "done",
            "factory-12",
            "--check",
            "cargo test",
            "0",
        ]);
        assert_eq!(d.checks, vec!["cargo test"]);
        assert_eq!(d.exits, vec![0]);

        // Positional `"0"` without any `--check`, or when `--check` already has `--exit`, stays summary.
        let d = parse_done(&["done", "factory-12", "--commit", "abc1234", "0"]);
        assert!(d.checks.is_empty());
        assert!(d.exits.is_empty());
        assert_eq!(d.resolved_summary(), Some("0"));

        let d = parse_done(&[
            "done",
            "factory-12",
            "--check",
            "cargo test",
            "--exit",
            "0",
            "0",
        ]);
        assert_eq!(d.checks, vec!["cargo test"]);
        assert_eq!(d.exits, vec![0]);
        assert_eq!(d.resolved_summary(), Some("0"));

        // All-digit values consumed by another flag (`--commit`) or tokens after `--` are never rewritten.
        let cli = try_parse_from([
            "board",
            "done",
            "factory-12",
            "--commit",
            "12345678",
            "--check",
            "cargo test",
        ])
        .unwrap();
        let err = cli.command.check_cli_guards().unwrap_err().to_string();
        assert!(err.contains("pair every --check"), "{err}");

        let cli = try_parse_from([
            "board",
            "done",
            "factory-12",
            "--check",
            "cargo test",
            "--",
            "0",
        ])
        .unwrap();
        let err = cli.command.check_cli_guards().unwrap_err().to_string();
        assert!(err.contains("pair every --check"), "{err}");

        // Passing BOTH positional `0` and `--exit 0` for one check is rejected as mismatched count.
        let cli = try_parse_from([
            "board",
            "done",
            "factory-12",
            "--check",
            "cargo test",
            "0",
            "--exit",
            "0",
        ])
        .unwrap();
        let err = cli.command.check_cli_guards().unwrap_err().to_string();
        assert!(err.contains("pair every --check"), "{err}");

        // Existing valid ordering `--check "cargo test" "Shipped it" --exit 0` still works.
        let d = parse_done(&[
            "done",
            "factory-12",
            "--check",
            "cargo test",
            "Shipped it",
            "--exit",
            "0",
        ]);
        assert_eq!(d.checks, vec!["cargo test"]);
        assert_eq!(d.exits, vec![0]);
        assert_eq!(d.resolved_summary(), Some("Shipped it"));

        // `--agent done` does not trick the normalizer into treating `add` as `done`.
        let add_cli = try_parse_from(["board", "--agent", "done", "add", "--title", "Hi"]).unwrap();
        assert!(matches!(add_cli.command, Command::Add(_)));

        // `board done --help` documents positional exit code and `--exit-code` alias.
        let mut cmd = command();
        let help = cmd
            .try_get_matches_from_mut(["board", "done", "--help"])
            .unwrap_err()
            .to_string();
        assert!(help.contains("--check <cmd> <code>"), "{help}");
        assert!(help.contains("[alias: --exit-code]"), "{help}");
    }

    #[test]
    fn ls_positional_board_approved_answer_flag_feedback_verify_and_lease_release_parse() {
        // `board ls <board>` and `board list <board>` accept positional board slug.
        for argv in [
            &["board", "ls", "agent-board"][..],
            &["board", "list", "agent-board", "--open"],
            &["board", "ls", "--open", "agent-board"],
            &["board", "ls", "--board", "agent-board"],
        ] {
            let cli = try_parse_from(argv).unwrap_or_else(|e| panic!("{argv:?}: {e}"));
            let Command::Ls(ls) = cli.command else {
                panic!("expected Ls for {argv:?}");
            };
            assert_eq!(
                ls.resolved_board().as_ref().map(BoardSlug::as_str),
                Some("agent-board"),
                "{argv:?}"
            );
        }
        // Passing both positional `<BOARD>` and `--board` conflicts cleanly.
        let conflict =
            try_parse_from(["board", "ls", "agent-board", "--board", "agent-board"]).unwrap_err();
        assert_eq!(conflict.kind(), clap::error::ErrorKind::ArgumentConflict);

        // `board ls --all-boards` parses and conflicts with `--board` and positional `<BOARD>`.
        for argv in [
            &["board", "ls", "--all-boards"][..],
            &["board", "list", "--all-boards", "--open"],
            &[
                "board",
                "ls",
                "--json",
                "--all-boards",
                "--search",
                "worktree",
            ],
        ] {
            let cli = try_parse_from(argv).unwrap_or_else(|e| panic!("{argv:?}: {e}"));
            cli.command
                .check_cli_guards()
                .unwrap_or_else(|e| panic!("{argv:?}: {e}"));
            let Command::Ls(ls) = cli.command else {
                panic!("expected Ls for {argv:?}");
            };
            assert!(ls.all_boards, "{argv:?}");
            assert!(ls.resolved_board().is_none(), "{argv:?}");
        }
        for (argv, expected_board_label) in [
            (
                &["board", "ls", "--all-boards", "--board", "factory"][..],
                "--board",
            ),
            (
                &["board", "ls", "--board", "factory", "--all-boards"],
                "--board",
            ),
            (
                &["board", "ls", "--all-boards", "factory"],
                "a board argument",
            ),
        ] {
            let cli = try_parse_from(argv).unwrap_or_else(|e| panic!("{argv:?}: {e}"));
            let err = cli.command.check_cli_guards().unwrap_err().to_string();
            assert!(
                err.contains(expected_board_label)
                    && err.contains("--all-boards")
                    && err.contains("name different lists"),
                "{argv:?}: {err}"
            );
        }
        let mut cmd = command();
        let ls_help = cmd
            .try_get_matches_from_mut(["board", "ls", "--help"])
            .unwrap_err()
            .to_string();
        assert!(ls_help.contains("--all-boards"), "{ls_help}");

        // `board approved answer` and `board answer` accept both positional and `--answer`.
        for argv in [
            &["board", "approved", "answer", "42", "Yes", "--said", "ok"][..],
            &[
                "board", "approved", "answer", "42", "--answer", "Yes", "--said", "ok",
            ],
            &[
                "board",
                "approved",
                "answer",
                "42",
                "--said",
                "ok",
                "--answer=- hyphen",
            ],
        ] {
            let cli = try_parse_from(argv).unwrap_or_else(|e| panic!("{argv:?}: {e}"));
            let Command::Approved(ApprovedCommand::Answer {
                id,
                answer_pos,
                answer,
                said,
            }) = cli.command
            else {
                panic!("expected Approved Answer for {argv:?}");
            };
            assert_eq!(id, 42);
            assert_eq!(said, "ok");
            assert!(answer.or(answer_pos).is_some(), "{argv:?}");
        }
        assert_eq!(
            try_parse_from(["board", "approved", "answer", "42", "--said", "ok"])
                .unwrap_err()
                .kind(),
            clap::error::ErrorKind::MissingRequiredArgument
        );
        assert_eq!(
            try_parse_from([
                "board", "approved", "answer", "42", "Pos", "--answer", "Flag", "--said", "ok"
            ])
            .unwrap_err()
            .kind(),
            clap::error::ErrorKind::ArgumentConflict
        );
        for argv in [
            &["board", "answer", "42", "Yes"][..],
            &["board", "answer", "42", "--answer", "Yes"],
        ] {
            let cli = try_parse_from(argv).unwrap_or_else(|e| panic!("{argv:?}: {e}"));
            let Command::Answer {
                id,
                answer_pos,
                answer,
            } = cli.command
            else {
                panic!("expected Answer for {argv:?}");
            };
            assert_eq!(id, 42);
            assert_eq!(answer.or(answer_pos).as_deref(), Some("Yes"));
        }
        assert_eq!(
            try_parse_from(["board", "answer", "42", "Pos", "--answer", "Flag"])
                .unwrap_err()
                .kind(),
            clap::error::ErrorKind::ArgumentConflict
        );

        // `board feedback --activity verify` is accepted; `unknown` is rejected.
        let cli =
            try_parse_from(["board", "feedback", "--activity", "verify", "checked it"]).unwrap();
        let Command::Feedback { activity, .. } = cli.command else {
            panic!("expected Feedback");
        };
        assert_eq!(activity, Some(FeedbackActivity::Verify));
        assert!(
            try_parse_from(["board", "feedback", "--activity", "unknown", "checked it"]).is_err()
        );
        let mut cmd = command();
        let fb_help = cmd
            .try_get_matches_from_mut(["board", "feedback", "--help"])
            .unwrap_err()
            .to_string();
        assert!(fb_help.contains("verify"), "{fb_help}");
        assert!(!fb_help.contains("unknown"), "{fb_help}");

        // `board lease release <targets...>` rejects conflicting creation flags in CLI guard.
        for bad in [
            &["board", "lease", "release", "42", "--task", "factory-1"][..],
            &["board", "lease", "release", "42", "--board", "factory"],
            &["board", "lease", "release", "42", "--ttl-secs", "120"],
        ] {
            let cli = try_parse_from(bad).unwrap();
            let err = cli.command.check_cli_guards().unwrap_err().to_string();
            assert!(
                err.contains("board lease release") && err.contains("--force"),
                "{bad:?}: {err}"
            );
        }
        // `--force` bypasses the `lease release` conflict guard.
        let forced = try_parse_from([
            "board",
            "lease",
            "--force",
            "release",
            "42",
            "--task",
            "factory-1",
        ])
        .unwrap();
        assert!(forced.command.check_cli_guards().is_ok());
    }

    #[test]
    fn add_and_update_repeat_accept_flags_and_document_quiet_wait_help() {
        // `board add` without `--accept` defaults to an empty acceptance string.
        let cli = try_parse_from(["board", "add", "No checks"]).unwrap();
        let Command::Add(add) = cli.command else {
            panic!("expected Add");
        };
        assert_eq!(add.resolved_acceptance(), "");

        // `board add` joins repeated `--accept` / `--acceptance` flags with newlines.
        let cli = try_parse_from([
            "board",
            "add",
            "Repeated checks",
            "--accept",
            "cargo fmt --check",
            "--accept",
            "cargo test --workspace",
            "--acceptance",
            "- hyphen check",
        ])
        .unwrap();
        let Command::Add(add) = cli.command else {
            panic!("expected Add");
        };
        assert_eq!(
            add.resolved_acceptance(),
            "cargo fmt --check\ncargo test --workspace\n- hyphen check"
        );

        // `board update` omits acceptance when `--accept` is not passed.
        let cli = try_parse_from(["board", "update", "factory-12", "--priority", "p2"]).unwrap();
        let Command::Update(upd) = cli.command else {
            panic!("expected Update");
        };
        assert_eq!(upd.resolved_acceptance(), None);

        // `board update` joins repeated `--accept` / `--acceptance` flags with newlines.
        let cli = try_parse_from([
            "board",
            "update",
            "factory-12",
            "--accept",
            "first check",
            "--acceptance",
            "second check",
        ])
        .unwrap();
        let Command::Update(upd) = cli.command else {
            panic!("expected Update");
        };
        assert_eq!(
            upd.resolved_acceptance().as_deref(),
            Some("first check\nsecond check")
        );

        // `board update --accept ""` explicitly clears acceptance checks.
        let cli = try_parse_from(["board", "update", "factory-12", "--accept", ""]).unwrap();
        let Command::Update(upd) = cli.command else {
            panic!("expected Update");
        };
        assert_eq!(upd.resolved_acceptance().as_deref(), Some(""));

        let mut cmd = command();
        let add_help = cmd
            .find_subcommand_mut("add")
            .expect("add subcommand")
            .render_long_help()
            .to_string()
            .split_whitespace()
            .collect::<Vec<_>>()
            .join(" ");
        assert!(
            add_help.contains("repeat for more, or join with newlines"),
            "{add_help}"
        );

        let update_help = cmd
            .find_subcommand_mut("update")
            .expect("update subcommand")
            .render_long_help()
            .to_string()
            .split_whitespace()
            .collect::<Vec<_>>()
            .join(" ");
        assert!(
            update_help.contains("repeat for more, or join with newlines"),
            "{update_help}"
        );
        assert!(
            update_help.contains(
                "external event, schedule, or launched top-level t3_thread_launch thread"
            ) && update_help.contains("name its link here")
                && update_help.contains("--status blocked with --blocked-reason")
                && update_help.contains("keeps the owner")
                && update_help.contains("no idle \"away\" wake"),
            "{update_help}"
        );
    }

    #[test]
    fn write_login_stores_token_before_saving_config_and_skips_config_on_error() {
        let dir = tempfile::tempdir().unwrap();
        let home = Home::at(dir.path().to_path_buf());
        let config = Config {
            server: Some("https://board.example.ts.net".into()),
            device: Some("mac-air".parse().unwrap()),
            ..Config::default()
        };

        let order = std::cell::RefCell::new(Vec::new());
        let stored = write_login(
            &home,
            &config,
            "tok-123",
            |_home, _token| {
                order.borrow_mut().push("store_token");
                Ok(StoredToken {
                    store: TokenStore::File,
                    note: None,
                })
            },
            |_cfg, _home| {
                order.borrow_mut().push("config.save");
                Ok(())
            },
        )
        .unwrap();
        assert_eq!(stored.store, TokenStore::File);
        assert_eq!(*order.borrow(), ["store_token", "config.save"]);

        let mut saved = false;
        let err = write_login(
            &home,
            &config,
            "tok-123",
            |_home, _token| anyhow::bail!("token write failed"),
            |_cfg, _home| {
                saved = true;
                Ok(())
            },
        )
        .unwrap_err();
        assert!(err.to_string().contains("token write failed"), "{err:#}");
        assert!(!saved, "config.save must not run when store_token fails");
    }

    #[test]
    fn parse_cli_timeout_override_defaults_and_caps_at_request_timeout() {
        assert_eq!(
            parse_cli_timeout_override(None),
            crate::client::REQUEST_TIMEOUT
        );
        assert_eq!(
            parse_cli_timeout_override(Some("0")),
            crate::client::REQUEST_TIMEOUT
        );
        assert_eq!(
            parse_cli_timeout_override(Some("not-a-number")),
            crate::client::REQUEST_TIMEOUT
        );
        assert_eq!(
            parse_cli_timeout_override(Some("250")),
            std::time::Duration::from_millis(250)
        );
        assert_eq!(
            parse_cli_timeout_override(Some("999999")),
            crate::client::REQUEST_TIMEOUT
        );
    }

    #[test]
    fn cli_client_enables_read_and_connect_dns_retries() {
        let client = crate::client::Client::new(
            "http://127.0.0.1:9",
            "tok".into(),
            None,
            Some(crate::client::REQUEST_TIMEOUT),
        )
        .unwrap();
        let configured = with_cli_retries(client);
        assert_eq!(configured.read_retries(), crate::client::READ_RETRY_DELAYS);
        assert_eq!(
            configured.connect_retries(),
            crate::client::CONNECT_RETRY_DELAYS
        );
        assert!(
            !configured.connect_retries().is_empty(),
            "CLI client must retry transient DNS/connect errors"
        );
    }
}
