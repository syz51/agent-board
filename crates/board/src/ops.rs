//! Board operations shared by the CLI and the MCP server: each returns concise text and
//! the JSON the server answered.

use std::collections::BTreeSet;
use std::time::Duration;

use anyhow::{Context, Result, anyhow, bail};
use board_proto::{
    AddNote, AdminUpdateDevice, Agent, AgentId, AgentRole, AgentSource, AgentState,
    ApprovedAskAnswer, ApprovedBoardChange, ApprovedDeviceDrain, ApprovedDeviceUpdate,
    ApprovedProposalAccept, ApprovedTaskDrop, ApprovedTaskExpedite, ApprovedTaskTake,
    ApprovedUsageReserve, AskKind, Board, BoardChange, BoardKind, BoardSlug, BoardStatus,
    CancelRunRequest, CreateAsk, CreateBoard, CreateFeedback, CreateLeases, CreateTask,
    DeviceEntry, DeviceName, DoneTask, EVENTS_LIMIT_DEFAULT, EVENTS_LIMIT_MAX, ErrorCode, Event,
    EventType, EventsPage, EvidenceKind, Lease, NewEvidence, NoteKind, Priority, PutHandoff,
    QuotaBucketRef, RUN_CANCEL_REASON_CHARS_MAX, RUN_STEER_MESSAGE_CHARS_MAX, RegisterAgent,
    ReplayComparison, ResolveFeedback, RunEventKind, RunEventRecord, RunFilter, RunId, RunState,
    Runtime, SchedulerStats, SnapshotFormat, SnapshotKind, SteerRunRequest, TASKS_LIMIT_DEFAULT,
    TASKS_LIMIT_MAX, Task, TaskChange, TaskDetail, TaskId, TaskOrigin, TaskSize, TaskStatus,
    Timestamp, UpdateBoard, UpdateTask, UsageReserve, check_usage_bucket_key,
};
use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::{Value, json};

use crate::client::{
    Client, ErrorsQuery, LeaseQuery, SnapshotQuery, TaskQuery, error_code, is_endpoint_unsupported,
    is_route_unsupported,
};
use crate::config::{Config, Home, load_stored_token, load_token};
use crate::identity::RepoInfo;
use crate::render;

/// How an agent other than the environment's own was named, which decides how the
/// refusal of an unknown one reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NamedAgent {
    /// `--agent` on a CLI command.
    CliFlag,
    /// `--agent` given to `board mcp` at start-up.
    McpStart,
    /// `agent=` in an MCP tool call.
    McpArg,
}

impl NamedAgent {
    fn unknown(self, agent: &AgentId) -> anyhow::Error {
        let what = "which the server does not know, so nothing was done";
        let hooks = "A new session registers through its hooks or the daemon";
        match self {
            Self::CliFlag => anyhow::anyhow!(
                "--agent names {agent}, {what}: drop --agent to act as yourself. {hooks}; a \
                 script that acts under its own fixed id (such as script:<name>) passes \
                 --register with --agent."
            ),
            Self::McpStart => anyhow::anyhow!(
                "this MCP server was started with --agent {agent}, {what}. Ask the user to \
                 start it without --agent, so it acts as the session, or with --register \
                 for a script's own fixed id."
            ),
            Self::McpArg => anyhow::anyhow!(
                "agent= names {agent}, {what}: leave agent out to act as yourself (to give \
                 another agent a task, hand it over with owner=). {hooks}."
            ),
        }
    }
}

/// Everything a command needs: configuration, a client and where it runs.
#[derive(Debug, Clone)]
pub struct Ctx {
    pub home: Home,
    pub config: Config,
    pub device: DeviceName,
    pub client: Client,
    pub repo: RepoInfo,
    /// The calling agent as the server gave it earlier in this invocation
    /// ([`Ctx::ensure_registered`]), so the command does not read it again. Only a process
    /// that ends with its command sets it: in one that stays, the record goes stale.
    pub known: Option<Agent>,
}

impl Ctx {
    /// Loads the configuration and token from `home` and builds a client for `agent`.
    pub fn load(home: Home, agent: Option<AgentId>, timeout: Option<Duration>) -> Result<Self> {
        let config = Config::load(&home)?;
        let (server, device) = config.require_login()?;
        let token =
            load_token(&home)?.context("no device token: run `board login`, or set BOARD_TOKEN")?;
        let client = Client::new(server, token, agent, timeout)?;
        let device = device.clone();
        let cwd = std::env::current_dir().unwrap_or_default();
        Ok(Self {
            home,
            config,
            device,
            client,
            repo: RepoInfo::detect(&cwd),
            known: None,
        })
    }

    /// The context of the user's login on this device, for `board approved`: the server and
    /// token of the user home ([`Home::user_from_env`]), never the session's `BOARD_TOKEN`.
    /// `agent` is who runs the command, which the server records. Refuses when the home
    /// holds no login.
    pub fn load_user_login(agent: Option<AgentId>, timeout: Option<Duration>) -> Result<Self> {
        let home = Home::user_from_env()?;
        let config = Config::load(&home)?;
        let missing = || {
            anyhow!(
                "no user login on this device: {} holds no login. The user sets it up once \
                 with a token created with --approver (or --user) (BOARD_HOME={} board login \
                 --server <url> --device <name>; BOARD_USER_HOME names another home). Without \
                 it, ask the user with the change attached (ask_user with change; CLI: board \
                 ask --set-...), which the server applies when they approve",
                home.root().display(),
                home.root().display(),
            )
        };
        let (Some(server), Some(device)) = (config.server.as_deref(), config.device.clone()) else {
            return Err(missing());
        };
        let Some(token) = load_stored_token(&home)? else {
            return Err(missing());
        };
        let client = Client::new(server, token, agent, timeout)?;
        let cwd = std::env::current_dir().unwrap_or_default();
        Ok(Self {
            home,
            config,
            device,
            client,
            repo: RepoInfo::detect(&cwd),
            known: None,
        })
    }

    pub fn agent(&self) -> Result<&AgentId> {
        self.client.require_agent()
    }

    /// The same context acting as another agent.
    pub fn as_agent(&self, agent: Option<AgentId>) -> Self {
        Self {
            client: self.client.with_agent(agent),
            known: None,
            ..self.clone()
        }
    }

    /// Registers (or refreshes) the calling agent with this device's repo and branch.
    pub async fn register(&self, runtime: Runtime, native: Vec<(String, String)>) -> Result<()> {
        let agent = self.agent()?;
        let parent_agent =
            crate::identity::resolve_parent_agent(|k| std::env::var(k).ok()).filter(|p| p != agent);
        self.client
            .register(&RegisterAgent {
                id: agent.clone(),
                runtime,
                device: self.device.clone(),
                role: AgentRole::Worker,
                title: None,
                repo: self.repo.key.clone(),
                branch: self.repo.branch.clone(),
                cwd: (!self.repo.cwd.as_os_str().is_empty())
                    .then(|| self.repo.cwd.display().to_string()),
                native_ids: native.into_iter().collect(),
                forked_from: None,
                parent_agent,
                wakeable: None,
            })
            .await?;
        Ok(())
    }

    /// Registers the calling agent when the server does not know it yet: a CLI or MCP
    /// call from a session whose start hook did not run. A known agent is left as it is.
    /// An agent named by hand (`named`) is refused instead when unknown, before anything is
    /// written, since such an id would stay listed as running with nothing to end it.
    /// Returns the record of a known agent, for [`Ctx::known`].
    pub async fn ensure_registered(&self, named: Option<NamedAgent>) -> Result<Option<Agent>> {
        let Some(agent) = self.client.agent() else {
            return Ok(None);
        };
        match self.client.agent_info(agent).await {
            Ok(info) => Ok(Some(info)),
            Err(err) if error_code(&err) == Some(ErrorCode::NotFound) => {
                if let Some(named) = named {
                    return Err(named.unknown(agent));
                }
                let runtime = resolve_registration_runtime(&self.config, agent);
                self.register(runtime, Vec::new()).await?;
                Ok(None)
            }
            Err(err) => Err(err),
        }
    }

    /// The board to act on: the explicit one, else the agent's only board (or its board
    /// for this repo), else the one active board covering this repo.
    pub async fn resolve_board(&self, explicit: Option<BoardSlug>) -> Result<BoardSlug> {
        if let Some(board) = explicit {
            return Ok(board);
        }
        let boards = self.client.boards().await?;
        let for_repo = |b: &Board| {
            self.repo
                .key
                .as_ref()
                .is_some_and(|k| b.repos.iter().any(|r| r == k))
        };
        let info = match (&self.known, self.client.agent()) {
            (Some(known), _) => Some(known.clone()),
            (None, Some(agent)) => self.client.agent_info(agent).await.ok(),
            (None, None) => None,
        };
        if let Some(info) = info {
            let mine: Vec<&Board> = boards
                .iter()
                .filter(|b| info.boards.contains(&b.slug))
                .collect();
            if let [only] = mine.as_slice() {
                return Ok(only.slug.clone());
            }
            if let [only] = mine
                .iter()
                .filter(|b| for_repo(b))
                .collect::<Vec<_>>()
                .as_slice()
            {
                return Ok(only.slug.clone());
            }
        }
        let active: Vec<&Board> = boards
            .iter()
            .filter(|b| for_repo(b))
            .filter(|b| b.status == BoardStatus::Active)
            .collect();
        match active.as_slice() {
            [only] => Ok(only.slug.clone()),
            [] => bail!(
                "{}",
                no_board_for_repo_error(self.repo.key.as_deref(), &boards)
            ),
            many => {
                let names: Vec<&str> = many.iter().map(|b| b.slug.as_str()).collect();
                bail!(
                    "several boards cover this repo ({}): pass one",
                    names.join(", ")
                )
            }
        }
    }
}

/// Formats active boards (sorted by slug) with the repositories each covers, for board
/// resolution errors.
fn format_active_boards(boards: &[Board]) -> String {
    use std::fmt::Write as _;

    let mut active: Vec<&Board> = boards
        .iter()
        .filter(|b| b.status == BoardStatus::Active)
        .collect();
    if active.is_empty() {
        return "no active boards exist (see `board boards`)".to_owned();
    }
    active.sort_by(|a, b| a.slug.as_str().cmp(b.slug.as_str()));
    let mut out = String::from("active boards:");
    for board in active {
        let repos = if board.repos.is_empty() {
            "(no repos)".to_owned()
        } else {
            board.repos.join(", ")
        };
        let _ = write!(out, "\n  {}: {repos}", board.slug);
    }
    out
}

/// Builds the error message when [`Ctx::resolve_board`] finds no active board covering
/// `repo_key`: names the active boards and their repos, and tells callers in a repo with
/// no remote to pass `board`.
fn no_board_for_repo_error(repo_key: Option<&str>, boards: &[Board]) -> String {
    let summary = format_active_boards(boards);
    let header = match repo_key {
        Some(key) if board_proto::is_local_repo_key(key) => format!(
            "no board for this repo ({key}, no git remote): a repo with no remote must pass \
             `board` (or add `{key}` to a board's repos)"
        ),
        Some(key) => format!("no board for this repo ({key}): pass `board`"),
        None => "no board for this repo: a repo with no remote must pass `board`".to_owned(),
    };
    if summary.contains('\n') {
        format!("{header}\n{summary}")
    } else {
        format!("{header}; {summary}")
    }
}

/// Resolves the [`Runtime`] used when auto-registering an unknown agent via
/// [`Ctx::ensure_registered`]. For `t3:*` agents, reads the thread's provider from local
/// T3 Code `statev2.sqlite` (falling back to [`Runtime::Claude`] when unavailable).
pub(crate) fn resolve_registration_runtime(config: &Config, agent: &AgentId) -> Runtime {
    match agent.source() {
        AgentSource::Codex => Runtime::Codex,
        AgentSource::Opencode => Runtime::Opencode,
        AgentSource::Antigravity => Runtime::Antigravity,
        AgentSource::Acp => Runtime::Acp,
        AgentSource::Pi => Runtime::Pi,
        AgentSource::Herder => Runtime::Herder,
        AgentSource::Orca => {
            if std::env::var_os(crate::identity::CLAUDE_SESSION_ENV).is_some_and(|v| !v.is_empty())
            {
                Runtime::Claude
            } else if std::env::var_os(crate::identity::OPENCODE_SESSION_ENV)
                .is_some_and(|v| !v.is_empty())
            {
                Runtime::Opencode
            } else {
                Runtime::Antigravity
            }
        }
        AgentSource::T3 => crate::hook::t3_state_db_path(config)
            .and_then(|db_path| {
                match crate::interactive_host::t3::read_t3_thread_status(&db_path, agent.native()) {
                    crate::interactive_host::t3::T3DbThreadLookup::Found(info) => {
                        Some(info.runtime)
                    }
                    crate::interactive_host::t3::T3DbThreadLookup::Deleted
                    | crate::interactive_host::t3::T3DbThreadLookup::Unavailable => None,
                }
            })
            .unwrap_or(Runtime::Claude),
        AgentSource::Claude => Runtime::Claude,
        // Non-LLM agents (`dispatch:<device>`, `script:<name>`) run no model, and unrecognized
        // future sources stay neutral rather than attributing to Claude or Antigravity.
        AgentSource::Dispatch | AgentSource::Script | AgentSource::Unknown => Runtime::Script,
    }
}

/// A result as text for people and agents, and as JSON for scripts.
#[derive(Debug, Clone)]
pub struct Output {
    pub text: String,
    pub json: Value,
}

impl Output {
    fn new<T: Serialize>(text: String, value: &T) -> Self {
        Self {
            text,
            json: serde_json::to_value(value).expect("wire types serialize"),
        }
    }
}

/// Parses an RFC 3339 timestamp, including minute-precision forms such as
/// `YYYY-MM-DDTHH:MMZ`, `YYYY-MM-DD HH:MMZ`, and `YYYY-MM-DDTHH:MM+08:00`
/// (taking omitted seconds as `00`).
fn parse_rfc3339_or_minute(value: &str) -> Option<Timestamp> {
    if let Ok(at) = chrono::DateTime::parse_from_rfc3339(value) {
        return Some(at.to_utc());
    }
    if !value.is_ascii() || value.len() < 17 {
        return None;
    }
    let bytes = value.as_bytes();
    if !matches!(bytes[10], b'T' | b't' | b' ') {
        return None;
    }
    if !matches!(bytes[16], b'Z' | b'z' | b'+' | b'-') {
        return None;
    }
    let (prefix, tz) = value.split_at(16);
    let expanded = format!("{prefix}:00{tz}");
    chrono::DateTime::parse_from_rfc3339(&expanded)
        .ok()
        .map(|at| at.to_utc())
}

/// A `not_before` argument: absent leaves it alone (`None`); `none`, `null`, or empty clears
/// it (`Some(None)`); otherwise a date (`YYYY-MM-DD`, midnight UTC) or an RFC 3339 time
/// (including minute-precision forms such as `YYYY-MM-DDTHH:MMZ` and `YYYY-MM-DD HH:MMZ`).
pub fn parse_not_before(value: Option<&str>) -> Result<Option<Option<Timestamp>>> {
    let Some(value) = value.map(str::trim) else {
        return Ok(None);
    };
    if value.is_empty() || value.eq_ignore_ascii_case("none") || value.eq_ignore_ascii_case("null")
    {
        return Ok(Some(None));
    }
    if let Some(at) = parse_rfc3339_or_minute(value) {
        return Ok(Some(Some(at)));
    }
    match chrono::NaiveDate::parse_from_str(value, "%Y-%m-%d") {
        Ok(date) => Ok(Some(Some(date.and_time(chrono::NaiveTime::MIN).and_utc()))),
        Err(_) => bail!(
            "not_before {value:?} is neither a date (YYYY-MM-DD) nor an RFC 3339 time; send one, or none to clear it"
        ),
    }
}

/// A `wait_for_device` argument: absent leaves it alone (`None`); `none` or empty clears it
/// (`Some(None)`); otherwise a valid [`DeviceName`].
pub fn parse_wait_for_device(value: Option<&str>) -> Result<Option<Option<DeviceName>>> {
    let Some(value) = value.map(str::trim) else {
        return Ok(None);
    };
    if value.is_empty() || value.eq_ignore_ascii_case("none") {
        return Ok(Some(None));
    }
    match value.parse::<DeviceName>() {
        Ok(device) => Ok(Some(Some(device))),
        Err(err) => bail!(
            "wait_for_device {value:?} is not a valid device name ({err}); send a device name from `board devices`, or none to clear it"
        ),
    }
}

/// A `parent` argument on `update`: absent leaves it alone (`None`); `none`, `null`, or
/// empty clears it (`Some(None)`); otherwise a valid [`TaskId`].
pub fn parse_parent_change(value: Option<&str>) -> Result<Option<Option<TaskId>>> {
    let Some(value) = value.map(str::trim) else {
        return Ok(None);
    };
    if value.is_empty() || value.eq_ignore_ascii_case("none") || value.eq_ignore_ascii_case("null")
    {
        return Ok(Some(None));
    }
    match value.parse::<TaskId>() {
        Ok(parent) => Ok(Some(Some(parent))),
        Err(_) => bail!(
            "parent {value:?} is not a task id (like <board>-<number>); send a task id, or none \
             to clear it"
        ),
    }
}

/// A `rank` argument on `update`: absent leaves it alone (`None`); `none` clears it
/// (`Some(None)`); otherwise a whole number, lower first.
pub fn parse_rank(value: Option<&str>) -> Result<Option<Option<u32>>> {
    let Some(value) = value.map(str::trim) else {
        return Ok(None);
    };
    if value.eq_ignore_ascii_case("none") {
        return Ok(Some(None));
    }
    match value.parse() {
        Ok(rank) => Ok(Some(Some(rank))),
        Err(_) => bail!("rank {value:?} is not a whole number; send one, or none to clear it"),
    }
}

/// A `--rank` argument on `add`: `top` places at rank 1 (shifting existing ranks down), or a
/// whole number. Returns `(explicit_rank, rank_top)`.
pub fn parse_add_rank(value: Option<&str>) -> Result<(Option<u32>, bool)> {
    let Some(value) = value.map(str::trim) else {
        return Ok((None, false));
    };
    if value.eq_ignore_ascii_case("top") {
        return Ok((None, true));
    }
    match value.parse::<u32>() {
        Ok(rank) => Ok((Some(rank), false)),
        Err(_) => bail!("--rank {value:?} must be \"top\" or a whole number"),
    }
}

/// A `size` argument on `update`: absent leaves it alone (`None`); `none` clears it
/// (`Some(None)`); otherwise `xs`, `s`, `m`, or `l`.
pub fn parse_size(value: Option<&str>) -> Result<Option<Option<TaskSize>>> {
    let Some(value) = value.map(str::trim) else {
        return Ok(None);
    };
    if value.eq_ignore_ascii_case("none") {
        return Ok(Some(None));
    }
    let size: TaskSize = parse_enum(&value.to_ascii_lowercase())
        .map_err(|_| anyhow!("size {value:?} is not valid; send xs, s, m, l, or none"))?;
    if size == TaskSize::Unknown {
        bail!("size {value:?} is not valid; send xs, s, m, l, or none");
    }
    Ok(Some(Some(size)))
}

/// Text limits from the server defaults (`docs/API.md`, "Defaults"), which the MCP schemas
/// state and the CLI checks before sending.
pub fn limits() -> &'static board_server::Settings {
    static LIMITS: std::sync::LazyLock<board_server::Settings> =
        std::sync::LazyLock::new(board_server::Settings::default);
    &LIMITS
}

/// Soft target lengths the MCP descriptions and CLI help ask agents to aim for: the hard
/// limits are generous safety ceilings so text fits on the first try without routine refusals.
pub const TITLE_AIM_CHARS: usize = 60;
pub const NOTE_AIM_CHARS: usize = 800;
pub const HANDOFF_NOW_AIM_CHARS: usize = 400;
pub const HANDOFF_FIELD_AIM_CHARS: usize = 300;
pub const SUMMARY_AIM_CHARS: usize = 800;
pub const BODY_AIM_CHARS: usize = 3000;
pub const RESOLUTION_REASON_AIM_CHARS: usize = 200;

/// Soft-nudge thresholds: writes that succeed under the server's safety ceiling but exceed
/// these thresholds are accepted losslessly (no error, no `api_errors`) and append a single
/// non-blocking advisory line in CLI/MCP text output without changing JSON shapes.
pub const TITLE_SOFT_NUDGE_CHARS: usize = 120;
pub const NOTE_SOFT_NUDGE_CHARS: usize = 1_500;
pub const SUMMARY_SOFT_NUDGE_CHARS: usize = 1_500;
pub const BODY_SOFT_NUDGE_CHARS: usize = 6_000;
pub const HANDOFF_NOW_SOFT_NUDGE_CHARS: usize = 800;
pub const HANDOFF_FIELD_SOFT_NUDGE_CHARS: usize = 600;
pub const RESOLUTION_REASON_SOFT_NUDGE_CHARS: usize = 280;

/// Builds a concise single-line non-blocking advisory hint when one or more written text
/// fields exceed their soft-nudge threshold while succeeding under the safety ceiling.
pub fn soft_aim_nudge(fields: &[(&str, &str, usize, usize)]) -> Option<String> {
    let mut over = Vec::new();
    for &(field, value, threshold, aim) in fields {
        let len = value.chars().count();
        if len > threshold {
            over.push(format!("{field} ({len} chars; aim ~{aim})"));
        }
    }
    if over.is_empty() {
        None
    } else {
        Some(format!(
            "hint: saved in full, but {} ran long — consider keeping future writes concise.",
            over.join(", ")
        ))
    }
}

/// Appends [`soft_aim_nudge`] to `text` on a new line when any field exceeded its soft
/// threshold. Leaves `text` unchanged otherwise.
pub fn append_soft_aim_nudge(text: &mut String, fields: &[(&str, &str, usize, usize)]) {
    if let Some(hint) = soft_aim_nudge(fields) {
        text.push('\n');
        text.push_str(&hint);
    }
}

/// Text over a limit, refused before the request was sent, with the server's message and
/// hint. The CLI reports it to the server (`POST /v1/errors`), so signals count it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Refused {
    /// The message the server would have answered.
    pub message: String,
    pub next: String,
}

impl std::fmt::Display for Refused {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{} (not sent)\nnext: {}", self.message, self.next)
    }
}

impl std::error::Error for Refused {}

/// Refuses `value` when it has more than `max` characters, with the server's message and
/// hint, so over-long text fails before a request is sent.
pub fn check_chars(field: &str, value: &str, max: usize) -> Result<()> {
    check_chars_or(field, value, max, board_proto::longer_text_goes(field))
}

/// [`check_chars`] with `goes` saying where longer text goes, as the server says it.
pub fn check_chars_or(field: &str, value: &str, max: usize, goes: Option<&str>) -> Result<()> {
    match board_proto::TooLong::check(field, value, max) {
        Some(long) => Err(Refused {
            message: long.message(),
            next: long.next_or(goes),
        }
        .into()),
        None => Ok(()),
    }
}

/// Parses a `snake_case` enum value the way the wire format spells it.
pub fn parse_enum<T: DeserializeOwned>(value: &str) -> Result<T, String> {
    serde_json::from_value(Value::String(value.to_owned())).map_err(|_| {
        format!(
            "unknown value {value:?}; send one of {}",
            enum_values::<T>().join(", ")
        )
    })
}

/// The wire spellings of a unit-variant enum, read from its derived `Deserialize`, which
/// names them when it asks the deserializer for an enum.
pub fn enum_values<T: DeserializeOwned>() -> &'static [&'static str] {
    struct Probe<'a>(&'a mut &'static [&'static str]);

    impl<'de> serde::Deserializer<'de> for Probe<'_> {
        type Error = serde::de::value::Error;

        fn deserialize_any<V: serde::de::Visitor<'de>>(
            self,
            _: V,
        ) -> Result<V::Value, Self::Error> {
            Err(serde::de::Error::custom("not an enum"))
        }

        fn deserialize_enum<V: serde::de::Visitor<'de>>(
            self,
            _name: &'static str,
            variants: &'static [&'static str],
            _: V,
        ) -> Result<V::Value, Self::Error> {
            *self.0 = variants;
            Err(serde::de::Error::custom("variants read"))
        }

        serde::forward_to_deserialize_any! {
            bool i8 i16 i32 i64 i128 u8 u16 u32 u64 u128 f32 f64 char str string bytes
            byte_buf option unit unit_struct newtype_struct seq tuple tuple_struct map struct
            identifier ignored_any
        }
    }

    let mut variants: &'static [&'static str] = &[];
    let _ = T::deserialize(Probe(&mut variants));
    variants
}

pub async fn snapshot(
    ctx: &Ctx,
    kind: SnapshotKind,
    format: SnapshotFormat,
    since: Option<i64>,
    board: Option<BoardSlug>,
) -> Result<Output> {
    let snap = ctx
        .client
        .snapshot(&SnapshotQuery {
            agent: ctx.agent()?.clone(),
            kind,
            since,
            format,
            board: board.clone(),
        })
        .await?;
    if kind == SnapshotKind::Full && board.is_none() {
        // Best effort: the cache only serves the offline fallback.
        let _ = crate::state::save_cached_snapshot(&ctx.home, ctx.agent()?, &snap);
    }
    let text = if snap.text.is_empty() {
        "nothing to report".to_owned()
    } else {
        snap.text.clone()
    };
    Ok(Output::new(text, &snap))
}

/// Agents `board status` lists unless `detailed`: every active or recently-seen one (plus
/// stale idle agents owning `doing`/`blocked` tasks), then the ended ones seen last, up to
/// this many together.
pub const STATUS_AGENTS: usize = 20;
/// Idle agents unseen for longer than this without a `doing`/`blocked` task (and not the
/// board's coordinator) are summarized instead of listed in default `board status`.
pub const STATUS_IDLE_STALE_AFTER: chrono::TimeDelta = chrono::TimeDelta::hours(2);
/// Asks `board asks` lists when the call names no limit and the asks are not the open ones:
/// the newest.
pub const ASKS_LIMIT_DEFAULT: usize = 50;

/// A board's active dispatcher warning shown by `board status` (either persisted by `board watch`
/// alongside its Trail Rule record, or detected live from this device's `config.toml`).
struct StatusDispatcherWarning {
    at: Option<Timestamp>,
    device: DeviceName,
    kind: String,
    message: String,
    trail_file: Option<String>,
}

impl StatusDispatcherWarning {
    fn format_line(&self, board_prefix: Option<&BoardSlug>) -> String {
        let mut line = match board_prefix {
            Some(slug) => format!("dispatcher warning ({slug}): {}", self.message),
            None => format!("dispatcher warning: {}", self.message),
        };
        let mut meta = Vec::new();
        if let Some(at) = self.at {
            meta.push(format!("since {}", at.to_rfc3339()));
        }
        if let Some(trail) = &self.trail_file {
            meta.push(format!("trail: {trail}"));
        }
        if !meta.is_empty() {
            line.push_str(&format!(" ({})", meta.join(", ")));
        }
        line
    }

    fn to_json(&self) -> Value {
        let mut obj = json!({
            "device": self.device,
            "kind": self.kind,
            "message": self.message,
        });
        if let Some(at) = self.at {
            obj["at"] = json!(at);
        }
        if let Some(trail) = &self.trail_file {
            obj["trail_file"] = json!(trail);
        }
        obj
    }
}

fn status_dispatcher_warning(
    ctx: &Ctx,
    board: &Board,
    warnings: &crate::state::DispatcherWarnings,
) -> Option<StatusDispatcherWarning> {
    if let Some(w) = warnings.boards.get(&board.slug) {
        if w.kind == "missing_project" {
            if board.status != BoardStatus::Active {
                return None;
            }
            if w.trail_file.as_deref() != Some("state/daemon-drops.jsonl")
                && crate::daemon::board_missing_project(&ctx.config, &ctx.home, board).is_none()
            {
                return None;
            }
            if w.trail_file.as_deref() == Some("state/daemon-drops.jsonl")
                && crate::daemon::missing_project_warning(&ctx.config, &ctx.home, board).is_none()
                && !w.message.contains("(board ")
            {
                return None;
            }
        }
        return Some(StatusDispatcherWarning {
            at: Some(w.at),
            device: w.device.clone(),
            kind: w.kind.clone(),
            message: w.message.clone(),
            trail_file: w.trail_file.clone(),
        });
    }
    if board.status == BoardStatus::Active
        && board.autopilot
        && (board.home_devices.is_empty() || board.home_devices.contains(&ctx.device))
        && let Some(message) = crate::daemon::board_missing_project(&ctx.config, &ctx.home, board)
    {
        return Some(StatusDispatcherWarning {
            at: None,
            device: ctx.device.clone(),
            kind: "missing_project".to_owned(),
            message,
            trail_file: None,
        });
    }
    None
}

/// Counts of agents hidden by default `board status` when `!detailed`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct StatusAgentsLeftOut {
    pub stale_idle: usize,
    pub ended: usize,
}

impl StatusAgentsLeftOut {
    pub(crate) fn total(self) -> usize {
        self.stale_idle + self.ended
    }

    pub(crate) fn is_empty(self) -> bool {
        self.total() == 0
    }
}

fn is_stale_idle_candidate(
    agent: &board_proto::Agent,
    coordinator: Option<&AgentId>,
    stale_cutoff: Timestamp,
) -> bool {
    agent.state == AgentState::Idle
        && coordinator != Some(&agent.id)
        && agent.last_seen < stale_cutoff
}

async fn load_task_owners_for_status(
    client: &Client,
    board: &BoardSlug,
    status: TaskStatus,
) -> Result<BTreeSet<AgentId>> {
    let mut owners = BTreeSet::new();
    let mut after: Option<TaskId> = None;
    loop {
        // Query one status at a time so older servers without comma-separated `status` still work.
        let tasks = client
            .tasks(&TaskQuery {
                board: Some(board.clone()),
                status: Some(status),
                after: after.clone(),
                limit: Some(TASKS_LIMIT_MAX),
                ..TaskQuery::default()
            })
            .await?;
        let page_len = tasks.len();
        let last_id = tasks.last().map(|t| t.id.clone());
        for task in tasks {
            if let Some(owner) = task.owner {
                owners.insert(owner);
            }
        }
        if page_len < TASKS_LIMIT_MAX as usize || last_id.is_none() || last_id == after {
            break;
        }
        after = last_id;
    }
    Ok(owners)
}

/// Loads owners of `doing`/`blocked` tasks on `board` when default `board status` has at
/// least one stale idle agent that might own active work. Skips the request when `detailed`,
/// when the board has no `doing`/`blocked` tasks, or when no agent is a stale idle candidate.
pub(crate) async fn load_status_active_task_owners(
    client: &Client,
    board: &Board,
    agents: &[board_proto::Agent],
    detailed: bool,
    now: Timestamp,
) -> Result<BTreeSet<AgentId>> {
    if detailed || (board.counts.doing == 0 && board.counts.blocked == 0) {
        return Ok(BTreeSet::new());
    }
    let stale_cutoff = now - STATUS_IDLE_STALE_AFTER;
    if !agents
        .iter()
        .any(|a| is_stale_idle_candidate(a, board.coordinator.as_ref(), stale_cutoff))
    {
        return Ok(BTreeSet::new());
    }
    match (board.counts.doing > 0, board.counts.blocked > 0) {
        (true, true) => {
            let (mut doing, blocked) = tokio::try_join!(
                load_task_owners_for_status(client, &board.slug, TaskStatus::Doing),
                load_task_owners_for_status(client, &board.slug, TaskStatus::Blocked),
            )?;
            doing.extend(blocked);
            Ok(doing)
        }
        (true, false) => load_task_owners_for_status(client, &board.slug, TaskStatus::Doing).await,
        (false, true) => {
            load_task_owners_for_status(client, &board.slug, TaskStatus::Blocked).await
        }
        (false, false) => Ok(BTreeSet::new()),
    }
}

/// Drops stale idle agents (unseen for more than [`STATUS_IDLE_STALE_AFTER`], not the board
/// coordinator, and owning no `doing`/`blocked` task) and ended agents beyond
/// [`STATUS_AGENTS`] (oldest `last_seen` first) when `!detailed`, returning how many of each
/// were left out.
pub(crate) fn bound_status_agents(
    agents: &mut Vec<board_proto::Agent>,
    detailed: bool,
    now: Timestamp,
    coordinator: Option<&AgentId>,
    active_task_owners: &BTreeSet<AgentId>,
) -> StatusAgentsLeftOut {
    if detailed {
        return StatusAgentsLeftOut::default();
    }
    let stale_cutoff = now - STATUS_IDLE_STALE_AFTER;
    let before_idle = agents.len();
    agents.retain(|a| {
        !is_stale_idle_candidate(a, coordinator, stale_cutoff) || active_task_owners.contains(&a.id)
    });
    let stale_idle = before_idle - agents.len();

    let mut ended: Vec<Timestamp> = agents
        .iter()
        .filter(|a| a.state == AgentState::Ended)
        .map(|a| a.last_seen)
        .collect();
    let keep = STATUS_AGENTS.saturating_sub(agents.len() - ended.len());
    let ended_left_out = ended.len().saturating_sub(keep);
    if ended_left_out > 0 {
        ended.sort_unstable_by(|a, b| b.cmp(a));
        // The server's order (by handle) stays; ties at the cut go by that order, while
        // ended agents strictly newer than the cut always stay regardless of handle order.
        let oldest_kept = keep.checked_sub(1).map(|i| ended[i]);
        let mut ties_left = match oldest_kept {
            Some(at) => keep - ended.iter().filter(|&&t| t > at).count(),
            None => 0,
        };
        agents.retain(|a| {
            if a.state != AgentState::Ended {
                return true;
            }
            let Some(at) = oldest_kept else {
                return false;
            };
            if a.last_seen > at {
                true
            } else if a.last_seen == at && ties_left > 0 {
                ties_left -= 1;
                true
            } else {
                false
            }
        });
    }
    StatusAgentsLeftOut {
        stale_idle,
        ended: ended_left_out,
    }
}

pub(crate) fn status_agents_left_out_line(left_out: StatusAgentsLeftOut) -> String {
    let stale_hours = STATUS_IDLE_STALE_AFTER.num_hours();
    let plural = |n: usize| if n == 1 { "agent" } else { "agents" };
    match (left_out.stale_idle, left_out.ended) {
        (0, ended) => {
            format!(
                "left out {ended} ended agents, seen before the ones listed: detailed lists every one"
            )
        }
        (stale, 0) => format!(
            "left out {stale} stale idle {} (seen >{stale_hours}h ago, no doing/blocked tasks): detailed lists every one",
            plural(stale)
        ),
        (stale, ended) => format!(
            "left out {stale} stale idle {} (seen >{stale_hours}h ago, no doing/blocked tasks) and {ended} older ended {}: detailed lists every one",
            plural(stale),
            plural(ended)
        ),
    }
}

/// Without `detailed`, hides stale idle agents (unseen for more than
/// [`STATUS_IDLE_STALE_AFTER`] without a `doing`/`blocked` task) and ended agents past
/// [`STATUS_AGENTS`], and says how many were left out. Active (`running`/`paused`),
/// recently-seen idle, coordinator, and active-task-owning agents always show.
/// The board goal is always shown when non-empty.
pub async fn status(
    ctx: &Ctx,
    board: Option<BoardSlug>,
    detailed: bool,
    now: Timestamp,
) -> Result<Output> {
    let mut lines = Vec::new();
    let me = match ctx.client.agent() {
        Some(agent) => format!("you: {agent}"),
        None => "you: no agent id (device only)".to_owned(),
    };
    lines.push(format!(
        "{me} · device {} · repo {} · branch {}",
        ctx.device,
        ctx.repo.key.as_deref().unwrap_or("-"),
        ctx.repo.branch.as_deref().unwrap_or("-")
    ));
    let board = match board {
        Some(b) if b.as_str() == "all" => None,
        Some(b) => Some(b),
        None => ctx.resolve_board(None).await.ok(),
    };
    let warnings = crate::state::load_dispatcher_warnings(&ctx.home);
    let json = match board {
        Some(slug) => {
            let b = ctx.client.board(&slug).await?;
            let mut agents = ctx.client.agents(Some(&slug)).await?;
            let active_task_owners =
                load_status_active_task_owners(&ctx.client, &b, &agents, detailed, now).await?;
            let left_out = bound_status_agents(
                &mut agents,
                detailed,
                now,
                b.coordinator.as_ref(),
                &active_task_owners,
            );
            lines.push(render::board_detail(&b, &agents));
            let mut json = json!({"board": b, "agents": agents});
            if !left_out.is_empty() {
                lines.push(status_agents_left_out_line(left_out));
                json["agents_left_out"] = json!(left_out.total());
                if left_out.stale_idle > 0 {
                    json["stale_idle_agents_left_out"] = json!(left_out.stale_idle);
                }
                if left_out.ended > 0 {
                    json["ended_agents_left_out"] = json!(left_out.ended);
                }
            }
            if let Some(warning) = status_dispatcher_warning(ctx, &b, &warnings) {
                lines.push(warning.format_line(None));
                json["dispatcher_warning"] = warning.to_json();
            }
            if let Some(hold) = warnings.device_hold.as_ref() {
                let w = StatusDispatcherWarning {
                    at: Some(hold.at),
                    device: hold.device.clone(),
                    kind: hold.kind.clone(),
                    message: hold.message.clone(),
                    trail_file: hold.trail_file.clone(),
                };
                lines.push(w.format_line(None));
                json["device_dispatcher_warning"] = w.to_json();
            }
            json
        }
        None => {
            let boards = ctx.client.boards().await?;
            lines.push(render::board_list(&boards));
            let mut json = json!({"boards": boards});
            let mut active_warnings = serde_json::Map::new();
            for b in &boards {
                if let Some(warning) = status_dispatcher_warning(ctx, b, &warnings) {
                    lines.push(warning.format_line(Some(&b.slug)));
                    active_warnings.insert(b.slug.to_string(), warning.to_json());
                }
            }
            if !active_warnings.is_empty() {
                json["dispatcher_warnings"] = Value::Object(active_warnings);
            }
            if let Some(hold) = warnings.device_hold.as_ref() {
                let w = StatusDispatcherWarning {
                    at: Some(hold.at),
                    device: hold.device.clone(),
                    kind: hold.kind.clone(),
                    message: hold.message.clone(),
                    trail_file: hold.trail_file.clone(),
                };
                lines.push(w.format_line(None));
                json["device_dispatcher_warning"] = w.to_json();
            }
            json
        }
    };
    Ok(Output {
        text: lines.join("\n"),
        json,
    })
}

/// `fields`, when given, are the only fields of each task in the JSON output; one a task
/// does not have is null.
pub async fn task_list(
    ctx: &Ctx,
    query: &TaskQuery,
    detailed: bool,
    fields: Option<&[String]>,
) -> Result<Output> {
    if let Some(unknown) = fields
        .into_iter()
        .flatten()
        .find(|f| !TASK_FIELDS.contains(&f.as_str()))
    {
        bail!(
            "--fields: a task has no field {unknown:?}; its fields are {}",
            TASK_FIELDS.join(", ")
        );
    }
    // The server cuts a list at its limit without saying so: ask for one task more, so
    // the text can say that the list was cut. At the server's maximum that is a guess.
    let limit = query
        .limit
        .unwrap_or(TASKS_LIMIT_DEFAULT)
        .clamp(1, TASKS_LIMIT_MAX);
    let probe = TaskQuery {
        limit: Some((limit + 1).min(TASKS_LIMIT_MAX)),
        ..query.clone()
    };
    let mut tasks = ctx.client.tasks(&probe).await?;
    let limit = limit as usize;
    let limit_notice = if tasks.len() > limit {
        tasks.truncate(limit);
        // The last task listed is the cursor of the next page.
        let last = &tasks[limit - 1].id;
        // A page after a cursor is not the first of the list.
        let which = if query.after.is_some() {
            "next"
        } else {
            "first"
        };
        format!(
            "\nlisted the {which} {limit}; more match: list the next with after {last}, narrow it with a filter or a search, or raise the limit (at most {TASKS_LIMIT_MAX})"
        )
    } else if let Some(last) = tasks
        .last()
        .filter(|_| tasks.len() == TASKS_LIMIT_MAX as usize)
    {
        format!(
            "\nlisted {TASKS_LIMIT_MAX}, the most one call lists; more may match: list the next with after {}, or narrow it with a filter or a search",
            last.id
        )
    } else {
        String::new()
    };
    let notice = task_list_notices(&tasks, query, &limit_notice);
    let text = if detailed {
        render::task_list_detailed(&tasks, &notice)
    } else {
        render::task_list(&tasks) + &notice
    };
    let Some(fields) = fields else {
        return Ok(Output::new(text, &tasks));
    };
    let picked: Vec<Value> = tasks
        .iter()
        .map(|task| {
            let whole = serde_json::to_value(task)?;
            Ok(fields
                .iter()
                .map(|f| (f.clone(), whole.get(f).cloned().unwrap_or(Value::Null)))
                .collect::<serde_json::Map<_, _>>()
                .into())
        })
        .collect::<Result<_>>()?;
    Ok(Output::new(text, &picked))
}

/// Builds footer notices for `task_list`, `tasks_list`, and `board ls`: dropped search
/// words, any-word / partial-match notices, pagination (`limit_notice`), search scope vs.
/// matched boards (or cross-board list summary), and empty open-only notice.
pub(crate) fn task_list_notices(tasks: &[Task], query: &TaskQuery, limit_notice: &str) -> String {
    let mut out = String::new();
    let is_search = query.q.as_deref().is_some_and(|q| !q.trim().is_empty());

    // The server drops words past TASKS_Q_WORDS_MAX and reports them on each task.
    out.push_str(&dropped_words_notice(tasks, query.q.as_deref()));

    // Any-word results (automatic fallback or explicit any_word=true), or partial-match
    // count when an all-words search left tasks holding only some of the words out.
    if tasks.iter().any(|t| t.any_word) {
        if query.any_word == Some(true) {
            out.push_str("\nshowing tasks holding any word of the search");
        } else {
            out.push_str("\nno task holds every word of the search; these hold at least one");
        }
    } else if is_search && query.any_word != Some(true) {
        let partial_matches = tasks
            .iter()
            .map(|t| t.partial_matches)
            .find(|&n| n > 0)
            .unwrap_or(0);
        if partial_matches > 0 {
            let boards_part = if query.board.is_none() && query.parent.is_none() {
                let partial_boards: Vec<&str> = tasks
                    .iter()
                    .find(|t| !t.partial_match_boards.is_empty())
                    .map(|t| {
                        t.partial_match_boards
                            .iter()
                            .map(BoardSlug::as_str)
                            .collect()
                    })
                    .unwrap_or_default();
                if partial_boards.is_empty() {
                    String::new()
                } else if partial_boards.len() <= 10 {
                    format!(" (on {})", partial_boards.join(", "))
                } else {
                    format!(
                        " (on {}, and {} more boards)",
                        partial_boards[..10].join(", "),
                        partial_boards.len() - 10
                    )
                }
            } else {
                String::new()
            };
            if partial_matches == 1 {
                out.push_str(&format!(
                    "\n1 more holds some of the words{boards_part}: list it with any_word=true (CLI: --any-word)"
                ));
            } else {
                out.push_str(&format!(
                    "\n{partial_matches} more hold some of the words{boards_part}: list them with any_word=true (CLI: --any-word)"
                ));
            }
        }
    }

    out.push_str(limit_notice);

    // Searches always state the scope searched apart from the boards that matched.
    // Non-search cross-board lists keep the existing "boards listed:" line.
    if is_search {
        if query.board.is_none() && query.parent.is_none() {
            if !tasks.is_empty() {
                let boards: BTreeSet<&str> = tasks.iter().map(|t| t.board.as_str()).collect();
                let boards: Vec<&str> = boards.into_iter().collect();
                out.push_str(&format!(
                    "\nsearched: all boards; matched boards: {}; name a board to narrow it",
                    boards.join(", ")
                ));
            } else {
                out.push_str("\nsearched: all boards");
            }
        } else if let Some(board) = &query.board {
            if let Some(parent) = &query.parent {
                out.push_str(&format!("\nsearched: board {board} (children of {parent})"));
            } else {
                out.push_str(&format!("\nsearched: board {board}"));
            }
        } else if let Some(parent) = &query.parent {
            out.push_str(&format!("\nsearched: children of {parent}"));
        }
    } else if query.board.is_none() && query.parent.is_none() && !tasks.is_empty() {
        let boards: BTreeSet<&str> = tasks.iter().map(|t| t.board.as_str()).collect();
        let boards: Vec<&str> = boards.into_iter().collect();
        out.push_str(&format!(
            "\nboards listed: {}; name a board to narrow it",
            boards.join(", ")
        ));
    }

    if tasks.is_empty() && query.closed == Some(false) {
        // An empty list says what it left out, so nobody reads it as an empty board.
        let board = query
            .board
            .as_ref()
            .map(|b| format!(" on board {b}"))
            .unwrap_or_default();
        out.push_str(&format!(
            "\nlooked{board} at open tasks only: done and dropped ones are left out"
        ));
    }

    out
}

/// Builds the trailing notice line when a task search dropped words past
/// `TASKS_Q_WORDS_MAX`. Reads `Task::dropped_words` from the server response; on an
/// empty result list (where no task carries the field), derives the dropped words from
/// `q` so CLI and MCP callers still see what was ignored.
pub(crate) fn dropped_words_notice(tasks: &[Task], q: Option<&str>) -> String {
    let dropped: Vec<String> = tasks
        .iter()
        .find(|t| !t.dropped_words.is_empty())
        .map(|t| t.dropped_words.clone())
        .unwrap_or_else(|| {
            if tasks.is_empty() {
                q.map(|raw| {
                    raw.split_whitespace()
                        .skip(board_proto::TASKS_Q_WORDS_MAX)
                        .map(str::to_owned)
                        .collect()
                })
                .unwrap_or_default()
            } else {
                Vec::new()
            }
        });
    if dropped.is_empty() {
        String::new()
    } else {
        format!(
            "\nsearched the first {} words; dropped: {}",
            board_proto::TASKS_Q_WORDS_MAX,
            dropped.join(", ")
        )
    }
}

/// The fields of a task in JSON (`board_proto::Task`), which `board ls --fields` picks from.
const TASK_FIELDS: [&str; 47] = [
    "id",
    "board",
    "parent",
    "title",
    "body",
    "acceptance",
    "status",
    "priority",
    "rank",
    "blocked_reason",
    "owner",
    "owner_handle",
    "owner_stale",
    "blockers",
    "ready",
    "blockers_closed",
    "proposal",
    "not_before",
    "auto",
    "expedited",
    "wait_for_device",
    "created_by",
    "version",
    "created_at",
    "updated_at",
    "feedback",
    "summary",
    "child_count",
    "snippet",
    "any_word",
    "dropped_words",
    "partial_matches",
    "partial_match_boards",
    "repo",
    "weight",
    "resource_units",
    "requires",
    "tolerations",
    "conflict_keys",
    "affinity",
    "preferred_runner",
    "origin",
    "size",
    "cooled_at",
    "ready_at",
    "report_count",
    "effective_priority",
];

pub async fn task_show(
    ctx: &Ctx,
    id: &TaskId,
    detailed: bool,
    since: Option<render::Since>,
) -> Result<Output> {
    let detail = ctx.client.task(id).await?;
    let text = match since {
        Some(since) => render::task_changes(&detail, since),
        None => render::task_detail(&detail, detailed),
    };
    Ok(Output::new(text, &detail))
}

/// The `since` of a repeat `task_show`: an event sequence number, as the last `task_show`
/// named it, or a time, date or duration back from `now` ([`parse_since`]).
pub fn show_since(value: &str, now: Timestamp) -> Result<render::Since> {
    let value = value.trim();
    if let Ok(seq) = value.parse::<i64>()
        && seq >= 0
    {
        return Ok(render::Since::Seq(seq));
    }
    parse_since(value, now)
        .map(render::Since::At)
        .map_err(|e| anyhow!("{e:#}; or send the number the last task_show ended with"))
}

/// Most tasks one `task_show` reads.
pub const TASK_SHOW_MAX: usize = 20;
/// Most tasks one `task_show` reads with `detailed` (all notes and full history).
pub const TASK_SHOW_DETAILED_MAX: usize = 5;

/// One task, or several in one call. Several without `detailed` come in a compact form:
/// each task's header (with resolution time when closed), evidence, body, acceptance, and
/// latest decision, with counts of findings, older decisions, and plain notes, and a
/// per-task peer-text cap (up to [`TASK_SHOW_MAX`] unique ids). With `detailed`, up to
/// [`TASK_SHOW_DETAILED_MAX`] unique ids return each task's full detailed rendering via
/// [`render::task_detail`] (all notes and full history). They are read at the same time;
/// one that cannot be read is named with the reason and does not fail the others. An id
/// named twice is read once, so the same id alone is the single-task form.
///
/// `since` shows one task's changes after that point instead ([`render::task_changes`]).
pub async fn tasks_show(
    ctx: &Ctx,
    ids: &[TaskId],
    detailed: bool,
    since: Option<render::Since>,
) -> Result<Output> {
    let mut unique: Vec<&TaskId> = Vec::with_capacity(ids.len());
    for id in ids {
        if !unique.contains(&id) {
            unique.push(id);
        }
    }
    if detailed && since.is_some() {
        bail!("since shows the changes only: drop detailed, or drop since for the whole task");
    }
    if let [id] = unique.as_slice() {
        return task_show(ctx, id, detailed, since).await;
    }
    if since.is_some() {
        bail!("since shows one task's changes: name one id, or drop since");
    }
    if detailed && unique.len() > TASK_SHOW_DETAILED_MAX {
        bail!(
            "{} tasks is more than detailed shows; name at most {TASK_SHOW_DETAILED_MAX}, or drop detailed for up to {TASK_SHOW_MAX}",
            unique.len()
        );
    }
    if unique.len() > TASK_SHOW_MAX {
        bail!(
            "{} tasks is more than one call shows; name at most {TASK_SHOW_MAX}",
            unique.len()
        );
    }
    let read = futures_util::future::join_all(unique.iter().map(|id| ctx.client.task(id))).await;
    let tasks: Vec<(TaskId, Result<TaskDetail, String>)> = unique
        .into_iter()
        .cloned()
        .zip(read.into_iter().map(|r| r.map_err(|e| format!("{e:#}"))))
        .collect();
    if let Some((_, Err(reason))) = tasks.first()
        && tasks.iter().all(|(_, read)| read.is_err())
    {
        bail!("none of the tasks could be read: {reason}");
    }
    let details: Vec<&TaskDetail> = tasks.iter().filter_map(|(_, r)| r.as_ref().ok()).collect();
    let not_shown: Vec<serde_json::Value> = tasks
        .iter()
        .filter_map(|(id, r)| Some(serde_json::json!({ "id": id, "reason": r.as_ref().err()? })))
        .collect();
    let text = if detailed {
        render::task_details_detailed(&tasks)
    } else {
        render::task_details(&tasks)
    };
    Ok(Output::new(
        text,
        &serde_json::json!({ "tasks": details, "not_shown": not_shown }),
    ))
}

/// A `since` filter of the task list or event log as the server takes it: an event
/// sequence number as it is, and a time, date or duration back from `now`
/// ([`parse_since`]) as a time.
pub fn list_since(value: &str, now: Timestamp) -> Result<String> {
    let value = value.trim();
    if !value.is_empty()
        && value.bytes().all(|b| b.is_ascii_digit())
        && value.parse::<i64>().is_ok()
    {
        return Ok(value.to_owned());
    }
    parse_since(value, now)
        .map(|at| at.to_rfc3339_opts(chrono::SecondsFormat::Millis, true))
        .map_err(|e| anyhow!("{e:#}; or send an event sequence number, such as the snapshot's seq"))
}

#[derive(Debug, Clone, Default)]
pub struct NewTask {
    pub board: Option<BoardSlug>,
    /// The repository whose board gets the task, when no board is named.
    pub repo: Option<String>,
    pub title: String,
    pub body: String,
    pub acceptance: String,
    pub parent: Option<TaskId>,
    pub blockers: Vec<TaskId>,
    pub requires: Vec<String>,
    pub priority: Option<Priority>,
    pub auto: Option<bool>,
    pub not_before: Option<Timestamp>,
    /// Create it in doing, owned by this agent.
    pub claim: bool,
    pub rank: Option<u32>,
    pub rank_top: bool,
    pub before: Option<TaskId>,
    pub after: Option<TaskId>,
    pub origin: Option<TaskOrigin>,
    pub size: Option<TaskSize>,
    pub expedited: Option<bool>,
    pub wait_for_device: Option<DeviceName>,
    pub proposal: Option<bool>,
}

/// Rejects a cross-board `parent` locally before sending `POST /v1/tasks`, naming both
/// boards and the alternatives so CLI and MCP callers stop retrying invalid parent ids.
pub(crate) fn check_parent_board(board: &BoardSlug, parent: &TaskId) -> Result<()> {
    let parent_board = parent.board();
    if parent_board != *board {
        bail!(
            "parent {parent} is on board {parent_board}, not {board}: a parent must be on the \
             same board; omit --parent/parent and mention {parent} in the body, or link across \
             boards with blockers (e.g. --blocker {parent}, or add the new task to {parent}'s \
             blockers)"
        );
    }
    Ok(())
}

pub async fn task_add(ctx: &Ctx, new: NewTask) -> Result<Output> {
    let (board, normalized_repo) = match (&new.board, new.repo.as_deref(), &new.parent) {
        (Some(board), repo, _) => (board.clone(), repo.map(task_repo_input).transpose()?),
        (None, Some(raw), _) => {
            let (board, canonical) = board_of_repo(ctx, raw).await?;
            (board, Some(canonical))
        }
        (None, None, Some(parent)) => (parent.board(), None),
        (None, None, None) => (ctx.resolve_board(None).await?, None),
    };
    if let Some(parent) = &new.parent {
        check_parent_board(&board, parent)?;
    }
    let task = ctx
        .client
        .create_task(&CreateTask {
            board,
            agent: ctx.agent()?.clone(),
            title: new.title,
            body: new.body,
            acceptance: new.acceptance,
            parent: new.parent,
            blockers: new.blockers,
            priority: new.priority.unwrap_or(Priority::P2),
            auto: new.auto,
            not_before: new.not_before,
            claim: new.claim,
            repo: normalized_repo,
            weight: None,
            resource_units: None,
            requires: new.requires,
            tolerations: Vec::new(),
            conflict_keys: Vec::new(),
            affinity: None,
            preferred_runner: None,
            rank: new.rank,
            rank_top: new.rank_top,
            before: new.before,
            after: new.after,
            origin: new.origin,
            size: new.size,
            expedited: new.expedited,
            wait_for_device: new.wait_for_device,
            proposal: new.proposal,
        })
        .await?;
    // A hint, never a refusal: the task exists, so a failed read only loses the hint.
    let duplicates = match likely_duplicates(ctx, &task).await {
        Ok(hint) => hint,
        Err(err) => {
            tracing::warn!("searching for duplicates of {}: {err:#}", task.id);
            String::new()
        }
    };
    if !new.claim {
        let mut text = format!("added {}", render::task_line(&task));
        if task.is_pending_proposal() {
            text.push_str(
                "\npending proposal: not ready work. Another agent reviews it with a `verdict:` \
                 note; an accept sets auto, which makes it claimable.",
            );
        } else if task.rank.is_none() {
            text.push_str(
                "\nplaced unranked (after ranked tasks); pass rank_top / --rank top or --before/--after to prioritize.",
            );
        }
        text.push_str(&duplicates);
        append_soft_aim_nudge(
            &mut text,
            &[
                (
                    "title",
                    &task.title,
                    TITLE_SOFT_NUDGE_CHARS,
                    TITLE_AIM_CHARS,
                ),
                ("body", &task.body, BODY_SOFT_NUDGE_CHARS, BODY_AIM_CHARS),
                (
                    "acceptance",
                    &task.acceptance,
                    BODY_SOFT_NUDGE_CHARS,
                    BODY_AIM_CHARS,
                ),
            ],
        );
        return Ok(Output::new(text, &task));
    }
    if let Some(reason) = &task.claim_held {
        let mut text = format!(
            "added {} (stored as open; claim held: {reason}){duplicates}",
            render::task_line(&task)
        );
        append_soft_aim_nudge(
            &mut text,
            &[
                (
                    "title",
                    &task.title,
                    TITLE_SOFT_NUDGE_CHARS,
                    TITLE_AIM_CHARS,
                ),
                ("body", &task.body, BODY_SOFT_NUDGE_CHARS, BODY_AIM_CHARS),
                (
                    "acceptance",
                    &task.acceptance,
                    BODY_SOFT_NUDGE_CHARS,
                    BODY_AIM_CHARS,
                ),
            ],
        );
        return Ok(Output::new(text, &task));
    }
    // A server that predates `claim` ignores it and creates the task open: claim it now,
    // which another agent may win in between.
    let task = if task.status == TaskStatus::Open {
        ctx.client
            .task_action(&task.id, "claim")
            .await
            .with_context(|| {
                format!(
                    "added {} but could not claim it; the server predates claim on create",
                    task.id
                )
            })?
    } else {
        task
    };
    let mut text = format!(
        "added and claimed {}{duplicates}\n{CLAIM_HANDOFF_REMINDER}",
        render::task_line(&task)
    );
    append_soft_aim_nudge(
        &mut text,
        &[
            (
                "title",
                &task.title,
                TITLE_SOFT_NUDGE_CHARS,
                TITLE_AIM_CHARS,
            ),
            ("body", &task.body, BODY_SOFT_NUDGE_CHARS, BODY_AIM_CHARS),
            (
                "acceptance",
                &task.acceptance,
                BODY_SOFT_NUDGE_CHARS,
                BODY_AIM_CHARS,
            ),
        ],
    );
    Ok(Output::new(text, &task))
}

/// How many likely duplicates `task_add` names.
const DUPLICATES_MAX: usize = 3;

/// The words of a title that a duplicate would share: letters and digits, lower case,
/// without words under 3 characters, each once, at most the search's word limit.
fn title_words(title: &str) -> Vec<String> {
    let mut words: Vec<String> = Vec::new();
    for word in title
        .split(|c: char| !c.is_alphanumeric())
        .filter(|w| w.chars().count() >= 3)
        .map(str::to_lowercase)
    {
        if !words.contains(&word) && words.len() < board_proto::TASKS_Q_WORDS_MAX {
            words.push(word);
        }
    }
    words
}

/// The lines `task_add` ends with when the board holds open tasks whose titles share most
/// of the new title's words, best match first; empty when it holds none. The server's
/// ranked search finds them; the titles are compared here too, since the search also reads
/// bodies and notes, and a server that predates it returns every task.
async fn likely_duplicates(ctx: &Ctx, task: &Task) -> Result<String> {
    let words = title_words(&task.title);
    if words.is_empty() {
        return Ok(String::new());
    }
    // Keep `q` within `TASKS_Q_CHARS_MAX` so long titles never trigger a 400 on duplicate lookup.
    let mut q = String::new();
    for word in &words {
        let sep = usize::from(!q.is_empty());
        if q.chars().count() + sep + word.chars().count() > board_proto::TASKS_Q_CHARS_MAX {
            break;
        }
        if !q.is_empty() {
            q.push(' ');
        }
        q.push_str(word);
    }
    if q.is_empty() {
        return Ok(String::new());
    }
    let found = ctx
        .client
        .tasks(&TaskQuery {
            board: Some(task.board.clone()),
            q: Some(q),
            closed: Some(false),
            limit: Some(20),
            ..TaskQuery::default()
        })
        .await?;
    let lines: Vec<String> = found
        .iter()
        .filter(|t| t.id != task.id)
        .filter(|t| {
            let theirs = title_words(&t.title);
            words.iter().filter(|w| theirs.contains(w)).count() * 2 > words.len()
        })
        .take(DUPLICATES_MAX)
        .map(|t| format!("  {}", render::task_line(t)))
        .collect();
    if lines.is_empty() {
        return Ok(String::new());
    }
    Ok(format!(
        "\nlikely duplicates on {}; if one covers this work, drop {} (task_update {} \
         status=dropped) and add a note there:\n{}",
        task.board,
        task.id,
        task.id,
        lines.join("\n")
    ))
}

/// The key of the repository an agent named, validated via [`board_proto::normalize_repo`].
pub(crate) fn repo_key(raw: &str) -> Result<String> {
    board_proto::normalize_repo(raw).ok_or_else(|| {
        anyhow!(
            "{raw} is not a repository: pass its URL or key, such as github.com/owner/name or \
             local://<name>"
        )
    })
}

/// Validates and prepares a task repository string for `POST /v1/tasks` and
/// `PATCH /v1/tasks/{id}`, leaving bare `owner/repo` shorthands for server-side
/// `board.repos` resolution and preserving explicit single-label host markers.
pub(crate) fn task_repo_input(raw: &str) -> Result<String> {
    board_proto::normalize_task_repo_input(raw).ok_or_else(|| {
        anyhow!(
            "{raw} is not a repository: pass its URL or key, such as github.com/owner/name or \
             local://<name>"
        )
    })
}

/// Parses an optional `--repo` / `repo` update argument (`none` clears `task.repo`).
pub(crate) fn parse_repo_change(value: Option<&str>) -> Result<Option<Option<String>>> {
    let Some(raw) = value else {
        return Ok(None);
    };
    if raw.trim().eq_ignore_ascii_case("none") {
        return Ok(Some(None));
    }
    Ok(Some(Some(task_repo_input(raw)?)))
}

fn board_matching_repo(board: &Board, raw: &str) -> Option<String> {
    let key = board_proto::canonicalize_task_repo(raw, &board.repos)?;
    board.repos.contains(&key).then_some(key)
}

/// The one active board that covers the repository `raw`, together with the canonical
/// repository key matched on that board.
async fn board_of_repo(ctx: &Ctx, raw: &str) -> Result<(BoardSlug, String)> {
    let fallback_key = repo_key(raw)?;
    let boards = ctx.client.boards().await?;
    let covering: Vec<(&Board, String)> = boards
        .iter()
        .filter(|b| b.status == BoardStatus::Active)
        .filter_map(|b| board_matching_repo(b, raw).map(|key| (b, key)))
        .collect();
    match covering.as_slice() {
        [(only, key)] => Ok((only.slug.clone(), key.clone())),
        [] => {
            let summary = format_active_boards(&boards);
            let header = format!("no active board covers {fallback_key}: pass `board`");
            if summary.contains('\n') {
                bail!("{header}\n{summary}");
            }
            bail!("{header}; {summary}");
        }
        many => {
            let names: Vec<&str> = many.iter().map(|(b, _)| b.slug.as_str()).collect();
            bail!(
                "{} boards cover {fallback_key}: pass one as the board ({})",
                many.len(),
                names.join(", ")
            )
        }
    }
}

/// Claim a task, optionally accepting a pending proposal atomically (`accept = true`) or
/// passing a user-token-only `override_limit`.
pub async fn task_claim(
    ctx: &Ctx,
    id: &TaskId,
    accept: bool,
    verdict: Option<String>,
    override_limit: bool,
) -> Result<Output> {
    let task = ctx
        .client
        .claim_task(id, accept, verdict, override_limit)
        .await?;
    let verb = if accept {
        "accepted and claimed"
    } else {
        "claimed"
    };
    format_claim_or_take(ctx, id, &task, verb, "claim").await
}

/// `claim`, `release` or `take`.
pub async fn task_action(ctx: &Ctx, id: &TaskId, action: &str) -> Result<Output> {
    // A release reads the task first, to know whether the agent gives up work in `doing`.
    // Only the reminder needs it, so a failed read never fails the release.
    let before = match action {
        "release" => match ctx.client.task(id).await {
            Ok(detail) => Some(detail.task),
            Err(err) => {
                tracing::warn!("reading {id} before the release: {err:#}");
                None
            }
        },
        _ => None,
    };
    let task = ctx.client.task_action(id, action).await?;
    let gave_up = released(ctx, before.as_ref(), &task);
    let verb = match action {
        "claim" => "claimed",
        "release" => "released",
        _ => "took",
    };
    if action != "release" {
        return format_claim_or_take(ctx, id, &task, verb, action).await;
    }
    let mut text = format!("{verb} {}", render::task_line(&task));
    if gave_up {
        text.push('\n');
        text.push_str(RELEASE_REMINDER);
    }
    Ok(Output::new(text, &task))
}

async fn format_claim_or_take(
    ctx: &Ctx,
    id: &TaskId,
    task: &board_proto::Task,
    verb: &str,
    action: &str,
) -> Result<Output> {
    let mut text = format!("{verb} {}", render::task_line(task));
    // The task is the agent's now either way, so a failed read only loses the count.
    let notes = match ctx.client.task(id).await {
        Ok(detail) => render::claim_notes(&detail),
        Err(err) => {
            tracing::warn!("reading {id}'s notes after the {action}: {err:#}");
            format!("task_show {id} and read every note before starting")
        }
    };
    text.push('\n');
    text.push_str(&notes);
    match task.status {
        TaskStatus::Blocked => {
            text.push('\n');
            text.push_str(&blocked_take_hint(id));
        }
        TaskStatus::Review => {
            if let Some(reason) = &task.claim_held {
                text.push('\n');
                text.push_str(&review_take_held_hint(id, reason));
            }
        }
        TaskStatus::Doing => {
            text.push('\n');
            text.push_str(CLAIM_HANDOFF_REMINDER);
        }
        _ => {}
    }
    Ok(Output::new(text, task))
}

/// Orders `tasks` inside their priority levels, first to start first. They are on one
/// board: the first task's.
pub async fn task_rank(ctx: &Ctx, tasks: Vec<TaskId>, clear_others: bool) -> Result<Output> {
    let Some(first) = tasks.first() else {
        bail!("name the tasks to rank, first to start first");
    };
    let board = first.board();
    let ranked = ctx
        .client
        .rank_tasks(
            &board,
            &board_proto::RankTasks {
                agent: Some(ctx.agent()?.clone().into()),
                tasks,
                clear_others,
            },
        )
        .await?;
    let mut text = format!("ranked {} tasks on {board}", ranked.tasks.len());
    for task in &ranked.tasks {
        text.push('\n');
        text.push_str(&render::task_line(task));
    }
    Ok(Output::new(text, &ranked))
}

#[derive(Debug, Clone, Default)]
pub struct TaskChanges {
    pub status: Option<TaskStatus>,
    pub title: Option<String>,
    pub body: Option<String>,
    pub acceptance: Option<String>,
    pub priority: Option<Priority>,
    pub blockers: Option<Vec<TaskId>>,
    /// Replaces the required runner capabilities; `Some(vec![])` clears them.
    pub requires: Option<Vec<String>>,
    pub blocked_reason: Option<String>,
    pub auto: Option<bool>,
    /// `Some(None)` clears it.
    pub not_before: Option<Option<Timestamp>>,
    /// `Some(None)` clears it.
    pub rank: Option<Option<u32>>,
    /// Hand the task to this agent.
    pub owner: Option<AgentId>,
    /// Why the task is dropped, with `status: dropped`.
    pub reason: Option<String>,
    /// `Some(None)` clears it.
    pub size: Option<Option<TaskSize>>,
    /// `Some(true)` cools into Icebox; `Some(false)` revives.
    pub cooled: Option<bool>,
    pub before: Option<TaskId>,
    pub after: Option<TaskId>,
    pub expedited: Option<bool>,
    /// `Some(None)` clears it.
    pub wait_for_device: Option<Option<DeviceName>>,
    /// `Some(None)` clears it.
    pub repo: Option<Option<String>>,
    pub proposal: Option<bool>,
    /// `Some(None)` clears it.
    pub parent: Option<Option<TaskId>>,
}

/// Returns a warning when a `task_update` leaves a blocked task with both non-empty
/// `blockers` and a `blocked_reason`, after touching `status`, `blockers`, or `blocked_reason`.
pub(crate) fn blocked_reason_with_blockers_warning(
    task: &Task,
    touches_blocked_state: bool,
) -> Option<String> {
    if !touches_blocked_state
        || task.status != TaskStatus::Blocked
        || task.blockers.is_empty()
        || !task
            .blocked_reason
            .as_deref()
            .is_some_and(|r| !r.trim().is_empty())
    {
        return None;
    }
    let id = &task.id;
    Some(format!(
        "warning: {id} is blocked with both blockers and blocked_reason; blocked_reason keeps \
         other agents from claiming it even after its blockers finish. If {id} waits only on \
         those blockers, use status=open with blockers (clearing blocked_reason): \
         task_update {id} status=open (board update {id} --status open)"
    ))
}

/// Reads the task's version, then applies the changes.
pub async fn task_update(ctx: &Ctx, id: &TaskId, changes: TaskChanges) -> Result<Output> {
    let before = ctx.client.task(id).await?.task;
    let wanted_owner = changes.owner.clone();
    // The server keeps a drop reason as a note even when the task changes no field.
    let sends_reason = changes.reason.is_some();
    let nudge = {
        let mut checked: Vec<(&str, &str, usize, usize)> = Vec::new();
        if let Some(ref v) = changes.title {
            checked.push(("title", v, TITLE_SOFT_NUDGE_CHARS, TITLE_AIM_CHARS));
        }
        if let Some(ref v) = changes.body {
            checked.push(("body", v, BODY_SOFT_NUDGE_CHARS, BODY_AIM_CHARS));
        }
        if let Some(ref v) = changes.acceptance {
            checked.push(("acceptance", v, BODY_SOFT_NUDGE_CHARS, BODY_AIM_CHARS));
        }
        if let Some(ref v) = changes.blocked_reason {
            checked.push(("blocked_reason", v, NOTE_SOFT_NUDGE_CHARS, NOTE_AIM_CHARS));
        }
        if let Some(ref v) = changes.reason {
            checked.push(("reason", v, NOTE_SOFT_NUDGE_CHARS, NOTE_AIM_CHARS));
        }
        soft_aim_nudge(&checked)
    };
    // These fields only decide when an open task may start, so on a closed task they wait
    // for a reopen.
    let sets_readiness = changes.status.is_none()
        && (changes.auto.is_some()
            || changes.proposal.is_some()
            || changes.not_before.is_some()
            || changes.wait_for_device.is_some()
            || changes.rank.is_some()
            || changes.before.is_some()
            || changes.after.is_some()
            || changes.blockers.is_some());
    let touches_blocked_state =
        changes.status.is_some() || changes.blockers.is_some() || changes.blocked_reason.is_some();
    let task = ctx
        .client
        .update_task(
            id,
            &UpdateTask {
                agent: ctx.client.agent().cloned().map(Into::into),
                version: before.version,
                status: changes.status,
                title: changes.title,
                body: changes.body,
                acceptance: changes.acceptance,
                priority: changes.priority,
                blockers: changes.blockers,
                blocked_reason: changes.blocked_reason,
                auto: changes.auto,
                not_before: changes.not_before,
                rank: changes.rank,
                owner: changes.owner,
                reason: changes.reason,
                repo: changes.repo,
                weight: None,
                resource_units: None,
                requires: changes.requires,
                tolerations: None,
                conflict_keys: None,
                affinity: None,
                preferred_runner: None,
                size: changes.size,
                cooled: changes.cooled,
                before: changes.before,
                after: changes.after,
                expedited: changes.expedited,
                wait_for_device: changes.wait_for_device,
                proposal: changes.proposal,
                parent: changes.parent,
            },
        )
        .await?;
    if let Some(wanted) = &wanted_owner {
        check_owner(ctx, &task, wanted).await?;
    }
    // Every change but a rank alone raises the version; the server answers a request that
    // changes nothing with the task as it was.
    let changed = task.version != before.version || task.rank != before.rank || sends_reason;
    let verb = if changed { "updated" } else { "no change to" };
    let mut text = format!("{verb} {}", render::task_line(&task));
    if sets_readiness && task.status.is_closed() {
        text.push_str(&format!(
            "\n{id} is {}, so auto, not_before, rank and blockers do not start it. If the \
             work is still wanted, reopen it: task_update {id} status=open (board update {id} --status open)",
            render::enum_str(&task.status)
        ));
    }
    if let Some(warning) = blocked_reason_with_blockers_warning(&task, touches_blocked_state) {
        text.push('\n');
        text.push_str(&warning);
    }
    if released(ctx, Some(&before), &task) {
        text.push('\n');
        text.push_str(RELEASE_REMINDER);
    }
    if let Some(hint) = nudge {
        text.push('\n');
        text.push_str(&hint);
    }
    Ok(Output::new(text, &task))
}

#[derive(Debug, Clone, Default)]
pub struct Evidence {
    /// Commands run, with their exit codes.
    pub checks: Vec<(String, i32)>,
    pub commits: Vec<String>,
    pub prs: Vec<String>,
    pub artifacts: Vec<String>,
}

impl Evidence {
    /// No evidence of any kind: task_done refuses it.
    pub fn is_empty(&self) -> bool {
        self.checks.is_empty()
            && self.commits.is_empty()
            && self.prs.is_empty()
            && self.artifacts.is_empty()
    }

    fn into_wire(self) -> Vec<NewEvidence> {
        let item = |kind, value, exit_code| NewEvidence {
            kind,
            value,
            exit_code,
        };
        let mut out: Vec<NewEvidence> = self
            .checks
            .into_iter()
            .map(|(cmd, code)| item(EvidenceKind::Check, cmd, Some(code)))
            .collect();
        out.extend(
            self.commits
                .into_iter()
                .map(|v| item(EvidenceKind::Commit, v, None)),
        );
        out.extend(
            self.prs
                .into_iter()
                .map(|v| item(EvidenceKind::Pr, v, None)),
        );
        out.extend(
            self.artifacts
                .into_iter()
                .map(|v| item(EvidenceKind::Artifact, v, None)),
        );
        out
    }
}

pub async fn task_done(
    ctx: &Ctx,
    id: &TaskId,
    evidence: Evidence,
    summary: Option<String>,
    take: bool,
) -> Result<Output> {
    // The CLI's refusal; the MCP server refuses first in its own terms.
    if evidence.is_empty() {
        bail!(
            "done needs evidence: a check with its exit code (--check <cmd> --exit <code>), a commit, a PR or an artifact"
        );
    }
    let nudge = summary.as_deref().and_then(|s| {
        soft_aim_nudge(&[("summary", s, SUMMARY_SOFT_NUDGE_CHARS, SUMMARY_AIM_CHARS)])
    });
    let evidence = evidence.into_wire();
    let detail = ctx.client.task(id).await?;
    let task = ctx
        .client
        .done(
            id,
            &DoneTask {
                agent: ctx.agent()?.clone(),
                version: detail.task.version,
                evidence,
                summary,
                take,
            },
        )
        .await?;
    let mut text = format!("done {}", render::task_line(&task));
    // Read again: a note does not change the version, so one added after the read above
    // would be missed. When the read fails, the one above still lists the earlier ones.
    let detail = match ctx.client.task(id).await {
        Ok(after) => after,
        Err(err) => {
            tracing::warn!("reading {id}'s findings after done: {err:#}");
            detail
        }
    };
    let findings = render::done_findings(&detail, ctx.agent()?.as_str());
    if !findings.is_empty() {
        text.push('\n');
        text.push_str(&findings);
    }
    text.push('\n');
    text.push_str(DONE_REMINDER);
    if let Some(hint) = nudge {
        text.push('\n');
        text.push_str(&hint);
    }
    Ok(Output::new(text, &task))
}

/// The last line of a done's text: what to file now, at the moment the agent closes the
/// task, since a reminder at the turn's end would follow the agent's report and leave only
/// its answer in view. The kinds of task are those of the MCP server's instructions
/// (`mcp::INSTRUCTIONS`). It also asks for the problems the tools and the setup gave: agents
/// work around these and count them as solved, so they filed them only when the owner asked.
/// It asks for no reply of its own.
const DONE_REMINDER: &str = "File now what remains, unless it is on the board: a sub-task for this task's remaining scope, a proposal (proposal=true or Proposal: prefix) for work you found outside it, a blocked task with an ask for the user's part. Then go back over this task's tool calls: report with feedback each problem a tool, hook, instruction or setup gave you that you have not reported, also one you worked around, and file a proposal (proposal=true) for each step you did by hand that a tool should do. Name each open item's id in your final reply.";

/// The last line of a claim's text (`task_claim`, `task_add claim=true`, `board approved
/// take`): tells the agent at claim time that a handoff is due while the task stays in
/// `doing`, so it writes or updates its handoff while working instead of learning only at a
/// later heartbeat or turn end that it has no handoff or that its handoff predates the claim.
const CLAIM_HANDOFF_REMINDER: &str = "Handoff due before the turn ends while this task stays in doing: call handoff_set (now, next, blockers) so a later session can resume.";

/// The last line of a blocked take's text: taking a blocked task transfers ownership without
/// leaving `blocked`, so [`CLAIM_HANDOFF_REMINDER`] does not apply and calling `task_claim`
/// will not clear another actor's `blocked_reason`.
fn blocked_take_hint(id: &TaskId) -> String {
    format!(
        "{id} stayed blocked (task_claim will not clear another actor's blocked_reason): once \
         the hold no longer applies, resume with task_update {id} status=doing (board update \
         {id} --status doing) or close directly with task_done {id}."
    )
}

/// The last line of a held review take's text: taking a `review` task that still waits on
/// holding blockers or a future `not_before` transfers ownership without entering `doing`,
/// so [`CLAIM_HANDOFF_REMINDER`] does not apply and the wait reason is surfaced directly.
fn review_take_held_hint(id: &TaskId, reason: &str) -> String {
    format!(
        "{reason}: once the wait ends, resume with task_update {id} status=doing (board update \
         {id} --status doing) or close directly with task_done {id}."
    )
}

/// The last line of a release's text ([`released`]): as [`DONE_REMINDER`], but what remains
/// of a released task's own steps stays in it, so it asks for a note of the steps done and
/// for the tasks that are not the task itself. A feedback report is named because agents
/// took one for filed work.
const RELEASE_REMINDER: &str = "Released unfinished: what remains of its own steps stays in this task, so note there which steps are done, unless a note says it. File now, unless it is on the board: a follow-up task an acceptance check requires, a proposal (proposal=true or Proposal: prefix) for work you found outside it, a blocked task with an ask for the user's part. A feedback report is not such a task. Name each open item's id in your final reply.";

/// Whether the change from `before` to `after` released a task the agent owned in `doing`
/// back to `open`: its text then carries [`RELEASE_REMINDER`]. Only that move: a task set
/// `blocked` or `review` stays the agent's, and so does what the agent knows about it.
/// `before` is `None` when it was not read.
fn released(ctx: &Ctx, before: Option<&Task>, after: &Task) -> bool {
    let Ok(agent) = ctx.agent() else { return false };
    after.status == TaskStatus::Open
        && before.is_some_and(|b| b.status == TaskStatus::Doing && b.owner.as_ref() == Some(agent))
}

pub async fn task_note(ctx: &Ctx, id: &TaskId, kind: NoteKind, text: String) -> Result<Output> {
    let note = ctx
        .client
        .add_note(
            id,
            &AddNote {
                agent: ctx.agent()?.clone(),
                kind,
                text,
            },
        )
        .await?;
    let mut out = format!("noted on {} (#{})", note.task, note.id);
    append_soft_aim_nudge(
        &mut out,
        &[("text", &note.text, NOTE_SOFT_NUDGE_CHARS, NOTE_AIM_CHARS)],
    );
    Ok(Output::new(out, &note))
}

/// Replaces the caller's handoff, reading its version first.
pub async fn handoff_set(ctx: &Ctx, now: String, next: String, blockers: String) -> Result<Output> {
    let agent = ctx.agent()?;
    let version = ctx.client.handoff(agent).await?.map(|h| h.version);
    let handoff = ctx
        .client
        .put_handoff(
            agent,
            &PutHandoff {
                now,
                next,
                blockers,
                version,
            },
        )
        .await?;
    let mut out = format!("handoff saved (version {})", handoff.version);
    append_soft_aim_nudge(
        &mut out,
        &[
            (
                "now",
                &handoff.now,
                HANDOFF_NOW_SOFT_NUDGE_CHARS,
                HANDOFF_NOW_AIM_CHARS,
            ),
            (
                "next",
                &handoff.next,
                HANDOFF_FIELD_SOFT_NUDGE_CHARS,
                HANDOFF_FIELD_AIM_CHARS,
            ),
            (
                "blockers",
                &handoff.blockers,
                HANDOFF_FIELD_SOFT_NUDGE_CHARS,
                HANDOFF_FIELD_AIM_CHARS,
            ),
        ],
    );
    Ok(Output::new(out, &handoff))
}

pub async fn handoff_show(ctx: &Ctx, of: Option<AgentId>) -> Result<Output> {
    let me = ctx.client.agent().cloned();
    let agent = match of.or(me.clone()) {
        Some(agent) => agent,
        None => bail!("no agent id: pass one"),
    };
    match ctx.client.handoff(&agent).await? {
        Some(h) => Ok(Output::new(
            render::handoff(&h, me.as_ref() == Some(&agent)),
            &h,
        )),
        None => Ok(Output {
            text: format!("{agent} has no handoff"),
            json: Value::Null,
        }),
    }
}

/// Words agents mistype as a subcommand of `board lease` (e.g. `board lease list <board>`).
const LEASE_SUBCOMMAND_WORDS: &[&str] = &[
    "list", "ls", "release", "unlease", "show", "rm", "remove", "delete", "del", "drop", "clear",
    "status",
];

fn check_subcommand_like_glob(
    globs: &[String],
    checkout_root: Option<&std::path::Path>,
) -> Result<()> {
    let Some(first) = globs.first() else {
        return Ok(());
    };
    let lower = first.to_ascii_lowercase();
    if !LEASE_SUBCOMMAND_WORDS.contains(&lower.as_str()) {
        return Ok(());
    }
    if checkout_root.is_some_and(|root| root.join(first).exists()) {
        return Ok(());
    }
    bail!(
        "glob {first:?} looks like a subcommand and matches no path in this checkout: \
         to list active leases run `board leases` (MCP: `lease_list`), \
         to release a lease run `board lease release <id|glob>`, `board unlease <id|glob>`, \
         or `board lease --release <id|glob>` (MCP: `lease_release`). \
         If you really want to lease a path named {first:?}, pass --force"
    )
}

/// One target for releasing a lease: either a numeric lease id or a leased glob.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LeaseReleaseTarget {
    Id(i64),
    Glob(String),
}

impl LeaseReleaseTarget {
    /// Parses a CLI argument: a positive integer (optionally prefixed with `#`) is a lease id;
    /// anything else is treated as a leased glob.
    pub fn parse_cli(raw: &str) -> Self {
        let digits = raw.strip_prefix('#').unwrap_or(raw);
        if !digits.is_empty()
            && digits.bytes().all(|b| b.is_ascii_digit())
            && let Ok(id) = digits.parse::<i64>()
            && id > 0
        {
            return Self::Id(id);
        }
        Self::Glob(raw.to_owned())
    }
}

pub async fn leases(
    ctx: &Ctx,
    board: Option<BoardSlug>,
    mine: bool,
    task: Option<TaskId>,
    repo: Option<String>,
) -> Result<Output> {
    let query = LeaseQuery {
        board,
        repo,
        mine: mine.then_some(true),
        agent: None,
        task,
    };
    let leases = ctx.client.leases(&query).await?;
    let holders = lease_holders(&ctx.client, &leases).await;
    Ok(Output::new(render::lease_list(&leases, &holders), &leases))
}

pub async fn lease_paths(
    ctx: &Ctx,
    globs: Vec<String>,
    board: Option<BoardSlug>,
    task: Option<TaskId>,
    dir: Option<std::path::PathBuf>,
    ttl_secs: Option<u32>,
    force: bool,
) -> Result<Output> {
    let pre_check = !force && dir.is_none() && task.is_none() && board.is_none();
    if pre_check {
        check_subcommand_like_glob(&globs, ctx.repo.root.as_deref())?;
    }
    let target = resolve_lease_target(ctx, board.as_ref(), task.as_ref(), dir).await?;
    if !force && !pre_check {
        check_subcommand_like_glob(&globs, target.checkout_root.as_deref())?;
    }
    let result = ctx
        .client
        .lease(&CreateLeases {
            agent: ctx.agent()?.clone(),
            repo: target.repo,
            globs,
            task,
            ttl_secs,
        })
        .await?;
    let mut holders = lease_holders(&ctx.client, &result.conflicts).await;
    if !result.conflicts.is_empty()
        && let Some(root) = target.checkout_root.as_deref()
        && let Some(tracked) = crate::hook::tracked_files(root).await
    {
        let my_globs: Vec<&str> = result.leases.iter().map(|l| l.glob.as_str()).collect();
        for conflict in &result.conflicts {
            let (files, total) = board_server::matching_overlap_paths(
                &my_globs,
                &conflict.glob,
                &tracked,
                render::LEASE_OVERLAP_FILES_MAX,
            );
            holders
                .overlap_files
                .insert(conflict.id, render::OverlapFiles { files, total });
        }
    }
    Ok(Output::new(
        render::lease_result(&result, &holders),
        &result,
    ))
}

pub async fn release_leases(
    ctx: &Ctx,
    targets: Vec<LeaseReleaseTarget>,
    dir: Option<std::path::PathBuf>,
) -> Result<Output> {
    if targets.is_empty() {
        bail!("name at least one lease id or glob to release");
    }
    let needs_lookup = targets
        .iter()
        .any(|t| matches!(t, LeaseReleaseTarget::Glob(_)));
    let explicit_repo = if needs_lookup {
        if let Some(dir) = dir {
            Some(resolve_lease_target(ctx, None, None, Some(dir)).await?.repo)
        } else {
            None
        }
    } else {
        None
    };
    let my_leases = if needs_lookup {
        ctx.client
            .leases(&LeaseQuery {
                mine: Some(true),
                repo: explicit_repo,
                ..Default::default()
            })
            .await?
    } else {
        Vec::new()
    };

    let mut plan: Vec<(i64, Option<String>, Option<String>)> = Vec::with_capacity(targets.len());
    let mut seen = BTreeSet::new();
    for target in &targets {
        match target {
            LeaseReleaseTarget::Id(id) => {
                if *id <= 0 {
                    bail!("lease id must be a positive integer");
                }
                if seen.insert(*id) {
                    plan.push((*id, None, None));
                }
            }
            LeaseReleaseTarget::Glob(glob) => {
                let mut matches: Vec<&Lease> =
                    my_leases.iter().filter(|l| l.glob == *glob).collect();
                if matches.len() > 1
                    && let Some(current_repo) = ctx.repo.key.as_deref()
                {
                    let in_repo: Vec<&Lease> = matches
                        .iter()
                        .copied()
                        .filter(|l| l.repo == current_repo)
                        .collect();
                    if !in_repo.is_empty() {
                        matches = in_repo;
                    }
                }
                match matches.as_slice() {
                    [] => bail!(
                        "you hold no active lease matching {glob:?} (run `board leases --mine` \
                         to see your active leases)"
                    ),
                    [only] => {
                        if seen.insert(only.id) {
                            plan.push((only.id, Some(only.repo.clone()), Some(only.glob.clone())));
                        }
                    }
                    many => {
                        let choices = many
                            .iter()
                            .map(|l| format!("#{} ({})", l.id, l.repo))
                            .collect::<Vec<_>>()
                            .join(", ");
                        bail!(
                            "multiple active leases match {glob:?}: {choices}; pass --dir \
                             <checkout> or release by lease id"
                        );
                    }
                }
            }
        }
    }

    let mut lines = Vec::with_capacity(plan.len());
    let mut released_ids = Vec::with_capacity(plan.len());
    for (id, repo, glob) in plan {
        ctx.client.release_lease(id).await?;
        released_ids.push(id);
        match (repo, glob) {
            (Some(repo), Some(glob)) => {
                lines.push(format!("released lease #{id} {repo} {:?}", glob));
            }
            _ => lines.push(format!("released lease #{id}")),
        }
    }
    Ok(Output::new(
        lines.join("\n"),
        &json!({ "released": released_ids }),
    ))
}

struct LeaseTarget {
    repo: String,
    checkout_root: Option<std::path::PathBuf>,
}

/// Resolves the repo key (and checkout root when local) to lease in:
/// 1. Explicit `dir`: uses that checkout's git repo key (validated against `board` if given).
/// 2. Explicit `task` (without `dir`): checks `task.repo` and the task's board repos so running
///    `board lease --task <id> <glob>` from another checkout infers the task's repo (or errors
///    clearly when the task's board covers several repos and `cwd` matches none).
/// 3. Current checkout (`cwd`): uses `ctx.repo.key` (validated against `board` if given).
/// 4. Explicit `board` outside a git checkout: uses the board's sole repo.
async fn resolve_lease_target(
    ctx: &Ctx,
    board: Option<&BoardSlug>,
    task: Option<&TaskId>,
    dir: Option<std::path::PathBuf>,
) -> Result<LeaseTarget> {
    if let (Some(board_slug), Some(task_id)) = (board, task) {
        let task_board = task_id.board();
        if task_board != *board_slug {
            bail!(
                "task {task_id} belongs to board {task_board}, not --board {board_slug}: pass a \
                 task on {board_slug}, drop --board, or pass --board {task_board}"
            );
        }
    }

    if let Some(dir) = dir {
        let target = resolve_dir_lease_target(ctx, &dir).await?;
        if let Some(board_slug) = board {
            let b = ctx.client.board(board_slug).await?;
            validate_local_repo_against_board(&target.repo, Some(&dir), &b)?;
        }
        return Ok(target);
    }

    let cwd_target = ctx.repo.key.clone().map(|key| LeaseTarget {
        repo: key,
        checkout_root: ctx.repo.root.clone(),
    });

    if let Some(task_id) = task {
        let slug = task_id.board();
        let (task_res, board_res) = tokio::join!(ctx.client.task(task_id), ctx.client.board(&slug));
        if let Some(task_repo) = task_res?.task.repo {
            if let Some(cwd) = cwd_target
                && cwd.repo == task_repo
            {
                return Ok(cwd);
            }
            return Ok(LeaseTarget {
                repo: task_repo,
                checkout_root: None,
            });
        }
        let b = board_res?;
        return match cwd_target {
            Some(cwd) => {
                if b.repos.iter().any(|r| r == &cwd.repo) {
                    Ok(cwd)
                } else {
                    match b.repos.as_slice() {
                        [only] => Ok(LeaseTarget {
                            repo: only.clone(),
                            checkout_root: None,
                        }),
                        [] => {
                            if board.is_some() {
                                validate_local_repo_against_board(&cwd.repo, None, &b)?;
                            }
                            Ok(cwd)
                        }
                        repos => bail!(
                            "current checkout repo {} is not in task {}'s board {} (covers: {}): \
                             pass dir (CLI: --dir) naming a checkout of one of those repos, or \
                             drop --task to lease in {}",
                            cwd.repo,
                            task_id,
                            b.slug,
                            repos.join(", "),
                            cwd.repo
                        ),
                    }
                }
            }
            None => single_repo_from_board(&b),
        };
    }

    if let Some(cwd) = cwd_target {
        if let Some(board_slug) = board {
            let b = ctx.client.board(board_slug).await?;
            validate_local_repo_against_board(&cwd.repo, None, &b)?;
        }
        return Ok(cwd);
    }

    if let Some(board_slug) = board {
        let b = ctx.client.board(board_slug).await?;
        return single_repo_from_board(&b);
    }

    bail!(
        "not in a git repo with a valid repo key: run from the repo, pass dir (CLI: --dir) \
         naming the checkout directory, or pass task (or CLI: --board) to use its board repo"
    )
}

async fn resolve_dir_lease_target(ctx: &Ctx, dir: &std::path::Path) -> Result<LeaseTarget> {
    if dir.as_os_str().is_empty() {
        bail!(
            "dir is empty: pass a directory inside a git checkout, or omit dir to use the \
             current checkout"
        );
    }
    let expanded = crate::cli::expand_tilde(dir.to_path_buf());
    let path = if expanded.is_relative() {
        ctx.repo.cwd.join(&expanded)
    } else {
        expanded
    };
    let meta = std::fs::metadata(&path).map_err(|err| match err.kind() {
        std::io::ErrorKind::NotFound => anyhow!(
            "directory {} does not exist: pass an existing git checkout directory in dir \
             (CLI: --dir)",
            dir.display()
        ),
        std::io::ErrorKind::NotADirectory => anyhow!(
            "{} is not a directory: pass a directory inside a git checkout in dir (CLI: --dir)",
            dir.display()
        ),
        _ => anyhow!(
            "cannot access directory {}: {err}: pass a readable git checkout directory in dir \
             (CLI: --dir)",
            dir.display()
        ),
    })?;
    if !meta.is_dir() {
        bail!(
            "{} is not a directory: pass a directory inside a git checkout in dir (CLI: --dir)",
            dir.display()
        );
    }
    let detected = tokio::task::spawn_blocking(move || RepoInfo::detect(&path)).await?;
    let Some(root) = detected.root else {
        bail!(
            "{} is not in a git repo: pass a directory inside a git checkout in dir (CLI: --dir)",
            dir.display()
        );
    };
    let repo = detected.key.with_context(|| {
        format!(
            "git repo at {} has no valid repo key (origin URL is not a remote, or the \
             origin-less folder name cannot form a local://<name> key): fix the origin \
             remote or folder name, pass another checkout in dir (CLI: --dir), or omit dir \
             with task to use the task's board repo",
            dir.display()
        )
    })?;
    Ok(LeaseTarget {
        repo,
        checkout_root: Some(root),
    })
}

fn validate_local_repo_against_board(
    repo: &str,
    explicit_dir: Option<&std::path::Path>,
    b: &Board,
) -> Result<()> {
    if b.repos.iter().any(|r| r == repo) {
        return Ok(());
    }
    match (explicit_dir, b.repos.as_slice()) {
        (Some(dir), []) => bail!(
            "directory {} is in repo {}, and board {} lists no repos: drop --board \
             to lease in {}",
            dir.display(),
            repo,
            b.slug,
            repo
        ),
        (Some(dir), repos) => bail!(
            "directory {} is in repo {}, which is not in board {} (covers: {}): pass \
             --dir for one of {}'s repos, or drop --board to lease in {}",
            dir.display(),
            repo,
            b.slug,
            repos.join(", "),
            b.slug,
            repo
        ),
        (None, []) => bail!(
            "current checkout repo {} does not match board {}, which lists no repos: \
             drop --board to lease in {}",
            repo,
            b.slug,
            repo
        ),
        (None, repos) => bail!(
            "current checkout repo {} is not in board {} (covers: {}): pass --dir \
             naming a checkout of {}, run from that checkout, or drop --board to \
             lease in {}",
            repo,
            b.slug,
            repos.join(", "),
            b.slug,
            repo
        ),
    }
}

fn single_repo_from_board(board: &Board) -> Result<LeaseTarget> {
    match board.repos.as_slice() {
        [only] => Ok(LeaseTarget {
            repo: only.clone(),
            checkout_root: None,
        }),
        [] => bail!(
            "not in a git repo with a valid repo key, and board {} lists no repo: pass dir \
             (CLI: --dir) naming a git checkout",
            board.slug
        ),
        many => bail!(
            "not in a git repo with a valid repo key, and board {} covers several repos ({}): \
             pass dir (CLI: --dir) naming the checkout directory",
            board.slug,
            many.join(", ")
        ),
    }
}

/// Looks up the status of each overlapping lease's task and its holder's short handle. Best
/// effort: a failed lookup leaves that entry out, and the warning prints the bare id.
async fn lease_holders(client: &Client, conflicts: &[Lease]) -> render::LeaseHolders {
    let tasks: BTreeSet<&TaskId> = conflicts.iter().filter_map(|l| l.task.as_ref()).collect();
    let agents: BTreeSet<&AgentId> = conflicts.iter().map(|l| &l.agent).collect();
    let (statuses, handles) = futures_util::future::join(
        futures_util::future::join_all(tasks.into_iter().map(|id| async move {
            let detail = client.task(id).await.ok()?;
            Some((id.clone(), detail.task.status))
        })),
        futures_util::future::join_all(agents.into_iter().map(|id| async move {
            let agent = client.agent_info(id).await.ok()?;
            Some((id.to_string(), agent.handle))
        })),
    )
    .await;
    render::LeaseHolders {
        statuses: statuses.into_iter().flatten().collect(),
        handles: handles.into_iter().flatten().collect(),
        overlap_files: std::collections::BTreeMap::new(),
    }
}

pub struct NewAsk {
    pub board: Option<BoardSlug>,
    pub task: Option<TaskId>,
    pub kind: AskKind,
    pub question: String,
    pub options: Vec<String>,
    /// A change to the board that the server applies when the user approves it.
    pub change: Option<BoardChange>,
    /// A change to the ask's task (such as dropping an `origin=user` task) that the server
    /// applies when the user approves it.
    pub task_change: Option<TaskChange>,
}

pub async fn ask_user(ctx: &Ctx, ask: NewAsk) -> Result<Output> {
    let board = match (&ask.board, &ask.task) {
        (None, Some(task)) => task.board(),
        _ => ctx.resolve_board(ask.board.clone()).await?,
    };
    let agent = ctx.agent()?.clone();
    let answer = ctx
        .client
        .create_ask(&CreateAsk {
            agent: agent.clone(),
            board,
            task: ask.task,
            kind: ask.kind,
            question: ask.question,
            options: ask.options,
            change: ask.change,
            task_change: ask.task_change.clone(),
        })
        .await?;
    let created = &answer.ask;
    let mut text = format!(
        "{}; the user is notified. Continue with other ready work; the answer wakes you.",
        render::ask_line(created)
    );
    // The server's warning names the board's other recent open asks, which this may repeat.
    if let Some(warning) = &answer.warning {
        text.push_str(&format!("\nwarning: {warning}"));
    }
    match (&ask.change, &created.change) {
        (Some(change), Some(kept)) if change == kept => text.push_str(&format!(
            "\nWhen the user picks the first option, \"{}\", the server applies it to board \
             {}: no step of yours follows. Any other answer changes nothing.",
            change.approving_option(),
            created.board
        )),
        (Some(change), _) => text.push_str(&format!(
            "\nwarning: the server ignored the change ({}): it predates changes on asks, so \
             no answer applies it. Upgrade the server, withdraw this ask and ask again.",
            change.settings()
        )),
        (None, _) => {}
    }
    match (&ask.task_change, &created.task_change) {
        (Some(tc), Some(kept)) if tc.drop == kept.drop => {
            if let Some(task_id) = &created.task {
                text.push_str(&format!(
                    "\nWhen the user picks the first option, \"{}\", the server drops {}: no \
                     step of yours follows. Any other answer leaves {} unchanged.",
                    tc.approving_option(task_id),
                    task_id,
                    task_id,
                ));
            }
        }
        (Some(tc), _) => {
            let desc = created
                .task
                .as_ref()
                .map_or_else(|| "drop".to_owned(), |id| tc.summary(id));
            text.push_str(&format!(
                "\nwarning: the server ignored task_change ({desc}): it predates task changes on \
                 asks, so no answer applies it. Upgrade the server, withdraw this ask and ask \
                 again."
            ));
        }
        (None, _) => {}
    }
    if let Some(task) = &created.task {
        // Advisory: the ask is made either way, so a failed check is reported, not raised.
        match ctx
            .client
            .asks(Some("open"), Some(&created.board), None)
            .await
        {
            Ok(open) => {
                let others: Vec<_> = open
                    .iter()
                    .filter(|other| other.id != created.id && other.task.as_ref() == Some(task))
                    .collect();
                if !others.is_empty() {
                    let named: Vec<String> = others
                        .iter()
                        .map(|other| {
                            let by = if other.agent == agent {
                                "you".to_owned()
                            } else {
                                other.agent.to_string()
                            };
                            format!("#{} by {by}", other.id)
                        })
                        .collect();
                    text.push_str(&format!(
                        "\nwarning: {task} already has open {}: {}.",
                        if others.len() == 1 { "ask" } else { "asks" },
                        named.join(", ")
                    ));
                    if others.iter().any(|other| other.agent == agent) {
                        text.push_str(
                            " Withdraw yours that this one replaces (ask_withdraw; CLI: board withdraw <id>).",
                        );
                    }
                }
            }
            Err(err) => text.push_str(&format!(
                "\nwarning: could not check {task} for other open asks: {err:#}"
            )),
        }
    }
    Ok(Output::new(text, &answer))
}

pub async fn ask_withdraw(ctx: &Ctx, id: i64) -> Result<Output> {
    let ask = ctx.client.withdraw_ask(id).await?;
    Ok(Output::new(
        format!("withdrew {}", render::ask_line(&ask)),
        &ask,
    ))
}

/// Lists the newest `limit` asks that match, oldest first, and says how many it left out.
pub async fn asks(
    ctx: &Ctx,
    status: Option<&str>,
    board: Option<&BoardSlug>,
    limit: Option<usize>,
) -> Result<Output> {
    // Every open ask waits on the user, the oldest the longest, so none is left out unless
    // the caller asks. The answered and withdrawn ones grow without end.
    let limit = limit.or((status != Some("open")).then_some(ASKS_LIMIT_DEFAULT));
    // The server cuts the list at its limit without saying so: ask for one ask more, so
    // the text can say that the list was cut. The server reads the limit as a u32.
    let probe = limit.map(|limit| limit.saturating_add(1).min(u32::MAX as usize));
    let mut asks = ctx.client.asks(status, board, probe).await?;
    // Newest last, whatever order the server sends.
    asks.sort_by_key(|a| a.id);
    let more = limit.map_or(0, |limit| asks.len().saturating_sub(limit));
    asks.drain(..more);
    let mut text = render::ask_list(&asks);
    if let Some(limit) = limit
        && more > 0
    {
        // One ask over the limit is all a server that cuts the list sends, so it gives no
        // count; one that predates the limit sends every ask, which gives the count when
        // more than one is over.
        let older = if more == 1 {
            "older ones match".to_owned()
        } else {
            format!("{more} older match")
        };
        text.push_str(&format!(
            "\nlisted the newest {limit}; {older}: narrow it with --status or --board, or raise --limit"
        ));
    }
    Ok(Output::new(text, &asks))
}

pub async fn answer(ctx: &Ctx, id: i64, text: &str) -> Result<Output> {
    let ask = ctx.client.answer(id, text).await?;
    Ok(Output::new(
        format!("answered {}", render::ask_line(&ask)),
        &ask,
    ))
}

/// Lists active pending ephemeral secret prompts (metadata only; user tokens only).
pub async fn pending_prompts(ctx: &Ctx) -> Result<Output> {
    let prompts = ctx.client.list_pending_prompts().await?;
    let text = render::prompt_list(&prompts);
    Ok(Output::new(text, &prompts))
}

pub async fn join(ctx: &Ctx, board: Option<BoardSlug>) -> Result<Output> {
    let slug = ctx.resolve_board(board).await?;
    let board = ctx.client.join(&slug).await?;
    Ok(Output::new(
        format!("joined {}", render::board_line(&board)),
        &board,
    ))
}

/// `board boards`: every board, or with `repo` only the boards that cover that repository.
pub async fn boards(ctx: &Ctx, repo: Option<&str>) -> Result<Output> {
    let mut boards = ctx.client.boards().await?;
    let Some(repo) = repo else {
        return Ok(Output::new(render::board_list(&boards), &boards));
    };
    let key = repo_key(repo)?;
    boards.retain(|b| board_matching_repo(b, repo).is_some());
    let text = if boards.is_empty() {
        format!("no board covers {key}; `board boards` lists every board")
    } else {
        render::board_list(&boards)
    };
    Ok(Output::new(text, &boards))
}

/// `board usage`: the latest reading, and which boards it holds from new work.
pub async fn usage(
    ctx: &Ctx,
    reserve: Option<Option<f64>>,
    until: Option<Timestamp>,
    now: Timestamp,
) -> Result<Output> {
    let bucket_ref = ctx.config.quota_bucket();
    let is_legacy_bucket = bucket_ref.provider == board_proto::LEGACY_USAGE_PROVIDER
        && bucket_ref.account == board_proto::LEGACY_USAGE_ACCOUNT;

    let mut set: Option<UsageReserve> = None;
    let mut updated_non_legacy_bucket = false;
    if let Some(reserve) = reserve {
        let check_ignored_until =
            |updated: &UsageReserve, before_baseline: Option<Option<f64>>| -> Result<()> {
                if let Some(wanted_until) = until
                    && updated.until.is_none()
                    && before_baseline.is_none_or(|base| base != reserve)
                {
                    bail!(
                        "updated usage reserve, but the server ignored until={wanted_until}: it \
                         predates timed limits, so the change is permanent. Upgrade the server or \
                         restore the reserve manually"
                    );
                }
                Ok(())
            };
        let legacy_baseline = |r: UsageReserve| {
            if r.until.is_some() {
                r.previous
            } else {
                r.reserve
            }
        };
        if is_legacy_bucket {
            let before_baseline = if until.is_some() {
                ctx.client.usage_reserve().await.ok().map(legacy_baseline)
            } else {
                None
            };
            let updated = ctx
                .client
                .set_usage_reserve(&UsageReserve {
                    reserve,
                    until,
                    previous: None,
                })
                .await?;
            check_ignored_until(&updated, before_baseline)?;
            set = Some(updated);
        } else {
            let before_bucket_baseline = if until.is_some() {
                ctx.client.list_usage_buckets().await.ok().map(|buckets| {
                    buckets
                        .into_iter()
                        .find(|b| {
                            b.provider == bucket_ref.provider && b.account == bucket_ref.account
                        })
                        .and_then(|b| {
                            if b.reserve_until.is_some() {
                                b.reserve_prev
                            } else {
                                b.reserve
                            }
                        })
                })
            } else {
                None
            };
            let req = board_proto::PutUsageBucketReserve { reserve, until };
            match ctx
                .client
                .put_usage_bucket_reserve(&bucket_ref.provider, &bucket_ref.account, &req)
                .await
            {
                Ok(bucket) => {
                    let updated = UsageReserve {
                        reserve: bucket.reserve,
                        until: bucket.reserve_until,
                        previous: bucket.reserve_prev,
                    };
                    check_ignored_until(&updated, before_bucket_baseline)?;
                    set = Some(updated);
                    updated_non_legacy_bucket = true;
                }
                Err(err) if is_endpoint_unsupported(&err) => {
                    let before_baseline = if until.is_some() {
                        ctx.client.usage_reserve().await.ok().map(legacy_baseline)
                    } else {
                        None
                    };
                    let updated = ctx
                        .client
                        .set_usage_reserve(&UsageReserve {
                            reserve,
                            until,
                            previous: None,
                        })
                        .await?;
                    check_ignored_until(&updated, before_baseline)?;
                    set = Some(updated);
                }
                Err(err) => return Err(err),
            }
        }
    }

    let mut matched_bucket = false;
    let mut used_fallback = false;
    let mut bucket_reserve_state: Option<UsageReserve> = None;
    let usage = match ctx.client.list_usage_buckets().await {
        Ok(buckets) => {
            if let Some(bucket) = buckets
                .into_iter()
                .find(|b| b.provider == bucket_ref.provider && b.account == bucket_ref.account)
            {
                matched_bucket = true;
                bucket_reserve_state = Some(UsageReserve {
                    reserve: bucket.reserve,
                    until: bucket.reserve_until,
                    previous: bucket.reserve_prev,
                });
                match bucket.as_usage() {
                    Some(u) => Some(u),
                    None if is_legacy_bucket || updated_non_legacy_bucket => None,
                    None => {
                        used_fallback = true;
                        ctx.client.usage().await?
                    }
                }
            } else if updated_non_legacy_bucket {
                None
            } else {
                used_fallback = true;
                ctx.client.usage().await?
            }
        }
        Err(err) if is_endpoint_unsupported(&err) => {
            used_fallback = true;
            ctx.client.usage().await?
        }
        Err(err) => return Err(err),
    };

    let boards = match &usage {
        Some(_) => ctx.client.boards().await?,
        None => Vec::new(),
    };
    // A reading without a pace may still have a reserve or a timed override; never pair a
    // configured non-legacy bucket's reserve with a fallback legacy reading.
    let reserve_state = match (set, &usage) {
        (Some(set), _) => set,
        (None, Some(u)) if u.pace.is_some() => UsageReserve {
            reserve: u.pace.map(|p| p.reserve),
            until: u.reserve_until,
            previous: u.reserve_prev,
        },
        (None, _) if !used_fallback && matched_bucket => {
            bucket_reserve_state.unwrap_or(UsageReserve {
                reserve: None,
                until: None,
                previous: None,
            })
        }
        (None, _) => match ctx.client.usage_reserve().await {
            Ok(r) => r,
            Err(err) => {
                // A server that predates the reserve: render it as off (keeping any timed
                // fields from the reading if present).
                tracing::debug!("reading the usage reserve: {err:#}");
                UsageReserve {
                    reserve: None,
                    until: usage.as_ref().and_then(|u| u.reserve_until),
                    previous: usage.as_ref().and_then(|u| u.reserve_prev),
                }
            }
        },
    };
    Ok(Output::new(
        render::usage(usage.as_ref(), &reserve_state, &boards, now),
        &usage,
    ))
}

/// Resolves the active quota bucket for `board approved` commands: prefers the device's
/// `$BOARD_HOME` config when it explicitly selects a provider/runner (matching `board usage`),
/// falling back to the user-login config's `quota_bucket()`. Propagates errors from reading
/// or parsing `$BOARD_HOME/config.toml` (a missing file loads as empty defaults).
pub fn active_quota_bucket(device_home: &Home, user_ctx: &Ctx) -> Result<QuotaBucketRef> {
    let device_config = Config::load(device_home)?;
    if device_config.has_explicit_quota_bucket() {
        return Ok(device_config.quota_bucket());
    }
    Ok(user_ctx.config.quota_bucket())
}

/// Applies optional `--provider` / `--account` overrides on top of a default bucket and
/// validates both segments before building a bucket API path.
pub fn resolve_usage_bucket(
    base: QuotaBucketRef,
    provider: Option<String>,
    account: Option<String>,
) -> Result<QuotaBucketRef> {
    let provider = provider.unwrap_or(base.provider);
    let account = account.unwrap_or(base.account);
    for (field, value) in [("provider", &provider), ("account", &account)] {
        if let Err(reason) = check_usage_bucket_key(value) {
            bail!(
                "invalid --{field} {value:?}: {reason}; use 1-{} characters of a-z, 0-9, ., _, - \
                 starting with a-z or 0-9",
                board_proto::USAGE_BUCKET_KEY_MAX,
            );
        }
    }
    Ok(QuotaBucketRef { provider, account })
}

/// Applies a usage reserve change the user approved in their own words (`board approved
/// usage`), with the user's login; `ctx` comes from [`Ctx::load_user_login`].
pub async fn usage_approved(
    ctx: &Ctx,
    bucket: &QuotaBucketRef,
    reserve: Option<f64>,
    until: Option<Timestamp>,
    said: String,
) -> Result<Output> {
    // The event names who used the user's login; the server refuses a request without one.
    ctx.agent()?;
    let body = ApprovedUsageReserve {
        said,
        reserve,
        until,
    };
    let is_legacy_bucket = bucket.provider == board_proto::LEGACY_USAGE_PROVIDER
        && bucket.account == board_proto::LEGACY_USAGE_ACCOUNT;
    let format_msg = |reserve: Option<f64>, until: Option<Timestamp>, prev: Option<f64>| {
        let mut desc = match reserve {
            Some(n) => format!("{n:.1}%"),
            None => "off".to_owned(),
        };
        if let Some(at) = until {
            let then = match prev {
                Some(prev) => format!("{prev:.1}%"),
                None => "off".to_owned(),
            };
            desc.push_str(&format!(
                " until {} (then {then})",
                at.format("%Y-%m-%d %H:%MZ")
            ));
        }
        format!(
            "applied usage reserve {desc} for {}/{} as the user approved; the event log records \
             you and their words",
            bucket.provider, bucket.account
        )
    };
    if is_legacy_bucket {
        let res = ctx.client.approved_usage_reserve(&body).await?;
        let msg = format_msg(res.reserve, res.until, res.previous);
        Ok(Output::new(msg, &res))
    } else {
        match ctx
            .client
            .approved_usage_bucket_reserve(&bucket.provider, &bucket.account, &body)
            .await
        {
            Ok(res) => {
                let msg = format_msg(res.reserve, res.reserve_until, res.reserve_prev);
                Ok(Output::new(msg, &res))
            }
            Err(err) if is_route_unsupported(&err) => {
                bail!(
                    "the server does not support approved usage reserve changes for bucket {}/{} \
                     (POST /v1/usage/{}/{}/approved returned 404/405); upgrade the server \
                     (docs/DEPLOY.md) or ask the user to update the reserve directly",
                    bucket.provider,
                    bucket.account,
                    bucket.provider,
                    bucket.account,
                );
            }
            Err(err) => Err(err),
        }
    }
}

/// `board pause` and `board resume`: sets the boards `named`, or by default every board in
/// status `from`, to status `to`, and lists the boards it changed. Named boards are checked
/// before any changes, so a wrong name changes nothing. The server never pauses its feedback
/// board; a pause lists it apart, as kept active.
pub async fn set_boards_status(
    ctx: &Ctx,
    named: Vec<BoardSlug>,
    from: BoardStatus,
    to: BoardStatus,
) -> Result<Output> {
    let boards = ctx.client.boards().await?;
    let targets: Vec<&Board> = if named.is_empty() {
        boards.iter().filter(|b| b.status == from).collect()
    } else {
        let mut targets = Vec::new();
        for slug in &named {
            let board = boards
                .iter()
                .find(|b| &b.slug == slug)
                .ok_or_else(|| anyhow!("no board {slug}: board boards lists them"))?;
            if board.status == BoardStatus::Closed {
                bail!(
                    "board {slug} is closed: reopen it with board board update {slug} --status \
                     active, or leave it out"
                );
            }
            if !targets.iter().any(|t: &&Board| t.slug == board.slug) {
                targets.push(board);
            }
        }
        targets
    };
    let verb = match to {
        BoardStatus::Paused => "paused",
        _ => "resumed",
    };
    let mut changed: Vec<Board> = Vec::new();
    let mut kept: Vec<Board> = Vec::new();
    for board in targets.into_iter().filter(|b| b.status != to) {
        let body = UpdateBoard {
            status: Some(to),
            ..UpdateBoard::default()
        };
        let updated = ctx
            .client
            .update_board(&board.slug, &body)
            .await
            .with_context(|| {
                let done: Vec<String> = changed.iter().map(|b| b.slug.to_string()).collect();
                format!(
                    "setting board {} to {verb} ({verb} so far: {})",
                    board.slug,
                    if done.is_empty() {
                        "none".to_owned()
                    } else {
                        done.join(", ")
                    }
                )
            })?;
        if updated.status == to {
            changed.push(updated);
        } else {
            kept.push(updated);
        }
    }
    let mut text = if changed.is_empty() && kept.is_empty() {
        format!("no boards {verb}: none was {}", render::enum_str(&from))
    } else if changed.is_empty() {
        format!("no boards {verb}")
    } else {
        let plural = if changed.len() == 1 { "" } else { "s" };
        let mut text = format!("{verb} {} board{plural}:", changed.len());
        for board in &changed {
            text.push_str("\n  ");
            text.push_str(&render::board_line(board));
        }
        text
    };
    for board in &kept {
        text.push_str(&format!(
            "\n{} stays {}: {}",
            board.slug,
            render::enum_str(&board.status),
            KEPT_ACTIVE
        ));
    }
    Ok(Output::new(text, &changed))
}

/// Why a board the server was asked to pause stays active.
const KEPT_ACTIVE: &str = "the server never pauses its feedback board, so triage goes on";

pub async fn board_create(ctx: &Ctx, body: CreateBoard) -> Result<Output> {
    let board = ctx.client.create_board(&body).await?;
    check_temporary(&board, body.temporary, "created")?;
    let mut text = format!("created {}", render::board_line(&board));
    append_soft_aim_nudge(
        &mut text,
        &[
            (
                "title",
                &board.title,
                TITLE_SOFT_NUDGE_CHARS,
                TITLE_AIM_CHARS,
            ),
            ("goal", &board.goal, BODY_SOFT_NUDGE_CHARS, BODY_AIM_CHARS),
        ],
    );
    Ok(Output::new(text, &board))
}

pub async fn board_update(ctx: &Ctx, slug: &BoardSlug, body: UpdateBoard) -> Result<Output> {
    let before = if body.until.is_some() {
        ctx.client.board(slug).await.ok()
    } else {
        None
    };
    let board = ctx.client.update_board(slug, &body).await?;
    if let Some(temporary) = body.temporary {
        check_temporary(&board, temporary, "updated")?;
    }
    if let Some(wanted) = body.parallel_tasks
        && board.parallel_tasks != wanted
    {
        bail!(
            "updated board {slug}, but the server ignored parallel_tasks={wanted}: it predates \
             parallel tasks. Upgrade the server, then run board board update {slug} \
             --parallel-tasks {wanted}"
        );
    }
    if let Some(wanted) = body.usage_stop_at
        && board.usage_stop_at != wanted
    {
        bail!(
            "updated board {slug}, but the server ignored usage_stop_at={wanted}: it predates \
             usage awareness. Upgrade the server, then run board board update {slug} \
             --usage-stop-at {wanted}"
        );
    }
    if let Some(wanted) = body.reserve_exempt
        && board.reserve_exempt != wanted
    {
        bail!(
            "updated board {slug}, but the server ignored reserve_exempt={wanted}: it predates \
             weekly reserve exemptions. Upgrade the server, then run board board update {slug} \
             --reserve-exempt {wanted}"
        );
    }
    if let Some(wanted) = body.verdict_judges
        && board.verdict_judges != wanted
    {
        bail!(
            "updated board {slug}, but the server ignored verdict_judges={wanted}: it predates \
             the verdict_judges setting. Upgrade the server, then run board board update {slug} \
             --verdict-judges {wanted}"
        );
    }
    if let Some(wanted_until) = body.until {
        let parallel_ignored = body.parallel_tasks.is_some_and(|wanted| {
            let base = before
                .as_ref()
                .map(|b| b.parallel_tasks_prev.unwrap_or(b.parallel_tasks));
            base != Some(wanted) && board.parallel_tasks_until.is_none()
        });
        let stop_ignored = body.usage_stop_at.is_some_and(|wanted| {
            let base = before
                .as_ref()
                .map(|b| b.usage_stop_at_prev.unwrap_or(b.usage_stop_at));
            base != Some(wanted) && board.usage_stop_at_until.is_none()
        });
        if parallel_ignored || stop_ignored {
            bail!(
                "updated board {slug}, but the server ignored until={wanted_until}: it predates \
                 timed limits, so the change is permanent. Upgrade the server or restore the \
                 limit manually"
            );
        }
    }
    if let Some(wanted) = body.goal_review_every_secs
        && board.goal_review_every_secs != wanted
    {
        let flag = wanted.map_or_else(|| "none".to_owned(), |s| format!("{s}s"));
        bail!(
            "updated board {slug}, but the server ignored goal_review_every_secs={flag}: it \
             predates the goal_review_every_secs setting. Upgrade the server, then run board \
             board update {slug} --goal-review-every {flag}"
        );
    }
    if let Some(wanted) = body.kind
        && board.kind != wanted
    {
        let flag = render::enum_str(&wanted);
        bail!(
            "updated board {slug}, but the server ignored kind={flag}: it predates board kinds. \
             Upgrade the server, then run board board update {slug} --kind {flag}"
        );
    }
    if let Some(wanted) = body.curate_every_secs
        && board.curate_every_secs != wanted
    {
        let flag = wanted.map_or_else(|| "none".to_owned(), |s| format!("{s}s"));
        bail!(
            "updated board {slug}, but the server ignored curate_every_secs={flag}: it predates \
             the curate_every_secs setting. Upgrade the server, then run board board update \
             {slug} --curate-every {flag}"
        );
    }
    if let Some(wanted) = body.deploy_mode
        && board.deploy_mode != wanted
    {
        let flag = render::enum_str(&wanted);
        bail!(
            "updated board {slug}, but the server ignored deploy_mode={flag}: it predates \
             per-board deploy_mode. Upgrade the server, then run board board update {slug} \
             --deploy-mode {flag}"
        );
    }
    if let Some(ref wanted) = body.requires {
        let mut expected: Vec<String> = Vec::new();
        for item in wanted {
            let clean = item.trim().to_owned();
            if !expected.contains(&clean) {
                expected.push(clean);
            }
        }
        if board.requires != expected {
            let flag = if expected.is_empty() {
                "--clear-requires".to_owned()
            } else {
                expected
                    .iter()
                    .map(|cap| format!("--requires {cap}"))
                    .collect::<Vec<_>>()
                    .join(" ")
            };
            bail!(
                "updated board {slug}, but the server ignored requires: it predates \
                 per-board capability requirements. Upgrade the server, then run board \
                 board update {slug} {flag}"
            );
        }
    }
    let mut text = format!("updated {}", render::board_line(&board));
    if body.status == Some(BoardStatus::Paused) && board.status != BoardStatus::Paused {
        text.push_str(&format!(
            "\n{slug} stays {}: {KEPT_ACTIVE}",
            render::enum_str(&board.status)
        ));
    }
    if body.autopilot == Some(true)
        && board.autopilot
        && let Some(warning) =
            crate::daemon::missing_project_warning(&ctx.config, &ctx.home, &board)
    {
        text.push_str(&format!("\nwarning: {warning}"));
    }
    let mut checked: Vec<(&str, &str, usize, usize)> = Vec::new();
    if let Some(ref title) = body.title {
        checked.push(("title", title, TITLE_SOFT_NUDGE_CHARS, TITLE_AIM_CHARS));
    }
    if let Some(ref goal) = body.goal {
        checked.push(("goal", goal, BODY_SOFT_NUDGE_CHARS, BODY_AIM_CHARS));
    }
    append_soft_aim_nudge(&mut text, &checked);
    Ok(Output::new(text, &board))
}

fn parse_cadence_secs(
    flag: &str,
    raw: Option<&str>,
    min_secs: u64,
    max_secs: u64,
    range_hint: &str,
) -> Result<Option<Option<u64>>> {
    let Some(raw) = raw else {
        return Ok(None);
    };
    let trimmed = raw.trim();
    if trimmed.eq_ignore_ascii_case("none") {
        return Ok(Some(None));
    }
    if trimmed.eq_ignore_ascii_case("off") {
        return Ok(Some(Some(0)));
    }
    if trimmed.is_empty() {
        bail!("{flag} is empty; pass a duration ({range_hint}), \"0\" to disable, or \"none\"");
    }
    let lower = trimmed.to_ascii_lowercase();
    let (digits, mult) = if let Some(n) = lower.strip_suffix('d') {
        (n, 86_400u64)
    } else if let Some(n) = lower.strip_suffix('h') {
        (n, 3_600u64)
    } else if let Some(n) = lower.strip_suffix('m') {
        (n, 60u64)
    } else if let Some(n) = lower.strip_suffix('s') {
        (n, 1u64)
    } else {
        (lower.as_str(), 1u64)
    };
    let n: u64 = digits.parse().map_err(|_| {
        anyhow::anyhow!(
            "invalid {flag} {raw:?}: expected a duration ({range_hint}), \"0\" to disable, or \"none\""
        )
    })?;
    let secs = n.checked_mul(mult).ok_or_else(|| {
        anyhow::anyhow!("{flag} {raw:?} overflows; pass {range_hint}, \"0\", or \"none\"")
    })?;
    if secs != 0 && !(min_secs..=max_secs).contains(&secs) {
        bail!(
            "{flag} {raw:?} ({secs}s) is out of range; pass {range_hint}, \"0\" to disable, or \"none\""
        );
    }
    Ok(Some(Some(secs)))
}

/// Parses `--goal-review-every <duration|0|none>` into `UpdateBoard::goal_review_every_secs`:
/// `None` (absent), `Some(None)` (`none` to clear), `Some(Some(0))` (disable), or
/// `Some(Some(secs))` in range `60..=604_800`.
pub fn parse_goal_review_every(raw: Option<&str>) -> Result<Option<Option<u64>>> {
    parse_cadence_secs(
        "--goal-review-every",
        raw,
        board_proto::GOAL_REVIEW_EVERY_SECS_MIN,
        board_proto::GOAL_REVIEW_EVERY_SECS_MAX,
        "between 60s (1m) and 604800s (7d)",
    )
}

/// Parses `--curate-every <duration|0|none>` into `UpdateBoard::curate_every_secs`:
/// `None` (absent), `Some(None)` (`none` to clear), `Some(Some(0))` (disable), or
/// `Some(Some(secs))` in range `3600..=2_592_000`.
pub fn parse_curate_every(raw: Option<&str>) -> Result<Option<Option<u64>>> {
    parse_cadence_secs(
        "--curate-every",
        raw,
        board_proto::CURATE_EVERY_SECS_MIN,
        board_proto::CURATE_EVERY_SECS_MAX,
        "between 3600s (1h) and 2592000s (30d)",
    )
}

/// Validates `--kind <project|inbox>` for `board board update`.
pub fn parse_board_kind(raw: Option<BoardKind>) -> Result<Option<BoardKind>> {
    if raw == Some(BoardKind::Unknown) {
        bail!("unknown board kind; pass project or inbox");
    }
    Ok(raw)
}

/// Validates `--deploy-mode <auto|manual>` for `board board create`/`update`.
pub fn parse_deploy_mode(
    raw: Option<board_proto::DeployMode>,
) -> Result<Option<board_proto::DeployMode>> {
    if raw == Some(board_proto::DeployMode::Unknown) {
        bail!("unknown deploy_mode; pass auto or manual");
    }
    Ok(raw)
}

/// A server that predates handovers ignores `owner` and answers with the owner unchanged,
/// so the new owner's `task_done` would be refused later. The server resolves a short
/// handle such as `t3:7f3a` to the agent's full id, so a different id in the answer is
/// checked against the handles the task's detail lists before it counts as ignored.
async fn check_owner(ctx: &Ctx, task: &Task, wanted: &AgentId) -> Result<()> {
    let Some(owner) = task.owner.as_ref() else {
        return Err(ignored_owner(task, wanted));
    };
    if owner == wanted {
        return Ok(());
    }
    let detail = ctx.client.task(&task.id).await?;
    if detail.task.owner.as_ref() == Some(owner)
        && detail.handles.get(owner.as_str()).map(String::as_str) == Some(wanted.as_str())
    {
        return Ok(());
    }
    Err(ignored_owner(task, wanted))
}

fn ignored_owner(task: &Task, wanted: &AgentId) -> anyhow::Error {
    anyhow!(
        "updated {id}, but the server ignored owner={wanted}: it predates handovers, so \
         {owner} still owns it. Upgrade the server, then hand it over again",
        id = task.id,
        owner = task.owner.as_ref().map_or("nobody", AgentId::as_str),
    )
}

/// Applies a board change the user approved in their own words (`board approved board
/// update`), with the user's login; `ctx` comes from [`Ctx::load_user_login`].
pub async fn board_approved(
    ctx: &Ctx,
    slug: &BoardSlug,
    change: BoardChange,
    said: String,
) -> Result<Output> {
    if change.is_empty() {
        bail!(
            "name the setting the user approved: --parallel-tasks, --usage-stop-at, --temporary \
             or --reserve-exempt"
        );
    }
    // The event names who used the user's login; the server refuses a request without one.
    ctx.agent()?;
    let body = ApprovedBoardChange { said, change };
    let board = ctx.client.approved_board_change(slug, &body).await?;
    Ok(Output::new(
        format!(
            "applied {} to {} as the user approved; the event log records you and their words",
            change.settings(),
            render::board_line(&board)
        ),
        &board,
    ))
}

/// Answers an open ask on the user's behalf (`board approved answer`), with the user's login;
/// `ctx` comes from [`Ctx::load_user_login`].
pub async fn ask_approved(ctx: &Ctx, id: i64, answer: String, said: String) -> Result<Output> {
    // The event names who used the user's login; the server refuses a request without one.
    ctx.agent()?;
    let body = ApprovedAskAnswer { said, answer };
    let ask = ctx.client.approved_ask_answer(id, &body).await?;
    Ok(Output::new(
        format!(
            "answered ask #{} as the user approved; the event log records you and their words",
            ask.id
        ),
        &ask,
    ))
}

/// Takes a task into `doing` as the user approved in their own words (`board approved take`),
/// with the user's login; `ctx` comes from [`Ctx::load_user_login`].
pub async fn task_approved_take(ctx: &Ctx, id: &TaskId, said: String) -> Result<Output> {
    // The event names who used the user's login; the server refuses a request without one.
    ctx.agent()?;
    let body = ApprovedTaskTake { said };
    let task = ctx.client.approved_take_task(id, &body).await?;
    Ok(Output::new(
        format!(
            "took {} into doing as the user approved; the event log records you and their words\n{CLAIM_HANDOFF_REMINDER}",
            task.id
        ),
        &task,
    ))
}

/// Accepts/promotes a pending proposal as the user approved in their own words
/// (`board approved accept`), with the user's login; `ctx` comes from [`Ctx::load_user_login`].
pub async fn task_approved_accept(
    ctx: &Ctx,
    id: &TaskId,
    priority: Option<Priority>,
    rank_top: bool,
    claim: bool,
    said: String,
) -> Result<Output> {
    // The event names who used the user's login; the server refuses a request without one.
    ctx.agent()?;
    let body = ApprovedProposalAccept {
        said,
        priority,
        rank_top,
        claim,
    };
    let task = ctx.client.approved_accept_task(id, &body).await?;
    let action = if claim {
        "accepted and claimed"
    } else {
        "accepted"
    };
    Ok(Output::new(
        format!(
            "{action} proposal {} as the user approved; the event log records you and their words",
            task.id
        ),
        &task,
    ))
}

/// Sets or clears `expedited` on a task as the user approved in their own words
/// (`board approved expedite`), with the user's login; `ctx` comes from
/// [`Ctx::load_user_login`].
pub async fn task_approved_expedite(
    ctx: &Ctx,
    id: &TaskId,
    expedited: bool,
    said: String,
) -> Result<Output> {
    // The event names who used the user's login; the server refuses a request without one.
    ctx.agent()?;
    let body = ApprovedTaskExpedite { said, expedited };
    let task = ctx.client.approved_expedite_task(id, &body).await?;
    let action = if expedited {
        "expedited"
    } else {
        "cleared expedited on"
    };
    Ok(Output::new(
        format!(
            "{action} {} as the user approved; the event log records you and their words",
            task.id
        ),
        &task,
    ))
}

/// Drops a task (including `origin=user` tasks) as the user approved in their own words
/// (`board approved drop`), with the user's login; `ctx` comes from [`Ctx::load_user_login`].
pub async fn task_approved_drop(
    ctx: &Ctx,
    id: &TaskId,
    reason: Option<String>,
    said: String,
) -> Result<Output> {
    // The event names who used the user's login; the server refuses a request without one.
    ctx.agent()?;
    let body = ApprovedTaskDrop { said, reason };
    let task = ctx.client.approved_drop_task(id, &body).await?;
    Ok(Output::new(
        format!(
            "dropped {} as the user approved; the event log records you and their words",
            task.id
        ),
        &task,
    ))
}

/// Drains or undrains a fleet device as the user approved in their own words
/// (`board approved device-drain`), with the user's login; `ctx` comes from
/// [`Ctx::load_user_login`].
pub async fn device_approved_drain(
    ctx: &Ctx,
    name: &DeviceName,
    drain: bool,
    said: String,
) -> Result<Output> {
    // The event names who used the user's login; the server refuses a request without one.
    ctx.agent()?;
    let body = ApprovedDeviceDrain { said, drain };
    let entry = ctx.client.approved_drain_device(name, &body).await?;
    let action = if drain { "drained" } else { "undrained" };
    Ok(Output::new(
        format!(
            "{action} device {} as the user approved; the event log records you and their words",
            entry.name
        ),
        &entry,
    ))
}

/// Updates a fleet device's plane governance metadata as the user approved in their own words
/// (`board approved device-update`), with the user's login; `ctx` comes from
/// [`Ctx::load_user_login`].
pub async fn device_approved_update(
    ctx: &Ctx,
    name: &DeviceName,
    body: &ApprovedDeviceUpdate,
) -> Result<Output> {
    // The event names who used the user's login; the server refuses a request without one.
    ctx.agent()?;
    if body.role.is_none()
        && body.taints.is_none()
        && body.preference.is_none()
        && body.drain.is_none()
        && body.sleepable.is_none()
    {
        bail!(
            "no device fields specified; pass at least one of --role, --preference, --drain, \
             --sleepable, --taint, or --clear-taints"
        );
    }
    let entry = ctx.client.approved_update_device(name, body).await?;
    Ok(Output::new(
        format!(
            "updated {} as the user approved; the event log records you and their words",
            device_line(&entry)
        ),
        &entry,
    ))
}

/// A server that predates temporary boards ignores the flag, so a board meant to be
/// temporary would never be deleted, or one meant to be kept would not be kept.
fn check_temporary(board: &Board, wanted: bool, done: &str) -> Result<()> {
    if board.temporary != wanted {
        bail!(
            "{done} board {slug}, but the server ignored temporary={wanted}: it predates \
             temporary boards. Upgrade the server, then run board board update {slug} \
             --temporary {wanted}",
            slug = board.slug
        );
    }
    Ok(())
}

pub async fn board_delete(ctx: &Ctx, slug: &BoardSlug) -> Result<Output> {
    ctx.client.delete_board(slug).await?;
    Ok(Output::new(
        format!("deleted {slug}"),
        &serde_json::json!({ "deleted": slug }),
    ))
}

pub struct LogResult {
    pub output: Output,
    pub note: Option<String>,
}

pub async fn log(
    ctx: &Ctx,
    since: Option<&str>,
    board: Option<&BoardSlug>,
    types: &[EventType],
    limit: Option<u32>,
) -> Result<LogResult> {
    let target = limit.unwrap_or(EVENTS_LIMIT_DEFAULT).max(1) as usize;
    let (page, note) = if since.is_some() {
        log_forward(ctx, since, board, types, target).await?
    } else {
        log_latest(ctx, board, types, target).await?
    };
    Ok(LogResult {
        output: Output::new(render::event_list(&page.events), &page),
        note,
    })
}

async fn log_forward(
    ctx: &Ctx,
    since: Option<&str>,
    board: Option<&BoardSlug>,
    types: &[EventType],
    target: usize,
) -> Result<(EventsPage, Option<String>)> {
    let mut collected: Vec<Event> = Vec::new();
    let mut cursor: Option<String> = since.map(str::to_owned);
    let mut last_seq_cursor: Option<i64> = None;
    let mut next_since: i64 = 0;
    let mut note: Option<String> = None;

    while collected.len() < target {
        let remaining = (target - collected.len()).min(EVENTS_LIMIT_MAX as usize) as u32;
        let mut page = ctx
            .client
            .events_log(
                cursor.as_deref(),
                None,
                board,
                types,
                Some(remaining),
                false,
            )
            .await?;
        let raw_len = page.events.len();
        if let Some(prev) = last_seq_cursor {
            let Some(first) = page.events.first() else {
                break;
            };
            if first.seq <= prev {
                note = Some(format!(
                    "server did not advance past seq {prev}; returning {} of {target} requested events",
                    collected.len()
                ));
                break;
            }
        }
        next_since = page.next_since;
        let page_last_seq = page.events.last().map(|e| e.seq);
        // Older servers ignore the `type` query parameter; filter client-side as well so
        // `board log --type` always returns only the requested event types.
        if !types.is_empty() {
            page.events.retain(|e| types.contains(&e.event_type));
        }
        collected.extend(page.events);

        if collected.len() >= target || raw_len < EVENTS_LIMIT_MAX as usize {
            break;
        }
        let next_cursor = page_last_seq.map_or(page.next_since, |s| s.max(page.next_since));
        if last_seq_cursor.is_some_and(|prev| next_cursor <= prev) {
            note = Some(format!(
                "server did not advance past seq {next_cursor}; returning {} of {target} requested events",
                collected.len()
            ));
            break;
        }
        last_seq_cursor = Some(next_cursor);
        cursor = Some(next_cursor.to_string());
    }

    if collected.len() > target {
        collected.truncate(target);
        if let Some(last) = collected.last() {
            next_since = last.seq;
        }
    }
    Ok((
        EventsPage {
            events: collected,
            next_since,
        },
        note,
    ))
}

async fn log_latest(
    ctx: &Ctx,
    board: Option<&BoardSlug>,
    types: &[EventType],
    target: usize,
) -> Result<(EventsPage, Option<String>)> {
    let mut chunks: Vec<Vec<Event>> = Vec::new();
    let mut collected_count: usize = 0;
    let mut before: Option<i64> = None;
    let mut head_next_since: i64 = 0;
    let mut note: Option<String> = None;

    while collected_count < target {
        let remaining = (target - collected_count).min(EVENTS_LIMIT_MAX as usize) as u32;
        let mut page = ctx
            .client
            .events_log(None, before, board, types, Some(remaining), true)
            .await?;
        let raw_len = page.events.len();
        if chunks.is_empty() {
            head_next_since = page.next_since;
        }
        if let Some(bound) = before {
            let Some(last) = page.events.last() else {
                break;
            };
            if last.seq >= bound {
                note = Some(format!(
                    "server capped latest events at {collected_count} (asked for {target}); \
                     upgrade board serve or pass --since to page past {EVENTS_LIMIT_MAX}"
                ));
                break;
            }
        }
        let page_oldest_seq = page.events.first().map(|e| e.seq);
        // Older servers ignore the `type` query parameter; filter client-side as well so
        // `board log --type` always returns only the requested event types.
        if !types.is_empty() {
            page.events.retain(|e| types.contains(&e.event_type));
        }
        collected_count += page.events.len();
        chunks.push(page.events);

        if collected_count >= target || raw_len < EVENTS_LIMIT_MAX as usize {
            break;
        }
        let Some(oldest) = page_oldest_seq else {
            break;
        };
        if oldest <= 1 {
            break;
        }
        before = Some(oldest);
    }

    chunks.reverse();
    let mut events = Vec::with_capacity(collected_count);
    for chunk in chunks {
        events.extend(chunk);
    }
    if events.len() > target {
        let excess = events.len() - target;
        events.drain(..excess);
    }
    Ok((
        EventsPage {
            events,
            next_since: head_next_since,
        },
        note,
    ))
}

/// A `--since` argument: an RFC 3339 time (including minute-precision forms such as
/// `YYYY-MM-DDTHH:MMZ` and `YYYY-MM-DD HH:MMZ`), a date (`YYYY-MM-DD`, midnight UTC), or a
/// duration back from `now` (`30m`, `12h`, `14d`).
pub fn parse_since(value: &str, now: Timestamp) -> Result<Timestamp> {
    let value = value.trim();
    let back = value
        .strip_suffix(['m', 'h', 'd'])
        .and_then(|n| n.parse::<u32>().ok())
        .map(|n| match value.as_bytes()[value.len() - 1] {
            b'm' => chrono::TimeDelta::minutes(n.into()),
            b'h' => chrono::TimeDelta::hours(n.into()),
            _ => chrono::TimeDelta::days(n.into()),
        });
    if let Some(back) = back {
        return now.checked_sub_signed(back).with_context(|| {
            format!("since {value:?} reaches back too far; send a shorter duration")
        });
    }
    match parse_not_before(Some(value)) {
        Ok(Some(Some(at))) => Ok(at),
        _ => bail!(
            "since {value:?} is not a time; send an RFC 3339 time, a date (YYYY-MM-DD) or a duration back from now (30m, 12h, 14d)"
        ),
    }
}

/// An `--until` argument: a future RFC 3339 time (including minute-precision forms such as
/// `YYYY-MM-DDTHH:MMZ` and `YYYY-MM-DD HH:MMZ`), a date (`YYYY-MM-DD`, midnight UTC), or
/// a positive duration ahead of `now` (`30m`, `2h`, `1d`).
pub fn parse_until(value: &str, now: Timestamp) -> Result<Timestamp> {
    let value = value.trim();
    let ahead = value
        .strip_suffix(['m', 'h', 'd'])
        .and_then(|n| n.parse::<u32>().ok())
        .filter(|&n| n > 0)
        .map(|n| match value.as_bytes()[value.len() - 1] {
            b'm' => chrono::TimeDelta::minutes(n.into()),
            b'h' => chrono::TimeDelta::hours(n.into()),
            _ => chrono::TimeDelta::days(n.into()),
        });
    let at = if let Some(ahead) = ahead {
        now.checked_add_signed(ahead).with_context(|| {
            format!("until {value:?} reaches too far ahead; send a shorter duration")
        })?
    } else {
        match parse_not_before(Some(value)) {
            Ok(Some(Some(at))) => at,
            _ => bail!(
                "until {value:?} is not a time; send an RFC 3339 time, a date (YYYY-MM-DD) or a duration ahead (30m, 2h, 1d)"
            ),
        }
    };
    if at <= now {
        bail!("until {value:?} is not in the future; send a future time or duration ahead");
    }
    Ok(at)
}

/// Resolves `--until <time>` or `--until-reset` (using the current usage reading's weekly
/// `resets_at`, or 5-hour `resets_at` if no future weekly reset is reported).
pub async fn resolve_until(
    ctx: &Ctx,
    until: Option<&str>,
    until_reset: bool,
    now: Timestamp,
) -> Result<Option<Timestamp>> {
    let bucket_ref = ctx.config.quota_bucket();
    resolve_until_for_bucket(ctx, &bucket_ref, false, until, until_reset, now).await
}

/// Resolves `--until <time>` or `--until-reset` against a specific quota bucket.
/// When `strict_bucket` is true, never falls back to another bucket's reset time.
pub async fn resolve_until_for_bucket(
    ctx: &Ctx,
    bucket_ref: &QuotaBucketRef,
    strict_bucket: bool,
    until: Option<&str>,
    until_reset: bool,
    now: Timestamp,
) -> Result<Option<Timestamp>> {
    if let Some(raw) = until {
        return Ok(Some(parse_until(raw, now)?));
    }
    if !until_reset {
        return Ok(None);
    }
    let is_legacy_bucket = bucket_ref.provider == board_proto::LEGACY_USAGE_PROVIDER
        && bucket_ref.account == board_proto::LEGACY_USAGE_ACCOUNT;
    let reading = match ctx.client.list_usage_buckets().await {
        Ok(buckets) => {
            if let Some(bucket) = buckets
                .into_iter()
                .find(|b| b.provider == bucket_ref.provider && b.account == bucket_ref.account)
            {
                match bucket.as_usage() {
                    Some(u) => Some(u),
                    None if is_legacy_bucket || strict_bucket => None,
                    None => ctx.client.usage().await?,
                }
            } else if is_legacy_bucket || strict_bucket {
                None
            } else {
                ctx.client.usage().await?
            }
        }
        Err(err) if is_endpoint_unsupported(&err) => {
            if is_legacy_bucket || !strict_bucket {
                ctx.client.usage().await?
            } else {
                None
            }
        }
        Err(err) => return Err(err),
    };
    let reset = reading.as_ref().and_then(|u| {
        u.seven_day
            .and_then(|w| w.resets_at)
            .filter(|t| *t > now)
            .or_else(|| u.five_hour.and_then(|w| w.resets_at).filter(|t| *t > now))
    });
    match reset {
        Some(at) => Ok(Some(at)),
        None => bail!(
            "cannot resolve --until-reset: no usage reading with a future reset time for {}/{}; \
             pass --until <time> instead",
            bucket_ref.provider,
            bucket_ref.account,
        ),
    }
}

/// API errors the server recorded since a time, one line per signature (`GET /v1/errors`).
pub async fn errors(ctx: &Ctx, q: &ErrorsQuery) -> Result<Output> {
    let log = ctx.client.errors(q).await?;
    Ok(Output::new(render::errors(&log), &log))
}

pub async fn stats(ctx: &Ctx, days: u32, now: Timestamp) -> Result<Output> {
    let stats = ctx.client.stats(days).await?;
    Ok(Output::new(render::stats(&stats, now), &stats))
}

pub async fn scheduler_stats(
    ctx: &Ctx,
    days: u32,
    board: Option<&BoardSlug>,
    policy_version: Option<&str>,
) -> Result<Output> {
    let stats = ctx
        .client
        .scheduler_stats(days, board, policy_version)
        .await?;
    Ok(Output::new(render_scheduler_stats(&stats), &stats))
}

/// Recent `scheduler_holds` rows recorded by pull dispatch (`GET /v1/scheduler/holds`).
pub async fn scheduler_holds(
    ctx: &Ctx,
    q: &crate::client::SchedulerHoldsQuery,
    now: Timestamp,
) -> Result<Output> {
    let resp = ctx.client.scheduler_holds(q).await?;
    Ok(Output::new(render_scheduler_holds(&resp, now), &resp))
}

/// Aggregated fleet health overview (`GET /v1/health/overview`).
pub async fn health_overview(ctx: &Ctx, days: Option<u32>) -> Result<Output> {
    let overview = ctx.client.health_overview(days).await?;
    Ok(Output::new(render_health_overview(&overview), &overview))
}

/// Triggers online heartbeat devices to report health now (`POST /v1/health/refresh`, user only).
pub async fn health_refresh(ctx: &Ctx) -> Result<Output> {
    let resp = ctx.client.refresh_health().await?;
    Ok(Output::new(render_health_refresh(&resp), &resp))
}

/// Normalized scheduled jobs across hosts (`GET /v1/schedules`).
pub async fn schedules(ctx: &Ctx, q: &crate::client::SchedulesQuery) -> Result<Output> {
    let resp = ctx.client.schedules(q).await?;
    Ok(Output::new(render_schedules(&resp), &resp))
}

/// Recent run history for one scheduled job (`GET /v1/schedules/{job_key}/history`).
pub async fn schedule_history(ctx: &Ctx, job_key: &str) -> Result<Output> {
    let resp = ctx.client.schedule_history(job_key).await?;
    Ok(Output::new(render_schedule_history(&resp), &resp))
}

fn format_duration_ms(ms: u64) -> String {
    if ms < 1_000 {
        format!("{ms}ms")
    } else if ms < 60_000 {
        format!("{:.1}s", ms as f64 / 1_000.0)
    } else {
        let secs = ms / 1_000;
        if secs < 3_600 {
            format!("{}m{}s", secs / 60, secs % 60)
        } else {
            format!("{}h{}m", secs / 3_600, (secs % 3_600) / 60)
        }
    }
}

fn format_uptime_short(secs: u64) -> String {
    if secs >= 86_400 {
        format!("{}d{}h", secs / 86_400, (secs % 86_400) / 3_600)
    } else if secs >= 3_600 {
        format!("{}h{}m", secs / 3_600, (secs % 3_600) / 60)
    } else if secs >= 60 {
        format!("{}m", secs / 60)
    } else {
        format!("{secs}s")
    }
}

fn sanitize_inline(text: &str, max_chars: usize) -> String {
    let clean = text.replace(['\r', '\n'], " ");
    let trimmed = clean.trim();
    if trimmed.chars().count() > max_chars && max_chars > 1 {
        let mut s: String = trimmed.chars().take(max_chars - 1).collect();
        s.push('…');
        s
    } else {
        trimmed.to_owned()
    }
}

fn is_active_unhealthy_container(c: &board_proto::ContainerStatus) -> bool {
    let active = matches!(
        c.state.to_ascii_lowercase().as_str(),
        "running" | "restarting"
    );
    active
        && c.health
            .as_deref()
            .is_some_and(|h| h.eq_ignore_ascii_case("unhealthy"))
}

pub fn render_health_overview(overview: &board_proto::HealthOverview) -> String {
    use std::fmt::Write as _;

    let generated = overview.generated_at.format("%Y-%m-%d %H:%MZ");
    let mut out = format!(
        "health: {} ({}d window, generated {generated})",
        render::enum_str(&overview.posture),
        overview.days,
    );

    if !overview.posture_reasons.is_empty() {
        let reasons: Vec<String> = overview
            .posture_reasons
            .iter()
            .map(|r| sanitize_inline(r, 160))
            .collect();
        let _ = write!(out, "\nreasons: {}", reasons.join("; "));
    }

    let short_commit: String = overview.server.commit.chars().take(12).collect();
    let _ = write!(
        out,
        "\nserver: v{} ({}) · schema {} · up {}",
        overview.server.version,
        short_commit,
        overview.server.schema_version,
        format_uptime_short(overview.server.uptime_secs),
    );

    let inc = &overview.incidents;
    let watchdog = match inc.watchdog_ok {
        Some(true) => " (watchdog ok)",
        Some(false) => " (watchdog missing)",
        None => "",
    };
    let asleep = if inc.asleep_hosts > 0 {
        format!("/{} asleep", inc.asleep_hosts)
    } else {
        String::new()
    };
    let _ = write!(
        out,
        "\nincidents: alerts {}{watchdog} · jobs {} failing/{} overdue · hosts {} stale{asleep} · skews {} · asks {} · stale_leases {} · feedback {}",
        inc.firing_alerts,
        inc.failing_jobs,
        inc.overdue_jobs,
        inc.stale_hosts,
        inc.version_skews,
        inc.open_asks,
        inc.stale_leases,
        inc.open_feedback,
    );

    let fac = &overview.factory;
    let q = &fac.queue;
    let _ = write!(
        out,
        "\nfactory: active_runs {} · queue {} auto/{} manual/{} doing/{} review/{} blocked · runs {} ({} ok, {} failed, {} orphaned)",
        fac.active_runs,
        q.ready_auto,
        q.ready_manual,
        q.doing,
        q.review,
        q.blocked,
        fac.runs_total,
        fac.runs_succeeded,
        fac.runs_failed,
        fac.runs_orphaned,
    );

    if overview.hosts.is_empty() {
        out.push_str("\nhosts: none");
    } else {
        let _ = write!(out, "\nhosts ({}):", overview.hosts.len());
        for h in &overview.hosts {
            let mut head = h.host.to_string();
            if let Some(role) = h.device_role {
                let _ = write!(head, " [{}]", render::enum_str(&role));
            }
            let _ = write!(head, " {}", render::enum_str(&h.status));
            if h.asleep {
                head.push_str(" (asleep)");
            }
            let mut parts = vec![head];
            if let Some(res) = &h.resources {
                if let Some(cpu) = res.cpu_pct {
                    parts.push(format!("cpu {cpu:.0}%"));
                }
                if let (Some(used), Some(total)) = (res.mem_used_gib, res.mem_total_gib) {
                    parts.push(format!("mem {used:.1}/{total:.1}GiB"));
                }
                if let Some(free) = res.disk_free_gib {
                    parts.push(format!("disk {free:.1}GiB free"));
                } else if let (Some(used), Some(total)) = (res.disk_used_gib, res.disk_total_gib) {
                    parts.push(format!("disk {used:.1}/{total:.1}GiB"));
                }
            }
            if let Some(net) = &h.network {
                match net.tailscale_online {
                    Some(true) => {
                        if let Some(mode) = net.tailscale_mode.as_deref() {
                            parts.push(format!("ts {}", sanitize_inline(mode, 24)));
                        } else {
                            parts.push("ts online".to_owned());
                        }
                    }
                    Some(false) => parts.push("ts offline".to_owned()),
                    None => {}
                }
                if net.heartbeat_ok == Some(false) {
                    parts.push("heartbeat fail".to_owned());
                }
            }
            let failed_svcs = h
                .services
                .iter()
                .filter(|s| {
                    matches!(
                        s.state,
                        board_proto::ServiceState::Failed | board_proto::ServiceState::Degraded
                    )
                })
                .count();
            if failed_svcs > 0 {
                parts.push(format!("{failed_svcs} failed svc"));
            }
            let unhealthy_ctrs = h
                .containers
                .iter()
                .filter(|c| is_active_unhealthy_container(c))
                .count();
            if unhealthy_ctrs > 0 {
                parts.push(format!("{unhealthy_ctrs} unhealthy ctr"));
            }
            if let Some(at) = h.reported_at {
                parts.push(format!(
                    "seen {}",
                    render::ago_at(at, overview.generated_at)
                ));
            }
            let _ = write!(out, "\n  {}", parts.join(" · "));
        }
    }

    if !overview.version_skews.is_empty() {
        let _ = write!(out, "\nversion skews ({}):", overview.version_skews.len());
        for skew in &overview.version_skews {
            let mismatched: Vec<String> = skew
                .mismatched
                .iter()
                .map(|m| format!("{}={}", m.host, sanitize_inline(&m.version, 48)))
                .collect();
            let _ = write!(
                out,
                "\n  {}: expected {} · mismatched: {}",
                sanitize_inline(&skew.component, 64),
                sanitize_inline(&skew.expected, 48),
                mismatched.join(", "),
            );
        }
    }

    let active_alerts: Vec<&board_proto::HostExternalAlert> = overview
        .alerts
        .iter()
        .filter(|a| !a.alert.is_watchdog)
        .collect();
    if !active_alerts.is_empty() {
        let _ = write!(out, "\nalerts ({}):", active_alerts.len());
        for a in active_alerts {
            let sev = render::enum_str(&a.alert.severity);
            let state = a.alert.state.as_deref().unwrap_or("firing");
            let mut meta = vec![sanitize_inline(state, 24)];
            if let Some(host) = a.alert.host.as_deref().filter(|s| !s.trim().is_empty()) {
                meta.push(format!("host {}", sanitize_inline(host, 48)));
            }
            if let Some(src) = a.alert.source.as_deref().filter(|s| !s.trim().is_empty()) {
                meta.push(format!("src {}", sanitize_inline(src, 32)));
            }
            let summary = sanitize_inline(&a.alert.summary, 160);
            let _ = write!(
                out,
                "\n  [{sev}] {} ({}) — {summary}",
                sanitize_inline(&a.alert.name, 80),
                meta.join(", "),
            );
        }
    }

    let mut issues: Vec<String> = Vec::new();
    for h in &overview.hosts {
        for s in &h.services {
            if matches!(
                s.state,
                board_proto::ServiceState::Failed | board_proto::ServiceState::Degraded
            ) {
                let mut line = format!(
                    "service {}/{}: {}",
                    h.host,
                    sanitize_inline(&s.name, 64),
                    render::enum_str(&s.state)
                );
                if let Some(detail) = s.detail.as_deref().map(str::trim).filter(|d| !d.is_empty()) {
                    let _ = write!(line, " ({})", sanitize_inline(detail, 120));
                }
                issues.push(line);
            }
        }
        for c in &h.containers {
            if is_active_unhealthy_container(c) {
                let health = c.health.as_deref().unwrap_or("unhealthy");
                issues.push(format!(
                    "container {}/{}: {}/{}",
                    h.host,
                    sanitize_inline(&c.name, 64),
                    sanitize_inline(&c.state, 24),
                    sanitize_inline(health, 24),
                ));
            }
        }
    }
    for b in &overview.backups {
        if matches!(
            b.backup.state,
            board_proto::BackupState::Failed | board_proto::BackupState::Stale
        ) {
            let mut line = format!(
                "backup {}/{}: {}",
                b.host,
                sanitize_inline(&b.backup.target, 64),
                render::enum_str(&b.backup.state)
            );
            if let Some(detail) = b
                .backup
                .detail
                .as_deref()
                .map(str::trim)
                .filter(|d| !d.is_empty())
            {
                let _ = write!(line, " ({})", sanitize_inline(detail, 120));
            }
            issues.push(line);
        }
    }
    for c in &overview.certs {
        if !c.item.ok {
            let mut line = format!(
                "expiry {}/{} ({})",
                c.host,
                sanitize_inline(&c.item.name, 64),
                sanitize_inline(&c.item.kind, 24),
            );
            let mut extras = Vec::new();
            if let Some(exp) = c.item.expires_at {
                extras.push(format!("exp {}", exp.format("%Y-%m-%d")));
            }
            if let Some(detail) = c
                .item
                .detail
                .as_deref()
                .map(str::trim)
                .filter(|d| !d.is_empty())
            {
                extras.push(sanitize_inline(detail, 120));
            }
            if !extras.is_empty() {
                let _ = write!(line, ": {}", extras.join(" · "));
            }
            issues.push(line);
        }
    }
    for v in &overview.vault {
        if !v.vault.reachable || v.vault.sealed {
            let state = if !v.vault.reachable {
                "unreachable"
            } else {
                "sealed"
            };
            let mut line = format!("vault {}: {state}", v.host);
            if let Some(detail) = v
                .vault
                .detail
                .as_deref()
                .map(str::trim)
                .filter(|d| !d.is_empty())
            {
                let _ = write!(line, " ({})", sanitize_inline(detail, 120));
            }
            issues.push(line);
        }
    }
    for ci in &overview.ci {
        let mut flags = Vec::new();
        if ci.ci.poller_fresh == Some(false) {
            flags.push("poller stale".to_owned());
        }
        if ci.ci.egress_ok == Some(false) {
            flags.push("egress down".to_owned());
        }
        if let Some(errs) = ci.ci.webhook_errors.filter(|&n| n > 0) {
            flags.push(format!("{errs} webhook errors"));
        }
        if !flags.is_empty() {
            let mut line = format!("ci {}: {}", ci.host, flags.join(", "));
            if let Some(detail) = ci
                .ci
                .detail
                .as_deref()
                .map(str::trim)
                .filter(|d| !d.is_empty())
            {
                let _ = write!(line, " ({})", sanitize_inline(detail, 120));
            }
            issues.push(line);
        }
    }
    for s in &overview.storage {
        if s.quota.quota_gib > 0.0
            && let Some(warn_pct) = s.quota.warn_pct
        {
            let pct = (s.quota.used_gib / s.quota.quota_gib) * 100.0;
            if pct >= warn_pct {
                issues.push(format!(
                    "storage {}/{}: {:.1}/{:.1}GiB ({pct:.0}%)",
                    s.host,
                    sanitize_inline(&s.quota.name, 64),
                    s.quota.used_gib,
                    s.quota.quota_gib,
                ));
            }
        }
    }
    for lease in &overview.factory.leases.items {
        if lease.stale_holder {
            issues.push(format!(
                "stale lease #{} {} {} {}",
                lease.id,
                sanitize_inline(&lease.agent, 48),
                sanitize_inline(&lease.repo, 64),
                sanitize_inline(&lease.glob, 64),
            ));
        }
    }

    if issues.is_empty() {
        out.push_str("\nactive issues: none");
    } else {
        let _ = write!(out, "\nactive issues ({}):", issues.len());
        for issue in issues {
            let _ = write!(out, "\n  - {issue}");
        }
    }

    out
}

pub fn render_schedules(resp: &board_proto::ScheduleListResponse) -> String {
    use std::fmt::Write as _;

    let s = &resp.summary;
    let os_hidden = if s.os_hidden > 0 {
        format!(", {} os hidden", s.os_hidden)
    } else {
        String::new()
    };
    let host_word = if resp.hosts.len() == 1 {
        "host"
    } else {
        "hosts"
    };
    let generated = resp.generated_at.format("%Y-%m-%d %H:%MZ");
    let mut out = format!(
        "schedules ({} total: {} failing, {} overdue, {} running, {} ok, {} never_run, {} disabled{os_hidden}) · {} {host_word} · generated {generated}",
        s.total,
        s.failing,
        s.overdue,
        s.running,
        s.ok,
        s.never_run,
        s.disabled,
        resp.hosts.len(),
    );
    if resp.jobs.is_empty() {
        out.push_str("\nnone");
        return out;
    }
    for job in &resp.jobs {
        let name = sanitize_inline(&job.name, 80);
        let id = sanitize_inline(&job.id, 80);
        let label = if !name.is_empty() && name != id {
            format!("{name} ({id})")
        } else if !name.is_empty() {
            name
        } else {
            id
        };
        let mut parts = vec![
            render::enum_str(&job.state),
            job.host.to_string(),
            format!(
                "{}/{}",
                job.source.as_str(),
                render::enum_str(&job.category)
            ),
            label,
        ];
        let sched = if !job.schedule_human.trim().is_empty() {
            job.schedule_human.as_str()
        } else {
            job.schedule_raw.as_str()
        };
        if !sched.trim().is_empty() {
            parts.push(sanitize_inline(sched, 80));
        }
        if let Some(at) = job.last_run_at {
            parts.push(format!("last {}", render::ago_at(at, resp.generated_at)));
        }
        if let Some(at) = job.next_run_at {
            parts.push(format!("next {}", render::ago_at(at, resp.generated_at)));
        }
        if let Some(code) = job.last_exit_code
            && (code != 0 || job.state == board_proto::ScheduleState::Failing)
        {
            parts.push(format!("exit {code}"));
        }
        if job.host_stale {
            parts.push("host stale".to_owned());
        }
        if job.host_asleep {
            parts.push("host asleep".to_owned());
        }
        if let Some(err) = job
            .last_error
            .as_deref()
            .map(str::trim)
            .filter(|e| !e.is_empty())
        {
            parts.push(format!("err: {}", sanitize_inline(err, 160)));
        }
        let _ = write!(out, "\n{}", parts.join(" · "));
    }
    out
}

pub fn render_health_refresh(resp: &board_proto::HealthRefreshResponse) -> String {
    use std::fmt::Write as _;

    if resp.triggered.is_empty() && resp.failed.is_empty() {
        return "health refresh: 0 triggered, 0 failed (no online heartbeat devices)".to_owned();
    }
    let mut out = format!(
        "health refresh: {} triggered, {} failed",
        resp.triggered.len(),
        resp.failed.len(),
    );
    if !resp.triggered.is_empty() {
        let hosts: Vec<&str> = resp
            .triggered
            .iter()
            .map(board_proto::DeviceName::as_str)
            .collect();
        let _ = write!(out, "\ntriggered: {}", hosts.join(", "));
    }
    if !resp.failed.is_empty() {
        out.push_str("\nfailed:");
        for f in &resp.failed {
            let err = sanitize_inline(&f.error, 160);
            let msg = if err.is_empty() {
                "unknown error"
            } else {
                &err
            };
            let _ = write!(out, "\n  {}: {msg}", f.device);
        }
    }
    out
}

pub fn render_schedule_history(resp: &board_proto::ScheduleHistoryResponse) -> String {
    use std::fmt::Write as _;

    let entry_word = if resp.entries.len() == 1 {
        "entry"
    } else {
        "entries"
    };
    let mut out = format!(
        "schedule history: {} ({} {entry_word})",
        sanitize_inline(&resp.job_key, 160),
        resp.entries.len(),
    );
    if resp.entries.is_empty() {
        out.push_str("\nnone");
        return out;
    }
    for entry in &resp.entries {
        let mut parts = vec![
            entry.at.format("%Y-%m-%d %H:%M:%SZ").to_string(),
            render::enum_str(&entry.state),
        ];
        if let Some(code) = entry.exit_code {
            parts.push(format!("exit {code}"));
        }
        if let Some(ms) = entry.duration_ms {
            parts.push(format_duration_ms(ms));
        }
        if let Some(n) = entry.run_count {
            parts.push(format!("run #{n}"));
        }
        if let Some(err) = entry
            .error_summary
            .as_deref()
            .map(str::trim)
            .filter(|e| !e.is_empty())
        {
            parts.push(format!("err: {}", sanitize_inline(err, 160)));
        }
        let _ = write!(out, "\n{}", parts.join(" · "));
    }
    out
}

pub fn render_scheduler_holds(
    resp: &board_proto::SchedulerHoldsResponse,
    now: Timestamp,
) -> String {
    use std::fmt::Write as _;
    let since = resp.since.format("%Y-%m-%d %H:%MZ");
    let count_note = if resp.total as usize > resp.holds.len() {
        format!("showing {} of {}", resp.holds.len(), resp.total)
    } else if resp.holds.len() == 1 {
        "1 hold".to_owned()
    } else {
        format!("{} holds", resp.holds.len())
    };
    let mut out = format!(
        "scheduler holds since {since} ({count_note}, kept {} days)",
        resp.retention_days
    );
    if resp.holds.is_empty() {
        out.push_str("\nnone");
        return out;
    }
    for h in &resp.holds {
        let mut parts: Vec<String> = vec![
            format!(
                "{} ({})",
                h.at.format("%Y-%m-%d %H:%MZ"),
                render::ago_at(h.at, now)
            ),
            render::enum_str(&h.reason),
        ];
        if let Some(board) = &h.board {
            parts.push(board.to_string());
        }
        if let Some(task_id) = &h.task_id {
            parts.push(task_id.to_string());
        }
        if let Some(device) = &h.device {
            parts.push(format!("on {device}"));
        }
        if let Some(key) = &h.conflict_key {
            parts.push(format!("key={key}"));
        }
        if let Some(pv) = &h.policy_version {
            parts.push(format!("policy={pv}"));
        }
        let _ = write!(out, "\n{}", parts.join(" · "));
        if let Some(detail) = h.detail.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
            let clean = detail.replace(['\r', '\n'], " ");
            let _ = write!(out, " · {clean}");
        }
    }
    out
}

fn fmt_opt_secs(v: Option<f64>) -> String {
    match v {
        Some(s) => format!("{s:.1}s"),
        None => "-".to_owned(),
    }
}

fn fmt_opt_pct(v: Option<f64>) -> String {
    match v {
        Some(r) => format!("{:.1}%", r * 100.0),
        None => "-".to_owned(),
    }
}

pub fn render_scheduler_stats(s: &SchedulerStats) -> String {
    use std::fmt::Write as _;
    let mut out = String::new();
    let _ = writeln!(
        out,
        "scheduler stats ({}d since {}): {} runs · orphan {:.1}% · {:.1} weight-unit-min",
        s.days,
        s.since.format("%Y-%m-%d %H:%MZ"),
        s.runs_total,
        s.orphan_rate * 100.0,
        s.total_weight_unit_minutes,
    );
    let _ = writeln!(
        out,
        "latency: ready->leased p50 {} p90 {} (n={}) · leased->run p50 {} p90 {} · running p50 {} p90 {} · conflict p50 {} p90 {}",
        fmt_opt_secs(s.ready_to_leased_secs.p50),
        fmt_opt_secs(s.ready_to_leased_secs.p90),
        s.ready_to_leased_secs.count,
        fmt_opt_secs(s.leased_to_running_secs.p50),
        fmt_opt_secs(s.leased_to_running_secs.p90),
        fmt_opt_secs(s.running_secs.p50),
        fmt_opt_secs(s.running_secs.p90),
        fmt_opt_secs(s.conflict_wait_secs.p50),
        fmt_opt_secs(s.conflict_wait_secs.p90),
    );
    let _ = writeln!(
        out,
        "quality: first-pass merge {} · warm cache {} · avg CI/merge {} · avg review rounds {}",
        fmt_opt_pct(s.first_pass_merge_rate),
        fmt_opt_pct(s.warm_cache_hit_rate),
        s.avg_ci_runs_before_merge
            .map_or_else(|| "-".to_owned(), |v| format!("{v:.2}")),
        s.avg_review_rounds
            .map_or_else(|| "-".to_owned(), |v| format!("{v:.2}")),
    );
    for line in render::scheduler_tokens_lines(s) {
        let _ = writeln!(out, "{line}");
    }
    if let Some(eval) = &s.latest_evaluation {
        let _ = writeln!(out, "{}", render::scheduler_autotune_line(eval));
    }
    if !s.holds_by_reason.is_empty() {
        let holds: Vec<String> = s
            .holds_by_reason
            .iter()
            .map(|(k, v)| format!("{k}={v}"))
            .collect();
        let _ = writeln!(out, "holds: {}", holds.join(" · "));
    }
    if !s.per_policy_version.is_empty() {
        let _ = writeln!(out, "by policy:");
        for pv in &s.per_policy_version {
            let _ = writeln!(
                out,
                "  {} · runs {} (ok {}, fail {}, orphan {} {:.1}%) · wait p50 {} p90 {} · {:.1} wum",
                pv.policy_version,
                pv.runs,
                pv.succeeded,
                pv.failed,
                pv.orphaned,
                pv.orphan_rate * 100.0,
                fmt_opt_secs(pv.ready_to_leased_p50_secs),
                fmt_opt_secs(pv.ready_to_leased_p90_secs),
                pv.total_weight_unit_minutes,
            );
        }
    }
    if !s.per_device.is_empty() {
        let _ = writeln!(out, "by device:");
        for d in &s.per_device {
            let _ = writeln!(
                out,
                "  {} ({}) · runs {} (ok {}, fail {}, orphan {}) · {:.1} wum",
                d.device,
                render::enum_str(&d.status),
                d.runs,
                d.succeeded,
                d.failed,
                d.orphaned,
                d.weight_unit_minutes,
            );
        }
    }
    if !s.per_board.is_empty() {
        let _ = writeln!(out, "by board:");
        for b in &s.per_board {
            let _ = writeln!(
                out,
                "  {} · runs {} (ok {}, orphan {}) · wait p50 {} p90 {} · share {:.1}% ({:.1} wum)",
                b.board,
                b.runs,
                b.succeeded,
                b.orphaned,
                fmt_opt_secs(b.ready_to_leased_p50_secs),
                fmt_opt_secs(b.ready_to_leased_p90_secs),
                b.fair_share_percent,
                b.weight_unit_minutes,
            );
        }
    }
    out.trim_end().to_owned()
}

pub fn render_replay_comparison(cmp: &ReplayComparison) -> String {
    use std::fmt::Write as _;
    let mut out = String::new();
    let _ = writeln!(
        out,
        "replay-schedule ({}d: {} .. {}) · {} tasks, {} runs · {} boards · {} devices",
        cmp.days,
        cmp.since.format("%Y-%m-%d %H:%MZ"),
        cmp.until.format("%Y-%m-%d %H:%MZ"),
        cmp.historical_tasks,
        cmp.historical_runs,
        cmp.boards_count,
        cmp.devices_count,
    );
    match &cmp.candidate {
        None => {
            let b = &cmp.baseline;
            let _ = writeln!(out, "policy: {}", b.policy_version);
            let _ = writeln!(out, "  tasks_scheduled: {}", b.tasks_scheduled);
            let _ = writeln!(out, "  p50_wait_secs:   {}", fmt_opt_secs(b.p50_wait_secs));
            let _ = writeln!(out, "  p90_wait_secs:   {}", fmt_opt_secs(b.p90_wait_secs));
            let _ = writeln!(out, "  fair_share_gini: {:.4}", b.fair_share_gini);
            let _ = writeln!(out, "  conflict_blocks: {}", b.conflict_blocks);
            let _ = writeln!(out, "  backfill_count:  {}", b.backfill_count);
            let _ = writeln!(out, "  locality_hits:   {}", b.locality_hits);
        }
        Some(c) => {
            let b = &cmp.baseline;
            let _ = writeln!(
                out,
                "{:<18} {:>16} {:>16} {:>12}",
                "metric", b.policy_version, c.policy_version, "delta"
            );
            let delta_i64 = |bv: u32, cv: u32| format!("{:+}", i64::from(cv) - i64::from(bv));
            let delta_opt = |bv: Option<f64>, cv: Option<f64>| match (bv, cv) {
                (Some(x), Some(y)) => format!("{:+.1}s", y - x),
                _ => "-".to_owned(),
            };
            let _ = writeln!(
                out,
                "{:<18} {:>16} {:>16} {:>12}",
                "tasks_scheduled",
                b.tasks_scheduled,
                c.tasks_scheduled,
                delta_i64(b.tasks_scheduled, c.tasks_scheduled)
            );
            let _ = writeln!(
                out,
                "{:<18} {:>16} {:>16} {:>12}",
                "p50_wait_secs",
                fmt_opt_secs(b.p50_wait_secs),
                fmt_opt_secs(c.p50_wait_secs),
                delta_opt(b.p50_wait_secs, c.p50_wait_secs)
            );
            let _ = writeln!(
                out,
                "{:<18} {:>16} {:>16} {:>12}",
                "p90_wait_secs",
                fmt_opt_secs(b.p90_wait_secs),
                fmt_opt_secs(c.p90_wait_secs),
                delta_opt(b.p90_wait_secs, c.p90_wait_secs)
            );
            let _ = writeln!(
                out,
                "{:<18} {:>16.4} {:>16.4} {:>+12.4}",
                "fair_share_gini",
                b.fair_share_gini,
                c.fair_share_gini,
                c.fair_share_gini - b.fair_share_gini
            );
            let _ = writeln!(
                out,
                "{:<18} {:>16} {:>16} {:>12}",
                "conflict_blocks",
                b.conflict_blocks,
                c.conflict_blocks,
                delta_i64(b.conflict_blocks, c.conflict_blocks)
            );
            let _ = writeln!(
                out,
                "{:<18} {:>16} {:>16} {:>12}",
                "backfill_count",
                b.backfill_count,
                c.backfill_count,
                delta_i64(b.backfill_count, c.backfill_count)
            );
            let _ = writeln!(
                out,
                "{:<18} {:>16} {:>16} {:>12}",
                "locality_hits",
                b.locality_hits,
                c.locality_hits,
                delta_i64(b.locality_hits, c.locality_hits)
            );
        }
    }
    out.trim_end().to_owned()
}

/// Reports something in a setup that cost a step (`POST /v1/feedback`): the server files a
/// feedback item, or adds the report to the live item with the same signature. A report on
/// a setup is not a task's remaining work, which the done and release texts say.
pub async fn feedback(ctx: &Ctx, req: CreateFeedback) -> Result<Output> {
    if req.text.trim().is_empty() {
        bail!("feedback is empty: say what cost you a step");
    }
    let result = ctx.client.feedback(&req).await?;
    let task = &result.task;
    let text = if result.duplicate {
        format!(
            "added your report to {} ({} reports): {}",
            task.id,
            result.reports,
            render::task_line(task)
        )
    } else {
        format!("filed {}", render::task_line(task))
    };
    let mut out = format!("{text}\nthanks; carry on with your work");
    append_soft_aim_nudge(
        &mut out,
        &[(
            "text",
            req.text.trim(),
            BODY_SOFT_NUDGE_CHARS,
            BODY_AIM_CHARS,
        )],
    );
    Ok(Output::new(out, &result))
}

/// Resolves a feedback item you own or an open one nobody owns (or as the user): it moves to done.
pub async fn resolve(ctx: &Ctx, id: &TaskId, req: ResolveFeedback) -> Result<Output> {
    let nudge = req.reason.as_deref().and_then(|r| {
        soft_aim_nudge(&[(
            "reason",
            r,
            RESOLUTION_REASON_SOFT_NUDGE_CHARS,
            RESOLUTION_REASON_AIM_CHARS,
        )])
    });
    let task = ctx.client.resolve_feedback(id, &req).await?;
    let mut out = render::task_line(&task);
    if let Some(hint) = nudge {
        out.push('\n');
        out.push_str(&hint);
    }
    Ok(Output::new(out, &task))
}

fn device_line(device: &DeviceEntry) -> String {
    let role = render::enum_str(&device.role);
    let status = render::device_status_label(device);
    let mut parts = vec![device.name.to_string(), role, status];
    if device.drain {
        parts.push("draining".to_owned());
    }
    if let (Some(free), Some(cap)) = (device.free_units, device.capacity) {
        parts.push(format!("free {free}/{}u", cap.weight_units));
    } else if let Some(cap) = device.capacity {
        parts.push(format!("cap {}u", cap.weight_units));
    } else if let Some(free) = device.free_units {
        parts.push(format!("free {free}u"));
    }
    if device.preference != 0 {
        parts.push(format!("pref {}", device.preference));
    }
    if !device.runners.is_empty() {
        parts.push(format!("runners {}", device.runners.join(",")));
    }
    if !device.taints.is_empty() {
        let taints: Vec<String> = device
            .taints
            .iter()
            .map(|t| match &t.value {
                Some(v) => format!("{}={}:{}", t.key, v, render::enum_str(&t.effect)),
                None => format!("{}:{}", t.key, render::enum_str(&t.effect)),
            })
            .collect();
        parts.push(format!("taints {}", taints.join(",")));
    }
    parts.join(" · ")
}

/// Lists non-revoked devices in the fleet registry (`GET /v1/devices`).
pub async fn devices(ctx: &Ctx) -> Result<Output> {
    let list = ctx.client.list_devices().await?;
    let text = if list.is_empty() {
        "no active devices".to_owned()
    } else {
        list.iter().map(device_line).collect::<Vec<_>>().join("\n")
    };
    Ok(Output::new(text, &list))
}

/// User-only update of a device's plane governance metadata (`PATCH /v1/admin/devices/{name}`).
pub async fn admin_update_device(
    ctx: &Ctx,
    name: &DeviceName,
    req: &AdminUpdateDevice,
) -> Result<Output> {
    let updated = ctx.client.admin_update_device(name, req).await?;
    Ok(Output::new(device_line(&updated), &updated))
}

/// User-only deletion of a retired `(provider, account)` usage bucket
/// (`DELETE /v1/usage/{provider}/{account}`).
pub async fn admin_usage_delete(ctx: &Ctx, provider: &str, account: &str) -> Result<Output> {
    let deleted = ctx.client.delete_usage_bucket(provider, account).await?;
    let text = format!(
        "deleted usage bucket {}/{} ({} anchors, {} samples)",
        deleted.provider, deleted.account, deleted.deleted_anchors, deleted.deleted_samples
    );
    Ok(Output::new(text, &deleted))
}

/// Lists unified runs (managed + interactive across all devices) matching `filter`.
pub async fn runs(ctx: &Ctx, filter: &RunFilter, now: Timestamp) -> Result<Output> {
    let list = ctx.client.list_runs(filter).await?;
    Ok(Output::new(render::run_list(&list, now), &list))
}

/// Prints structured live run events (`GET /v1/runs/{id}/events`), plus archived transcript URI.
pub async fn run_logs(
    ctx: &Ctx,
    id: &RunId,
    after_seq: Option<i64>,
    limit: Option<u32>,
) -> Result<Output> {
    let run = ctx.client.get_run(id).await?;
    let events = ctx.client.list_run_events(id, after_seq, limit).await?;
    Ok(Output::new(render::run_events(&run, &events), &events))
}

async fn load_run_transcript_raw(
    ctx: &Ctx,
    id: &RunId,
) -> Result<(
    String,
    crate::transcript::TranscriptSource,
    Option<String>,
    Option<String>,
)> {
    let local_path = crate::state::transcript_path(&ctx.home, id.as_str());
    if local_path.is_file() {
        let raw = std::fs::read_to_string(&local_path)
            .with_context(|| format!("reading local transcript {}", local_path.display()))?;
        let run = ctx.client.get_run(id).await.ok();
        let uri = run.as_ref().and_then(|r| r.transcript_uri.clone());
        let sha = run.as_ref().and_then(|r| r.transcript_sha256.clone());
        return Ok((raw, crate::transcript::TranscriptSource::Local, uri, sha));
    }
    let run = ctx.client.get_run(id).await?;
    let state_label = serde_json::to_value(run.state)
        .ok()
        .and_then(|v| v.as_str().map(str::to_owned))
        .unwrap_or_else(|| format!("{:?}", run.state));
    let missing_context = format!(
        "run {} (device {}, state {})",
        run.id, run.device, state_label
    );
    let (raw, source) = crate::transcript::load_raw_transcript(
        &local_path,
        ctx.config.archive.as_ref(),
        id.as_str(),
        run.transcript_uri.as_deref(),
        run.transcript_sha256.as_deref(),
        &missing_context,
    )
    .await?;
    Ok((raw, source, run.transcript_uri, run.transcript_sha256))
}

/// Reads an ACP run transcript locally or from `run.transcript_uri` via `[archive] fetch_command`,
/// coalescing streaming chunks into numbered bounded entries (or printing entry `#N` unclipped).
pub async fn run_logs_transcript(ctx: &Ctx, id: &RunId, entry: Option<usize>) -> Result<Output> {
    let (raw, source, uri, sha) = load_run_transcript_raw(ctx, id).await?;
    let parsed = crate::transcript::parse_acp_jsonl(&raw);
    if let Some(entry_index) = entry {
        let view = crate::transcript::build_single_entry_view(
            id.as_str(),
            source,
            uri.as_deref(),
            sha.as_deref(),
            &parsed,
            entry_index,
        )?;
        Ok(Output::new(
            crate::transcript::render_single_entry_view(&view),
            &view,
        ))
    } else {
        let view = crate::transcript::build_transcript_view(
            id.as_str(),
            source,
            uri.as_deref(),
            sha.as_deref(),
            &parsed,
        );
        Ok(Output::new(
            crate::transcript::render_transcript_view(&view),
            &view,
        ))
    }
}

/// Writes the verbatim raw JSONL transcript for `id` directly to stdout.
pub async fn run_logs_transcript_raw(ctx: &Ctx, id: &RunId) -> Result<()> {
    let (raw, _, _, _) = load_run_transcript_raw(ctx, id).await?;
    crate::stdout::write_all(raw.as_bytes())?;
    Ok(())
}

/// Tails live run events over SSE (`GET /v1/runs/{id}/events` with `Accept: text/event-stream`)
/// cleanly until Ctrl-C, a terminal event (`done`/`cancelled`), or stream end.
pub async fn run_logs_follow(
    ctx: &Ctx,
    id: &RunId,
    after_seq: Option<i64>,
    limit: Option<u32>,
    json: bool,
) -> Result<()> {
    use crate::sse::Eventsource as _;
    use futures_util::StreamExt as _;

    let run = ctx.client.get_run(id).await?;
    if run.state.is_terminal() {
        let events = ctx.client.list_run_events(id, after_seq, limit).await?;
        if json {
            for ev in &events {
                let line = serde_json::to_string(ev)?;
                if crate::stdout::write_line(&line)?.is_broken_pipe() {
                    return Ok(());
                }
            }
        } else {
            crate::stdout::write_line(&render::run_events(&run, &events))?;
        }
        return Ok(());
    }

    let resp = ctx.client.stream_run_events(id, after_seq).await?;
    let mut sse = resp.bytes_stream().eventsource();
    let mut last_seq = after_seq.unwrap_or(0);
    let mut interrupted = false;
    let mut state_poll = tokio::time::interval(std::time::Duration::from_secs(2));
    state_poll.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    // Skip the immediate zero-delay first tick so we only poll after 2s.
    state_poll.tick().await;

    let emit_event =
        |rec: &RunEventRecord, last_seq: &mut i64| -> Result<crate::stdout::WriteOutcome> {
            if rec.seq <= *last_seq {
                return Ok(crate::stdout::WriteOutcome::Written);
            }
            *last_seq = rec.seq;
            let line = if json {
                serde_json::to_string(rec)?
            } else {
                render::run_event_line(rec)
            };
            Ok(crate::stdout::write_line(&line)?)
        };

    loop {
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {
                interrupted = true;
                break;
            }
            _ = state_poll.tick() => {
                if let Ok(latest) = ctx.client.get_run(id).await
                    && latest.state.is_terminal()
                {
                    if let Ok(rest) = ctx.client.list_run_events(id, Some(last_seq), None).await {
                        for rec in &rest {
                            if emit_event(rec, &mut last_seq)?.is_broken_pipe() {
                                return Ok(());
                            }
                        }
                    }
                    if !json {
                        if let Some(reason) =
                            latest.reason.as_deref().filter(|s| !s.trim().is_empty())
                            && crate::stdout::write_line(&render::run_reason_line(reason))?
                                .is_broken_pipe()
                        {
                            return Ok(());
                        }
                        if let Some(uri) = &latest.transcript_uri {
                            crate::stdout::write_line(&format!("transcript: {uri}"))?;
                        }
                    }
                    return Ok(());
                }
            }
            item = sse.next() => {
                let Some(frame) = item else {
                    break;
                };
                let frame = match frame {
                    Ok(frame) => frame,
                    Err(err) => {
                        return Err(anyhow!("run event stream error: {err}"));
                    }
                };
                let trimmed = frame.data.trim();
                if trimmed.is_empty() {
                    continue;
                }
                let rec: RunEventRecord = serde_json::from_str(trimmed)
                    .with_context(|| format!("decoding run event frame: {trimmed}"))?;
                if emit_event(&rec, &mut last_seq)?.is_broken_pipe() {
                    return Ok(());
                }
                if matches!(
                    rec.kind,
                    RunEventKind::Done | RunEventKind::Cancelled | RunEventKind::Error
                ) && let Ok(latest) = ctx.client.get_run(id).await
                    && latest.state.is_terminal()
                {
                    if let Ok(rest) = ctx.client.list_run_events(id, Some(last_seq), None).await {
                        for tail in &rest {
                            if emit_event(tail, &mut last_seq)?.is_broken_pipe() {
                                return Ok(());
                            }
                        }
                    }
                    if !json {
                        if let Some(reason) =
                            latest.reason.as_deref().filter(|s| !s.trim().is_empty())
                            && crate::stdout::write_line(&render::run_reason_line(reason))?
                                .is_broken_pipe()
                        {
                            return Ok(());
                        }
                        if let Some(uri) = &latest.transcript_uri {
                            crate::stdout::write_line(&format!("transcript: {uri}"))?;
                        }
                    }
                    return Ok(());
                }
            }
        }
    }

    if !interrupted
        && !json
        && let Ok(latest) = ctx.client.get_run(id).await
        && let Some(uri) = &latest.transcript_uri
    {
        crate::stdout::write_line(&format!("transcript: {uri}"))?;
    }
    Ok(())
}

/// Sends a steering message to an active run (`POST /v1/runs/{id}/steer`).
pub async fn steer_run(ctx: &Ctx, id: &RunId, message: String) -> Result<Output> {
    let trimmed = message.trim();
    if trimmed.is_empty() {
        bail!("steer message is empty: pass a non-empty message to deliver to the run");
    }
    check_chars("message", trimmed, RUN_STEER_MESSAGE_CHARS_MAX)?;
    let resp = ctx
        .client
        .steer_run(
            id,
            &SteerRunRequest {
                message: trimmed.to_owned(),
            },
        )
        .await?;
    let text = format!(
        "steered {} on {} (wake #{})",
        resp.run_id, resp.device, resp.wake_id
    );
    Ok(Output::new(text, &resp))
}

/// Requests cancellation of a queued or active run (`POST /v1/runs/{id}/cancel`).
pub async fn cancel_run(ctx: &Ctx, id: &RunId, reason: Option<String>) -> Result<Output> {
    let reason = match reason {
        Some(r) => {
            let trimmed = r.trim();
            if trimmed.is_empty() {
                bail!("--reason is empty: omit --reason or provide a short explanation");
            }
            check_chars("reason", trimmed, RUN_CANCEL_REASON_CHARS_MAX)?;
            Some(trimmed.to_owned())
        }
        None => None,
    };
    let resp = ctx
        .client
        .cancel_run(id, &CancelRunRequest { reason })
        .await?;
    let text = match resp.wake_id {
        Some(wake_id) => format!(
            "cancel queued for {} on {} (state {}, wake #{wake_id})",
            resp.run_id,
            resp.device,
            render::enum_str(&resp.state)
        ),
        None => format!(
            "cancelled {} on {} (state {})",
            resp.run_id,
            resp.device,
            render::enum_str(&resp.state)
        ),
    };
    Ok(Output::new(text, &resp))
}

/// Structured attach plan returned by `board attach <run-id>`.
#[derive(Debug, Clone, Serialize)]
pub struct AttachPlan {
    pub run_id: RunId,
    pub device: DeviceName,
    pub local: bool,
    pub runner: String,
    pub state: RunState,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub session_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub workdir: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub branch: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub attach_hint: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub t3_link: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ssh_command: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub checkout_command: Option<String>,
    pub command: String,
    pub commands: Vec<String>,
}

/// POSIX single-quote shell escaping so generated attach/SSH commands are always safe to copy-paste.
fn shell_quote(arg: &str) -> String {
    if !arg.is_empty()
        && arg.bytes().all(|b| {
            b.is_ascii_alphanumeric() || matches!(b, b'/' | b'.' | b'-' | b'_' | b':' | b'@')
        })
    {
        return arg.to_owned();
    }
    format!("'{}'", arg.replace('\'', "'\\''"))
}

fn opener_program() -> &'static str {
    if cfg!(target_os = "macos") {
        "open"
    } else {
        "xdg-open"
    }
}

/// Resolves how to attach to `id` (local worktree/T3/tmux/shell or remote SSH + local branch
/// checkout). When `execute` is true and running on an interactive TTY for a local run, opens
/// the local T3 thread, tmux session, or shell directly; otherwise prints the exact actionable
/// commands without modifying terminal state.
pub async fn attach_run(ctx: &Ctx, id: &RunId, dry_run: bool, json: bool) -> Result<Output> {
    use std::io::IsTerminal as _;

    let run = ctx.client.get_run(id).await?;
    let local = run.device == ctx.device;

    let mut local_workdir: Option<String> = None;
    let mut local_branch: Option<String> = None;
    let mut session_id: Option<String> = None;
    if local {
        let db_path = crate::local_db::LocalDb::path_for(&ctx.home);
        if db_path.exists()
            && let Ok(db) = crate::local_db::LocalDb::open_path(&db_path)
        {
            let record = db
                .get_local_run(run.id.as_str())
                .ok()
                .flatten()
                .or_else(|| {
                    run.agent_id.as_ref().and_then(|agent| {
                        db.get_local_run_by_session(agent.as_str()).ok().flatten()
                    })
                });
            if let Some(rec) = record {
                local_workdir = rec.worktree_path.map(|p| p.to_string_lossy().into_owned());
                local_branch = rec.branch;
                session_id = rec.session_id;
            }
        }
    }

    let workdir = local_workdir.or_else(|| run.cwd.clone());
    let branch = run.worktree_branch.clone().or(local_branch);

    let mut t3_link = run
        .attach_hint
        .as_deref()
        .filter(|h| h.starts_with("https://"))
        .map(str::to_owned);
    if t3_link.is_none()
        && let Some(agent_id) = &run.agent_id
        && let Ok(agent) = ctx.client.agent_info(agent_id).await
    {
        t3_link = agent
            .native_ids
            .get("t3_link")
            .filter(|l| l.starts_with("https://"))
            .cloned();
    }

    let mut commands = Vec::new();
    let mut ssh_command = None;
    let mut checkout_command = None;

    let primary = if local {
        if let Some(link) = &t3_link {
            let open_cmd = format!("{} {}", opener_program(), shell_quote(link));
            commands.push(open_cmd.clone());
            if let Some(dir) = &workdir {
                commands.push(format!("cd -- {}", shell_quote(dir)));
            }
            open_cmd
        } else if run.runner == "tmux"
            && let Some(sess) = &session_id
        {
            let cmd = format!("tmux attach -t {}", shell_quote(sess));
            commands.push(cmd.clone());
            if let Some(dir) = &workdir {
                commands.push(format!("cd -- {}", shell_quote(dir)));
            }
            cmd
        } else if let Some(dir) = &workdir {
            let cmd = format!("cd -- {} && exec \"${{SHELL:-/bin/sh}}\"", shell_quote(dir));
            commands.push(cmd.clone());
            cmd
        } else {
            let cmd = format!("board logs {} -f", shell_quote(run.id.as_str()));
            commands.push(cmd.clone());
            cmd
        }
    } else {
        let ssh = match &workdir {
            Some(dir) => format!(
                "ssh -t {} {}",
                shell_quote(run.device.as_str()),
                shell_quote(&format!(
                    "cd -- {} && exec \"${{SHELL:-/bin/sh}}\" -l",
                    shell_quote(dir)
                ))
            ),
            None => format!("ssh {}", shell_quote(run.device.as_str())),
        };
        commands.push(ssh.clone());
        ssh_command = Some(ssh.clone());

        if let Some(br) = &branch {
            let wt_dir = format!("../{}", run.id);
            let co = format!(
                "git fetch origin -- {} && git worktree add -- {} {}",
                shell_quote(br),
                shell_quote(&wt_dir),
                shell_quote(&format!("origin/{br}"))
            );
            commands.push(co.clone());
            checkout_command = Some(co);
        }
        if let Some(link) = &t3_link {
            commands.push(format!("{} {}", opener_program(), shell_quote(link)));
        }
        ssh
    };

    let plan = AttachPlan {
        run_id: run.id.clone(),
        device: run.device.clone(),
        local,
        runner: run.runner.clone(),
        state: run.state,
        session_id: session_id.clone(),
        workdir: workdir.clone(),
        branch: branch.clone(),
        attach_hint: run.attach_hint.clone(),
        t3_link: t3_link.clone(),
        ssh_command: ssh_command.clone(),
        checkout_command: checkout_command.clone(),
        command: primary.clone(),
        commands: commands.clone(),
    };

    let interactive_tty =
        !dry_run && !json && std::io::stdin().is_terminal() && std::io::stdout().is_terminal();

    if interactive_tty && local {
        if let Some(link) = &t3_link {
            let status = tokio::process::Command::new(opener_program())
                .arg(link)
                .status()
                .await
                .with_context(|| format!("launching {} for {link}", opener_program()))?;
            if !status.success() {
                bail!("{} exited with {status}", opener_program());
            }
            return Ok(Output::new(format!("opened {link}"), &plan));
        }
        if run.runner == "tmux"
            && let Some(sess) = &session_id
        {
            let status = tokio::process::Command::new("tmux")
                .args(["attach", "-t", sess])
                .status()
                .await
                .with_context(|| format!("attaching to tmux session {sess}"))?;
            if !status.success() {
                bail!("tmux attach exited with {status}");
            }
            return Ok(Output::new(
                format!("detached from tmux session {sess}"),
                &plan,
            ));
        }
        if let Some(dir) = &workdir
            && std::path::Path::new(dir).is_dir()
        {
            let shell = std::env::var("SHELL").unwrap_or_else(|_| "/bin/sh".to_owned());
            let status = tokio::process::Command::new(&shell)
                .current_dir(dir)
                .status()
                .await
                .with_context(|| format!("starting {shell} in {dir}"))?;
            if !status.success() {
                bail!("{shell} exited with {status}");
            }
            return Ok(Output::new(format!("exited shell in {dir}"), &plan));
        }
    }

    let mut lines = vec![format!(
        "{} ({}, {}, {} on {})",
        plan.run_id,
        if plan.local { "local" } else { "remote" },
        plan.runner,
        render::enum_str(&plan.state),
        plan.device
    )];
    if let Some(dir) = &plan.workdir {
        lines.push(format!("workdir: {dir}"));
    }
    if let Some(br) = &plan.branch {
        lines.push(format!("branch: {br}"));
    }
    if let Some(sess) = &plan.session_id {
        lines.push(format!("session: {sess}"));
    }
    if let Some(link) = &plan.t3_link {
        lines.push(format!("t3_link: {link}"));
    }
    if let Some(hint) = &plan.attach_hint
        && plan.t3_link.as_deref() != Some(hint.as_str())
    {
        lines.push(format!("attach_hint: {hint}"));
    }
    if let Some(ssh) = &plan.ssh_command {
        lines.push(format!("ssh: {ssh}"));
    }
    if let Some(co) = &plan.checkout_command {
        lines.push(format!("checkout: {co}"));
    }
    if plan.local {
        lines.push(format!("attach: {}", plan.command));
    }
    lines.push(format!("logs: board logs {} -f", plan.run_id));
    Ok(Output::new(lines.join("\n"), &plan))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn show_since_takes_an_event_number_or_a_time() {
        let now: Timestamp = "2026-11-07T10:00:00Z".parse().unwrap();
        assert_eq!(
            show_since(" 33990 ", now).unwrap(),
            render::Since::Seq(33990)
        );
        assert_eq!(
            show_since("30m", now).unwrap(),
            render::Since::At("2026-11-07T09:30:00Z".parse().unwrap())
        );
        let err = show_since("latest", now).unwrap_err().to_string();
        assert!(
            err.contains("the number the last task_show ended with"),
            "{err}"
        );
    }

    #[test]
    fn since_takes_a_time_a_date_or_a_duration_back() {
        let now: Timestamp = "2026-11-08T12:00:00Z".parse().unwrap();
        let at = |s: &str| s.parse::<Timestamp>().unwrap();
        for (since, want) in [
            ("30m", "2026-11-08T11:30:00Z"),
            ("12h", "2026-11-08T00:00:00Z"),
            ("14d", "2026-10-25T12:00:00Z"),
            ("2026-11-07", "2026-11-07T00:00:00Z"),
            ("2026-11-07T07:45:00Z", "2026-11-07T07:45:00Z"),
            ("2026-11-07T07:45Z", "2026-11-07T07:45:00Z"),
            ("2026-11-07 07:45Z", "2026-11-07T07:45:00Z"),
            ("2026-11-07t07:45z", "2026-11-07T07:45:00Z"),
            ("2026-11-07T15:45+08:00", "2026-11-07T07:45:00Z"),
        ] {
            assert_eq!(parse_since(since, now).unwrap(), at(want), "{since}");
        }
        for bad in [
            "",
            "d",
            "14w",
            "-3d",
            "none",
            "null",
            "yesterday",
            "100000000d",
            "2026-11-07T07:45",
            "2026-11-07 07:45",
            "2026-11-07T25:00Z",
        ] {
            assert!(parse_since(bad, now).is_err(), "{bad}");
        }
    }

    #[test]
    fn list_since_takes_seq_or_time_and_rejects_overflow() {
        let now: Timestamp = "2026-11-08T12:00:00Z".parse().unwrap();
        assert_eq!(list_since(" 9500 ", now).unwrap(), "9500");
        assert_eq!(list_since("0", now).unwrap(), "0");
        assert_eq!(list_since("2h", now).unwrap(), "2026-11-08T10:00:00.000Z");
        assert_eq!(
            list_since("2026-11-07T22:00:00Z", now).unwrap(),
            "2026-11-07T22:00:00.000Z"
        );
        assert_eq!(
            list_since("2026-11-07T22:00Z", now).unwrap(),
            "2026-11-07T22:00:00.000Z"
        );
        assert_eq!(
            list_since("2026-11-07 22:00Z", now).unwrap(),
            "2026-11-07T22:00:00.000Z"
        );
        assert_eq!(
            list_since("2026-11-07", now).unwrap(),
            "2026-11-07T00:00:00.000Z"
        );
        for bad in ["", "-1", "999999999999999999999999", "bogus"] {
            assert!(list_since(bad, now).is_err(), "{bad}");
        }
    }

    #[test]
    fn until_takes_a_future_time_date_or_duration_ahead() {
        let now: Timestamp = "2026-11-08T12:00:00Z".parse().unwrap();
        let at = |s: &str| s.parse::<Timestamp>().unwrap();
        for (until, want) in [
            ("30m", "2026-11-08T12:30:00Z"),
            ("2h", "2026-11-08T14:00:00Z"),
            ("1d", "2026-11-09T12:00:00Z"),
            ("2026-11-09", "2026-11-09T00:00:00Z"),
            ("2026-11-08T12:01:00Z", "2026-11-08T12:01:00Z"),
            ("2026-11-08T12:01Z", "2026-11-08T12:01:00Z"),
            ("2026-11-08 12:01Z", "2026-11-08T12:01:00Z"),
        ] {
            assert_eq!(parse_until(until, now).unwrap(), at(want), "{until}");
        }
        for bad in [
            "",
            "0m",
            "0h",
            "-2h",
            "none",
            "null",
            "2026-11-08T12:00:00Z",
            "2026-11-08T11:59:00Z",
            "2026-11-08",
            "tomorrow",
            "100000000d",
        ] {
            assert!(parse_until(bad, now).is_err(), "{bad}");
        }
    }

    #[test]
    fn enum_values_are_the_wire_spellings() {
        assert_eq!(enum_values::<Priority>(), ["p1", "p2", "p3"]);
        assert_eq!(
            enum_values::<NoteKind>(),
            ["note", "finding", "decision", "feedback"]
        );
        assert_eq!(enum_values::<String>(), [] as [&str; 0]);
        assert_eq!(
            parse_enum::<Priority>("1").unwrap_err(),
            "unknown value \"1\"; send one of p1, p2, p3"
        );
        assert_eq!(parse_enum::<Priority>("p1"), Ok(Priority::P1));
    }

    #[test]
    fn over_long_text_is_refused_before_sending() {
        assert_eq!(limits().title_chars, 300);
        assert!(check_chars("title", &"x".repeat(300), limits().title_chars).is_ok());
        let err = check_chars("title", &"x".repeat(301), limits().title_chars).unwrap_err();
        assert_eq!(
            err.to_string(),
            "title is 301 characters; the limit is 300 (not sent)\n\
             next: shorten title to at most 300 characters, or put the detail in the body"
        );
    }

    #[test]
    fn soft_aim_nudge_fires_only_above_threshold() {
        assert_eq!(
            soft_aim_nudge(&[(
                "title",
                &"x".repeat(TITLE_SOFT_NUDGE_CHARS),
                TITLE_SOFT_NUDGE_CHARS,
                TITLE_AIM_CHARS,
            )]),
            None
        );
        let hint = soft_aim_nudge(&[(
            "title",
            &"x".repeat(TITLE_SOFT_NUDGE_CHARS + 1),
            TITLE_SOFT_NUDGE_CHARS,
            TITLE_AIM_CHARS,
        )])
        .expect("nudge expected above soft threshold");
        assert!(hint.contains("saved in full"), "{hint}");
        assert!(hint.contains("title (121 chars; aim ~60)"), "{hint}");
        assert!(!hint.contains('\n'), "nudge must stay single-line: {hint}");
    }

    #[test]
    fn bound_status_agents_keeps_newer_ended_agents_even_across_ties() {
        let base: Timestamp = "2026-12-22T12:00:00Z".parse().unwrap();
        let older = base - chrono::TimeDelta::hours(2);
        let make = |i: usize, state: AgentState, last_seen: Timestamp| board_proto::Agent {
            id: format!("t3:a{i:03}").parse().unwrap(),
            handle: format!("t3:a{i:03}"),
            role: board_proto::AgentRole::Worker,
            runtime: board_proto::Runtime::Claude,
            device: "mac".parse().unwrap(),
            repo: None,
            branch: None,
            cwd: None,
            title: None,
            forked_from: None,
            parent_agent: None,
            wakeable: None,
            native_ids: Default::default(),
            boards: vec!["factory".parse().unwrap()],
            state,
            paused_until: None,
            last_seen,
            created_at: older,
        };

        // 25 older tied ended agents listed FIRST in handle order, then 5 newer ended agents,
        // then 2 live agents: all 2 live + all 5 newer ended + 13 older tied ended must stay.
        let mut agents: Vec<_> = (0..25)
            .map(|i| make(i, AgentState::Ended, older))
            .chain((25..30).map(|i| make(i, AgentState::Ended, base)))
            .chain((30..32).map(|i| make(i, AgentState::Running, older)))
            .collect();

        let left_out = bound_status_agents(&mut agents, false, base, None, &BTreeSet::new());
        assert_eq!(
            left_out,
            StatusAgentsLeftOut {
                stale_idle: 0,
                ended: 12,
            }
        );
        assert_eq!(agents.len(), STATUS_AGENTS);
        for i in 25..32 {
            let h = format!("t3:a{i:03}");
            assert!(
                agents.iter().any(|a| a.handle == h),
                "expected {h} to be kept"
            );
        }
    }

    #[test]
    fn bound_status_agents_hides_stale_idle_without_active_tasks_and_keeps_active_ones() {
        let now: Timestamp = "2026-12-24T12:00:00Z".parse().unwrap();
        let make = |id: &str, state: AgentState, last_seen: Timestamp| board_proto::Agent {
            id: id.parse().unwrap(),
            handle: id.to_owned(),
            role: board_proto::AgentRole::Worker,
            runtime: board_proto::Runtime::Antigravity,
            device: "mac".parse().unwrap(),
            repo: None,
            branch: None,
            cwd: None,
            title: None,
            forked_from: None,
            parent_agent: None,
            wakeable: None,
            native_ids: Default::default(),
            boards: vec!["factory".parse().unwrap()],
            state,
            paused_until: None,
            last_seen,
            created_at: now - chrono::TimeDelta::days(5),
        };

        let coordinator_id: AgentId = "t3:coord".parse().unwrap();
        let doing_owner_id: AgentId = "t3:doing-owner".parse().unwrap();
        let blocked_owner_id: AgentId = "t3:blocked-owner".parse().unwrap();
        let active_owners: BTreeSet<AgentId> = [doing_owner_id.clone(), blocked_owner_id.clone()]
            .into_iter()
            .collect();

        let original = vec![
            // Always kept: running and paused even if unseen for days.
            make(
                "t3:run-old",
                AgentState::Running,
                now - chrono::TimeDelta::days(3),
            ),
            make(
                "t3:pause-old",
                AgentState::Paused,
                now - chrono::TimeDelta::days(3),
            ),
            // Kept: board coordinator even when idle and stale.
            make(
                "t3:coord",
                AgentState::Idle,
                now - chrono::TimeDelta::days(2),
            ),
            // Kept: idle seen at exact 2h boundary and 30m ago.
            make(
                "t3:idle-boundary",
                AgentState::Idle,
                now - STATUS_IDLE_STALE_AFTER,
            ),
            make(
                "t3:idle-recent",
                AgentState::Idle,
                now - chrono::TimeDelta::minutes(30),
            ),
            // Kept: stale idle owning doing/blocked tasks.
            make(
                "t3:doing-owner",
                AgentState::Idle,
                now - chrono::TimeDelta::days(4),
            ),
            make(
                "t3:blocked-owner",
                AgentState::Idle,
                now - chrono::TimeDelta::days(2),
            ),
            // Hidden: stale idle without doing/blocked tasks (just past 2h and multi-day).
            make(
                "t3:idle-just-stale",
                AgentState::Idle,
                now - STATUS_IDLE_STALE_AFTER - chrono::TimeDelta::seconds(1),
            ),
            make(
                "t3:idle-1d",
                AgentState::Idle,
                now - chrono::TimeDelta::days(1),
            ),
            make(
                "t3:idle-6d",
                AgentState::Idle,
                now - chrono::TimeDelta::days(6),
            ),
        ];

        let mut agents = original.clone();
        let left_out = bound_status_agents(
            &mut agents,
            false,
            now,
            Some(&coordinator_id),
            &active_owners,
        );
        assert_eq!(
            left_out,
            StatusAgentsLeftOut {
                stale_idle: 3,
                ended: 0,
            }
        );
        let kept: Vec<&str> = agents.iter().map(|a| a.handle.as_str()).collect();
        assert_eq!(
            kept,
            vec![
                "t3:run-old",
                "t3:pause-old",
                "t3:coord",
                "t3:idle-boundary",
                "t3:idle-recent",
                "t3:doing-owner",
                "t3:blocked-owner",
            ]
        );
        assert_eq!(
            status_agents_left_out_line(left_out),
            "left out 3 stale idle agents (seen >2h ago, no doing/blocked tasks): detailed lists every one"
        );
        assert_eq!(
            status_agents_left_out_line(StatusAgentsLeftOut {
                stale_idle: 1,
                ended: 0,
            }),
            "left out 1 stale idle agent (seen >2h ago, no doing/blocked tasks): detailed lists every one"
        );
        assert_eq!(
            status_agents_left_out_line(StatusAgentsLeftOut {
                stale_idle: 2,
                ended: 5,
            }),
            "left out 2 stale idle agents (seen >2h ago, no doing/blocked tasks) and 5 older ended agents: detailed lists every one"
        );

        // Detailed keeps every stale idle agent.
        let mut detailed_agents = original;
        let detailed_left_out = bound_status_agents(
            &mut detailed_agents,
            true,
            now,
            Some(&coordinator_id),
            &active_owners,
        );
        assert_eq!(detailed_left_out, StatusAgentsLeftOut::default());
        assert_eq!(detailed_agents.len(), 10);
    }

    #[test]
    fn bound_status_agents_drops_stale_idle_before_capping_ended_agents() {
        let now: Timestamp = "2026-12-24T12:00:00Z".parse().unwrap();
        let make = |id: &str, state: AgentState, last_seen: Timestamp| board_proto::Agent {
            id: id.parse().unwrap(),
            handle: id.to_owned(),
            role: board_proto::AgentRole::Worker,
            runtime: board_proto::Runtime::Antigravity,
            device: "mac".parse().unwrap(),
            repo: None,
            branch: None,
            cwd: None,
            title: None,
            forked_from: None,
            parent_agent: None,
            wakeable: None,
            native_ids: Default::default(),
            boards: vec!["factory".parse().unwrap()],
            state,
            paused_until: None,
            last_seen,
            created_at: now - chrono::TimeDelta::days(5),
        };

        // 2 running + 25 stale idle (must be dropped first) + 25 ended:
        // stale idle agents must NOT consume the STATUS_AGENTS (20) ended slots,
        // so 2 running + 18 newest ended stay, leaving out 25 stale idle + 7 older ended.
        let mut agents: Vec<_> = (0..2)
            .map(|i| make(&format!("t3:run-{i}"), AgentState::Running, now))
            .chain((0..25).map(|i| {
                make(
                    &format!("t3:stale-{i:02}"),
                    AgentState::Idle,
                    now - chrono::TimeDelta::days(2),
                )
            }))
            .chain((0..25).map(|i| {
                make(
                    &format!("t3:ended-{i:02}"),
                    AgentState::Ended,
                    now - chrono::TimeDelta::minutes(i),
                )
            }))
            .collect();

        let left_out = bound_status_agents(&mut agents, false, now, None, &BTreeSet::new());
        assert_eq!(
            left_out,
            StatusAgentsLeftOut {
                stale_idle: 25,
                ended: 7,
            }
        );
        assert_eq!(agents.len(), STATUS_AGENTS);
        assert!(agents.iter().any(|a| a.handle == "t3:run-0"));
        assert!(agents.iter().any(|a| a.handle == "t3:ended-00"));
        assert!(agents.iter().any(|a| a.handle == "t3:ended-17"));
        assert!(!agents.iter().any(|a| a.handle == "t3:ended-18"));
        assert!(!agents.iter().any(|a| a.handle.starts_with("t3:stale-")));
    }

    #[test]
    fn device_line_distinguishes_telemetry_and_token_only_from_offline() {
        use board_proto::{DeviceRole, DeviceStatus, DeviceStatusSource, Taint, TaintEffect};

        let base = |name: &str,
                    role: DeviceRole,
                    status: DeviceStatus,
                    status_source: DeviceStatusSource| DeviceEntry {
            name: name.parse().unwrap(),
            role,
            status,
            status_source,
            drain: false,
            sleepable: false,
            os: None,
            arch: None,
            capacity: None,
            free_units: None,
            memory: None,
            capabilities: Vec::new(),
            runners: Vec::new(),
            repos: Vec::new(),
            taints: vec![Taint {
                key: "role".to_owned(),
                value: Some("control".to_owned()),
                effect: TaintEffect::NoSchedule,
            }],
            preference: 0,
            protocol_features: Vec::new(),
            heartbeat_at: None,
            telemetry_at: None,
        };

        let ctrl_online = device_line(&base(
            "board-host",
            DeviceRole::Control,
            DeviceStatus::Online,
            DeviceStatusSource::Telemetry,
        ));
        assert_eq!(
            ctrl_online,
            "board-host · control · online (telemetry) · taints role=control:no_schedule"
        );

        let ctrl_stale = device_line(&base(
            "board-host",
            DeviceRole::Control,
            DeviceStatus::Stale,
            DeviceStatusSource::Telemetry,
        ));
        assert!(ctrl_stale.contains("stale (telemetry)"), "{ctrl_stale}");

        let ctrl_offline = device_line(&base(
            "board-host",
            DeviceRole::Control,
            DeviceStatus::Offline,
            DeviceStatusSource::Telemetry,
        ));
        assert!(
            ctrl_offline.contains("offline (telemetry)"),
            "{ctrl_offline}"
        );

        let token = device_line(&base(
            "mcp-http",
            DeviceRole::Control,
            DeviceStatus::Offline,
            DeviceStatusSource::TokenOnly,
        ));
        assert_eq!(
            token,
            "mcp-http · control · token-only · taints role=control:no_schedule"
        );
        assert!(!token.contains("offline"), "{token}");

        let mut runner = base(
            "linux-runner",
            DeviceRole::Runner,
            DeviceStatus::Offline,
            DeviceStatusSource::Heartbeat,
        );
        runner.taints.clear();
        assert_eq!(device_line(&runner), "linux-runner · runner · offline");
    }

    #[test]
    fn device_line_shows_asleep_for_sleepable_non_online_devices() {
        use board_proto::{DeviceRole, DeviceStatus, DeviceStatusSource};

        let make = |name: &str,
                    status: DeviceStatus,
                    status_source: DeviceStatusSource,
                    sleepable: bool| DeviceEntry {
            name: name.parse().unwrap(),
            role: DeviceRole::Runner,
            status,
            status_source,
            drain: false,
            sleepable,
            os: None,
            arch: None,
            capacity: None,
            free_units: None,
            memory: None,
            capabilities: Vec::new(),
            runners: Vec::new(),
            repos: Vec::new(),
            taints: Vec::new(),
            preference: 0,
            protocol_features: Vec::new(),
            heartbeat_at: None,
            telemetry_at: None,
        };

        assert_eq!(
            device_line(&make(
                "laptop-b",
                DeviceStatus::Offline,
                DeviceStatusSource::Heartbeat,
                true,
            )),
            "laptop-b · runner · asleep"
        );
        assert_eq!(
            device_line(&make(
                "laptop-b",
                DeviceStatus::Stale,
                DeviceStatusSource::Heartbeat,
                true,
            )),
            "laptop-b · runner · asleep"
        );
        assert_eq!(
            device_line(&make(
                "laptop-b",
                DeviceStatus::Online,
                DeviceStatusSource::Heartbeat,
                true,
            )),
            "laptop-b · runner · online"
        );
        assert_eq!(
            device_line(&make(
                "sleepy-tel",
                DeviceStatus::Offline,
                DeviceStatusSource::Telemetry,
                true,
            )),
            "sleepy-tel · runner · asleep"
        );
        assert_eq!(
            device_line(&make(
                "sleepy-tel",
                DeviceStatus::Online,
                DeviceStatusSource::Telemetry,
                true,
            )),
            "sleepy-tel · runner · online (telemetry)"
        );
        assert_eq!(
            device_line(&make(
                "sleepy-unknown",
                DeviceStatus::Stale,
                DeviceStatusSource::Unknown,
                true,
            )),
            "sleepy-unknown · runner · asleep"
        );
        // Token-only stays token-only even when sleepable=true, matching MCP and web UI.
        assert_eq!(
            device_line(&make(
                "mcp-http",
                DeviceStatus::Offline,
                DeviceStatusSource::TokenOnly,
                true,
            )),
            "mcp-http · runner · token-only"
        );
    }

    #[test]
    fn parse_not_before_handles_none_null_empty_valid_and_invalid() {
        assert_eq!(parse_not_before(None).unwrap(), None);
        for clear in [
            "none", "NONE", " none ", "null", "NULL", " Null ", "", "   ",
        ] {
            assert_eq!(
                parse_not_before(Some(clear)).unwrap(),
                Some(None),
                "{clear:?}"
            );
        }
        assert_eq!(
            parse_not_before(Some("2099-11-21")).unwrap(),
            Some(Some("2099-11-21T00:00:00Z".parse().unwrap()))
        );
        assert_eq!(
            parse_not_before(Some("2099-11-21T09:30:00+08:00")).unwrap(),
            Some(Some("2099-11-21T01:30:00Z".parse().unwrap()))
        );
        for (input, want) in [
            ("2026-11-15T01:00Z", "2026-11-15T01:00:00Z"),
            ("2026-11-15 01:00Z", "2026-11-15T01:00:00Z"),
            ("2026-11-15t01:00z", "2026-11-15T01:00:00Z"),
            ("2026-11-15 01:00z", "2026-11-15T01:00:00Z"),
            ("2099-11-21T09:30+08:00", "2099-11-21T01:30:00Z"),
            ("2099-11-21 09:30-05:00", "2099-11-21T14:30:00Z"),
        ] {
            assert_eq!(
                parse_not_before(Some(input)).unwrap(),
                Some(Some(want.parse().unwrap())),
                "{input:?}"
            );
        }
        for bad in [
            "next week",
            "2099-99-99",
            "nullish",
            "2026-11-15T01:00",
            "2026-11-15 01:00",
            "2026-11-15T01:00:00",
            "2026-11-15T25:00Z",
            "2026-11-15T01:60Z",
            "2026-11-15T01:00ZZ",
            "2026-11-15  01:00Z",
            "2026-11-15T1:00Z",
            "2026-11-15T01:00+08",
            "2026-11-15T01:00🚀",
        ] {
            let err = parse_not_before(Some(bad)).unwrap_err().to_string();
            assert!(
                err.contains(
                    "neither a date (YYYY-MM-DD) nor an RFC 3339 time; send one, or none to clear it"
                ),
                "{bad:?}: {err}"
            );
        }
    }

    #[test]
    fn parse_wait_for_device_handles_none_empty_valid_and_invalid() {
        assert_eq!(parse_wait_for_device(None).unwrap(), None);
        assert_eq!(parse_wait_for_device(Some("none")).unwrap(), Some(None));
        assert_eq!(parse_wait_for_device(Some("NONE")).unwrap(), Some(None));
        assert_eq!(parse_wait_for_device(Some("  ")).unwrap(), Some(None));
        assert_eq!(
            parse_wait_for_device(Some("laptop-pro")).unwrap(),
            Some(Some("laptop-pro".parse().unwrap()))
        );
        assert!(parse_wait_for_device(Some("bad device!")).is_err());
    }

    #[test]
    fn parse_parent_change_handles_none_null_empty_valid_and_invalid() {
        assert_eq!(parse_parent_change(None).unwrap(), None);
        for clear in ["none", "NONE", "null", "NULL", "  "] {
            assert_eq!(
                parse_parent_change(Some(clear)).unwrap(),
                Some(None),
                "{clear:?}"
            );
        }
        assert_eq!(
            parse_parent_change(Some("factory-12")).unwrap(),
            Some(Some("factory-12".parse().unwrap()))
        );
        let err = parse_parent_change(Some("not-a-task-id"))
            .unwrap_err()
            .to_string();
        assert!(err.contains("is not a task id"), "{err}");
    }

    fn seed_t3_state_db(path: &std::path::Path) {
        let conn = rusqlite::Connection::open(path).unwrap();
        conn.execute_batch(
            "CREATE TABLE orchestration_v2_projection_threads (
                 thread_id TEXT PRIMARY KEY,
                 default_provider TEXT NOT NULL,
                 provider_instance_id TEXT,
                 archived_at TEXT,
                 deleted_at TEXT,
                 payload_json TEXT NOT NULL
             );
             CREATE TABLE orchestration_v2_projection_runs (
                 run_id TEXT PRIMARY KEY,
                 thread_id TEXT NOT NULL,
                 status TEXT NOT NULL
             );",
        )
        .unwrap();
        for (thread_id, default_provider, provider_instance_id, deleted_at) in [
            (
                "mcp:50748338-3de9-4a54-833c-90e10b43fb9b",
                "antigravity",
                Some("antigravity"),
                None,
            ),
            ("thr-codex", "codex", Some("codex"), None),
            ("thr-opencode", "opencode", None, None),
            ("thr-claude", "claudeAgent", Some("claudeAgent"), None),
            (
                "thr-deleted",
                "antigravity",
                Some("antigravity"),
                Some("2026-12-25T12:00:00Z"),
            ),
        ] {
            conn.execute(
                "INSERT INTO orchestration_v2_projection_threads \
                 (thread_id, default_provider, provider_instance_id, archived_at, deleted_at, payload_json) \
                 VALUES (?1, ?2, ?3, NULL, ?4, '{}')",
                rusqlite::params![thread_id, default_provider, provider_instance_id, deleted_at],
            )
            .unwrap();
        }
    }

    fn config_with_t3_db(db_path: std::path::PathBuf) -> Config {
        Config {
            schedules: Some(crate::config::SchedulesConfig {
                t3_state_db: Some(db_path),
                ..Default::default()
            }),
            ..Default::default()
        }
    }

    #[test]
    fn resolve_registration_runtime_resolves_t3_and_non_t3_sources() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("statev2.sqlite");
        seed_t3_state_db(&db_path);
        let cfg = config_with_t3_db(db_path);

        for (agent, want) in [
            (
                "t3:mcp:50748338-3de9-4a54-833c-90e10b43fb9b",
                Runtime::Antigravity,
            ),
            ("t3:thr-codex", Runtime::Codex),
            ("t3:thr-opencode", Runtime::Opencode),
            ("t3:thr-claude", Runtime::Claude),
            ("t3:thr-missing", Runtime::Claude),
            ("t3:thr-deleted", Runtime::Claude),
            ("codex:sess-1", Runtime::Codex),
            ("opencode:sess-1", Runtime::Opencode),
            ("antigravity:conv-1", Runtime::Antigravity),
            ("claude:sess-1", Runtime::Claude),
            ("dispatch:mac", Runtime::Script),
            ("script:ci", Runtime::Script),
        ] {
            let id: AgentId = agent.parse().unwrap();
            assert_eq!(resolve_registration_runtime(&cfg, &id), want, "{agent}");
        }

        let unknown_source: AgentId =
            serde_json::from_value(serde_json::json!("future:sess-1")).unwrap();
        assert_eq!(unknown_source.source(), AgentSource::Unknown);
        assert_eq!(
            resolve_registration_runtime(&cfg, &unknown_source),
            Runtime::Script
        );

        let missing_cfg = config_with_t3_db(dir.path().join("missing.sqlite"));
        let id: AgentId = "t3:mcp:50748338-3de9-4a54-833c-90e10b43fb9b"
            .parse()
            .unwrap();
        assert_eq!(
            resolve_registration_runtime(&missing_cfg, &id),
            Runtime::Claude
        );
    }

    #[tokio::test]
    async fn ensure_registered_resolves_t3_runtime_from_state_db_and_falls_back() {
        let dir = tempfile::tempdir().unwrap();
        let server_db = dir.path().join("board.sqlite");
        let db = board_server::Db::open(&server_db).unwrap();
        let device: DeviceName = "test-mac".parse().unwrap();
        let token = board_server::create_device(&server_db, &device, false).unwrap();
        let srv_cfg = board_server::ServerConfig::new(&server_db);
        let clock = std::sync::Arc::new(board_server::ManualClock::new(
            "2026-12-25T16:00:00Z".parse().unwrap(),
        ));
        let state = board_server::AppState::new(db, &srv_cfg, clock);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server_task = tokio::spawn(async move {
            let _ = axum::serve(listener, board_server::app(state)).await;
        });
        let server_url = format!("http://{addr}");

        let t3_db = dir.path().join("statev2.sqlite");
        seed_t3_state_db(&t3_db);
        let missing_t3_db = dir.path().join("nope.sqlite");

        let make_ctx = |agent: &str, db_path: std::path::PathBuf| {
            let mut config = config_with_t3_db(db_path);
            config.server = Some(server_url.clone());
            config.device = Some(device.clone());
            let id: AgentId = agent.parse().unwrap();
            let client = Client::new(&server_url, token.clone(), Some(id), None).unwrap();
            Ctx {
                home: Home::at(dir.path().join("home")),
                config,
                device: device.clone(),
                client,
                repo: RepoInfo {
                    cwd: dir.path().to_path_buf(),
                    ..RepoInfo::default()
                },
                known: None,
            }
        };

        for (agent, db_path, want_runtime) in [
            (
                "t3:mcp:50748338-3de9-4a54-833c-90e10b43fb9b",
                t3_db.clone(),
                Runtime::Antigravity,
            ),
            ("t3:thr-codex", t3_db.clone(), Runtime::Codex),
            ("t3:thr-opencode", t3_db.clone(), Runtime::Opencode),
            ("t3:thr-claude", t3_db.clone(), Runtime::Claude),
            ("t3:thr-missing-row", t3_db.clone(), Runtime::Claude),
            ("t3:thr-no-db", missing_t3_db.clone(), Runtime::Claude),
            ("script:ci", t3_db.clone(), Runtime::Script),
            ("dispatch:test-mac", t3_db.clone(), Runtime::Script),
        ] {
            let ctx = make_ctx(agent, db_path);
            assert!(
                ctx.ensure_registered(None).await.unwrap().is_none(),
                "first call should register {agent}"
            );
            let known = ctx
                .ensure_registered(None)
                .await
                .unwrap()
                .expect("second call should return registered agent");
            assert_eq!(known.runtime, want_runtime, "{agent}");
        }

        // An already-registered agent keeps its existing runtime even if the DB disappears.
        let existing = make_ctx("t3:mcp:50748338-3de9-4a54-833c-90e10b43fb9b", missing_t3_db);
        let known = existing
            .ensure_registered(None)
            .await
            .unwrap()
            .expect("existing agent returned as-is");
        assert_eq!(known.runtime, Runtime::Antigravity);

        server_task.abort();
    }

    #[tokio::test]
    async fn task_update_warns_when_blocked_task_has_both_blockers_and_blocked_reason() {
        let dir = tempfile::tempdir().unwrap();
        let server_db = dir.path().join("board.sqlite");
        let db = board_server::Db::open(&server_db).unwrap();
        let device: DeviceName = "test-mac".parse().unwrap();
        let token = board_server::create_device(&server_db, &device, true).unwrap();
        let srv_cfg = board_server::ServerConfig::new(&server_db);
        let clock = std::sync::Arc::new(board_server::ManualClock::new(
            "2026-12-29T12:00:00Z".parse().unwrap(),
        ));
        let state = board_server::AppState::new(db, &srv_cfg, clock);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server_task = tokio::spawn(async move {
            let _ = axum::serve(listener, board_server::app(state)).await;
        });
        let server_url = format!("http://{addr}");

        let agent: AgentId = "antigravity:test-1".parse().unwrap();
        let client = Client::new(&server_url, token, Some(agent.clone()), None).unwrap();
        let config = Config {
            server: Some(server_url),
            device: Some(device.clone()),
            ..Config::default()
        };
        let ctx = Ctx {
            home: Home::at(dir.path().join("home")),
            config,
            device,
            client,
            repo: RepoInfo {
                cwd: dir.path().to_path_buf(),
                ..RepoInfo::default()
            },
            known: None,
        };
        ctx.ensure_registered(None).await.unwrap();

        let slug: BoardSlug = "demo".parse().unwrap();
        ctx.client
            .create_board(&CreateBoard {
                slug: slug.clone(),
                title: "Demo".to_owned(),
                goal: String::new(),
                repos: Vec::new(),
                autopilot: true,
                home_devices: Vec::new(),
                temporary: false,
            })
            .await
            .unwrap();
        let make_task = |title: &str| CreateTask {
            board: slug.clone(),
            agent: agent.clone(),
            title: title.to_owned(),
            body: String::new(),
            acceptance: String::new(),
            parent: None,
            blockers: Vec::new(),
            priority: Priority::P2,
            auto: Some(true),
            not_before: None,
            claim: false,
            repo: None,
            weight: None,
            resource_units: None,
            requires: Vec::new(),
            tolerations: Vec::new(),
            conflict_keys: Vec::new(),
            affinity: None,
            preferred_runner: None,
            rank: None,
            rank_top: false,
            before: None,
            after: None,
            origin: None,
            size: None,
            expedited: None,
            wait_for_device: None,
            proposal: None,
        };
        let blocker = ctx
            .client
            .create_task(&make_task("Blocker task"))
            .await
            .unwrap();
        let target = ctx
            .client
            .create_task(&make_task("Target task"))
            .await
            .unwrap();

        // 1. status=blocked with ONLY blocked_reason (no blockers) -> no warning.
        let out = task_update(
            &ctx,
            &target.id,
            TaskChanges {
                status: Some(TaskStatus::Blocked),
                blocked_reason: Some("Waiting for external review".to_owned()),
                ..TaskChanges::default()
            },
        )
        .await
        .unwrap();
        assert!(
            !out.text.contains("both blockers and blocked_reason"),
            "unexpected warning when blockers is empty: {}",
            out.text
        );

        // 2. Adding blockers to an already-blocked task that still has blocked_reason -> warning.
        let out = task_update(
            &ctx,
            &target.id,
            TaskChanges {
                blockers: Some(vec![blocker.id.clone()]),
                ..TaskChanges::default()
            },
        )
        .await
        .unwrap();
        assert!(
            out.text.contains("both blockers and blocked_reason")
                && out.text.contains("status=open")
                && out
                    .text
                    .contains(&format!("task_update {} status=open", target.id)),
            "expected warning when adding blockers alongside blocked_reason: {}",
            out.text
        );

        // 3. Updating an unrelated field (priority) on that task -> no warning.
        let out = task_update(
            &ctx,
            &target.id,
            TaskChanges {
                priority: Some(Priority::P1),
                ..TaskChanges::default()
            },
        )
        .await
        .unwrap();
        assert!(
            !out.text.contains("both blockers and blocked_reason"),
            "unexpected warning when status/blockers/blocked_reason were untouched: {}",
            out.text
        );

        // 4. Moving to status=open (clears blocked_reason, keeps blockers) -> no warning.
        let out = task_update(
            &ctx,
            &target.id,
            TaskChanges {
                status: Some(TaskStatus::Open),
                ..TaskChanges::default()
            },
        )
        .await
        .unwrap();
        assert!(
            !out.text.contains("both blockers and blocked_reason"),
            "unexpected warning when status is open: {}",
            out.text
        );

        // 5. status=blocked with ONLY blockers (no blocked_reason) -> no warning.
        let out = task_update(
            &ctx,
            &target.id,
            TaskChanges {
                status: Some(TaskStatus::Blocked),
                blockers: Some(vec![blocker.id.clone()]),
                ..TaskChanges::default()
            },
        )
        .await
        .unwrap();
        assert!(
            !out.text.contains("both blockers and blocked_reason"),
            "unexpected warning when blocked_reason is absent: {}",
            out.text
        );

        // 6. Setting blocked_reason on a task blocked by blockers -> warning.
        let out = task_update(
            &ctx,
            &target.id,
            TaskChanges {
                blocked_reason: Some("Still waiting on blocker".to_owned()),
                ..TaskChanges::default()
            },
        )
        .await
        .unwrap();
        assert!(
            out.text.contains("both blockers and blocked_reason")
                && out
                    .text
                    .contains("claiming it even after its blockers finish"),
            "expected warning when adding blocked_reason alongside blockers: {}",
            out.text
        );

        // 7. Setting status=blocked + blockers + blocked_reason in one call -> warning.
        let target2 = ctx
            .client
            .create_task(&make_task("Second target"))
            .await
            .unwrap();
        let out = task_update(
            &ctx,
            &target2.id,
            TaskChanges {
                status: Some(TaskStatus::Blocked),
                blockers: Some(vec![blocker.id.clone()]),
                blocked_reason: Some("Blocked on demo-1".to_owned()),
                ..TaskChanges::default()
            },
        )
        .await
        .unwrap();
        assert!(
            out.text.contains("both blockers and blocked_reason")
                && out.text.contains("status=open"),
            "expected warning when setting status=blocked with blockers and blocked_reason: {}",
            out.text
        );

        server_task.abort();
    }

    #[tokio::test]
    async fn claim_and_take_format_handoff_reminder_for_doing_and_resume_hint_for_blocked() {
        let dir = tempfile::tempdir().unwrap();
        let server_db = dir.path().join("board.sqlite");
        let db = board_server::Db::open(&server_db).unwrap();
        let device: DeviceName = "test-mac".parse().unwrap();
        let token = board_server::create_device(&server_db, &device, false).unwrap();
        let srv_cfg = board_server::ServerConfig::new(&server_db);
        let clock = std::sync::Arc::new(board_server::ManualClock::new(
            "2026-12-29T10:00:00Z".parse().unwrap(),
        ));
        let state = board_server::AppState::new(db, &srv_cfg, clock.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server_task = tokio::spawn(async move {
            let _ = axum::serve(listener, board_server::app(state)).await;
        });
        let server_url = format!("http://{addr}");

        let make_ctx = |agent: &str| {
            let config = Config {
                server: Some(server_url.clone()),
                device: Some(device.clone()),
                ..Default::default()
            };
            let id: AgentId = agent.parse().unwrap();
            let client = Client::new(&server_url, token.clone(), Some(id), None).unwrap();
            Ctx {
                home: Home::at(dir.path().join("home")),
                config,
                device: device.clone(),
                client,
                repo: RepoInfo {
                    cwd: dir.path().to_path_buf(),
                    ..RepoInfo::default()
                },
                known: None,
            }
        };

        let ctx_a = make_ctx("antigravity:owner-a");
        let ctx_b = make_ctx("antigravity:owner-b");
        ctx_a.ensure_registered(None).await.unwrap();
        ctx_b.ensure_registered(None).await.unwrap();

        let slug: BoardSlug = "factory".parse().unwrap();
        ctx_a
            .client
            .create_board(&CreateBoard {
                slug: slug.clone(),
                title: "Factory".into(),
                goal: String::new(),
                repos: Vec::new(),
                autopilot: false,
                home_devices: Vec::new(),
                temporary: false,
            })
            .await
            .unwrap();

        let blocked_out = task_add(
            &ctx_a,
            NewTask {
                board: Some(slug.clone()),
                title: "Blocked task to take".into(),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        let blocked_id: TaskId = blocked_out.json["id"].as_str().unwrap().parse().unwrap();
        let doing_out = task_add(
            &ctx_a,
            NewTask {
                board: Some(slug.clone()),
                title: "Doing task to take".into(),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        let doing_id: TaskId = doing_out.json["id"].as_str().unwrap().parse().unwrap();

        // 1. Claiming into `doing` keeps CLAIM_HANDOFF_REMINDER.
        let claimed = task_claim(&ctx_a, &blocked_id, false, None, false)
            .await
            .unwrap();
        assert_eq!(
            claimed.text.trim_end().lines().last(),
            Some(CLAIM_HANDOFF_REMINDER),
            "{}",
            claimed.text
        );
        assert!(!claimed.text.contains("stayed blocked"), "{}", claimed.text);

        // Park the first task in `blocked` with a reason set by owner A, and park a review
        // task with an undone blocker, before claiming the doing task (one task in `doing`
        // per agent).
        task_update(
            &ctx_a,
            &blocked_id,
            TaskChanges {
                status: Some(TaskStatus::Blocked),
                blocked_reason: Some("waiting on external review".into()),
                ..Default::default()
            },
        )
        .await
        .unwrap();

        let blocker_out = task_add(
            &ctx_a,
            NewTask {
                board: Some(slug.clone()),
                title: "Open blocker for review task".into(),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        let blocker_id: TaskId = blocker_out.json["id"].as_str().unwrap().parse().unwrap();
        let review_out = task_add(
            &ctx_a,
            NewTask {
                board: Some(slug),
                title: "Review task held by blocker".into(),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        let review_id: TaskId = review_out.json["id"].as_str().unwrap().parse().unwrap();
        task_claim(&ctx_a, &review_id, false, None, false)
            .await
            .unwrap();
        task_update(
            &ctx_a,
            &review_id,
            TaskChanges {
                status: Some(TaskStatus::Review),
                blockers: Some(vec![blocker_id.clone()]),
                ..Default::default()
            },
        )
        .await
        .unwrap();

        let claimed_doing = task_claim(&ctx_a, &doing_id, false, None, false)
            .await
            .unwrap();
        assert_eq!(
            claimed_doing.text.trim_end().lines().last(),
            Some(CLAIM_HANDOFF_REMINDER),
            "{}",
            claimed_doing.text
        );

        // Advance the server clock past owner staleness so owner B can take both tasks.
        clock.advance(chrono::TimeDelta::seconds(
            (srv_cfg.defaults.owner_stale_after_secs + 60) as i64,
        ));

        // 2. Taking a `blocked` task keeps status=blocked, omits CLAIM_HANDOFF_REMINDER, and
        //    prints the blocked resume/close hint instead.
        let taken_blocked = task_action(&ctx_b, &blocked_id, "take").await.unwrap();
        assert_eq!(
            taken_blocked.json["status"],
            json!("blocked"),
            "{}",
            taken_blocked.json
        );
        assert!(
            !taken_blocked.text.contains(CLAIM_HANDOFF_REMINDER)
                && !taken_blocked.text.contains("stays in doing")
                && !taken_blocked.text.contains("handoff_set"),
            "{}",
            taken_blocked.text
        );
        let expected_hint = blocked_take_hint(&blocked_id);
        assert_eq!(
            taken_blocked.text.trim_end().lines().last(),
            Some(expected_hint.as_str()),
            "{}",
            taken_blocked.text
        );
        assert!(
            taken_blocked
                .text
                .contains(&format!("task_update {blocked_id} status=doing"))
                && taken_blocked
                    .text
                    .contains(&format!("board update {blocked_id} --status doing"))
                && taken_blocked
                    .text
                    .contains(&format!("task_done {blocked_id}"))
                && taken_blocked.text.contains("task_claim"),
            "{}",
            taken_blocked.text
        );

        // 3. Taking a stale `doing` task stays in `doing` and keeps CLAIM_HANDOFF_REMINDER.
        let taken_doing = task_action(&ctx_b, &doing_id, "take").await.unwrap();
        assert_eq!(
            taken_doing.json["status"],
            json!("doing"),
            "{}",
            taken_doing.json
        );
        assert_eq!(
            taken_doing.text.trim_end().lines().last(),
            Some(CLAIM_HANDOFF_REMINDER),
            "{}",
            taken_doing.text
        );
        assert!(
            !taken_doing.text.contains("stayed blocked"),
            "{}",
            taken_doing.text
        );

        // 4. Taking a stale `review` task that still waits on an undone blocker keeps it in
        //    `review` under the taker (even while owner B already holds `doing_id`), omits
        //    CLAIM_HANDOFF_REMINDER, and prints why it stayed.
        let taken_review = task_action(&ctx_b, &review_id, "take").await.unwrap();
        assert_eq!(
            taken_review.json["status"],
            json!("review"),
            "{}",
            taken_review.json
        );
        let held = taken_review.json["claim_held"]
            .as_str()
            .expect("held review take must populate claim_held");
        assert!(
            held.contains(&blocker_id.to_string()) && held.contains("stayed in review"),
            "{held}"
        );
        assert!(
            !taken_review.text.contains(CLAIM_HANDOFF_REMINDER),
            "{}",
            taken_review.text
        );
        let expected_review_hint = review_take_held_hint(&review_id, held);
        assert_eq!(
            taken_review.text.trim_end().lines().last(),
            Some(expected_review_hint.as_str()),
            "{}",
            taken_review.text
        );

        server_task.abort();
    }

    #[tokio::test]
    async fn register_omits_empty_cwd_and_keeps_non_empty_cwd() {
        let dir = tempfile::tempdir().unwrap();
        let server_db = dir.path().join("board.sqlite");
        let db = board_server::Db::open(&server_db).unwrap();
        let device: DeviceName = "test-mac".parse().unwrap();
        let token = board_server::create_device(&server_db, &device, false).unwrap();
        let srv_cfg = board_server::ServerConfig::new(&server_db);
        let clock = std::sync::Arc::new(board_server::ManualClock::new(
            "2026-12-30T17:10:00Z".parse().unwrap(),
        ));
        let state = board_server::AppState::new(db, &srv_cfg, clock);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server_task = tokio::spawn(async move {
            let _ = axum::serve(listener, board_server::app(state)).await;
        });
        let server_url = format!("http://{addr}");

        let make_ctx = |agent: &str, cwd: std::path::PathBuf| {
            let config = Config {
                server: Some(server_url.clone()),
                device: Some(device.clone()),
                ..Default::default()
            };
            let id: AgentId = agent.parse().unwrap();
            let client = Client::new(&server_url, token.clone(), Some(id), None).unwrap();
            Ctx {
                home: Home::at(dir.path().join("home")),
                config,
                device: device.clone(),
                client,
                repo: RepoInfo::detect(&cwd),
                known: None,
            }
        };

        // Empty cwd (e.g. `std::env::current_dir().unwrap_or_default()` from a deleted dir)
        // must omit `cwd` so POST /v1/agents succeeds instead of failing with 400 `cwd is empty`.
        let empty_ctx = make_ctx("antigravity:empty-cwd", std::path::PathBuf::new());
        empty_ctx
            .register(Runtime::Antigravity, Vec::new())
            .await
            .unwrap();
        let registered_empty = empty_ctx
            .client
            .agent_info(empty_ctx.agent().unwrap())
            .await
            .unwrap();
        assert_eq!(registered_empty.cwd, None);

        // `ensure_registered` on an unknown agent with empty cwd follows the same path.
        let ensure_ctx = make_ctx("antigravity:ensure-empty-cwd", std::path::PathBuf::new());
        assert!(ensure_ctx.ensure_registered(None).await.unwrap().is_none());
        let registered_ensure = ensure_ctx
            .ensure_registered(None)
            .await
            .unwrap()
            .expect("agent should be registered");
        assert_eq!(registered_ensure.cwd, None);

        // Non-empty cwd continues to be sent as `Some(...)`.
        let valid_ctx = make_ctx("antigravity:valid-cwd", dir.path().to_path_buf());
        valid_ctx
            .register(Runtime::Antigravity, Vec::new())
            .await
            .unwrap();
        let registered_valid = valid_ctx
            .client
            .agent_info(valid_ctx.agent().unwrap())
            .await
            .unwrap();
        assert_eq!(
            registered_valid.cwd.as_deref(),
            Some(dir.path().to_string_lossy().as_ref())
        );

        server_task.abort();
    }

    #[tokio::test]
    async fn task_add_and_update_accept_minute_precision_not_before_and_round_trip_waits_until() {
        let dir = tempfile::tempdir().unwrap();
        let server_db = dir.path().join("board.sqlite");
        let db = board_server::Db::open(&server_db).unwrap();
        let device: DeviceName = "test-mac".parse().unwrap();
        let token = board_server::create_device(&server_db, &device, true).unwrap();
        let srv_cfg = board_server::ServerConfig::new(&server_db);
        let clock = std::sync::Arc::new(board_server::ManualClock::new(
            "2026-11-14T12:00:00Z".parse().unwrap(),
        ));
        let state = board_server::AppState::new(db, &srv_cfg, clock);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server_task = tokio::spawn(async move {
            let _ = axum::serve(listener, board_server::app(state)).await;
        });
        let server_url = format!("http://{addr}");

        let agent: AgentId = "antigravity:test-nb".parse().unwrap();
        let client = Client::new(&server_url, token, Some(agent), None).unwrap();
        let config = Config {
            server: Some(server_url),
            device: Some(device.clone()),
            ..Config::default()
        };
        let ctx = Ctx {
            home: Home::at(dir.path().join("home")),
            config,
            device,
            client,
            repo: RepoInfo {
                cwd: dir.path().to_path_buf(),
                ..RepoInfo::default()
            },
            known: None,
        };
        ctx.ensure_registered(None).await.unwrap();

        let slug: BoardSlug = "demo".parse().unwrap();
        ctx.client
            .create_board(&CreateBoard {
                slug: slug.clone(),
                title: "Demo".to_owned(),
                goal: String::new(),
                repos: Vec::new(),
                autopilot: true,
                home_devices: Vec::new(),
                temporary: false,
            })
            .await
            .unwrap();

        // 1. task_add accepts "2026-11-15T01:00Z" and stores 2026-11-15T01:00:00Z.
        let added = task_add(
            &ctx,
            NewTask {
                board: Some(slug.clone()),
                title: "Minute precision add".to_owned(),
                not_before: parse_not_before(Some("2026-11-15T01:00Z"))
                    .unwrap()
                    .flatten(),
                ..NewTask::default()
            },
        )
        .await
        .unwrap();
        let added_task: Task = serde_json::from_value(added.json).unwrap();
        let want_2026: Timestamp = "2026-11-15T01:00:00Z".parse().unwrap();
        assert_eq!(added_task.not_before, Some(want_2026));
        assert_eq!(
            ctx.client
                .task(&added_task.id)
                .await
                .unwrap()
                .task
                .not_before,
            Some(want_2026)
        );

        // 2. task_update accepts "2099-11-15T01:00Z", renders "waits until 2099-11-15 01:00Z",
        //    and feeding that exact printed string back through parse_not_before round-trips.
        let updated = task_update(
            &ctx,
            &added_task.id,
            TaskChanges {
                not_before: parse_not_before(Some("2099-11-15T01:00Z")).unwrap(),
                ..TaskChanges::default()
            },
        )
        .await
        .unwrap();
        let want_2099: Timestamp = "2099-11-15T01:00:00Z".parse().unwrap();
        let updated_task: Task = serde_json::from_value(updated.json).unwrap();
        assert_eq!(updated_task.not_before, Some(want_2099));
        let printed_until = updated
            .text
            .split("waits until ")
            .nth(1)
            .expect("rendered task line should contain `waits until <time>`")
            .lines()
            .next()
            .unwrap()
            .trim();
        assert_eq!(printed_until, "2099-11-15 01:00Z");

        let round_tripped = task_update(
            &ctx,
            &added_task.id,
            TaskChanges {
                not_before: parse_not_before(Some(printed_until)).unwrap(),
                ..TaskChanges::default()
            },
        )
        .await
        .unwrap();
        let round_tripped_task: Task = serde_json::from_value(round_tripped.json).unwrap();
        assert_eq!(round_tripped_task.not_before, Some(want_2099));
        assert_eq!(
            ctx.client
                .task(&added_task.id)
                .await
                .unwrap()
                .task
                .not_before,
            Some(want_2099)
        );
        assert!(
            round_tripped.text.contains("waits until 2099-11-15 01:00Z"),
            "{}",
            round_tripped.text
        );

        server_task.abort();
    }

    fn test_board(slug: &str, status: BoardStatus, repos: &[&str]) -> Board {
        let ts: Timestamp = "2026-11-01T00:00:00Z".parse().unwrap();
        Board {
            slug: slug.parse().unwrap(),
            title: slug.to_owned(),
            goal: String::new(),
            status,
            temporary: false,
            repos: repos.iter().map(|r| (*r).to_owned()).collect(),
            autopilot: false,
            parallel_tasks: 1,
            parallel_tasks_until: None,
            parallel_tasks_prev: None,
            usage_stop_at: board_proto::USAGE_STOP_AT_DEFAULT,
            usage_stop_at_until: None,
            usage_stop_at_prev: None,
            reserve_exempt: false,
            verdict_judges: true,
            goal_review_every_secs: None,
            kind: BoardKind::Project,
            curate_every_secs: None,
            deploy_mode: board_proto::DeployMode::Auto,
            requires: Vec::new(),
            coordinator: None,
            dispatch: Default::default(),
            home_devices: Vec::new(),
            counts: board_proto::StatusCounts::default(),
            open_asks: 0,
            paused_at: None,
            created_at: ts,
            updated_at: ts,
        }
    }

    #[test]
    fn no_board_for_repo_error_lists_active_boards_and_no_remote_hint() {
        let boards = vec![
            test_board(
                "research-factory",
                BoardStatus::Active,
                &["github.com/acme/research-factory", "local://notes"],
            ),
            test_board("paused-proj", BoardStatus::Paused, &["github.com/acme/old"]),
            test_board("closed-proj", BoardStatus::Closed, &["github.com/acme/end"]),
            test_board("agent-board", BoardStatus::Active, &["github.com/acme/ab"]),
            test_board("feedback", BoardStatus::Active, &[]),
        ];

        // Origin-less checkout (`local://<name>` not listed on any active board).
        let local_err = no_board_for_repo_error(Some("local://masters"), &boards);
        assert_eq!(
            local_err,
            "no board for this repo (local://masters, no git remote): a repo with no remote must \
             pass `board` (or add `local://masters` to a board's repos)\n\
             active boards:\n  \
             agent-board: github.com/acme/ab\n  \
             feedback: (no repos)\n  \
             research-factory: github.com/acme/research-factory, local://notes"
        );
        assert!(!local_err.contains("paused-proj"), "{local_err}");
        assert!(!local_err.contains("closed-proj"), "{local_err}");

        // Directory with no repo key at all (e.g. outside git or unparseable folder name).
        let none_err = no_board_for_repo_error(None, &boards);
        assert!(
            none_err.starts_with(
                "no board for this repo: a repo with no remote must pass `board`\nactive boards:"
            ),
            "{none_err}"
        );
        assert!(none_err.contains("agent-board: github.com/acme/ab"));
        assert!(none_err.contains("feedback: (no repos)"));

        // Checkout with an origin remote not covered by any active board.
        let remote_err = no_board_for_repo_error(Some("github.com/acme/other"), &boards);
        assert!(
            remote_err.starts_with(
                "no board for this repo (github.com/acme/other): pass `board`\nactive boards:"
            ),
            "{remote_err}"
        );
        assert!(
            remote_err
                .contains("research-factory: github.com/acme/research-factory, local://notes")
        );

        // When no active boards exist at all, say so without a dangling header.
        let inactive_only = vec![test_board(
            "paused-proj",
            BoardStatus::Paused,
            &["github.com/acme/old"],
        )];
        let empty_err = no_board_for_repo_error(None, &inactive_only);
        assert_eq!(
            empty_err,
            "no board for this repo: a repo with no remote must pass `board`; no active boards \
             exist (see `board boards`)"
        );
    }
}
