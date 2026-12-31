use std::fmt;
use std::str::FromStr;

use serde::{Deserialize, Serialize};

/// A rejected identifier, with the reason.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InvalidId {
    pub kind: &'static str,
    pub value: String,
    pub reason: &'static str,
}

impl fmt::Display for InvalidId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "invalid {} {:?}: {}", self.kind, self.value, self.reason)
    }
}

impl std::error::Error for InvalidId {}

macro_rules! string_id {
    ($(#[$doc:meta])* $name:ident, $kind:literal, $check:path) => {
        $(#[$doc])*
        #[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
        #[serde(try_from = "String", into = "String")]
        pub struct $name(String);

        impl $name {
            pub fn as_str(&self) -> &str {
                &self.0
            }
        }

        impl TryFrom<String> for $name {
            type Error = InvalidId;

            fn try_from(value: String) -> Result<Self, InvalidId> {
                match $check(&value) {
                    Ok(()) => Ok(Self(value)),
                    Err(reason) => Err(InvalidId { kind: $kind, value, reason }),
                }
            }
        }

        impl FromStr for $name {
            type Err = InvalidId;

            fn from_str(value: &str) -> Result<Self, InvalidId> {
                Self::try_from(value.to_owned())
            }
        }

        impl From<$name> for String {
            fn from(id: $name) -> String {
                id.0
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str(&self.0)
            }
        }
    };
}

string_id!(
    /// A board's slug: 1–40 characters of `a-z`, `0-9` and `-`, starting with a letter or
    /// digit. Example: `factory`.
    BoardSlug,
    "board slug",
    check_slug
);

string_id!(
    /// A task id: `<board slug>-<number>`, for example `factory-12`. Numbers start at 1 per
    /// board and are never reused.
    TaskId,
    "task id",
    check_task_id
);

string_id!(
    /// An agent (thread) id: `<source>:<native id>`. Known sources accepted by the server are
    /// `t3` (a T3 Code thread), `orca` (an Orca interactive agent session), `claude` (a
    /// standalone Claude Code session), `codex` (a standalone Codex session), `opencode` (an
    /// OpenCode session), `antigravity` (an Antigravity session), `acp` (an ACP harness
    /// session), `pi` (a Pi harness session), `herder` (a Herder harness session), `dispatch`
    /// (a device daemon that dispatches a board's work, named after its device:
    /// `dispatch:<device name>`), and `script` (a deterministic non-LLM script or scheduled job,
    /// such as `script:config-sync`). For `/v1` forward compatibility, deserialization accepts
    /// any lowercase source (`a-z` followed by `a-z`, `0-9`, `-`, `_`, 1–40 chars) and maps
    /// unrecognized sources to [`AgentSource::Unknown`]; the server enforces known sources at
    /// every API boundary via [`AgentId::check_known_source`]. The native id is 1–256
    /// characters of `A-Z a-z 0-9 . _ - : %`; a `dispatch` one is a [`DeviceName`].
    AgentId,
    "agent id",
    check_agent_id
);

string_id!(
    /// A device name: 1–40 characters of `a-z`, `0-9` and `-`. Example: `mac-air`.
    DeviceName,
    "device name",
    check_slug
);

string_id!(
    /// A run identifier: 1–64 characters of `a-z`, `0-9`, `-` and `_`, starting with a
    /// letter or digit. Example: `run-0193a8b4c5d6e7f8`.
    RunId,
    "run id",
    check_run_id
);

/// Human-readable list of [`AgentSource`] wire prefixes accepted at server API boundaries.
pub const KNOWN_AGENT_SOURCES: &str =
    "t3, orca, claude, codex, opencode, antigravity, acp, pi, herder, dispatch or script";

/// Where an agent id comes from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AgentSource {
    T3,
    Orca,
    Claude,
    Codex,
    Opencode,
    Antigravity,
    Acp,
    Pi,
    Herder,
    /// A device daemon dispatching a board's work (`docs/API.md`, "Daemon dispatch").
    Dispatch,
    /// A deterministic non-LLM script or scheduled/cron job (`script:<name>`).
    Script,
    /// A source added by a newer server that this build does not recognize yet.
    Unknown,
}

impl AgentSource {
    /// Wire source prefix before `:` in an [`AgentId`].
    pub fn as_str(self) -> &'static str {
        match self {
            Self::T3 => "t3",
            Self::Orca => "orca",
            Self::Claude => "claude",
            Self::Codex => "codex",
            Self::Opencode => "opencode",
            Self::Antigravity => "antigravity",
            Self::Acp => "acp",
            Self::Pi => "pi",
            Self::Herder => "herder",
            Self::Dispatch => "dispatch",
            Self::Script => "script",
            Self::Unknown => "unknown",
        }
    }

    /// True for interactive LLM session sources that track an `origin = 'interactive'` run
    /// and local relay resource-ledger capacity; false for non-LLM sources (`dispatch:<device>`
    /// and `script:<name>`) and unrecognized future sources.
    pub fn tracks_interactive_run(self) -> bool {
        !matches!(self, Self::Dispatch | Self::Script | Self::Unknown)
    }
}

/// Who initiates a request that accepts either a registered agent (`<source>:<native id>`)
/// or the literal `"user"` (authenticated user sessions without `X-Board-Agent`, such as the
/// browser Tailscale user on `PATCH /v1/tasks/{id}` and `POST /v1/boards/{slug}/rank`).
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub enum RequestActor {
    /// A registered agent (`<source>:<native id>`).
    Agent(AgentId),
    /// The human user acting directly without an agent id.
    User,
}

impl RequestActor {
    pub fn as_str(&self) -> &str {
        match self {
            Self::Agent(id) => id.as_str(),
            Self::User => "user",
        }
    }

    pub fn as_agent(&self) -> Option<&AgentId> {
        match self {
            Self::Agent(id) => Some(id),
            Self::User => None,
        }
    }
}

impl From<AgentId> for RequestActor {
    fn from(id: AgentId) -> Self {
        Self::Agent(id)
    }
}

impl TryFrom<String> for RequestActor {
    type Error = InvalidId;

    fn try_from(value: String) -> Result<Self, InvalidId> {
        if value == "user" {
            Ok(Self::User)
        } else {
            let id = AgentId::try_from(value)?;
            id.check_known_source()?;
            Ok(Self::Agent(id))
        }
    }
}

impl FromStr for RequestActor {
    type Err = InvalidId;

    fn from_str(value: &str) -> Result<Self, InvalidId> {
        Self::try_from(value.to_owned())
    }
}

impl From<RequestActor> for String {
    fn from(actor: RequestActor) -> String {
        match actor {
            RequestActor::Agent(id) => id.into(),
            RequestActor::User => "user".to_owned(),
        }
    }
}

impl fmt::Display for RequestActor {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl AgentId {
    /// Wire source prefix before `:` (preserved verbatim even when [`Self::source`] is
    /// [`AgentSource::Unknown`]).
    pub fn source_str(&self) -> &str {
        self.0.split_once(':').map_or("", |(source, _)| source)
    }

    pub fn source(&self) -> AgentSource {
        match self.source_str() {
            "t3" => AgentSource::T3,
            "orca" => AgentSource::Orca,
            "claude" => AgentSource::Claude,
            "codex" => AgentSource::Codex,
            "dispatch" => AgentSource::Dispatch,
            "opencode" => AgentSource::Opencode,
            "antigravity" => AgentSource::Antigravity,
            "acp" => AgentSource::Acp,
            "pi" => AgentSource::Pi,
            "herder" => AgentSource::Herder,
            "script" => AgentSource::Script,
            _ => AgentSource::Unknown,
        }
    }

    /// True when this id uses a source recognized by this build (not [`AgentSource::Unknown`]).
    pub fn has_known_source(&self) -> bool {
        self.source() != AgentSource::Unknown
    }

    /// Enforces that this id uses a recognized [`AgentSource`] (server API boundary check).
    pub fn check_known_source(&self) -> Result<(), InvalidId> {
        if self.has_known_source() {
            Ok(())
        } else {
            Err(InvalidId {
                kind: "agent id",
                value: self.0.clone(),
                reason: "source must be t3, orca, claude, codex, opencode, antigravity, acp, pi, herder, dispatch or script",
            })
        }
    }

    pub fn native(&self) -> &str {
        self.0.split_once(':').map_or("", |(_, native)| native)
    }

    /// The dispatch agent of `device`: `dispatch:<device>`.
    pub fn dispatch(device: &DeviceName) -> Self {
        Self(format!("dispatch:{device}"))
    }

    /// The device a dispatch agent is named after; `None` for other sources.
    pub fn dispatch_device(&self) -> Option<DeviceName> {
        (self.source() == AgentSource::Dispatch).then(|| DeviceName(self.native().to_owned()))
    }
}

impl TaskId {
    pub fn new(board: &BoardSlug, number: u64) -> Self {
        Self(format!("{board}-{number}"))
    }

    pub fn board(&self) -> BoardSlug {
        let (board, _) = self
            .0
            .rsplit_once('-')
            .expect("validated task id has a dash");
        BoardSlug(board.to_owned())
    }

    pub fn number(&self) -> u64 {
        let (_, number) = self
            .0
            .rsplit_once('-')
            .expect("validated task id has a dash");
        number.parse().expect("validated task id ends in a number")
    }
}

fn check_slug(value: &str) -> Result<(), &'static str> {
    let bytes = value.as_bytes();
    if bytes.is_empty() || bytes.len() > 40 {
        return Err("must be 1-40 characters");
    }
    if !bytes
        .iter()
        .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || *b == b'-')
    {
        return Err("only a-z, 0-9 and - are allowed");
    }
    if bytes[0] == b'-' {
        return Err("must start with a letter or digit");
    }
    Ok(())
}

fn check_run_id(value: &str) -> Result<(), &'static str> {
    let bytes = value.as_bytes();
    if bytes.is_empty() || bytes.len() > 64 {
        return Err("must be 1-64 characters");
    }
    if !bytes
        .iter()
        .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || *b == b'-' || *b == b'_')
    {
        return Err("only a-z, 0-9, - and _ are allowed");
    }
    if !bytes[0].is_ascii_lowercase() && !bytes[0].is_ascii_digit() {
        return Err("must start with a letter or digit");
    }
    Ok(())
}

fn check_task_id(value: &str) -> Result<(), &'static str> {
    let (board, number) = value.rsplit_once('-').ok_or("must be <board>-<number>")?;
    check_slug(board)?;
    if number.is_empty() || !number.bytes().all(|b| b.is_ascii_digit()) || number.starts_with('0') {
        return Err("must end in a number without leading zeros");
    }
    number
        .parse::<u64>()
        .map(|_| ())
        .map_err(|_| "number is too large")
}

fn check_agent_source_syntax(source: &str) -> Result<(), &'static str> {
    let bytes = source.as_bytes();
    if bytes.is_empty() || bytes.len() > 40 {
        return Err("source must be 1-40 characters");
    }
    if !bytes[0].is_ascii_lowercase() {
        return Err("source must start with a lowercase letter (a-z)");
    }
    if !bytes
        .iter()
        .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'-' | b'_'))
    {
        return Err("source allows only a-z, 0-9, - and _");
    }
    Ok(())
}

fn check_agent_id(value: &str) -> Result<(), &'static str> {
    let (source, native) = value
        .split_once(':')
        .ok_or("must be <source>:<native id>")?;
    check_agent_source_syntax(source)?;
    if source == "dispatch" {
        return check_slug(native)
            .map_err(|_| "a dispatch agent is dispatch:<device name> (a-z, 0-9 and -)");
    }
    if native.is_empty() || native.len() > 256 {
        return Err("native id must be 1-256 characters");
    }
    let allowed =
        |b: u8| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-' | b':' | b'%');
    if !native.bytes().all(allowed) {
        return Err("native id allows only A-Z a-z 0-9 . _ - : %");
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn task_ids_round_trip_and_split() {
        let id: TaskId = "agent-board-12".parse().unwrap();
        assert_eq!(id.board().as_str(), "agent-board");
        assert_eq!(id.number(), 12);
        assert_eq!(
            TaskId::new(&"factory".parse().unwrap(), 3).as_str(),
            "factory-3"
        );
    }

    #[test]
    fn malformed_ids_are_rejected() {
        for bad in [
            "factory",
            "factory-",
            "factory-01",
            "-1",
            "Factory-1",
            "factory-x",
        ] {
            assert!(bad.parse::<TaskId>().is_err(), "{bad}");
        }
        for bad in ["", "-a", "a b", "A", &"a".repeat(41)] {
            assert!(bad.parse::<BoardSlug>().is_err(), "{bad}");
        }
        let long_source = format!("{}:1", "a".repeat(41));
        for bad in [
            "t3",
            "t3:",
            ":1",
            "GPT:1",
            "T3:1",
            "12:30",
            "-a:1",
            "_a:1",
            "a b:1",
            "a/b:1",
            long_source.as_str(),
            "t3:a b",
            "t3:<x>",
        ] {
            assert!(bad.parse::<AgentId>().is_err(), "{bad}");
        }
    }

    #[test]
    fn unknown_lowercase_agent_sources_parse_as_unknown_and_fail_known_check() {
        for (raw, expected_source_str, expected_native) in [
            ("gpt:1", "gpt", "1"),
            ("future:abc-123", "future", "abc-123"),
            ("kilo-code:sess_1", "kilo-code", "sess_1"),
            ("my_harness:thread%3A1", "my_harness", "thread%3A1"),
        ] {
            let id: AgentId = serde_json::from_str(&format!("\"{raw}\"")).unwrap();
            assert_eq!(id.as_str(), raw);
            assert_eq!(id.source_str(), expected_source_str);
            assert_eq!(id.source(), AgentSource::Unknown);
            assert_eq!(id.source().as_str(), "unknown");
            assert_eq!(id.native(), expected_native);
            assert!(!id.has_known_source());
            assert!(!id.source().tracks_interactive_run());
            assert_eq!(id.dispatch_device(), None);
            assert_eq!(serde_json::to_string(&id).unwrap(), format!("\"{raw}\""));
            let err = id.check_known_source().unwrap_err();
            assert_eq!(err.kind, "agent id");
            assert_eq!(err.value, raw);
            assert!(err.reason.contains("t3"));
        }

        // Known `codex` still decodes as `AgentSource::Codex` (not `Unknown`).
        let codex: AgentId = "codex:sess-1".parse().unwrap();
        assert_eq!(codex.source(), AgentSource::Codex);
        assert!(codex.has_known_source());
        assert!(codex.check_known_source().is_ok());
    }

    #[test]
    fn agent_ids_accept_t3_child_thread_ids() {
        let id: AgentId = "t3:thread:delegated-task:command%3Amcp%3A47f9"
            .parse()
            .unwrap();
        assert_eq!(id.source(), AgentSource::T3);
        assert_eq!(id.native(), "thread:delegated-task:command%3Amcp%3A47f9");
    }

    #[test]
    fn opencode_agent_ids_have_their_own_source() {
        let id: AgentId = "opencode:ses_abc123".parse().unwrap();
        assert_eq!(id.source(), AgentSource::Opencode);
        assert_eq!(id.native(), "ses_abc123");
    }

    #[test]
    fn antigravity_agent_ids_have_their_own_source() {
        let id: AgentId = "antigravity:conv-123".parse().unwrap();
        assert_eq!(id.source(), AgentSource::Antigravity);
        assert_eq!(id.source().as_str(), "antigravity");
        assert_eq!(id.native(), "conv-123");
        assert!(id.source().tracks_interactive_run());
    }

    #[test]
    fn non_t3_harness_agent_ids_parse_and_round_trip() {
        for (raw, expected_source, expected_prefix, expected_native) in [
            ("acp:run-123", AgentSource::Acp, "acp", "run-123"),
            ("pi:sess_42", AgentSource::Pi, "pi", "sess_42"),
            (
                "opencode:ses_abc",
                AgentSource::Opencode,
                "opencode",
                "ses_abc",
            ),
            ("herder:worker-7", AgentSource::Herder, "herder", "worker-7"),
            (
                "orca:3540ecf3-47c3-4876-b825-81bf5d6b3595",
                AgentSource::Orca,
                "orca",
                "3540ecf3-47c3-4876-b825-81bf5d6b3595",
            ),
        ] {
            let id: AgentId = raw.parse().unwrap();
            assert_eq!(id.source(), expected_source, "{raw}");
            assert_eq!(id.source().as_str(), expected_prefix, "{raw}");
            assert_eq!(id.native(), expected_native, "{raw}");
            assert!(id.source().tracks_interactive_run(), "{raw}");
            assert_eq!(id.dispatch_device(), None, "{raw}");
        }
        for bad in [
            "acp:",
            "pi:",
            "herder:",
            "orca:",
            "pi:a b",
            "herder:a/b",
            "orca:a b",
        ] {
            assert!(bad.parse::<AgentId>().is_err(), "{bad}");
        }
    }

    #[test]
    fn script_agent_ids_are_non_llm_and_skip_interactive_runs() {
        for raw in [
            "script:config-sync",
            "script:factory-friction-laptop-a",
            "script:factory-weekly-review",
            "script:job_1.v2:host",
        ] {
            let id: AgentId = raw.parse().unwrap();
            assert_eq!(id.source(), AgentSource::Script, "{raw}");
            assert_eq!(id.dispatch_device(), None, "{raw}");
            assert!(!id.source().tracks_interactive_run(), "{raw}");
        }
        assert!(!AgentSource::Dispatch.tracks_interactive_run());
        assert!(AgentSource::T3.tracks_interactive_run());
        assert!(AgentSource::Claude.tracks_interactive_run());
        assert!(AgentSource::Codex.tracks_interactive_run());
        assert!(AgentSource::Opencode.tracks_interactive_run());
        for bad in ["script:", "script:a b", "script:a/b"] {
            assert!(bad.parse::<AgentId>().is_err(), "{bad}");
        }
        let unknown_cron: AgentId = "cron:job".parse().unwrap();
        assert_eq!(unknown_cron.source(), AgentSource::Unknown);
        assert!(unknown_cron.check_known_source().is_err());
    }

    #[test]
    fn dispatch_agents_are_named_after_their_device() {
        let device: DeviceName = "mac-pro".parse().unwrap();
        let id = AgentId::dispatch(&device);
        assert_eq!(id.as_str(), "dispatch:mac-pro");
        assert_eq!(id.source(), AgentSource::Dispatch);
        assert_eq!(id.dispatch_device(), Some(device));
        assert_eq!("dispatch:mac-pro".parse::<AgentId>().unwrap(), id);
        let t3: AgentId = "t3:abc".parse().unwrap();
        assert_eq!(t3.dispatch_device(), None);
        for bad in ["dispatch:", "dispatch:Mac", "dispatch:a:b", "dispatch:-a"] {
            assert!(bad.parse::<AgentId>().is_err(), "{bad}");
        }
    }

    #[test]
    fn deserializing_validates() {
        assert!(serde_json::from_str::<TaskId>("\"factory-0\"").is_err());
        let id: AgentId = serde_json::from_str("\"claude:abc-123\"").unwrap();
        assert_eq!(serde_json::to_string(&id).unwrap(), "\"claude:abc-123\"");
    }

    #[test]
    fn run_ids_validate_format() {
        for good in ["run-0193a8b4c5d6e7f8", "r1", "0_abc-def"] {
            assert!(good.parse::<RunId>().is_ok(), "{good}");
        }
        for bad in [
            "",
            "-run",
            "_run",
            "Run-1",
            "run 1",
            "run:1",
            &"a".repeat(65),
        ] {
            assert!(bad.parse::<RunId>().is_err(), "{bad}");
        }
    }

    #[test]
    fn request_actor_accepts_user_and_agent_ids_and_rejects_invalid() {
        let user: RequestActor = serde_json::from_str("\"user\"").unwrap();
        assert_eq!(user, RequestActor::User);
        assert_eq!(user.as_str(), "user");
        assert_eq!(user.as_agent(), None);
        assert_eq!(serde_json::to_string(&user).unwrap(), "\"user\"");

        let agent_id: AgentId = "t3:abc".parse().unwrap();
        let actor: RequestActor = serde_json::from_str("\"t3:abc\"").unwrap();
        assert_eq!(actor, RequestActor::from(agent_id.clone()));
        assert_eq!(actor.as_str(), "t3:abc");
        assert_eq!(actor.as_agent(), Some(&agent_id));
        assert_eq!(serde_json::to_string(&actor).unwrap(), "\"t3:abc\"");

        for bad in ["", "User", "server", "gpt:1", "t3:"] {
            assert!(bad.parse::<RequestActor>().is_err(), "{bad}");
        }
    }
}
