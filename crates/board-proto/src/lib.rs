//! Wire types shared by the agent-board server and its clients.
//!
//! Every request and response body of the HTTP API (`docs/API.md`) is a type in this crate,
//! serialized as JSON with `snake_case` field names and enum values. Identifier types
//! validate their format when deserialized, so a value of one of them is well formed.

mod api;
mod health;
mod ids;
mod limits;
mod model;
mod redact;
mod repo;
mod secret;

pub use api::*;
pub use health::*;
pub use ids::*;
pub use limits::*;
pub use model::*;
pub use redact::{redact_secrets, redact_tail};
pub use repo::{
    LOCAL_REPO_PREFIX, REPO_KEY_MAX, canonicalize_task_repo, infer_task_repo, is_local_repo_key,
    lease_repos_from_history, local_repo_key, normalize_remote_repo, normalize_repo,
    normalize_task_repo_input, resolve_task_repo,
};
pub use secret::*;

/// Version prefix of every API path.
pub const API_PREFIX: &str = "/v1";

/// Header carrying the calling agent's id on agent requests.
pub const AGENT_HEADER: &str = "x-board-agent";

/// The version of this build: the workspace version.
pub const VERSION: &str = env!("CARGO_PKG_VERSION");

/// Response header with the server's [`VERSION`], on every answer.
pub const VERSION_HEADER: &str = "x-board-version";

/// Response header with the commit the server was built from (12 hex digits or `unknown`),
/// on every answer.
pub const COMMIT_HEADER: &str = "x-board-commit";

/// Response header with the server build's order stamp, on every answer: its commit's
/// committer time in seconds since the Unix epoch, or `unknown`. A newer build has a higher
/// stamp. Servers before it do not send it.
pub const BUILT_HEADER: &str = "x-board-built";

/// Response header advertising the server's supported protocol and capability features
/// (comma-separated tokens), on every answer.
pub const FEATURES_HEADER: &str = "x-board-features";

/// Protocol/capability feature tokens advertised by this build of the board server.
pub const SERVER_FEATURES: &str = "v1-json,sse-v1,device-caps-v1,usage-buckets-v1,runs-v1,dispatch-claim-v1,scheduler-telemetry-v1,run-events-v1,scheduler-autotune-v1,device-rpc-v1,health-schedules-v1,secrets-v1";

/// Device capability tag opting a runner into on-demand git cloning. Only honored by pull
/// dispatch when paired with [`GIT_CLONE_ON_DEMAND_FEATURE`] in `device.protocol_features`.
pub const GIT_CLONE_CAPABILITY: &str = "git:cloneable";

/// Device protocol feature proving the daemon implements on-demand repository cloning for
/// repositories absent from `device.repos`.
pub const GIT_CLONE_ON_DEMAND_FEATURE: &str = "git-clone-on-demand-v1";

/// Prefix for per-device identity capability tags (`device:<name>`).
pub const DEVICE_CAPABILITY_PREFIX: &str = "device:";

/// Canonical capability tag identifying a specific device (`device:<name>`).
pub fn device_capability(device: &DeviceName) -> String {
    format!("{DEVICE_CAPABILITY_PREFIX}{device}")
}

/// Whether a device named `device` with advertised `capabilities` satisfies capability
/// predicate `required`.
///
/// Predicates starting with `device:` are matched strictly against `device.as_str()`, so a
/// device always satisfies `device:<self>` (even before a daemon upgrade) and can never spoof
/// another device's `device:<other>` capability.
pub fn device_has_capability(device: &DeviceName, capabilities: &[String], required: &str) -> bool {
    if let Some(target) = required.strip_prefix(DEVICE_CAPABILITY_PREFIX) {
        return target == device.as_str();
    }
    capabilities.iter().any(|c| c == required)
}

/// Combines board-level and task-level capability requirements into a deduplicated list,
/// preserving board requirements first followed by any additional task requirements.
pub fn merge_requires(board_requires: &[String], task_requires: &[String]) -> Vec<String> {
    let mut out = Vec::with_capacity(board_requires.len() + task_requires.len());
    for cap in board_requires.iter().chain(task_requires.iter()) {
        if !out.contains(cap) {
            out.push(cap.clone());
        }
    }
    out
}

/// Non-LLM deterministic runner identifier used for merge, housekeeping, and default command
/// runs.
pub const DETERMINISTIC_RUNNER: &str = "deterministic";

/// Capability tag prefix for per-runner overrides (`runner:<name>:llm`,
/// `runner:<name>:resumable`, `runner:<name>:oneshot`).
pub const RUNNER_CAPABILITY_PREFIX: &str = "runner:";

/// Capability classification of a device runner.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RunnerCapabilities {
    /// Whether this runner executes LLM agent runs (`Worker`, `Review`, `Verdict`, `Triage`,
    /// `Goal`, `Curate`).
    pub llm: bool,
    /// Whether a finished managed run on this runner leaves a resumable interactive thread
    /// alive (`AgentState::Idle`) instead of terminating permanently (`AgentState::Ended`).
    pub resumable: bool,
}

fn has_runner_capability(capabilities: &[String], runner: &str, flag: &str) -> bool {
    capabilities.iter().any(|cap| {
        cap.strip_prefix(RUNNER_CAPABILITY_PREFIX)
            .and_then(|rest| rest.strip_prefix(runner))
            .and_then(|rest| rest.strip_prefix(':'))
            == Some(flag)
    })
}

/// Classifies `runner` using built-in harness defaults plus optional `runner:<name>:*`
/// capability tags advertised by the device:
/// - `"deterministic"` is never an LLM runner and never resumable.
/// - `"t3"` is an LLM runner and resumable by default (unless `runner:t3:oneshot` is set).
/// - Known non-T3 LLM harnesses (`"acp"`, `"pi"`, `"opencode"`, `"herder"`, `"claude"`,
///   `"codex"`, `"antigravity"`) are LLM runners and non-resumable by default (resumable only
///   when `runner:<name>:resumable` is advertised).
/// - Any other runner is non-LLM and non-resumable unless the device advertises
///   `runner:<name>:llm` / `runner:<name>:resumable`.
pub fn runner_capabilities(runner: &str, device_capabilities: &[String]) -> RunnerCapabilities {
    if runner == DETERMINISTIC_RUNNER {
        return RunnerCapabilities {
            llm: false,
            resumable: false,
        };
    }
    let known_llm = matches!(
        runner,
        "t3" | "acp" | "pi" | "opencode" | "herder" | "claude" | "codex" | "antigravity"
    );
    let llm = known_llm || has_runner_capability(device_capabilities, runner, "llm");
    let resumable = if runner == "t3" {
        !has_runner_capability(device_capabilities, runner, "oneshot")
    } else {
        has_runner_capability(device_capabilities, runner, "resumable")
    };
    RunnerCapabilities { llm, resumable }
}

/// Returns `true` when `runner` can execute managed LLM runs on a device advertising
/// `device_capabilities`.
pub fn is_llm_runner(runner: &str, device_capabilities: &[String]) -> bool {
    runner_capabilities(runner, device_capabilities).llm
}

/// Returns `true` when a finished managed run on `runner` leaves a resumable thread alive
/// (`AgentState::Idle`) rather than terminating permanently (`AgentState::Ended`).
pub fn is_resumable_runner(runner: &str, device_capabilities: &[String]) -> bool {
    runner_capabilities(runner, device_capabilities).resumable
}

/// Extracts registered fleet devices explicitly targeted by `after merge:` check lines
/// (for example `laptop-pro`, `laptop-air`, `device:laptop-pro`, or unique
/// trailing-segment aliases such as `Pro` / `Air` / `MacBook Pro` / `MacBook Air`).
///
/// Pure and deterministic so both `board-server` pull dispatch and `board` legacy dispatch
/// defer device-targeted after-merge reviews while a required device heartbeat is offline or
/// asleep without spawning a doomed LLM review.
pub fn targeted_devices_in_checks(checks: &[&str], devices: &[DeviceName]) -> Vec<DeviceName> {
    if checks.is_empty() || devices.is_empty() {
        return Vec::new();
    }

    // Build unique trailing hyphen-segment aliases (e.g. `laptop-pro` -> `pro`,
    // `laptop-air` -> `air`), excluding segments shorter than 3 chars, generic words,
    // segments colliding with another device's full name, or ambiguous shared segments.
    const GENERIC_ALIASES: &[&str] = &[
        "all", "any", "api", "app", "bot", "box", "cli", "dev", "git", "host", "mac", "main",
        "new", "node", "old", "one", "ops", "prod", "run", "ssh", "test", "two", "vps", "web",
    ];
    let mut alias_counts: std::collections::BTreeMap<String, (usize, usize)> =
        std::collections::BTreeMap::new();
    for (idx, dev) in devices.iter().enumerate() {
        if let Some((_, tail)) = dev.as_str().rsplit_once('-') {
            let tail_lower = tail.to_ascii_lowercase();
            if tail_lower.len() >= 3
                && !GENERIC_ALIASES.contains(&tail_lower.as_str())
                && !devices
                    .iter()
                    .any(|other| other.as_str().eq_ignore_ascii_case(&tail_lower))
            {
                alias_counts
                    .entry(tail_lower)
                    .and_modify(|(count, _)| *count += 1)
                    .or_insert((1, idx));
            }
        }
    }
    let unique_aliases: Vec<(String, &DeviceName)> = alias_counts
        .into_iter()
        .filter_map(|(alias, (count, idx))| (count == 1).then_some((alias, &devices[idx])))
        .collect();

    fn is_cue_word(lower: &str) -> bool {
        matches!(
            lower,
            "on" | "ssh"
                | "host"
                | "hosts"
                | "device"
                | "devices"
                | "machine"
                | "machines"
                | "mac"
                | "macs"
                | "macbook"
                | "both"
                | "target"
                | "targeting"
                | "via"
                | "from"
                | "to"
                | "for"
        )
    }

    fn is_connector_word(lower: &str) -> bool {
        matches!(lower, "and" | "or" | "the" | "both")
    }

    fn is_title_cased(tok: &str) -> bool {
        let mut chars = tok.chars();
        let Some(first) = chars.next() else {
            return false;
        };
        first.is_ascii_uppercase() && chars.any(|c| c.is_ascii_lowercase())
    }

    let mut matched: Vec<DeviceName> = Vec::new();
    let mut push_unique = |dev: &DeviceName| {
        if !matched.iter().any(|existing| existing == dev) {
            matched.push(dev.clone());
        }
    };

    for check in checks {
        let mut cue_active = false;
        let bytes = check.as_bytes();
        let mut i = 0usize;
        while i < bytes.len() {
            // Scan delimiters between tokens and reset cue state on hard sentence boundaries.
            while i < bytes.len()
                && !(bytes[i].is_ascii_alphanumeric() || matches!(bytes[i], b'-' | b'_' | b':'))
            {
                if matches!(bytes[i], b'.' | b';' | b'\n' | b'\r') {
                    cue_active = false;
                }
                i += 1;
            }
            if i >= bytes.len() {
                break;
            }
            let start = i;
            while i < bytes.len()
                && (bytes[i].is_ascii_alphanumeric() || matches!(bytes[i], b'-' | b'_' | b':'))
            {
                i += 1;
            }
            let raw = &check[start..i];
            let followed_by_colon = raw.ends_with(':');
            let trimmed = raw.trim_matches(':');
            if trimmed.is_empty() {
                continue;
            }

            // Explicit `device:<name>` prefix matches strictly against full registered device names.
            if let Some((prefix, rest)) = trimmed.split_once(':') {
                if prefix.eq_ignore_ascii_case("device") {
                    if let Some(dev) = devices
                        .iter()
                        .find(|d| d.as_str().eq_ignore_ascii_case(rest))
                    {
                        push_unique(dev);
                        cue_active = true;
                        continue;
                    }
                    cue_active = false;
                    continue;
                }
                // Other colon-delimited tokens (e.g. `https://...`, `user:group`) are not device targets.
                cue_active = false;
                continue;
            }

            let lower = trimmed.to_ascii_lowercase();
            let title_cased = is_title_cased(trimmed);

            // 1. Exact full registered device name match.
            if let Some(dev) = devices
                .iter()
                .find(|d| d.as_str().eq_ignore_ascii_case(&lower))
            {
                let long_or_structured =
                    dev.as_str().len() >= 4 || dev.as_str().contains(['-', '_']);
                if long_or_structured || cue_active || title_cased || followed_by_colon {
                    push_unique(dev);
                    cue_active = true;
                    continue;
                }
            }

            // 2. Unique trailing hyphen-segment alias (e.g. `Pro` -> `laptop-pro`).
            if let Some((_, dev)) = unique_aliases.iter().find(|(alias, _)| alias == &lower)
                && (cue_active || title_cased || followed_by_colon)
            {
                push_unique(dev);
                cue_active = true;
                continue;
            }

            if is_cue_word(&lower) {
                cue_active = true;
            } else if !is_connector_word(&lower) {
                cue_active = false;
            }
        }
    }

    matched
}

/// Legacy `/v1/usage`, `/v1/usage/reserve` and `/v1/usage/approved` alias this provider in `usage_buckets`.
pub const LEGACY_USAGE_PROVIDER: &str = "anthropic";

/// Legacy `/v1/usage`, `/v1/usage/reserve` and `/v1/usage/approved` alias this account in `usage_buckets`.
pub const LEGACY_USAGE_ACCOUNT: &str = "default";

/// Longest `provider` or `account` segment in a usage bucket key.
pub const USAGE_BUCKET_KEY_MAX: usize = 64;

/// Validates one usage bucket key segment (`provider` or `account`): 1..=64 ASCII characters
/// of `a-z`, `0-9`, `.`, `_`, `-`, starting with `a-z` or `0-9`.
pub fn check_usage_bucket_key(value: &str) -> Result<(), &'static str> {
    let bytes = value.as_bytes();
    if bytes.is_empty() || bytes.len() > USAGE_BUCKET_KEY_MAX {
        return Err("must be 1-64 characters of a-z, 0-9, ., _, -");
    }
    if !bytes[0].is_ascii_lowercase() && !bytes[0].is_ascii_digit() {
        return Err("must start with a lowercase letter or digit");
    }
    if !bytes
        .iter()
        .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'.' | b'_' | b'-'))
    {
        return Err("must use only a-z, 0-9, ., _, -");
    }
    Ok(())
}

/// Default seconds without a device heartbeat before a device counts as `stale`.
pub const DEVICE_STALE_SECS_DEFAULT: u64 = 90;

/// Default lease TTL in seconds for managed runs before the sweeper marks them `orphaned`.
pub const RUN_LEASE_TTL_SECS_DEFAULT: u64 = 180;

/// Default grace period in seconds before pending sticky wakes and `waiting_external` runs
/// on a stale device fall back to the global pool.
pub const STICKY_GRACE_SECS_DEFAULT: u64 = 600;

/// Default number of runs claimed by `POST /v1/dispatch/claim` when `max_claims` is omitted.
pub const DISPATCH_MAX_CLAIMS_DEFAULT: u32 = 1;

/// Maximum number of runs one `POST /v1/dispatch/claim` call may claim at once.
pub const DISPATCH_MAX_CLAIMS_LIMIT: u32 = 4;

/// Default version tag recorded on runs leased by the built-in scheduler policy.
pub const SCHEDULER_POLICY_VERSION_DEFAULT: &str = "v1-default";

/// Default number of evaluations returned by `GET /v1/scheduler/evaluations`.
pub const SCHEDULER_EVALUATIONS_LIMIT_DEFAULT: u32 = 20;

/// Maximum number of evaluations returned by `GET /v1/scheduler/evaluations`.
pub const SCHEDULER_EVALUATIONS_LIMIT_MAX: u32 = 200;

/// Events `GET /v1/events` returns when the request names no `limit`.
pub const EVENTS_LIMIT_DEFAULT: u32 = 100;

/// Most events one `GET /v1/events` request returns (larger limits are clamped).
pub const EVENTS_LIMIT_MAX: u32 = 1000;

/// Default number of holds returned by `GET /v1/scheduler/holds`.
pub const SCHEDULER_HOLDS_LIMIT_DEFAULT: u32 = 50;

/// Maximum number of holds returned by `GET /v1/scheduler/holds`.
pub const SCHEDULER_HOLDS_LIMIT_MAX: u32 = 500;

/// Default lookback window in hours for `GET /v1/scheduler/holds` when `since` is omitted.
pub const SCHEDULER_HOLDS_WINDOW_HOURS_DEFAULT: u32 = 24;

/// Runs `GET /v1/runs` lists when the request names no `limit`.
pub const RUNS_LIMIT_DEFAULT: u32 = 100;

/// Most runs one `GET /v1/runs` answer lists.
pub const RUNS_LIMIT_MAX: u32 = 500;

/// Maximum bounded live run events retained per run in `run_events`.
pub const RUN_EVENTS_CAP: usize = 200;

/// Maximum events accepted in a single `POST /v1/runs/{id}/events` batch.
pub const RUN_EVENTS_BATCH_MAX: usize = 200;

/// Default and maximum events returned by a JSON `GET /v1/runs/{id}/events` query.
pub const RUN_EVENTS_LIMIT_DEFAULT: u32 = 200;
pub const RUN_EVENTS_LIMIT_MAX: u32 = 200;

/// Maximum length in characters of a live run event's `summary`.
pub const RUN_EVENT_SUMMARY_CHARS_MAX: usize = 300;

/// Maximum serialized byte size of a live run event's optional `meta` JSON value.
pub const RUN_EVENT_META_BYTES_MAX: usize = 16_384;

/// Maximum length in characters of `SteerRunRequest::message`.
pub const RUN_STEER_MESSAGE_CHARS_MAX: usize = 4_000;

/// Maximum length in characters of `CancelRunRequest::reason`.
pub const RUN_CANCEL_REASON_CHARS_MAX: usize = 500;

/// Maximum length in characters of a device RPC method name.
pub const DEVICE_RPC_METHOD_CHARS_MAX: usize = 64;

/// Maximum serialized byte size of a device RPC request `params` payload.
pub const DEVICE_RPC_PARAMS_BYTES_MAX: usize = 65_536;

/// Maximum serialized byte size of a device RPC reply `result` payload.
pub const DEVICE_RPC_RESULT_BYTES_MAX: usize = 262_144;

/// Maximum length in characters of a device RPC reply `error` message.
pub const DEVICE_RPC_ERROR_CHARS_MAX: usize = 1_000;

/// Default timeout in seconds for `POST /v1/devices/{name}/rpc`.
pub const DEVICE_RPC_TIMEOUT_SECS_DEFAULT: u64 = 30;

/// Maximum timeout in seconds for `POST /v1/devices/{name}/rpc`.
pub const DEVICE_RPC_TIMEOUT_SECS_MAX: u64 = 60;

/// Default long-poll wait in seconds for `GET /v1/devices/{name}/rpc/poll`.
pub const DEVICE_RPC_POLL_WAIT_SECS_DEFAULT: u64 = 25;

/// Maximum long-poll wait in seconds for `GET /v1/devices/{name}/rpc/poll`.
pub const DEVICE_RPC_POLL_WAIT_SECS_MAX: u64 = 30;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn build_header_names_stay_fixed_within_v1() {
        // Clients of every build read these names: renaming one breaks the skew warning.
        assert_eq!(VERSION_HEADER, "x-board-version");
        assert_eq!(COMMIT_HEADER, "x-board-commit");
        assert_eq!(BUILT_HEADER, "x-board-built");
        assert_eq!(FEATURES_HEADER, "x-board-features");
        // Lowercase, as `HeaderName::from_static` requires.
        for name in [
            AGENT_HEADER,
            VERSION_HEADER,
            COMMIT_HEADER,
            BUILT_HEADER,
            FEATURES_HEADER,
        ] {
            assert_eq!(name, name.to_ascii_lowercase());
        }
    }

    #[test]
    fn v2_backlog_fields_are_v1_backward_compatible_and_open_enums_decode_unknown() {
        // Legacy v1 Task JSON without any v2 fields deserializes cleanly with defaults.
        let legacy_task = serde_json::json!({
            "id": "factory-1",
            "board": "factory",
            "parent": null,
            "title": "Legacy task",
            "body": "",
            "acceptance": "",
            "status": "open",
            "priority": "p2",
            "blocked_reason": null,
            "owner": null,
            "owner_stale": false,
            "blockers": [],
            "ready": true,
            "auto": true,
            "created_by": "t3:a",
            "version": 1,
            "created_at": "2026-11-06T12:00:00Z",
            "updated_at": "2026-11-06T12:00:00Z"
        });
        let task: Task = serde_json::from_value(legacy_task).unwrap();
        assert_eq!(task.origin, None);
        assert_eq!(task.size, None);
        assert_eq!(task.cooled_at, None);
        assert_eq!(task.ready_at, None);
        assert_eq!(task.report_count, 0);
        assert_eq!(task.effective_priority, None);

        // Legacy v1 Board JSON without `kind` or `curate_every_secs` defaults to Project / None.
        let legacy_board = serde_json::json!({
            "slug": "factory",
            "title": "Factory",
            "goal": "",
            "status": "active",
            "repos": [],
            "autopilot": false,
            "coordinator": null,
            "home_devices": [],
            "counts": { "open": 0, "doing": 0, "blocked": 0, "review": 0, "done": 0, "dropped": 0, "ready": 0 },
            "open_asks": 0,
            "created_at": "2026-11-06T12:00:00Z",
            "updated_at": "2026-11-06T12:00:00Z"
        });
        let board: Board = serde_json::from_value(legacy_board).unwrap();
        assert_eq!(board.kind, BoardKind::Project);
        assert_eq!(board.curate_every_secs, None);
        assert_eq!(board.deploy_mode, DeployMode::Auto);

        // Open enums decode unknown values cleanly and TaskSize weights match WSJF spec.
        assert_eq!(
            serde_json::from_str::<BoardKind>("\"future_kind\"").unwrap(),
            BoardKind::Unknown
        );
        assert_eq!(
            serde_json::from_str::<DeployMode>("\"future_mode\"").unwrap(),
            DeployMode::Unknown
        );
        assert_eq!(
            serde_json::from_str::<TaskOrigin>("\"future_origin\"").unwrap(),
            TaskOrigin::Unknown
        );
        assert_eq!(
            serde_json::from_str::<TaskSize>("\"xxl\"").unwrap(),
            TaskSize::Unknown
        );
        assert_eq!(
            serde_json::from_str::<RunKind>("\"curate\"").unwrap(),
            RunKind::Curate
        );
        assert!(RunKind::Curate.grants_coordinator_rights());
        assert_eq!(
            serde_json::from_str::<DispatchHoldReason>("\"lease_overlap\"").unwrap(),
            DispatchHoldReason::LeaseOverlap
        );
        assert_eq!(
            serde_json::from_str::<DispatchHoldReason>("\"spawn_backoff\"").unwrap(),
            DispatchHoldReason::SpawnBackoff
        );
        assert_eq!(TaskSize::Xs.weight(), 1.0);
        assert_eq!(TaskSize::S.weight(), 1.5);
        assert_eq!(TaskSize::M.weight(), 3.0);
        assert_eq!(TaskSize::L.weight(), 6.0);
        assert_eq!(SchedulerWeights::default().w_age, W_AGE_MAX);
    }

    #[test]
    fn device_capability_matches_identity_and_blocks_spoofing() {
        let laptop: DeviceName = "laptop-pro".parse().unwrap();
        let other: DeviceName = "runner-vps".parse().unwrap();
        assert_eq!(device_capability(&laptop), "device:laptop-pro");
        // Own `device:<name>` matches even when omitted from advertised capabilities.
        assert!(device_has_capability(&laptop, &[], "device:laptop-pro"));
        // Foreign `device:<other>` never matches even if spoofed in capabilities.
        let spoofed = vec!["device:laptop-pro".to_owned(), "os:linux".to_owned()];
        assert!(!device_has_capability(
            &other,
            &spoofed,
            "device:laptop-pro"
        ));
        assert!(device_has_capability(&other, &spoofed, "os:linux"));
        assert!(!device_has_capability(&other, &spoofed, "os:macos"));
    }

    #[test]
    fn runner_capabilities_classify_known_and_capability_tagged_runners() {
        let none: &[String] = &[];
        assert_eq!(
            runner_capabilities("deterministic", none),
            RunnerCapabilities {
                llm: false,
                resumable: false
            }
        );
        assert_eq!(
            runner_capabilities("t3", none),
            RunnerCapabilities {
                llm: true,
                resumable: true
            }
        );
        for non_t3_llm in [
            "acp",
            "pi",
            "opencode",
            "herder",
            "claude",
            "codex",
            "antigravity",
        ] {
            assert_eq!(
                runner_capabilities(non_t3_llm, none),
                RunnerCapabilities {
                    llm: true,
                    resumable: false
                },
                "{non_t3_llm}"
            );
        }
        // Unknown/custom command runner is non-LLM without capability opt-in.
        assert_eq!(
            runner_capabilities("custom-cmd", none),
            RunnerCapabilities {
                llm: false,
                resumable: false
            }
        );
        // Custom runner opts into LLM (and optional resumability) via capability tags.
        let custom_caps = vec![
            "runner:my-harness:llm".to_owned(),
            "runner:my-harness:resumable".to_owned(),
            "runner:t3:oneshot".to_owned(),
            // Deterministic can never be elevated to an LLM runner via capabilities.
            "runner:deterministic:llm".to_owned(),
        ];
        assert!(is_llm_runner("my-harness", &custom_caps));
        assert!(is_resumable_runner("my-harness", &custom_caps));
        assert!(!is_resumable_runner("t3", &custom_caps));
        assert!(!is_llm_runner("deterministic", &custom_caps));
        assert!(!is_llm_runner("other-cmd", &custom_caps));
    }

    #[test]
    fn targeted_devices_in_checks_matches_names_aliases_and_avoids_false_positives() {
        let pro: DeviceName = "laptop-pro".parse().unwrap();
        let air: DeviceName = "laptop-air".parse().unwrap();
        let hub: DeviceName = "hub".parse().unwrap();
        let worker_host: DeviceName = "worker-host".parse().unwrap();
        let fleet = vec![pro.clone(), air.clone(), hub.clone(), worker_host.clone()];

        // Full registered device names (with punctuation/backticks/device: prefix).
        assert_eq!(
            targeted_devices_in_checks(&["reload LaunchAgent on `laptop-pro` and verify"], &fleet),
            vec![pro.clone()]
        );
        assert_eq!(
            targeted_devices_in_checks(&["run device:laptop-air setup check"], &fleet),
            vec![air.clone()]
        );

        // Unique trailing hyphen-segment aliases (Pro / Air / MacBook Pro / Pro/Air).
        assert_eq!(
            targeted_devices_in_checks(&["verify LaunchAgent loaded on Pro"], &fleet),
            vec![pro.clone()]
        );
        assert_eq!(
            targeted_devices_in_checks(&["Pro/Air: reload launchd plist"], &fleet),
            vec![pro.clone(), air.clone()]
        );
        assert_eq!(
            targeted_devices_in_checks(&["verify on MacBook Pro and MacBook Air"], &fleet),
            vec![pro.clone(), air.clone()]
        );
        assert_eq!(
            targeted_devices_in_checks(&["run setup on pro and air"], &fleet),
            vec![pro.clone(), air.clone()]
        );

        // Short exact device name (`hub`) with cue or colon.
        assert_eq!(
            targeted_devices_in_checks(&["check systemd timer on hub"], &fleet),
            vec![hub.clone()]
        );

        // Non-device prose must NOT falsely trigger device targeting.
        assert!(
            targeted_devices_in_checks(
                &[
                    "deploy/upgrade.sh --yes and verify /healthz",
                    "verify production endpoint and air-gap fallback",
                    "on main verify pro features work",
                ],
                &fleet
            )
            .is_empty()
        );

        // Ambiguous trailing alias (`-pro` shared by two devices) is ignored as an alias,
        // while full names still match.
        let other_pro: DeviceName = "laptop-pro".parse().unwrap();
        let ambiguous_fleet = vec![pro.clone(), other_pro.clone()];
        assert!(targeted_devices_in_checks(&["verify on Pro"], &ambiguous_fleet).is_empty());
        assert_eq!(
            targeted_devices_in_checks(&["verify on laptop-pro"], &ambiguous_fleet),
            vec![other_pro]
        );
    }

    #[test]
    fn merge_requires_deduplicates_preserving_board_then_task_order() {
        assert!(merge_requires(&[], &[]).is_empty());
        assert_eq!(
            merge_requires(&["os:macos".into()], &[]),
            vec!["os:macos".to_owned()]
        );
        assert_eq!(
            merge_requires(&[], &["tool:xcode".into()]),
            vec!["tool:xcode".to_owned()]
        );
        assert_eq!(
            merge_requires(
                &["os:macos".into(), "arch:arm64".into()],
                &["os:macos".into(), "tool:xcode".into(), "arch:arm64".into()],
            ),
            vec![
                "os:macos".to_owned(),
                "arch:arm64".to_owned(),
                "tool:xcode".to_owned()
            ]
        );
    }
}
