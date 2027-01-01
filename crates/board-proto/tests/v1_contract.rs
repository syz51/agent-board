//! `/v1` wire compatibility and open/closed enum contract tests.
//!
//! These tests mechanize the compatibility rules for `board-proto`:
//! - Every open enum has `#[serde(other)] Unknown` so older clients decode newer values safely.
//! - Every closed enum rejects unknown strings and keeps its existing wire spellings intact.
//! - Core `/v1` response structs deserialize legacy minimal JSON payloads (additive fields must
//!   always carry `#[serde(default)]`).

use board_proto::*;
use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::{Value, json};

fn assert_open_enum<T>(known: &[(T, &str)], unknown_variant: T)
where
    T: Copy + Eq + std::fmt::Debug + Serialize + DeserializeOwned,
{
    for &(variant, wire) in known {
        let serialized = serde_json::to_value(variant).expect("serialize variant");
        assert_eq!(
            serialized,
            Value::String(wire.to_owned()),
            "wire spelling drifted for {variant:?}"
        );
        let parsed: T =
            serde_json::from_value(Value::String(wire.to_owned())).expect("deserialize variant");
        assert_eq!(parsed, variant, "round-trip mismatch for {wire:?}");
    }

    let unknown: T = serde_json::from_value(Value::String("__future_v1_variant__".to_owned()))
        .expect("open enum must decode unknown strings via #[serde(other)]");
    assert_eq!(
        unknown, unknown_variant,
        "unknown wire value must decode to Unknown"
    );
}

fn assert_closed_enum<T>(known: &[(T, &str)])
where
    T: Copy + Eq + std::fmt::Debug + Serialize + DeserializeOwned,
{
    for &(variant, wire) in known {
        let serialized = serde_json::to_value(variant).expect("serialize variant");
        assert_eq!(
            serialized,
            Value::String(wire.to_owned()),
            "wire spelling drifted for {variant:?}"
        );
        let parsed: T =
            serde_json::from_value(Value::String(wire.to_owned())).expect("deserialize variant");
        assert_eq!(parsed, variant, "round-trip mismatch for {wire:?}");
    }

    let err = serde_json::from_value::<T>(Value::String("__future_v1_variant__".to_owned()));
    assert!(
        err.is_err(),
        "closed enum must reject unrecognized wire values"
    );
}

#[test]
fn all_open_enums_decode_unknown_and_pin_wire_spellings() {
    assert_open_enum(
        &[(BoardKind::Project, "project"), (BoardKind::Inbox, "inbox")],
        BoardKind::Unknown,
    );
    assert_open_enum(
        &[(DeployMode::Auto, "auto"), (DeployMode::Manual, "manual")],
        DeployMode::Unknown,
    );
    assert_open_enum(
        &[
            (TaskOrigin::User, "user"),
            (TaskOrigin::Feedback, "feedback"),
            (TaskOrigin::Agent, "agent"),
        ],
        TaskOrigin::Unknown,
    );
    assert_open_enum(
        &[
            (TaskSize::Xs, "xs"),
            (TaskSize::S, "s"),
            (TaskSize::M, "m"),
            (TaskSize::L, "l"),
        ],
        TaskSize::Unknown,
    );
    assert_open_enum(
        &[
            (DeviceRole::Control, "control"),
            (DeviceRole::Runner, "runner"),
            (DeviceRole::ServiceHost, "service_host"),
        ],
        DeviceRole::Unknown,
    );
    assert_open_enum(
        &[
            (DeviceStatus::Online, "online"),
            (DeviceStatus::Stale, "stale"),
            (DeviceStatus::Offline, "offline"),
        ],
        DeviceStatus::Unknown,
    );
    assert_open_enum(
        &[
            (DeviceStatusSource::Heartbeat, "heartbeat"),
            (DeviceStatusSource::Telemetry, "telemetry"),
            (DeviceStatusSource::TokenOnly, "token_only"),
        ],
        DeviceStatusSource::Unknown,
    );
    assert_open_enum(
        &[
            (ResourceWeight::Light, "light"),
            (ResourceWeight::Standard, "standard"),
            (ResourceWeight::Heavy, "heavy"),
        ],
        ResourceWeight::Unknown,
    );
    assert_open_enum(
        &[
            (TaintEffect::NoSchedule, "no_schedule"),
            (TaintEffect::PreferNoSchedule, "prefer_no_schedule"),
        ],
        TaintEffect::Unknown,
    );
    assert_open_enum(
        &[
            (RunKind::Worker, "worker"),
            (RunKind::Review, "review"),
            (RunKind::Verdict, "verdict"),
            (RunKind::Triage, "triage"),
            (RunKind::Goal, "goal"),
            (RunKind::Curate, "curate"),
            (RunKind::Merge, "merge"),
            (RunKind::Housekeeping, "housekeeping"),
            (RunKind::Command, "command"),
            (RunKind::Interactive, "interactive"),
        ],
        RunKind::Unknown,
    );
    assert_open_enum(
        &[
            (RunOrigin::Managed, "managed"),
            (RunOrigin::Interactive, "interactive"),
        ],
        RunOrigin::Unknown,
    );
    assert_open_enum(
        &[
            (RunState::Queued, "queued"),
            (RunState::Leased, "leased"),
            (RunState::Starting, "starting"),
            (RunState::Running, "running"),
            (RunState::WaitingExternal, "waiting_external"),
            (RunState::Succeeded, "succeeded"),
            (RunState::Failed, "failed"),
            (RunState::Preempted, "preempted"),
            (RunState::Orphaned, "orphaned"),
            (RunState::Cancelled, "cancelled"),
        ],
        RunState::Unknown,
    );
    assert_open_enum(
        &[
            (RunEventKind::Phase, "phase"),
            (RunEventKind::Tool, "tool"),
            (RunEventKind::Note, "note"),
            (RunEventKind::Message, "message"),
            (RunEventKind::Pr, "pr"),
            (RunEventKind::Error, "error"),
            (RunEventKind::Cancelled, "cancelled"),
            (RunEventKind::Done, "done"),
        ],
        RunEventKind::Unknown,
    );
    assert_open_enum(
        &[
            (DispatchHoldReason::Drain, "drain"),
            (DispatchHoldReason::Quota, "quota"),
            (DispatchHoldReason::ConflictKey, "conflict_key"),
            (DispatchHoldReason::LeaseOverlap, "lease_overlap"),
            (DispatchHoldReason::Capacity, "capacity"),
            (DispatchHoldReason::Taint, "taint"),
            (DispatchHoldReason::Requires, "requires"),
            (DispatchHoldReason::ParallelTasks, "parallel_tasks"),
            (DispatchHoldReason::JudgeCap, "judge_cap"),
            (DispatchHoldReason::Runner, "runner"),
            (DispatchHoldReason::Repo, "repo"),
            (DispatchHoldReason::SpawnBackoff, "spawn_backoff"),
            (DispatchHoldReason::LoadSpread, "load_spread"),
            (DispatchHoldReason::TierYield, "tier_yield"),
        ],
        DispatchHoldReason::Unknown,
    );
    assert_open_enum(
        &[
            (AutotuneMode::Off, "off"),
            (AutotuneMode::Propose, "propose"),
            (AutotuneMode::Apply, "apply"),
        ],
        AutotuneMode::Unknown,
    );
    assert_open_enum(
        &[
            (AutotuneDecision::Keep, "keep"),
            (AutotuneDecision::Promoted, "promoted"),
            (AutotuneDecision::Proposed, "proposed"),
            (AutotuneDecision::RolledBack, "rolled_back"),
            (
                AutotuneDecision::SkippedInsufficientData,
                "skipped_insufficient_data",
            ),
        ],
        AutotuneDecision::Unknown,
    );
    assert_open_enum(
        &[
            (ResolutionKind::Routed, "routed"),
            (ResolutionKind::Duplicate, "duplicate"),
            (ResolutionKind::Forwarded, "forwarded"),
            (ResolutionKind::Declined, "declined"),
            (ResolutionKind::Fixed, "fixed"),
        ],
        ResolutionKind::Unknown,
    );
    assert_open_enum(
        &[
            (EventType::BoardCreated, "board_created"),
            (EventType::BoardUpdated, "board_updated"),
            (EventType::BoardJoined, "board_joined"),
            (EventType::TaskCreated, "task_created"),
            (EventType::TaskClaimed, "task_claimed"),
            (EventType::TaskReleased, "task_released"),
            (EventType::TaskTaken, "task_taken"),
            (EventType::TaskUpdated, "task_updated"),
            (EventType::TaskDone, "task_done"),
            (EventType::NoteAdded, "note_added"),
            (EventType::EvidenceAdded, "evidence_added"),
            (EventType::HandoffUpdated, "handoff_updated"),
            (EventType::LeaseCreated, "lease_created"),
            (EventType::LeaseReleased, "lease_released"),
            (EventType::LeaseExpired, "lease_expired"),
            (EventType::FilesTouched, "files_touched"),
            (EventType::AgentRegistered, "agent_registered"),
            (EventType::AgentStateChanged, "agent_state_changed"),
            (EventType::AskCreated, "ask_created"),
            (EventType::AskAnswered, "ask_answered"),
            (EventType::AskWithdrawn, "ask_withdrawn"),
            (EventType::DeviceUpdated, "device_updated"),
            (EventType::RunCreated, "run_created"),
            (EventType::RunUpdated, "run_updated"),
            (EventType::RunOrphaned, "run_orphaned"),
            (EventType::RunCancelled, "run_cancelled"),
            (EventType::RunSteered, "run_steered"),
            (
                EventType::SchedulerPolicyUpdated,
                "scheduler_policy_updated",
            ),
            (EventType::UsageReserveUpdated, "usage_reserve_updated"),
            (EventType::UsageBucketDeleted, "usage_bucket_deleted"),
            (EventType::HostHealthUpdated, "host_health_updated"),
            (EventType::SchedulesUpdated, "schedules_updated"),
        ],
        EventType::Unknown,
    );
    assert_open_enum(
        &[
            (HealthPosture::Healthy, "healthy"),
            (HealthPosture::Degraded, "degraded"),
            (HealthPosture::Incident, "incident"),
        ],
        HealthPosture::Unknown,
    );
    assert_open_enum(
        &[
            (AlertSeverity::Info, "info"),
            (AlertSeverity::Warning, "warning"),
            (AlertSeverity::Critical, "critical"),
        ],
        AlertSeverity::Unknown,
    );
    assert_open_enum(
        &[
            (ServiceState::Running, "running"),
            (ServiceState::Stopped, "stopped"),
            (ServiceState::Failed, "failed"),
            (ServiceState::Degraded, "degraded"),
        ],
        ServiceState::Unknown,
    );
    assert_open_enum(
        &[
            (BackupState::Ok, "ok"),
            (BackupState::Stale, "stale"),
            (BackupState::Failed, "failed"),
        ],
        BackupState::Unknown,
    );
    assert_open_enum(
        &[
            (ScheduleSource::Launchd, "launchd"),
            (ScheduleSource::Systemd, "systemd"),
            (ScheduleSource::T3, "t3"),
            (ScheduleSource::Cron, "cron"),
            (ScheduleSource::Github, "github"),
            (ScheduleSource::Board, "board"),
            (ScheduleSource::Other, "other"),
        ],
        ScheduleSource::Unknown,
    );
    assert_open_enum(
        &[(SecretDelivery::File, "file"), (SecretDelivery::Ref, "ref")],
        SecretDelivery::Unknown,
    );
    assert_open_enum(
        &[
            (SecretPromptStatus::Pending, "pending"),
            (SecretPromptStatus::Saved, "saved"),
            (SecretPromptStatus::Declined, "declined"),
            (SecretPromptStatus::TimedOut, "timed_out"),
            (SecretPromptStatus::Cancelled, "cancelled"),
        ],
        SecretPromptStatus::Unknown,
    );
    assert_open_enum(
        &[
            (ScheduleCategory::Backup, "backup"),
            (ScheduleCategory::Monitoring, "monitoring"),
            (ScheduleCategory::AgentOps, "agent_ops"),
            (ScheduleCategory::Sync, "sync"),
            (ScheduleCategory::Security, "security"),
            (ScheduleCategory::Maintenance, "maintenance"),
            (ScheduleCategory::Research, "research"),
            (ScheduleCategory::App, "app"),
            (ScheduleCategory::Os, "os"),
            (ScheduleCategory::Other, "other"),
        ],
        ScheduleCategory::Unknown,
    );
    assert_open_enum(
        &[
            (Runtime::Claude, "claude"),
            (Runtime::Codex, "codex"),
            (Runtime::Opencode, "opencode"),
            (Runtime::Antigravity, "antigravity"),
            (Runtime::Acp, "acp"),
            (Runtime::Pi, "pi"),
            (Runtime::Herder, "herder"),
            (Runtime::Script, "script"),
        ],
        Runtime::Unknown,
    );
    assert_open_enum(
        &[
            (ScheduleState::Ok, "ok"),
            (ScheduleState::Running, "running"),
            (ScheduleState::Failing, "failing"),
            (ScheduleState::Overdue, "overdue"),
            (ScheduleState::NeverRun, "never_run"),
            (ScheduleState::Disabled, "disabled"),
        ],
        ScheduleState::Unknown,
    );

    // Tagged open enum: HousekeepingAction
    let unknown_hk: HousekeepingAction =
        serde_json::from_value(json!({"action": "future_housekeeping_op", "extra": 1}))
            .expect("HousekeepingAction must decode unknown actions as Unknown");
    assert_eq!(unknown_hk, HousekeepingAction::Unknown);
}

#[test]
fn all_closed_enums_reject_unknown_and_pin_wire_spellings() {
    assert_closed_enum(&[
        (BoardStatus::Active, "active"),
        (BoardStatus::Paused, "paused"),
        (BoardStatus::Closed, "closed"),
    ]);
    assert_closed_enum(&[(Dispatch::Thread, "thread"), (Dispatch::Daemon, "daemon")]);
    assert_closed_enum(&[
        (JudgeKind::Review, "review"),
        (JudgeKind::Verdict, "verdict"),
        (JudgeKind::Goal, "goal"),
        (JudgeKind::Triage, "triage"),
    ]);
    assert_closed_enum(&[
        (TaskStatus::Open, "open"),
        (TaskStatus::Doing, "doing"),
        (TaskStatus::Blocked, "blocked"),
        (TaskStatus::Review, "review"),
        (TaskStatus::Done, "done"),
        (TaskStatus::Dropped, "dropped"),
    ]);
    assert_closed_enum(&[
        (Priority::P1, "p1"),
        (Priority::P2, "p2"),
        (Priority::P3, "p3"),
    ]);
    assert_open_enum(
        &[
            (FeedbackActivity::Explore, "explore"),
            (FeedbackActivity::Research, "research"),
            (FeedbackActivity::Design, "design"),
            (FeedbackActivity::Plan, "plan"),
            (FeedbackActivity::Build, "build"),
            (FeedbackActivity::Verify, "verify"),
            (FeedbackActivity::Review, "review"),
            (FeedbackActivity::Operate, "operate"),
            (FeedbackActivity::Other, "other"),
        ],
        FeedbackActivity::Unknown,
    );
    assert_closed_enum(&[
        (FeedbackSource::Agent, "agent"),
        (FeedbackSource::Capture, "capture"),
        (FeedbackSource::Signal, "signal"),
    ]);
    assert_closed_enum(&[
        (AgentState::Running, "running"),
        (AgentState::Idle, "idle"),
        (AgentState::Paused, "paused"),
        (AgentState::Ended, "ended"),
    ]);
    assert_closed_enum(&[
        (AgentRole::Worker, "worker"),
        (AgentRole::Coordinator, "coordinator"),
    ]);
    assert_closed_enum(&[
        (NoteKind::Note, "note"),
        (NoteKind::Finding, "finding"),
        (NoteKind::Decision, "decision"),
        (NoteKind::Feedback, "feedback"),
    ]);
    assert_closed_enum(&[
        (EvidenceKind::Check, "check"),
        (EvidenceKind::Commit, "commit"),
        (EvidenceKind::Pr, "pr"),
        (EvidenceKind::Artifact, "artifact"),
    ]);
    assert_closed_enum(&[(AskKind::Decision, "decision"), (AskKind::Action, "action")]);
    assert_closed_enum(&[
        (AskStatus::Open, "open"),
        (AskStatus::Answered, "answered"),
        (AskStatus::Withdrawn, "withdrawn"),
    ]);
    assert_closed_enum(&[
        (SnapshotKind::Full, "full"),
        (SnapshotKind::Delta, "delta"),
        (SnapshotKind::Alerts, "alerts"),
    ]);
    assert_closed_enum(&[
        (SnapshotFormat::Lines, "lines"),
        (SnapshotFormat::Json, "json"),
        (SnapshotFormat::Yaml, "yaml"),
    ]);
    assert_closed_enum(&[
        (ErrorCode::Unauthorized, "unauthorized"),
        (ErrorCode::Forbidden, "forbidden"),
        (ErrorCode::NotFound, "not_found"),
        (ErrorCode::Invalid, "invalid"),
        (ErrorCode::VersionConflict, "version_conflict"),
        (ErrorCode::ClaimRefused, "claim_refused"),
        (ErrorCode::EvidenceRequired, "evidence_required"),
        (ErrorCode::InvalidTransition, "invalid_transition"),
        (ErrorCode::Internal, "internal"),
    ]);
}

#[test]
fn legacy_minimal_v1_payloads_deserialize_without_new_additive_fields() {
    let ts = "2026-11-06T12:00:00Z";

    // Minimal v1 Board (predates kind, temporary, parallel_tasks, reserve_exempt, etc.)
    let board: Board = serde_json::from_value(json!({
        "slug": "app",
        "title": "App",
        "goal": "",
        "status": "active",
        "repos": [],
        "autopilot": false,
        "coordinator": null,
        "home_devices": [],
        "counts": {
            "open": 0,
            "ready": 0,
            "doing": 0,
            "blocked": 0,
            "review": 0,
            "done": 0,
            "dropped": 0
        },
        "open_asks": 0,
        "created_at": ts,
        "updated_at": ts
    }))
    .expect("legacy Board JSON must deserialize");
    assert_eq!(board.kind, BoardKind::Project);
    assert_eq!(board.deploy_mode, DeployMode::Auto);
    assert!(board.requires.is_empty());
    assert!(!board.temporary);
    assert!(!board.reserve_exempt);

    // Minimal DeleteUsageBucketResponse (additive count fields default to 0).
    let deleted: DeleteUsageBucketResponse = serde_json::from_value(json!({
        "provider": "anthropic",
        "account": "default"
    }))
    .expect("DeleteUsageBucketResponse must deserialize with defaults");
    assert_eq!(deleted.provider, "anthropic");
    assert_eq!(deleted.account, "default");
    assert_eq!(deleted.deleted_anchors, 0);
    assert_eq!(deleted.deleted_samples, 0);

    // Minimal v1 Task (predates origin, size, cooled_at, expedited, scheduler metadata)
    let task: Task = serde_json::from_value(json!({
        "id": "app-1",
        "board": "app",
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
        "created_by": "t3:legacy",
        "version": 1,
        "created_at": ts,
        "updated_at": ts
    }))
    .expect("legacy Task JSON must deserialize");
    assert_eq!(task.origin, None);
    assert_eq!(task.size, None);
    assert!(!task.expedited);
    assert_eq!(task.wait_for_device, None);

    // Minimal v1 Snapshot (predates held_by, held_since)
    let snap: Snapshot = serde_json::from_value(json!({
        "kind": "full",
        "text": "",
        "seq": 1,
        "at": ts
    }))
    .expect("legacy Snapshot JSON must deserialize");
    assert!(snap.held_by.is_empty());

    // Minimal v1 ApiError (next optional)
    let err: ApiError = serde_json::from_value(json!({
        "code": "invalid",
        "message": "bad input"
    }))
    .expect("legacy ApiError JSON must deserialize");
    assert_eq!(err.code, ErrorCode::Invalid);
    assert_eq!(err.next, None);

    // Minimal v1 DeviceInfo (predates `approver`)
    let info: DeviceInfo = serde_json::from_value(json!({
        "name": "mac",
        "user": false,
        "created_at": ts,
        "revoked_at": null
    }))
    .expect("legacy DeviceInfo JSON must deserialize");
    assert!(!info.user);
    assert!(!info.approver);

    // CreateDevice `approver` is strictly additive: omitted when false, explicit when true.
    let legacy_create: CreateDevice = serde_json::from_value(json!({ "name": "mac" }))
        .expect("legacy CreateDevice JSON must deserialize");
    assert!(!legacy_create.approver);
    assert_eq!(
        serde_json::to_value(&legacy_create).unwrap(),
        json!({ "name": "mac" })
    );
    let approver_create = CreateDevice {
        name: "mac-approver".parse().unwrap(),
        approver: true,
    };
    let encoded_approver = serde_json::to_value(&approver_create).unwrap();
    assert_eq!(
        encoded_approver,
        json!({ "name": "mac-approver", "approver": true })
    );
    assert_eq!(
        serde_json::from_value::<CreateDevice>(encoded_approver).unwrap(),
        approver_create
    );
}

#[test]
fn client_reads_board_task_and_agent_list_with_unknown_agent_source() {
    let ts = "2026-12-01T12:00:00Z";

    // Board with a coordinator carrying an unrecognized future source.
    let board: Board = serde_json::from_value(json!({
        "slug": "app",
        "title": "App",
        "goal": "",
        "status": "active",
        "repos": [],
        "autopilot": true,
        "coordinator": "future:coord-1",
        "home_devices": ["mac"],
        "counts": {
            "open": 1,
            "ready": 1,
            "doing": 0,
            "blocked": 0,
            "review": 0,
            "done": 0,
            "dropped": 0
        },
        "open_asks": 0,
        "created_at": ts,
        "updated_at": ts
    }))
    .expect("Board with unknown agent source must deserialize");
    let coord = board.coordinator.as_ref().expect("coordinator present");
    assert_eq!(coord.source(), AgentSource::Unknown);
    assert_eq!(coord.source_str(), "future");
    assert_eq!(coord.native(), "coord-1");
    assert_eq!(coord.as_str(), "future:coord-1");
    assert_eq!(
        serde_json::to_value(&board).unwrap()["coordinator"],
        json!("future:coord-1")
    );

    // Task owned and created by agents carrying unrecognized future sources.
    let task: Task = serde_json::from_value(json!({
        "id": "app-1",
        "board": "app",
        "parent": null,
        "title": "Work from a newer harness",
        "body": "",
        "acceptance": "",
        "status": "doing",
        "priority": "p2",
        "blocked_reason": null,
        "owner": "future:worker-1",
        "owner_stale": false,
        "blockers": [],
        "ready": false,
        "auto": true,
        "created_by": "next-harness:creator-2",
        "version": 2,
        "created_at": ts,
        "updated_at": ts
    }))
    .expect("Task with unknown agent source must deserialize");
    let owner = task.owner.as_ref().expect("owner present");
    assert_eq!(owner.source(), AgentSource::Unknown);
    assert_eq!(owner.as_str(), "future:worker-1");
    assert_eq!(task.created_by.source(), AgentSource::Unknown);
    assert_eq!(task.created_by.as_str(), "next-harness:creator-2");
    let task_json = serde_json::to_value(&task).unwrap();
    assert_eq!(task_json["owner"], json!("future:worker-1"));
    assert_eq!(task_json["created_by"], json!("next-harness:creator-2"));

    // Agent list carrying agents with unknown sources across id, forked_from, and parent_agent.
    let agents: Vec<Agent> = serde_json::from_value(json!([
        {
            "id": "future:worker-1",
            "handle": "future:ab12",
            "runtime": "future_runtime",
            "device": "mac",
            "role": "worker",
            "title": "Worker",
            "repo": null,
            "branch": null,
            "cwd": null,
            "native_ids": {},
            "forked_from": "future:orig-0",
            "parent_agent": "next_harness:parent-0",
            "state": "running",
            "paused_until": null,
            "boards": ["app"],
            "last_seen": ts,
            "created_at": ts
        }
    ]))
    .expect("Agent list with unknown agent source must deserialize");
    assert_eq!(agents.len(), 1);
    let agent = &agents[0];
    assert_eq!(agent.id.source(), AgentSource::Unknown);
    assert_eq!(agent.id.as_str(), "future:worker-1");
    assert_eq!(agent.runtime, Runtime::Unknown);
    assert!(!agent.id.source().tracks_interactive_run());
    assert!(!agent.is_wakeable());
    assert_eq!(
        agent.forked_from.as_ref().map(AgentId::source),
        Some(AgentSource::Unknown)
    );
    assert_eq!(
        agent.parent_agent.as_ref().map(AgentId::source),
        Some(AgentSource::Unknown)
    );
    assert_eq!(
        serde_json::to_value(&agents).unwrap()[0]["id"],
        json!("future:worker-1")
    );
}

#[test]
fn wire_prefix_and_header_names_stay_stable() {
    assert_eq!(API_PREFIX, "/v1");
    assert_eq!(AGENT_HEADER, "x-board-agent");
    assert_eq!(VERSION_HEADER, "x-board-version");
    assert_eq!(COMMIT_HEADER, "x-board-commit");
    assert_eq!(BUILT_HEADER, "x-board-built");
    assert_eq!(FEATURES_HEADER, "x-board-features");
}

#[test]
fn device_entry_status_source_and_telemetry_at_are_v1_additive() {
    // Older server omitting `status_source` and `telemetry_at` decodes cleanly with defaults.
    let legacy = json!({
        "name": "board-host",
        "role": "control",
        "status": "offline"
    });
    let decoded: DeviceEntry = serde_json::from_value(legacy).unwrap();
    assert_eq!(decoded.status, DeviceStatus::Offline);
    assert_eq!(decoded.status_source, DeviceStatusSource::Heartbeat);
    assert_eq!(decoded.telemetry_at, None);

    // Newer server sending telemetry / token_only / future status_source decodes cleanly.
    let telemetry: DeviceEntry = serde_json::from_value(json!({
        "name": "board-host",
        "role": "control",
        "status": "online",
        "status_source": "telemetry",
        "telemetry_at": "2026-12-22T20:00:00Z"
    }))
    .unwrap();
    assert_eq!(telemetry.status, DeviceStatus::Online);
    assert_eq!(telemetry.status_source, DeviceStatusSource::Telemetry);
    assert!(telemetry.telemetry_at.is_some());

    let future: DeviceEntry = serde_json::from_value(json!({
        "name": "future-host",
        "role": "control",
        "status": "online",
        "status_source": "future_probe"
    }))
    .unwrap();
    assert_eq!(future.status_source, DeviceStatusSource::Unknown);
}

/// Mechanized from recurring ablation defect (A1, A2 creating a closed enum without
/// `#[serde(other)] Unknown`): every `pub enum` declared in `crates/board-proto/src/` must be
/// explicitly classified here as open (with `#[serde(other)]`) or closed (or non-wire).
#[test]
fn every_public_enum_in_board_proto_is_classified_open_or_closed() {
    use std::collections::BTreeSet;
    use std::fs;
    use std::path::PathBuf;

    let src_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("src");
    let open_enums: BTreeSet<&str> = [
        "BoardKind",
        "DeployMode",
        "TaskOrigin",
        "TaskSize",
        "DeviceRole",
        "DeviceStatus",
        "DeviceStatusSource",
        "ResourceWeight",
        "TaintEffect",
        "RunKind",
        "RunOrigin",
        "RunState",
        "RunEventKind",
        "HousekeepingAction",
        "DispatchHoldReason",
        "AutotuneMode",
        "AutotuneDecision",
        "FeedbackActivity",
        "ResolutionKind",
        "EventType",
        "HealthPosture",
        "AlertSeverity",
        "ServiceState",
        "BackupState",
        "ScheduleSource",
        "ScheduleCategory",
        "ScheduleState",
        "SecretDelivery",
        "SecretPromptStatus",
    ]
    .into_iter()
    .collect();

    let closed_or_nonwire_enums: BTreeSet<&str> = [
        "BoardStatus",
        "Dispatch",
        "JudgeKind",
        "UsageWindowKind",
        "TaskStatus",
        "Priority",
        "FeedbackSource",
        "Runtime",
        "AgentState",
        "AgentRole",
        "NoteKind",
        "EvidenceKind",
        "AskKind",
        "AskStatus",
        "SnapshotKind",
        "SnapshotFormat",
        "ErrorCode",
        "AgentSource",
        "RequestActor",
    ]
    .into_iter()
    .collect();

    let mut discovered = BTreeSet::new();
    let mut open_missing_serde_other = Vec::new();

    for entry in fs::read_dir(&src_dir).expect("read board-proto/src") {
        let path = entry.expect("dir entry").path();
        if path.extension().and_then(|e| e.to_str()) != Some("rs") {
            continue;
        }
        let content = fs::read_to_string(&path).expect("read rs file");
        let lines: Vec<&str> = content.lines().collect();
        for (i, line) in lines.iter().enumerate() {
            let trimmed = line.trim();
            if let Some(rest) = trimmed.strip_prefix("pub enum ") {
                let name = rest
                    .split(|c: char| !(c.is_ascii_alphanumeric() || c == '_'))
                    .next()
                    .unwrap_or("");
                if name.is_empty() {
                    continue;
                }
                discovered.insert(name.to_owned());

                if open_enums.contains(name) {
                    // Scan the enum's brace-delimited body for `#[serde(other)]`.
                    let mut depth = 0usize;
                    let mut started = false;
                    let mut has_other = false;
                    for body_line in &lines[i..] {
                        if body_line.contains("#[serde(other)]") {
                            has_other = true;
                        }
                        for ch in body_line.chars() {
                            if ch == '{' {
                                depth += 1;
                                started = true;
                            } else if ch == '}' {
                                depth = depth.saturating_sub(1);
                            }
                        }
                        if started && depth == 0 {
                            break;
                        }
                    }
                    if !has_other {
                        open_missing_serde_other.push(name.to_owned());
                    }
                }
            }
        }
    }

    let classified: BTreeSet<String> = open_enums
        .iter()
        .chain(closed_or_nonwire_enums.iter())
        .map(|s| (*s).to_owned())
        .collect();
    let unclassified: Vec<_> = discovered.difference(&classified).cloned().collect();
    let stale: Vec<_> = classified.difference(&discovered).cloned().collect();

    assert!(
        unclassified.is_empty(),
        "new pub enum(s) in board-proto must be added to v1_contract.rs (default to open with #[serde(other)] Unknown for /v1 forward compatibility): {unclassified:?}"
    );
    assert!(
        stale.is_empty(),
        "v1_contract.rs lists removed enum(s): {stale:?}"
    );
    assert!(
        open_missing_serde_other.is_empty(),
        "open enum(s) missing #[serde(other)] Unknown: {open_missing_serde_other:?}"
    );
}

#[test]
fn device_heartbeat_t3_list_holds_is_strictly_additive() {
    // Older daemon payload without `t3_list_holds` decodes as `None`.
    let legacy: DeviceHeartbeat = serde_json::from_value(json!({
        "os": "macos",
        "free_units": 4,
    }))
    .expect("legacy heartbeat without t3_list_holds must deserialize");
    assert_eq!(legacy.t3_list_holds, None);

    // `None` is omitted on serialization so older servers/fixtures see no extra field.
    let encoded_none = serde_json::to_value(&legacy).expect("serialize heartbeat");
    assert!(
        encoded_none.get("t3_list_holds").is_none(),
        "None t3_list_holds must be omitted: {encoded_none}"
    );

    // `Some([])` serializes explicitly so the server can clear an ended hold spell.
    let cleared = DeviceHeartbeat {
        t3_list_holds: Some(Vec::new()),
        ..DeviceHeartbeat::default()
    };
    let encoded_cleared = serde_json::to_value(&cleared).expect("serialize cleared heartbeat");
    assert_eq!(encoded_cleared["t3_list_holds"], json!([]));
    let decoded_cleared: DeviceHeartbeat =
        serde_json::from_value(encoded_cleared).expect("decode cleared heartbeat");
    assert_eq!(decoded_cleared.t3_list_holds, Some(Vec::new()));

    // Populated holds round-trip cleanly.
    let held = DeviceHeartbeat {
        t3_list_holds: Some(vec![T3ListHold {
            project: "/work/app".into(),
            error: "connection refused".into(),
        }]),
        ..DeviceHeartbeat::default()
    };
    let round_trip: DeviceHeartbeat =
        serde_json::from_value(serde_json::to_value(&held).unwrap()).unwrap();
    assert_eq!(round_trip, held);
}

#[test]
fn task_claim_held_and_claim_override_limit_are_strictly_additive() {
    let ts = "2026-11-06T12:00:00Z";
    let legacy_task: Task = serde_json::from_value(json!({
        "id": "app-1",
        "board": "app",
        "parent": null,
        "title": "Legacy",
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
        "created_at": ts,
        "updated_at": ts,
    }))
    .expect("legacy Task without claim_held must deserialize");
    assert_eq!(legacy_task.claim_held, None);
    assert!(
        serde_json::to_value(&legacy_task)
            .unwrap()
            .get("claim_held")
            .is_none(),
        "None claim_held must be omitted"
    );

    let mut held_task = legacy_task;
    held_task.claim_held = Some("board app is paused".to_owned());
    let encoded_task = serde_json::to_value(&held_task).unwrap();
    assert_eq!(encoded_task["claim_held"], "board app is paused");
    assert_eq!(
        serde_json::from_value::<Task>(encoded_task).unwrap(),
        held_task
    );

    let legacy_claim: ClaimTask =
        serde_json::from_value(json!({ "agent": "t3:a" })).expect("legacy ClaimTask");
    assert!(!legacy_claim.override_limit);
    assert!(
        serde_json::to_value(&legacy_claim)
            .unwrap()
            .get("override_limit")
            .is_none(),
        "false override_limit must be omitted"
    );

    let override_claim = ClaimTask {
        override_limit: true,
        ..legacy_claim
    };
    let encoded_claim = serde_json::to_value(&override_claim).unwrap();
    assert_eq!(encoded_claim["override_limit"], true);
    assert_eq!(
        serde_json::from_value::<ClaimTask>(encoded_claim).unwrap(),
        override_claim
    );
}

#[test]
fn task_dropped_words_is_strictly_additive() {
    let ts = "2026-11-06T12:00:00Z";
    let legacy_task: Task = serde_json::from_value(json!({
        "id": "app-1",
        "board": "app",
        "parent": null,
        "title": "Legacy",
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
        "created_at": ts,
        "updated_at": ts,
    }))
    .expect("legacy Task without dropped_words must deserialize");
    assert!(legacy_task.dropped_words.is_empty());
    assert!(
        serde_json::to_value(&legacy_task)
            .unwrap()
            .get("dropped_words")
            .is_none(),
        "empty dropped_words must be omitted"
    );

    let mut dropped_task = legacy_task;
    dropped_task.dropped_words = vec!["nine".to_owned(), "ten".to_owned()];
    let encoded = serde_json::to_value(&dropped_task).unwrap();
    assert_eq!(encoded["dropped_words"], json!(["nine", "ten"]));
    assert_eq!(
        serde_json::from_value::<Task>(encoded).unwrap(),
        dropped_task
    );
}

#[test]
fn task_partial_matches_is_strictly_additive() {
    let ts = "2026-11-06T12:00:00Z";
    let legacy_task: Task = serde_json::from_value(json!({
        "id": "app-1",
        "board": "app",
        "parent": null,
        "title": "Legacy",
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
        "created_at": ts,
        "updated_at": ts,
    }))
    .expect("legacy Task without partial_matches must deserialize");
    assert_eq!(legacy_task.partial_matches, 0);
    assert!(legacy_task.partial_match_boards.is_empty());
    let legacy_encoded = serde_json::to_value(&legacy_task).unwrap();
    assert!(
        legacy_encoded.get("partial_matches").is_none(),
        "zero partial_matches must be omitted"
    );
    assert!(
        legacy_encoded.get("partial_match_boards").is_none(),
        "empty partial_match_boards must be omitted"
    );

    let mut partial_task = legacy_task;
    partial_task.partial_matches = 2;
    partial_task.partial_match_boards = vec!["vps".parse().unwrap()];
    let encoded = serde_json::to_value(&partial_task).unwrap();
    assert_eq!(encoded["partial_matches"], json!(2));
    assert_eq!(encoded["partial_match_boards"], json!(["vps"]));
    assert_eq!(
        serde_json::from_value::<Task>(encoded).unwrap(),
        partial_task
    );
}

#[test]
fn approved_task_expedite_wire_contract() {
    let req = ApprovedTaskExpedite {
        said: "Expedite those.".to_owned(),
        expedited: true,
    };
    let encoded = serde_json::to_value(&req).unwrap();
    assert_eq!(
        encoded,
        json!({ "said": "Expedite those.", "expedited": true })
    );
    assert_eq!(
        serde_json::from_value::<ApprovedTaskExpedite>(encoded).unwrap(),
        req
    );
    // `expedited` is required and unknown fields are rejected.
    assert!(serde_json::from_value::<ApprovedTaskExpedite>(json!({ "said": "go" })).is_err());
    assert!(
        serde_json::from_value::<ApprovedTaskExpedite>(json!({
            "said": "go",
            "expedited": false,
            "extra": 1
        }))
        .is_err()
    );
}

#[test]
fn typed_proposal_fields_are_strictly_additive() {
    let ts = "2026-11-06T12:00:00Z";
    let legacy_task: Task = serde_json::from_value(json!({
        "id": "app-1",
        "board": "app",
        "parent": null,
        "title": "Legacy",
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
        "created_at": ts,
        "updated_at": ts,
    }))
    .expect("legacy Task without is_proposal must deserialize");
    assert_eq!(legacy_task.is_proposal, None);
    assert!(
        serde_json::to_value(&legacy_task)
            .unwrap()
            .get("is_proposal")
            .is_none(),
        "None is_proposal must be omitted"
    );

    let mut prop_task = legacy_task.clone();
    prop_task.is_proposal = Some(true);
    prop_task.proposal = true;
    prop_task.auto = false;
    prop_task.ready = false;
    let encoded = serde_json::to_value(&prop_task).unwrap();
    assert_eq!(encoded["is_proposal"], true);
    assert_eq!(serde_json::from_value::<Task>(encoded).unwrap(), prop_task);
    assert!(prop_task.is_pending_proposal());

    // Explicit `is_proposal: Some(false)` from a current server overrides a `Proposal:` body
    // so human-only or user-cleared tasks are never misclassified by clients.
    let mut explicit_non_proposal = legacy_task;
    explicit_non_proposal.is_proposal = Some(false);
    explicit_non_proposal.proposal = false;
    explicit_non_proposal.auto = false;
    explicit_non_proposal.body = "Proposal: body text on a user-cleared non-proposal".to_owned();
    assert!(!explicit_non_proposal.is_unaccepted_proposal());
    assert!(!explicit_non_proposal.is_pending_proposal());
    let encoded_false = serde_json::to_value(&explicit_non_proposal).unwrap();
    assert_eq!(encoded_false["is_proposal"], false);
    assert_eq!(
        serde_json::from_value::<Task>(encoded_false).unwrap(),
        explicit_non_proposal
    );

    let legacy_create: CreateTask = serde_json::from_value(json!({
        "board": "app",
        "agent": "t3:a",
        "title": "Plain"
    }))
    .expect("legacy CreateTask without proposal");
    assert_eq!(legacy_create.proposal, None);
    assert!(
        serde_json::to_value(&legacy_create)
            .unwrap()
            .get("proposal")
            .is_none(),
        "None CreateTask.proposal must be omitted"
    );
    let explicit_create: CreateTask = serde_json::from_value(json!({
        "board": "app",
        "agent": "t3:a",
        "title": "Plain",
        "proposal": true
    }))
    .expect("CreateTask with proposal=true");
    assert_eq!(explicit_create.proposal, Some(true));
    assert_eq!(
        serde_json::to_value(&explicit_create).unwrap()["proposal"],
        true
    );

    let legacy_update: UpdateTask =
        serde_json::from_value(json!({ "version": 1 })).expect("legacy UpdateTask");
    assert_eq!(legacy_update.proposal, None);
    assert!(
        serde_json::to_value(&legacy_update)
            .unwrap()
            .get("proposal")
            .is_none(),
        "None UpdateTask.proposal must be omitted"
    );
    let toggle_update: UpdateTask = serde_json::from_value(json!({
        "version": 1,
        "proposal": false
    }))
    .expect("UpdateTask with proposal=false");
    assert_eq!(toggle_update.proposal, Some(false));
    assert_eq!(
        serde_json::to_value(&toggle_update).unwrap()["proposal"],
        false
    );
}

#[test]
fn update_task_parent_is_additive_and_distinguishes_absent_null_and_set() {
    let legacy_update: UpdateTask =
        serde_json::from_value(json!({ "version": 1 })).expect("legacy UpdateTask without parent");
    assert_eq!(legacy_update.parent, None);
    assert!(
        serde_json::to_value(&legacy_update)
            .unwrap()
            .get("parent")
            .is_none(),
        "absent UpdateTask.parent must be omitted"
    );

    let clear_parent: UpdateTask = serde_json::from_value(json!({
        "version": 1,
        "parent": null
    }))
    .expect("UpdateTask with parent=null");
    assert_eq!(clear_parent.parent, Some(None));
    assert_eq!(
        serde_json::to_value(&clear_parent).unwrap().get("parent"),
        Some(&Value::Null)
    );

    let set_parent: UpdateTask = serde_json::from_value(json!({
        "version": 1,
        "parent": "factory-42"
    }))
    .expect("UpdateTask with parent=<id>");
    assert_eq!(set_parent.parent, Some(Some("factory-42".parse().unwrap())));
    assert_eq!(
        serde_json::to_value(&set_parent).unwrap()["parent"],
        json!("factory-42")
    );

    assert!(
        serde_json::from_value::<UpdateTask>(json!({
            "version": 1,
            "parent": "not a task id"
        }))
        .is_err(),
        "invalid task id in UpdateTask.parent must fail deserialization"
    );
}

#[test]
fn non_t3_harness_agent_and_runtime_v1_round_trip_and_unknown_decode() {
    let ts = "2026-11-06T12:00:00Z";
    for (id, runtime_wire, expected_source, expected_runtime) in [
        ("acp:run-1", "acp", AgentSource::Acp, Runtime::Acp),
        ("pi:sess-2", "pi", AgentSource::Pi, Runtime::Pi),
        (
            "opencode:ses_3",
            "opencode",
            AgentSource::Opencode,
            Runtime::Opencode,
        ),
        (
            "herder:worker-4",
            "herder",
            AgentSource::Herder,
            Runtime::Herder,
        ),
        ("script:ci", "script", AgentSource::Script, Runtime::Script),
        (
            "pi:future-5",
            "future_harness_v2",
            AgentSource::Pi,
            Runtime::Unknown,
        ),
    ] {
        let agent: Agent = serde_json::from_value(json!({
            "id": id,
            "handle": format!("{}:abcd", expected_source.as_str()),
            "runtime": runtime_wire,
            "device": "mac",
            "role": "worker",
            "title": null,
            "repo": null,
            "branch": null,
            "cwd": null,
            "native_ids": {},
            "forked_from": null,
            "state": "running",
            "paused_until": null,
            "boards": [],
            "last_seen": ts,
            "created_at": ts
        }))
        .expect("Agent with non-T3 harness source/runtime must deserialize");
        assert_eq!(agent.id.source(), expected_source);
        assert_eq!(agent.runtime, expected_runtime);
        assert_eq!(agent.parent_agent, None);
        assert_eq!(agent.wakeable, None);
        assert!(!agent.is_wakeable());
    }
}

#[test]
fn agent_parent_wakeable_and_heartbeat_harness_holds_are_v1_additive() {
    let ts = "2026-11-06T12:00:00Z";
    // Older server omitting parent_agent and wakeable: T3 falls back to wakeable=true and
    // effective_parent_agent parses t3:<t3_parent>.
    let legacy_t3: Agent = serde_json::from_value(json!({
        "id": "t3:child-1",
        "handle": "t3:abcd",
        "runtime": "claude",
        "device": "mac",
        "role": "worker",
        "title": null,
        "repo": null,
        "branch": null,
        "cwd": null,
        "native_ids": { "t3_thread": "child-1", "t3_parent": "parent-1" },
        "forked_from": null,
        "state": "running",
        "paused_until": null,
        "boards": [],
        "last_seen": ts,
        "created_at": ts
    }))
    .unwrap();
    assert_eq!(legacy_t3.parent_agent, None);
    assert_eq!(legacy_t3.wakeable, None);
    assert!(legacy_t3.is_wakeable());
    assert_eq!(
        legacy_t3
            .effective_parent_agent()
            .as_ref()
            .map(AgentId::as_str),
        Some("t3:parent-1")
    );

    // Additive AgentSource::Orca (`orca:<uuid>`) defaults to wakeable=true when omitted.
    let orca: Agent = serde_json::from_value(json!({
        "id": "orca:3540ecf3-47c3-4876-b825-81bf5d6b3595",
        "handle": "orca:abcd",
        "runtime": "antigravity",
        "device": "mac",
        "role": "worker",
        "title": null,
        "repo": null,
        "branch": null,
        "cwd": null,
        "native_ids": { "orca_session_id": "3540ecf3-47c3-4876-b825-81bf5d6b3595" },
        "forked_from": null,
        "state": "running",
        "paused_until": null,
        "boards": [],
        "last_seen": ts,
        "created_at": ts
    }))
    .unwrap();
    assert_eq!(orca.id.source(), AgentSource::Orca);
    assert_eq!(orca.id.source().as_str(), "orca");
    assert_eq!(orca.id.native(), "3540ecf3-47c3-4876-b825-81bf5d6b3595");
    assert!(orca.is_wakeable());

    // Current server sending explicit parent_agent and wakeable for non-T3 harness.
    let herder: Agent = serde_json::from_value(json!({
        "id": "herder:child-2",
        "handle": "herder:1234",
        "runtime": "herder",
        "device": "mac",
        "role": "worker",
        "title": null,
        "repo": null,
        "branch": null,
        "cwd": null,
        "native_ids": {},
        "forked_from": null,
        "parent_agent": "herder:root-1",
        "wakeable": true,
        "state": "idle",
        "paused_until": null,
        "boards": [],
        "last_seen": ts,
        "created_at": ts
    }))
    .unwrap();
    assert_eq!(
        herder
            .effective_parent_agent()
            .as_ref()
            .map(AgentId::as_str),
        Some("herder:root-1")
    );
    assert!(herder.is_wakeable());

    // RegisterAgent omitting parent_agent/wakeable decodes cleanly and omits them on serialize.
    let legacy_reg: RegisterAgent = serde_json::from_value(json!({
        "id": "pi:s1",
        "runtime": "pi",
        "device": "mac",
        "title": null,
        "repo": null,
        "branch": null,
        "cwd": null,
        "forked_from": null
    }))
    .unwrap();
    assert_eq!(legacy_reg.parent_agent, None);
    assert_eq!(legacy_reg.wakeable, None);
    let encoded_reg = serde_json::to_value(&legacy_reg).unwrap();
    assert!(encoded_reg.get("parent_agent").is_none());
    assert!(encoded_reg.get("wakeable").is_none());

    // DeviceHeartbeat harness_list_holds is strictly additive and HarnessListHold defaults harness="t3".
    let hb: DeviceHeartbeat = serde_json::from_value(json!({
        "harness_list_holds": [
            { "project": "/work/a", "error": "down" },
            { "harness": "herder", "project": "/work/b", "error": "timeout" }
        ]
    }))
    .unwrap();
    let holds = hb.harness_list_holds.unwrap();
    assert_eq!(holds.len(), 2);
    assert_eq!(holds[0].harness, "t3");
    assert_eq!(holds[1].harness, "herder");
}

#[test]
fn surface_task_wire_types_are_additive() {
    let empty_req: SurfaceTaskRequest = serde_json::from_value(json!({})).unwrap();
    assert_eq!(empty_req, SurfaceTaskRequest::default());
    assert_eq!(serde_json::to_value(&empty_req).unwrap(), json!({}));

    let full_req = SurfaceTaskRequest {
        device: Some("mac-pro".parse().unwrap()),
        ask_id: Some(42),
    };
    let encoded_req = serde_json::to_value(&full_req).unwrap();
    assert_eq!(encoded_req, json!({ "device": "mac-pro", "ask_id": 42 }));
    assert_eq!(
        serde_json::from_value::<SurfaceTaskRequest>(encoded_req).unwrap(),
        full_req
    );

    let ts = "2026-12-26T00:00:00Z";
    let minimal_resp: SurfaceTaskResponse = serde_json::from_value(json!({
        "task": {
            "id": "app-1",
            "board": "app",
            "parent": null,
            "title": "Surface me",
            "body": "",
            "acceptance": "",
            "status": "doing",
            "priority": "p2",
            "blocked_reason": null,
            "owner": "t3:thr-1",
            "owner_stale": false,
            "blockers": [],
            "ready": false,
            "auto": true,
            "created_by": "acp:run-1",
            "version": 2,
            "created_at": ts,
            "updated_at": ts
        },
        "device": "mac-pro",
        "host_kind": "t3",
        "session_id": "thr-1",
        "agent_id": "t3:thr-1"
    }))
    .unwrap();
    assert_eq!(minimal_resp.deep_link, None);
    assert_eq!(minimal_resp.worktree, None);
    assert_eq!(minimal_resp.worktree_id, None);
    assert_eq!(minimal_resp.branch, None);
    assert_eq!(minimal_resp.transcript_path, None);
    assert_eq!(minimal_resp.ask_id, None);
    assert_eq!(minimal_resp.note_id, None);
    assert_eq!(minimal_resp.previous_owner, None);
    let minimal_encoded = serde_json::to_value(&minimal_resp).unwrap();
    assert!(
        minimal_encoded.get("worktree_id").is_none(),
        "optional worktree_id must be omitted when None"
    );

    let mut with_wt_id = minimal_resp.clone();
    with_wt_id.worktree_id = Some("repo-1::/tmp/wt-app-1".to_owned());
    let encoded_with_wt_id = serde_json::to_value(&with_wt_id).unwrap();
    assert_eq!(
        encoded_with_wt_id["worktree_id"],
        json!("repo-1::/tmp/wt-app-1")
    );
    assert_eq!(
        serde_json::from_value::<SurfaceTaskResponse>(encoded_with_wt_id).unwrap(),
        with_wt_id
    );
}

#[test]
fn run_reason_is_v1_additive_and_omitted_when_none() {
    let ts = "2026-12-28T04:00:00Z";
    // Older server omitting `reason` decodes cleanly with `reason: None`.
    let legacy: Run = serde_json::from_value(json!({
        "id": "run-0123456789abcdef01234567",
        "kind": "merge",
        "device": "mac-pro",
        "runner": "deterministic",
        "state": "failed",
        "created_at": ts,
        "updated_at": ts
    }))
    .expect("legacy Run JSON without reason must deserialize");
    assert_eq!(legacy.reason, None);

    // `reason: None` is omitted from serialized JSON so older clients/servers stay compact.
    let encoded_none = serde_json::to_value(&legacy).unwrap();
    assert!(
        encoded_none.get("reason").is_none(),
        "Run.reason must be omitted when None: {encoded_none}"
    );

    // `reason: Some(...)` serializes and round-trips cleanly.
    let mut with_reason = legacy.clone();
    with_reason.reason = Some("gh pr merge failed: checks red".to_owned());
    let encoded_some = serde_json::to_value(&with_reason).unwrap();
    assert_eq!(
        encoded_some["reason"],
        json!("gh pr merge failed: checks red")
    );
    assert_eq!(
        serde_json::from_value::<Run>(encoded_some).unwrap(),
        with_reason
    );
}

#[test]
fn ask_task_change_and_approved_task_drop_are_v1_additive() {
    let ts = "2026-12-30T16:00:00Z";
    // Older server omitting `task_change` on `Ask` decodes cleanly with `task_change: None`.
    let legacy: Ask = serde_json::from_value(json!({
        "id": 283,
        "board": "dotfiles",
        "task": "dotfiles-1223",
        "agent": "orca:6f22",
        "kind": "action",
        "question": "Drop dotfiles-1223?",
        "options": ["Apply: drop dotfiles-1223", "Keep in Icebox"],
        "status": "open",
        "answer": null,
        "answered_via": null,
        "created_at": ts,
        "answered_at": null
    }))
    .expect("legacy Ask JSON without task_change must deserialize");
    assert_eq!(legacy.task_change, None);
    let encoded_none = serde_json::to_value(&legacy).unwrap();
    assert!(
        encoded_none.get("task_change").is_none(),
        "Ask.task_change must be omitted when None: {encoded_none}"
    );

    let tc = TaskChange {
        drop: true,
        reason: Some("Moved to football-manager-1".to_owned()),
    };
    let tid: TaskId = "dotfiles-1223".parse().unwrap();
    assert_eq!(tc.approving_option(&tid), "Apply: drop dotfiles-1223");
    assert!(!tc.is_empty());
    assert!(TaskChange::default().is_empty());

    let mut with_tc = legacy.clone();
    with_tc.task_change = Some(tc.clone());
    let encoded_some = serde_json::to_value(&with_tc).unwrap();
    assert_eq!(
        encoded_some["task_change"],
        json!({ "drop": true, "reason": "Moved to football-manager-1" })
    );
    assert_eq!(
        serde_json::from_value::<Ask>(encoded_some).unwrap(),
        with_tc
    );

    // `TaskChange` and `ApprovedTaskDrop` reject unknown fields (`deny_unknown_fields`).
    assert!(serde_json::from_value::<TaskChange>(json!({ "drop": true, "extra": 1 })).is_err());
    let drop_req = ApprovedTaskDrop {
        said: "drop dotfiles-1223".to_owned(),
        reason: Some("moved".to_owned()),
    };
    let drop_json = serde_json::to_value(&drop_req).unwrap();
    assert_eq!(
        serde_json::from_value::<ApprovedTaskDrop>(drop_json).unwrap(),
        drop_req
    );
    assert!(
        serde_json::from_value::<ApprovedTaskDrop>(json!({ "said": "drop it", "extra": 1 }))
            .is_err()
    );
}

#[test]
fn device_memory_snapshot_is_v1_additive_and_omitted_when_none() {
    let ts = "2026-12-31T16:00:00Z";
    // Legacy DeviceEntry, DeviceHeartbeat, and DispatchClaimRequest omitting `memory` decode cleanly.
    let legacy_entry: DeviceEntry = serde_json::from_value(json!({
        "name": "laptop-air",
        "status": "online",
        "free_units": 4,
        "heartbeat_at": ts
    }))
    .expect("legacy DeviceEntry without memory must deserialize");
    assert_eq!(legacy_entry.memory, None);
    let encoded_entry_none = serde_json::to_value(&legacy_entry).unwrap();
    assert!(
        encoded_entry_none.get("memory").is_none(),
        "DeviceEntry.memory must be omitted when None: {encoded_entry_none}"
    );

    let legacy_hb: DeviceHeartbeat = serde_json::from_value(json!({
        "os": "macos",
        "free_units": 4
    }))
    .expect("legacy DeviceHeartbeat without memory must deserialize");
    assert_eq!(legacy_hb.memory, None);
    assert!(
        serde_json::to_value(&legacy_hb)
            .unwrap()
            .get("memory")
            .is_none()
    );

    let legacy_claim: DispatchClaimRequest = serde_json::from_value(json!({
        "device": "laptop-air",
        "free_units": 4
    }))
    .expect("legacy DispatchClaimRequest without memory must deserialize");
    assert_eq!(legacy_claim.memory, None);
    assert!(
        serde_json::to_value(&legacy_claim)
            .unwrap()
            .get("memory")
            .is_none()
    );

    // Empty DeviceMemorySnapshot JSON deserializes with safe defaults.
    let empty_snap: DeviceMemorySnapshot =
        serde_json::from_value(json!({})).expect("empty DeviceMemorySnapshot must deserialize");
    assert_eq!(empty_snap, DeviceMemorySnapshot::default());
    assert!(!empty_snap.is_pressured());

    // Full snapshot round-trips cleanly across all three wire types.
    let snap = DeviceMemorySnapshot {
        total_gib: Some(16.0),
        avail_gib: Some(2.1),
        free_pct: Some(18.0),
        pressure_level: Some(2),
        swap_used_gib: Some(1.25),
        psi_some_avg10: None,
        psi_full_avg10: None,
        gate_tripped: true,
        startup_reserved_gib: Some(2.0),
    };
    assert!(snap.is_pressured());

    let mut entry = legacy_entry;
    entry.memory = Some(snap.clone());
    let encoded_entry = serde_json::to_value(&entry).unwrap();
    assert_eq!(encoded_entry["memory"]["avail_gib"], json!(2.1));
    assert_eq!(encoded_entry["memory"]["gate_tripped"], json!(true));
    assert!(encoded_entry["memory"].get("psi_some_avg10").is_none());
    assert_eq!(
        serde_json::from_value::<DeviceEntry>(encoded_entry).unwrap(),
        entry
    );

    let mut hb = legacy_hb;
    hb.memory = Some(snap.clone());
    assert_eq!(
        serde_json::from_value::<DeviceHeartbeat>(serde_json::to_value(&hb).unwrap()).unwrap(),
        hb
    );

    let mut claim = legacy_claim;
    claim.memory = Some(snap);
    assert_eq!(
        serde_json::from_value::<DispatchClaimRequest>(serde_json::to_value(&claim).unwrap())
            .unwrap(),
        claim
    );
}
