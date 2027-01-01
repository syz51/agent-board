use board_proto::{
    Agent, AgentId, AgentRole, AgentSource, AgentState, AgentStateUpdate, AgentStopRecord,
    BoardSlug, DeviceName, EventType, Handoff, NoteKind, PutHandoff, RegisterAgent, Runtime,
    TaskId,
};
use rusqlite::{OptionalExtension, params};
use sha2::{Digest, Sha256};

use crate::auth::{check_known_agent_id, cross_device_agent_forbidden, hex};
use crate::db::{Ctx, enum_str, parse_enum, parse_id, ts};
use crate::error::{Result, conflict, invalid};
use crate::ops::{expires, join_board, note_agent_seen, touch_agent};
use crate::store::{agent_missing, find_handoff, get_agent, load_agents};
use crate::text::{check_line, check_line_or, check_text, normalize_repo};

/// A validated registration.
pub(crate) struct Registration {
    pub req: RegisterAgent,
    pub repo: Option<String>,
}

pub(crate) fn validate_register(req: RegisterAgent) -> Result<Registration> {
    check_known_agent_id("id", &req.id)?;
    if let Some(forked_from) = &req.forked_from {
        check_known_agent_id("forked_from", forked_from)?;
    }
    if let Some(parent_agent) = &req.parent_agent {
        check_known_agent_id("parent_agent", parent_agent)?;
    }
    if req.runtime == Runtime::Unknown {
        return Err(invalid(
            "unknown runtime",
            "send a supported runtime (claude, codex, opencode, antigravity, acp, pi, herder, script)",
        ));
    }
    if let Some(title) = &req.title {
        // A thread's title: there is no body to move detail to.
        check_line_or("title", title, board_proto::AGENT_TITLE_CHARS_MAX, None)?;
    }
    if let Some(branch) = &req.branch {
        check_line("branch", branch, 200)?;
    }
    if let Some(cwd) = &req.cwd {
        check_line("cwd", cwd, 1000)?;
    }
    if req.native_ids.len() > 20 {
        return Err(invalid(
            "native_ids has more than 20 entries",
            "send at most 20 native ids",
        ));
    }
    for (key, value) in &req.native_ids {
        check_line("native_ids key", key, 64)?;
        check_line("native_ids value", value, board_proto::NATIVE_ID_CHARS_MAX)?;
        // The web view links these keys, so only https:// links are kept.
        if matches!(key.as_str(), "t3_link" | "thread_link" | "session_link")
            && (!value.starts_with(board_proto::T3_LINK_PREFIX)
                || value.len() == board_proto::T3_LINK_PREFIX.len()
                || value.chars().any(char::is_whitespace))
        {
            return Err(invalid(
                format!("native_ids {key} is not an https:// link"),
                format!("send the session's https:// link as {key}, or leave it out"),
            ));
        }
    }
    if let Some(device) = req.id.dispatch_device()
        && device != req.device
    {
        return Err(invalid(
            format!(
                "{} is the dispatch agent of device {device}, not of {}",
                req.id, req.device
            ),
            format!("send device={device}, or register your own device's dispatch:<device>"),
        ));
    }
    if req.forked_from.as_ref() == Some(&req.id) {
        return Err(invalid(
            "forked_from names the agent itself",
            "send the id of the agent this one was forked from, or leave it out",
        ));
    }
    if req.parent_agent.as_ref() == Some(&req.id) {
        return Err(invalid(
            "parent_agent names the agent itself",
            "send the id of the agent that delegated this one, or leave it out",
        ));
    }
    let repo = req.repo.as_deref().map(normalize_repo).transpose()?;
    Ok(Registration { req, repo })
}

/// Resolves the normalized `parent_agent` from a registration: explicit `req.parent_agent`
/// wins, falling back to `t3:<native_ids["t3_parent"]>` for legacy T3 callers. Self-parent
/// values from legacy `t3_parent` are ignored.
fn effective_parent_agent(req: &RegisterAgent) -> Option<AgentId> {
    if let Some(parent) = &req.parent_agent {
        return Some(parent.clone());
    }
    let raw = req.native_ids.get("t3_parent")?.trim();
    if raw.is_empty() {
        return None;
    }
    format!("t3:{raw}")
        .parse::<AgentId>()
        .ok()
        .filter(|parent| parent != &req.id)
}

/// The handle for a new agent: its source plus the shortest unused hex prefix (at least
/// four characters) of the SHA-256 of its id. A dispatch agent's handle is its id, which is
/// short and unique: one per device. A script agent keeps `script:<name>` directly when
/// `<name>` is at most 40 characters and unused, falling back to a hashed `script:<hex>`
/// handle otherwise. Stored, so it never changes.
fn new_handle(cx: &Ctx<'_>, id: &AgentId) -> Result<String> {
    let prefix = match id.source() {
        AgentSource::Dispatch => return Ok(id.to_string()),
        AgentSource::Script => {
            if id.native().len() <= 40
                && !cx.exists("SELECT 1 FROM agents WHERE handle = ?1", [id.as_str()])?
            {
                return Ok(id.to_string());
            }
            "script"
        }
        other => other.as_str(),
    };
    let digest = hex(&Sha256::digest(id.as_str().as_bytes()));
    for len in 4..=digest.len() {
        let handle = format!("{prefix}:{}", &digest[..len]);
        if !cx.exists("SELECT 1 FROM agents WHERE handle = ?1", [&handle])? {
            return Ok(handle);
        }
    }
    unreachable!("a full SHA-256 is unique among agents with distinct ids")
}

pub(crate) fn register(
    cx: &mut Ctx<'_>,
    reg: Registration,
    allow_device_move: bool,
) -> Result<Agent> {
    struct PreviousAgent {
        device: DeviceName,
        repo: Option<String>,
        branch: Option<String>,
        state: String,
        role: String,
    }

    let Registration { req, repo } = reg;
    let native_ids = serde_json::to_string(&req.native_ids).expect("maps serialize");
    let previous = cx
        .db
        .query_row(
            "SELECT device, repo, branch, state, role FROM agents WHERE id = ?1",
            [req.id.as_str()],
            |r| {
                Ok(PreviousAgent {
                    device: parse_id(&r.get::<_, String>(0)?)?,
                    repo: r.get(1)?,
                    branch: r.get(2)?,
                    state: r.get(3)?,
                    role: r.get(4)?,
                })
            },
        )
        .optional()?;
    // Close the read-to-write TOCTOU window after `Caller::from_request_parts`:
    // a non-user device token cannot move an existing agent to another device.
    if let Some(prev) = &previous
        && prev.device != req.device
        && !allow_device_move
    {
        return Err(cross_device_agent_forbidden(
            &req.id,
            &prev.device,
            &req.device,
        ));
    }
    // The session-start hook registers every agent as a worker; an agent named as a
    // board's coordinator keeps that role, and the title its device's daemon gave it (the
    // board's name), which a worker's registration (the thread's own title) would replace.
    let coordinates = cx.exists(
        "SELECT 1 FROM boards WHERE coordinator = ?1",
        [req.id.as_str()],
    )?;
    let role = if coordinates {
        AgentRole::Coordinator
    } else {
        req.role
    };
    // The daemon registers its coordinator before it claims the lease: a worker's
    // registration landing in between keeps the coordinator's title too.
    let was_coordinator = previous
        .as_ref()
        .is_some_and(|p| p.role == enum_str(&AgentRole::Coordinator));
    let title = req
        .title
        .as_deref()
        .filter(|_| req.role == AgentRole::Coordinator || !(coordinates || was_coordinator));
    let now = cx.now_ms();
    let is_new = previous.is_none();
    let parent_agent = effective_parent_agent(&req);
    if is_new {
        let handle = new_handle(cx, &req.id)?;
        // A new agent's cursor starts at the present: older events are not news to it.
        let cursor = cx.max_seq()?;
        let wakeable = req
            .wakeable
            .unwrap_or_else(|| matches!(req.id.source(), AgentSource::T3 | AgentSource::Orca));
        cx.db.execute(
            "INSERT INTO agents (id, handle, runtime, device, role, title, repo, branch, cwd, \
             native_ids, forked_from, parent_agent, wakeable, state, paused_until, last_seen, \
             created_at, cursor) \
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, 'running', NULL, \
             ?14, ?14, ?15)",
            params![
                req.id.as_str(),
                handle,
                enum_str(&req.runtime),
                req.device.as_str(),
                enum_str(&role),
                title,
                repo,
                req.branch,
                req.cwd,
                native_ids,
                req.forked_from.as_ref().map(AgentId::as_str),
                parent_agent.as_ref().map(AgentId::as_str),
                wakeable,
                now,
                cursor,
            ],
        )?;
    } else {
        cx.db.execute(
            // A title, native id, parent_agent or wakeable left out keeps the stored one;
            // repo, branch and cwd say where the agent runs now, so they are replaced.
            "UPDATE agents SET runtime = ?2, device = ?3, role = ?4, title = COALESCE(?5, title), \
             repo = ?6, branch = ?7, cwd = ?8, native_ids = json_patch(native_ids, ?9), \
             forked_from = COALESCE(?10, forked_from), \
             parent_agent = COALESCE(?11, parent_agent), \
             wakeable = COALESCE(?12, wakeable), \
             state = 'running', paused_until = NULL, last_seen = ?13 WHERE id = ?1",
            params![
                req.id.as_str(),
                enum_str(&req.runtime),
                req.device.as_str(),
                enum_str(&role),
                title,
                repo,
                req.branch,
                req.cwd,
                native_ids,
                req.forked_from.as_ref().map(AgentId::as_str),
                parent_agent.as_ref().map(AgentId::as_str),
                req.wakeable,
                now,
            ],
        )?;
    }
    // A registration marks the agent running, such as a T3 thread resumed after its idle
    // session was closed: announced like any state change, so followers such as the device
    // daemon see it.
    if let Some(prev) = &previous
        && prev.state != "running"
    {
        cx.emit(
            None,
            req.id.as_str(),
            EventType::AgentStateChanged,
            None,
            serde_json::json!({
                "from": prev.state,
                "to": AgentState::Running,
                "paused_until": null,
            }),
        )?;
    }
    let moved = previous
        .is_some_and(|p| p.device != req.device || p.repo != repo || p.branch != req.branch);
    if is_new || moved {
        cx.emit(
            None,
            req.id.as_str(),
            EventType::AgentRegistered,
            None,
            serde_json::json!({
                "new": is_new,
                "runtime": req.runtime,
                "device": req.device,
                "repo": repo,
                "branch": req.branch,
                "forked_from": req.forked_from,
            }),
        )?;
    }
    if let Some(repo) = &repo {
        for board in boards_for_repo(cx, repo)? {
            join_board(cx, &board, &req.id)?;
        }
    }
    let agent = get_agent(cx, &req.id)?;
    crate::ops::runs::upsert_for_registered_agent(cx, &agent)?;
    Ok(agent)
}

/// Active boards that cover `repo`.
pub(crate) fn boards_for_repo(cx: &Ctx<'_>, repo: &str) -> Result<Vec<board_proto::BoardSlug>> {
    Ok(cx
        .db
        .prepare_cached(
            "SELECT b.slug FROM boards b, json_each(b.repos) r \
             WHERE r.value = ?1 AND b.status = 'active' ORDER BY b.slug",
        )?
        .query_map([repo], |r| parse_id(&r.get::<_, String>(0)?))?
        .collect::<rusqlite::Result<Vec<_>>>()?)
}

/// How long an unseen agent stays in a board's listing: its membership and record stay, so
/// it comes back when it is seen again, and `state=ended` lists the ended ones.
const UNSEEN_LISTED_MS: i64 = 7 * 86_400_000;

/// Agents, by board and state. A board's listing leaves out agents not seen for more than a
/// week, whatever their state (a session that crashed never sends `ended`), unless the
/// request asks for `state=ended`. Kept are agents that wait: for a usage-limit reset still
/// ahead (paused, or ended meanwhile), or paused with no reset, for the user. So is the
/// board's coordinator while its lease is live, since the daemon renews the lease without
/// marking the agent seen. So the listing does not grow with every session the board ever
/// had; the unfiltered listing stays complete, as clients use it to name agents.
pub(crate) fn list(
    cx: &Ctx<'_>,
    board: Option<&board_proto::BoardSlug>,
    state: Option<AgentState>,
    has_paused_until: Option<bool>,
) -> Result<Vec<Agent>> {
    let board = board.map(|b| b.as_str().to_owned());
    let now = cx.now_ms();
    let unseen_before = now - UNSEEN_LISTED_MS;
    let mut filter = vec!["1 = 1"];
    let mut params: crate::store::NamedParams<'_> = Vec::new();
    if board.is_some() && state != Some(AgentState::Ended) {
        filter.push(
            "(last_seen >= :unseen_before \
             OR paused_until > :now \
             OR (state = 'paused' AND paused_until IS NULL) \
             OR id IN (SELECT coordinator FROM boards \
                       WHERE slug = :board AND coordinator_expires_at > :now))",
        );
        params.push((":unseen_before", &unseen_before));
        params.push((":now", &now));
    }
    let state = state.map(|s| enum_str(&s));
    if let Some(board) = &board {
        filter.push("id IN (SELECT agent FROM board_members WHERE board = :board)");
        params.push((":board", board));
    }
    if let Some(state) = &state {
        filter.push("state = :state");
        params.push((":state", state));
    }
    if let Some(has_paused_until) = has_paused_until {
        filter.push(if has_paused_until {
            "paused_until IS NOT NULL"
        } else {
            "paused_until IS NULL"
        });
    }
    load_agents(cx, &filter.join(" AND "), &params)
}

/// Maximum length of [`AgentStopRecord::cause`].
const STOP_CAUSE_CHARS_MAX: usize = 500;
/// Maximum number of boards named in [`AgentStopRecord::boards`].
const STOP_BOARDS_MAX: usize = 20;

pub(crate) fn validate_state(update: &AgentStateUpdate) -> Result<()> {
    if update.paused_until.is_some() && update.state != AgentState::Paused {
        return Err(invalid(
            "paused_until is only for state paused",
            "send state=paused with paused_until, or leave paused_until out",
        ));
    }
    if let Some(stop) = &update.stop {
        if stop.cause.trim().is_empty() {
            return Err(invalid(
                "stop.cause is empty",
                "send a non-empty cause describing why the turn stopped",
            ));
        }
        check_line("stop.cause", &stop.cause, STOP_CAUSE_CHARS_MAX)?;
        if let Some(link) = &stop.thread_link {
            check_line("stop.thread_link", link, board_proto::NATIVE_ID_CHARS_MAX)?;
            if !link.starts_with(board_proto::T3_LINK_PREFIX)
                || link.len() == board_proto::T3_LINK_PREFIX.len()
                || link.chars().any(char::is_whitespace)
            {
                return Err(invalid(
                    "stop.thread_link is not an https:// link",
                    "send the thread's https:// link as stop.thread_link, or leave it out",
                ));
            }
        }
        if stop.boards.len() > STOP_BOARDS_MAX {
            return Err(invalid(
                format!("stop.boards has more than {STOP_BOARDS_MAX} entries"),
                format!("send at most {STOP_BOARDS_MAX} paused board slugs in stop.boards"),
            ));
        }
    }
    Ok(())
}

/// Records a durable stop note on every task `id` currently owns in `doing` and returns the
/// structured stop payload to attach to the `agent_state_changed` event (`agent-board-619`).
fn record_stop_notes(
    cx: &mut Ctx<'_>,
    id: &AgentId,
    device: &DeviceName,
    native_ids: &std::collections::BTreeMap<String, String>,
    stop: &AgentStopRecord,
) -> Result<serde_json::Value> {
    let stop_at = stop.at.unwrap_or(cx.now);
    let cause = stop.cause.trim();
    let thread_link = stop
        .thread_link
        .as_deref()
        .or_else(|| native_ids.get("session_link").map(String::as_str))
        .or_else(|| native_ids.get("thread_link").map(String::as_str))
        .or_else(|| native_ids.get("t3_link").map(String::as_str))
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let link_part = match thread_link {
        Some(link) => format!("thread {link}"),
        None => format!("agent {id}"),
    };
    let closing_part = if stop.closing_step_ran {
        "closing step ran: yes"
    } else {
        "closing step ran: no"
    };
    let text = format!(
        "Turn stopped at {} ({cause}): {link_part}; {closing_part}.",
        stop_at.to_rfc3339()
    );
    let doing: Vec<(TaskId, BoardSlug)> = cx
        .db
        .prepare_cached(
            "SELECT id, board FROM tasks WHERE owner = ?1 AND status = 'doing' ORDER BY id",
        )?
        .query_map([id.as_str()], |r| {
            Ok((
                parse_id::<TaskId>(&r.get::<_, String>(0)?)?,
                parse_id::<BoardSlug>(&r.get::<_, String>(1)?)?,
            ))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let mut boards: Vec<BoardSlug> = Vec::new();
    for slug in &stop.boards {
        if !boards.contains(slug) {
            boards.push(slug.clone());
        }
    }
    for (task_id, board) in doing {
        if !boards.contains(&board) {
            boards.push(board.clone());
        }
        // Insert directly instead of `tasks::add_note`, which calls `touch_agent` and
        // would revive an `ended` agent (e.g. a cancelled ACP managed run) back to `running`.
        cx.db.execute(
            "INSERT INTO notes (task, agent, kind, text, at) VALUES (?1, ?2, ?3, ?4, ?5)",
            params![
                task_id.as_str(),
                id.as_str(),
                enum_str(&NoteKind::Note),
                text.as_str(),
                cx.now_ms()
            ],
        )?;
        let note_id = cx.db.last_insert_rowid();
        cx.emit(
            Some(&board),
            id.as_str(),
            EventType::NoteAdded,
            Some(&task_id),
            serde_json::json!({ "note": note_id, "kind": NoteKind::Note }),
        )?;
    }
    Ok(serde_json::json!({
        "at": stop_at,
        "cause": cause,
        "closing_step_ran": stop.closing_step_ran,
        "thread_link": thread_link,
        "device": device,
        "boards": boards,
    }))
}

/// Heartbeat and lifecycle. Renews the agent's leases and coordinator lease; `ended`
/// releases its file leases instead. Its coordinator lease runs on: T3 ends a session left
/// idle for 30 minutes while the thread lives on, and the daemon of the lease's device
/// renews the lease while the thread is live, or releases it. An agent waiting for a usage-limit reset still ahead keeps that
/// `paused_until` when it is marked `ended`: T3 closes a session left idle for 30 minutes,
/// but the limit holds until the reset, so the daemon does not wake it before then.
pub(crate) fn set_state(cx: &mut Ctx<'_>, id: &AgentId, update: AgentStateUpdate) -> Result<Agent> {
    let (before, waited_until, device, native_ids_raw): (String, Option<i64>, DeviceName, String) =
        cx.db
            .query_row(
                "SELECT state, paused_until, device, native_ids FROM agents WHERE id = ?1",
                [id.as_str()],
                |r| {
                    Ok((
                        r.get(0)?,
                        r.get(1)?,
                        parse_id::<DeviceName>(&r.get::<_, String>(2)?)?,
                        r.get(3)?,
                    ))
                },
            )
            .optional()?
            .ok_or_else(|| agent_missing(id))?;
    let paused_until = match update.state {
        AgentState::Ended => waited_until.filter(|&until| until > cx.now_ms()).map(ts),
        _ => update.paused_until,
    };
    note_agent_seen(cx, id)?;
    // Advisory: cleaned and cut here, never a reason to refuse the state change.
    let said = match update.said.as_deref().and_then(board_proto::turn_ending) {
        Some(text) => crate::ops::updates::record_said(cx, id, &text)?,
        None => false,
    };
    let state = enum_str(&update.state);
    cx.db.execute(
        "UPDATE agents SET state = ?2, paused_until = ?3 WHERE id = ?1",
        params![
            id.as_str(),
            state,
            paused_until.map(|p| p.timestamp_millis())
        ],
    )?;
    let now = cx.now_ms();
    if update.state == AgentState::Ended {
        release_leases(cx, id)?;
        crate::ops::judges::end_agent(cx, id)?;
    } else {
        cx.db.execute(
            "UPDATE leases SET expires_at = MAX(expires_at, ?3) WHERE agent = ?1 AND expires_at > ?2",
            params![id.as_str(), now, expires(cx, cx.s.lease_ms())],
        )?;
        cx.db.execute(
            "UPDATE boards SET coordinator_expires_at = ?3 \
             WHERE coordinator = ?1 AND coordinator_expires_at > ?2",
            params![id.as_str(), now, expires(cx, cx.s.coordinator_ms())],
        )?;
    }
    let stop_payload = match update.stop.as_ref() {
        Some(stop) => {
            let native_ids: std::collections::BTreeMap<String, String> =
                serde_json::from_str(&native_ids_raw).unwrap_or_default();
            Some(record_stop_notes(cx, id, &device, &native_ids, stop)?)
        }
        None => None,
    };
    // A kept turn ending or stop record also announces itself, so views and daemons refresh.
    if before != state || update.state == AgentState::Paused || said || stop_payload.is_some() {
        let mut payload = serde_json::json!({
            "from": before,
            "to": update.state,
            "paused_until": paused_until,
        });
        if let Some(stop) = stop_payload {
            payload["stop"] = stop;
        }
        cx.emit(
            None,
            id.as_str(),
            EventType::AgentStateChanged,
            None,
            payload,
        )?;
    }
    crate::ops::runs::sync_for_agent_state(cx, id, update.state, update.token_usage.as_ref())?;
    get_agent(cx, id)
}

/// Ends each session that stopped without its end hook and returns how many it ended:
/// - Any session marked `running` and unseen for `owner_left_secs` (a crash or closed
///   terminal).
/// - Any Antigravity session (`runtime = 'antigravity'`) marked `idle` and unseen for
///   `owner_stale_after_secs` (24 hours by default): Antigravity defines no `SessionEnd`
///   hook, so abandoned standalone or T3-hosted Antigravity sessions would otherwise remain
///   `idle` indefinitely. Waiting until `owner_stale_after_secs` avoids falsely ending an
///   active interactive session waiting on the user or CI.
///
/// Skipped: an agent waiting for a usage-limit reset still ahead (`paused_until > now`),
/// one with a thread it delegated at work ([`DELEGATE_AT_WORK`]), a board's coordinator
/// while its lease is live, a live judge, a live managed run, and a device's dispatch
/// agent, which is no session. `last_seen` stays as it was, and the state-change event
/// names it as `unseen_since` with the actual previous state (`running` or `idle`), so the
/// spell away starts when the session stopped. Its file leases are released, as an end
/// releases them; its judge registrations stay, as its next call marks it running again.
/// Run by the sweeper.
///
/// [`DELEGATE_AT_WORK`]: crate::ops::tasks::DELEGATE_AT_WORK
pub(crate) fn end_unseen(cx: &mut Ctx<'_>) -> Result<usize> {
    let now = cx.now_ms();
    let running_cutoff = now - cx.s.owner_left_ms();
    let idle_cutoff = now - cx.s.stale_ms();
    let sql = format!(
        "SELECT a.id, a.state, a.last_seen FROM agents a \
         WHERE ((a.state = 'running' AND a.last_seen <= :running_cutoff) \
                OR (a.state = 'idle' AND a.runtime = 'antigravity' AND a.last_seen <= :idle_cutoff)) \
           AND (a.paused_until IS NULL OR a.paused_until <= :now) \
           AND a.id NOT LIKE 'dispatch:%' \
           AND NOT EXISTS (SELECT 1 FROM boards b \
                           WHERE b.coordinator = a.id AND b.coordinator_expires_at > :now) \
           AND NOT EXISTS (SELECT 1 FROM judges j WHERE j.agent = a.id AND {}) \
           AND NOT EXISTS (SELECT 1 FROM runs r WHERE r.agent_id = a.id AND {}) \
         ORDER BY a.id",
        crate::ops::judges::LIVE,
        crate::ops::runs::LIVE_MANAGED_RUN
    );
    let unseen: Vec<(AgentId, AgentState, i64)> = cx
        .db
        .prepare_cached(&sql)?
        .query_map(
            rusqlite::named_params! {
                ":running_cutoff": running_cutoff,
                ":idle_cutoff": idle_cutoff,
                ":now": now,
            },
            |r| {
                Ok((
                    parse_id(&r.get::<_, String>(0)?)?,
                    parse_enum(&r.get::<_, String>(1)?)?,
                    r.get(2)?,
                ))
            },
        )?
        .collect::<rusqlite::Result<_>>()?;
    let mut ended = 0;
    for (id, prev_state, last_seen) in unseen {
        if crate::ops::tasks::delegate_at_work(cx, &id)? {
            continue;
        }
        cx.db.execute(
            "UPDATE agents SET state = 'ended', paused_until = NULL WHERE id = ?1",
            [id.as_str()],
        )?;
        release_leases(cx, &id)?;
        crate::ops::runs::end_interactive_for_agent(cx, &id, None)?;
        cx.emit(
            None,
            id.as_str(),
            EventType::AgentStateChanged,
            None,
            serde_json::json!({
                "from": prev_state,
                "to": AgentState::Ended,
                "paused_until": null,
                "unseen_since": ts(last_seen),
            }),
        )?;
        ended += 1;
    }
    Ok(ended)
}

/// Releases the agent's file leases.
pub(crate) fn release_leases(cx: &mut Ctx<'_>, id: &AgentId) -> Result<()> {
    let leases: Vec<(i64, String, String)> = cx
        .db
        .prepare_cached("SELECT id, repo, glob FROM leases WHERE agent = ?1 ORDER BY id")?
        .query_map([id.as_str()], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?
        .collect::<rusqlite::Result<_>>()?;
    cx.db
        .execute("DELETE FROM leases WHERE agent = ?1", [id.as_str()])?;
    for (lease, repo, glob) in leases {
        cx.emit(
            None,
            id.as_str(),
            EventType::LeaseReleased,
            None,
            serde_json::json!({ "id": lease, "repo": repo, "glob": glob }),
        )?;
    }
    Ok(())
}

pub(crate) fn validate_handoff(req: &PutHandoff, now_max: usize, max: usize) -> Result<()> {
    check_text("now", &req.now, now_max)?;
    check_text("next", &req.next, max)?;
    check_text("blockers", &req.blockers, max)?;
    if req.now.trim().is_empty() && req.next.trim().is_empty() {
        return Err(invalid(
            "handoff now and next are both empty",
            "say what you are doing (now) and the first concrete next action (next)",
        ));
    }
    Ok(())
}

pub(crate) fn put_handoff(cx: &mut Ctx<'_>, id: &AgentId, req: PutHandoff) -> Result<Handoff> {
    touch_agent(cx, id)?;
    let current = find_handoff(cx, id)?;
    let version = match (&current, req.version) {
        (None, None | Some(0)) => 1,
        (Some(h), Some(v)) if v == h.version => h.version + 1,
        (Some(h), _) => {
            return Err(conflict(
                format!(
                    "the handoff of {id} is at version {}; you sent {}",
                    h.version,
                    req.version
                        .map_or_else(|| "none".to_owned(), |v| v.to_string())
                ),
                format!(
                    "re-read the handoff (GET /v1/agents/{id}/handoff) and retry with version {}",
                    h.version
                ),
            ));
        }
        (None, Some(v)) => {
            return Err(conflict(
                format!("{id} has no handoff yet; you sent version {v}"),
                "leave version out to create the first handoff",
            ));
        }
    };
    cx.db.execute(
        "INSERT INTO handoffs (agent, now, next, blockers, version, updated_at) \
         VALUES (?1, ?2, ?3, ?4, ?5, ?6) \
         ON CONFLICT (agent) DO UPDATE SET now = ?2, next = ?3, blockers = ?4, version = ?5, \
         updated_at = ?6",
        params![
            id.as_str(),
            req.now,
            req.next,
            req.blockers,
            version,
            cx.now_ms()
        ],
    )?;
    cx.emit(
        None,
        id.as_str(),
        EventType::HandoffUpdated,
        None,
        serde_json::json!({ "version": version }),
    )?;
    Ok(find_handoff(cx, id)?.expect("just written"))
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use axum::http::StatusCode;
    use board_proto::{ErrorCode, Runtime};

    use super::*;
    use crate::config::Settings;
    use crate::db::Db;
    use crate::error::{Error, status_of};
    use crate::tests::start;

    fn registration(id: &str, device: &str, branch: &str) -> Registration {
        validate_register(RegisterAgent {
            id: id.parse().unwrap(),
            runtime: Runtime::Claude,
            device: device.parse().unwrap(),
            role: AgentRole::Worker,
            title: None,
            repo: None,
            branch: Some(branch.to_owned()),
            cwd: None,
            native_ids: BTreeMap::new(),
            forked_from: None,
            parent_agent: None,
            wakeable: None,
        })
        .unwrap()
    }

    #[test]
    fn register_refuses_cross_device_move_unless_allowed() {
        let dir = tempfile::tempdir().unwrap();
        let db = Db::open(&dir.path().join("board.db")).unwrap();
        let settings = Settings::default();
        let now = start();
        let id: AgentId = "t3:race".parse().unwrap();

        // Initial registration on `mac` succeeds with `allow_device_move = false`.
        let created = db
            .write(
                || now,
                &settings,
                |cx| register(cx, registration("t3:race", "mac", "main"), false),
            )
            .unwrap();
        assert_eq!(created.device.as_str(), "mac");
        assert_eq!(created.branch.as_deref(), Some("main"));

        // Same-device re-registration succeeds with `allow_device_move = false`.
        let refreshed = db
            .write(
                || now,
                &settings,
                |cx| register(cx, registration("t3:race", "mac", "feat"), false),
            )
            .unwrap();
        assert_eq!(refreshed.device.as_str(), "mac");
        assert_eq!(refreshed.branch.as_deref(), Some("feat"));

        let events_before_refusal: i64 = db
            .read(now, &settings, |cx| {
                Ok(cx
                    .db
                    .query_row("SELECT COUNT(*) FROM events", [], |r| r.get(0))?)
            })
            .unwrap();

        // Cross-device re-registration with `allow_device_move = false` is refused with 403
        // naming the current owning device and leaves the stored row untouched.
        let err = db
            .write(
                || now,
                &settings,
                |cx| register(cx, registration("t3:race", "air", "stolen"), false),
            )
            .unwrap_err();
        let Error::Api(api) = err else {
            panic!("expected Api error, got {err:?}");
        };
        assert_eq!(api.code, ErrorCode::Forbidden);
        assert_eq!(status_of(api.code), StatusCode::FORBIDDEN);
        assert!(
            api.message.contains("mac") && api.message.contains("air"),
            "unexpected message: {}",
            api.message
        );
        let next = api.next.as_deref().unwrap_or("");
        assert!(
            next.contains("mac") && next.contains("user token"),
            "unexpected next: {next}"
        );

        let (stored, events_after_refusal) = db
            .read(now, &settings, |cx| {
                let agent = get_agent(cx, &id)?;
                let events: i64 = cx
                    .db
                    .query_row("SELECT COUNT(*) FROM events", [], |r| r.get(0))?;
                Ok((agent, events))
            })
            .unwrap();
        assert_eq!(stored.device.as_str(), "mac");
        assert_eq!(stored.branch.as_deref(), Some("feat"));
        assert_eq!(events_after_refusal, events_before_refusal);

        // Cross-device re-registration with `allow_device_move = true` succeeds and moves device.
        let moved = db
            .write(
                || now,
                &settings,
                |cx| register(cx, registration("t3:race", "air", "moved"), true),
            )
            .unwrap();
        assert_eq!(moved.device.as_str(), "air");
        assert_eq!(moved.branch.as_deref(), Some("moved"));

        // Once moved to `air`, `mac` with `allow_device_move = false` is refused naming `air`.
        let err = db
            .write(
                || now,
                &settings,
                |cx| register(cx, registration("t3:race", "mac", "stale"), false),
            )
            .unwrap_err();
        let Error::Api(api) = err else {
            panic!("expected Api error, got {err:?}");
        };
        assert_eq!(api.code, ErrorCode::Forbidden);
        assert_eq!(status_of(api.code), StatusCode::FORBIDDEN);
        assert!(
            api.message.contains("air") && api.message.contains("mac"),
            "unexpected message: {}",
            api.message
        );
        let stored = db.read(now, &settings, |cx| get_agent(cx, &id)).unwrap();
        assert_eq!(stored.device.as_str(), "air");
        assert_eq!(stored.branch.as_deref(), Some("moved"));
    }
}
