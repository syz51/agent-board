use board_proto::{
    AgentId, AnswerAsk, ApprovedAskAnswer, Ask, AskStatus, BoardSlug, CreateAsk, CreatedAsk,
    DeviceName, EventType, TaskId, TaskStatus,
};
use rusqlite::{OptionalExtension, params};

use crate::config::Settings;
use crate::db::{Ctx, enum_str, parse_id};
use crate::error::{Result, bad_transition, forbidden, invalid};
use crate::ops::boards::{self, Approval};
use crate::ops::touch_agent;
use crate::store::{
    NamedParams, get_ask, get_board_uncounted, get_task, load_asks, load_newest_asks,
};
use crate::text::{ago, check_line, check_text};

pub(crate) fn validate_create(req: &CreateAsk, s: &Settings) -> Result<()> {
    if req.question.trim().is_empty() {
        return Err(invalid(
            "question is empty",
            "say what the user must decide or do",
        ));
    }
    check_text("question", &req.question, s.question_chars)?;
    if req.options.len() > 8 {
        return Err(invalid(
            "at most 8 options",
            "offer the few answers that matter, recommended first",
        ));
    }
    for option in &req.options {
        check_line("option", option, board_proto::ASK_OPTION_CHARS_MAX)?;
    }
    if req.change.is_some() && req.task_change.is_some() {
        return Err(invalid(
            "an ask cannot carry both change and task_change",
            "attach either a board change or a task_change, not both",
        ));
    }
    if let Some(change) = &req.change {
        boards::validate_change(change, s)?;
        validate_approving_options(&req.options)?;
    }
    if let Some(tc) = &req.task_change {
        if req.task.is_none() {
            return Err(invalid(
                "task_change requires task",
                "name the task this ask applies to (task=<id>; CLI: --task <id>)",
            ));
        }
        if tc.is_empty() {
            return Err(invalid(
                "task_change names no action",
                "set drop=true on task_change (CLI: --drop)",
            ));
        }
        if let Some(reason) = &tc.reason
            && !reason.trim().is_empty()
        {
            check_text("reason", reason, s.note_chars)?;
        }
        validate_approving_options(&req.options)?;
    }
    Ok(())
}

fn validate_approving_options(options: &[String]) -> Result<()> {
    // The server adds the approving option, so one fewer fits.
    if options.len() > 7 {
        return Err(invalid(
            "at most 7 options beside the approving one",
            "the server puts the option that applies the change first; offer fewer others",
        ));
    }
    // Only the server's option may read as the one that applies the change.
    if let Some(own) = options
        .iter()
        .find(|o| o.trim_start().to_lowercase().starts_with("apply:"))
    {
        return Err(invalid(
            format!("option {own:?} reads like the option that applies the change"),
            "the server writes that option itself, as \"Apply: <action>\"; word yours \
             another way",
        ));
    }
    Ok(())
}

pub(crate) fn validate_answer(req: &AnswerAsk, s: &Settings) -> Result<()> {
    if req.answer.trim().is_empty() {
        return Err(invalid("answer is empty", "send the answer text"));
    }
    check_text("answer", &req.answer, s.question_chars)
}

pub(crate) fn validate_approved_answer(req: &ApprovedAskAnswer, s: &Settings) -> Result<()> {
    if req.said.trim().is_empty() {
        return Err(invalid(
            "said is empty",
            "quote the user's words that approve or answer this ask",
        ));
    }
    check_text("said", &req.said, board_proto::APPROVAL_SAID_CHARS_MAX)?;
    if req.answer.trim().is_empty() {
        return Err(invalid("answer is empty", "send the answer text"));
    }
    check_text("answer", &req.answer, s.question_chars)
}

/// Creates the ask and warns of the board's other recent open asks, which it may repeat:
/// the ask is made either way.
pub(crate) fn create(cx: &mut Ctx<'_>, mut req: CreateAsk) -> Result<CreatedAsk> {
    // The approving option is the server's own text, so the user reads the change that
    // their answer applies, whatever the question says.
    let mut options = req.options;
    if let Some(change) = &req.change {
        if let Some(until) = change.until
            && until <= cx.now
        {
            return Err(invalid(
                format!("until {until} is not in the future"),
                "send a future RFC 3339 time, or leave until out for a permanent change",
            ));
        }
        options.insert(0, change.approving_option());
    }
    if let Some(tc) = &mut req.task_change {
        tc.reason = tc.reason.take().filter(|r| !r.trim().is_empty());
    }
    get_board_uncounted(cx, &req.board)?;
    touch_agent(cx, &req.agent)?;
    if let Some(task) = &req.task {
        let task = get_task(cx, task)?;
        if task.board != req.board {
            return Err(invalid(
                format!(
                    "task {} is on board {}, not {}",
                    task.id, task.board, req.board
                ),
                "ask on the task's board",
            ));
        }
        if task.status.is_closed() {
            // TaskChange currently only supports drop (no reopening action); revisit if a
            // reopening task_change is added.
            if let Some(tc) = &req.task_change
                && tc.drop
            {
                return Err(bad_transition(
                    format!(
                        "cannot attach drop to {} task {}",
                        crate::ops::tasks::status_str(task.status),
                        task.id
                    ),
                    "only open, doing, blocked, or review tasks can be dropped",
                ));
            }
            return Err(bad_transition(
                format!(
                    "cannot create an ask on {} task {}",
                    crate::ops::tasks::status_str(task.status),
                    task.id
                ),
                format!(
                    "reopen {} first (task_update {} status=open) if it needs more work, \
                     or ask on board {} without a task",
                    task.id, task.id, req.board
                ),
            ));
        }
        if let Some(tc) = &req.task_change {
            options.insert(0, tc.approving_option(&task.id));
        }
    }
    cx.db.execute(
        "INSERT INTO asks (board, task, agent, kind, question, options, status, created_at, \
         change, task_change) VALUES (?1, ?2, ?3, ?4, ?5, ?6, 'open', ?7, ?8, ?9)",
        params![
            req.board.as_str(),
            req.task.as_ref().map(|t| t.as_str()),
            req.agent.as_str(),
            enum_str(&req.kind),
            req.question,
            serde_json::to_string(&options).expect("strings serialize"),
            cx.now_ms(),
            req.change
                .as_ref()
                .map(|c| serde_json::to_string(c).expect("serializes")),
            req.task_change
                .as_ref()
                .map(|c| serde_json::to_string(c).expect("serializes")),
        ],
    )?;
    let id = cx.db.last_insert_rowid();
    cx.emit(
        Some(&req.board),
        req.agent.as_str(),
        EventType::AskCreated,
        req.task.as_ref(),
        serde_json::json!({ "id": id, "kind": req.kind }),
    )?;
    let ask = get_ask(cx, id)?;
    let warning = recent_open_asks_warning(cx, &ask)?;
    Ok(CreatedAsk { ask, warning })
}

/// Names the board's other open asks younger than `duplicate_ask_window_secs`, newest first.
fn recent_open_asks_warning(cx: &Ctx<'_>, ask: &Ask) -> Result<Option<String>> {
    let since = cx.now_ms() - cx.s.duplicate_ask_ms();
    let board = ask.board.as_str();
    let mut recent = load_asks(
        cx,
        "board = :board AND status = 'open' AND id != :id AND created_at > :since",
        &vec![(":board", &board), (":id", &ask.id), (":since", &since)],
    )?;
    if recent.is_empty() {
        return Ok(None);
    }
    recent.sort_by_key(|other| std::cmp::Reverse((other.created_at, other.id)));
    let named: Vec<String> = recent
        .iter()
        .map(|other| {
            let task = other
                .task
                .as_ref()
                .map_or("no task".to_owned(), ToString::to_string);
            let by = if other.agent == ask.agent {
                "you".to_owned()
            } else {
                other.agent.to_string()
            };
            let age = ago(cx.now.signed_duration_since(other.created_at));
            format!("#{} on {task} by {by}, {age} ago", other.id)
        })
        .collect();
    let window = cx.s.duplicate_ask_window_secs;
    let (count, unit) = if window.is_multiple_of(60) {
        (window / 60, "minute")
    } else {
        (window, "second")
    };
    Ok(Some(format!(
        "board {board} has {} other open {} under {count} {unit}{} old: {}. If ask #{} repeats \
         one of them, keep one and withdraw the other (ask_withdraw; CLI: board withdraw <id>).",
        recent.len(),
        if recent.len() == 1 { "ask" } else { "asks" },
        if count == 1 { "" } else { "s" },
        named.join("; "),
        ask.id,
    )))
}

/// The asks of `status` and `board`, oldest first: all of them, or the newest `limit`.
pub(crate) fn list(
    cx: &Ctx<'_>,
    status: Option<AskStatus>,
    board: Option<&BoardSlug>,
    limit: Option<u32>,
) -> Result<Vec<Ask>> {
    let status = status.map(|s| enum_str(&s));
    let board = board.map(|b| b.as_str().to_owned());
    let mut clauses = vec!["1 = 1"];
    let mut params: NamedParams<'_> = Vec::new();
    if let Some(status) = &status {
        clauses.push("status = :status");
        params.push((":status", status));
    }
    if let Some(board) = &board {
        clauses.push("board = :board");
        params.push((":board", board));
    }
    let filter = clauses.join(" AND ");
    match limit {
        Some(limit) => load_newest_asks(cx, &filter, &params, limit),
        None => load_asks(cx, &filter, &params),
    }
}

fn require_open(ask: &Ask) -> Result<()> {
    if ask.status != AskStatus::Open {
        return Err(bad_transition(
            format!("ask {} is already {}", ask.id, enum_str(&ask.status)),
            "nothing to do; open asks are listed by GET /v1/asks?status=open",
        ));
    }
    Ok(())
}

/// Answers an open ask (the user only; checked by the caller). When the ask carries a board
/// change and the answer is its approving option, applies the change as the user in the
/// same transaction; any other answer changes nothing on the board.
pub(crate) fn answer(cx: &mut Ctx<'_>, id: i64, answer: &str, via: &str) -> Result<Ask> {
    answer_inner(cx, id, answer, via, None)
}

/// Answers an open ask that the user answered or approved in their own words in an
/// interactive session (`POST /v1/asks/{id}/approved`). Records the calling registered
/// agent as actor alongside `approved: "said"`, `said`, and `device`.
pub(crate) fn answer_approved(
    cx: &mut Ctx<'_>,
    id: i64,
    agent: &AgentId,
    answer: &str,
    via: &str,
    said: &str,
    device: Option<&DeviceName>,
) -> Result<Ask> {
    answer_inner(cx, id, answer, via, Some((agent, said, device)))
}

fn answer_inner(
    cx: &mut Ctx<'_>,
    id: i64,
    answer: &str,
    via: &str,
    approved: Option<(&AgentId, &str, Option<&DeviceName>)>,
) -> Result<Ask> {
    let ask = get_ask(cx, id)?;
    require_open(&ask)?;
    if let Some((agent, _, _)) = approved {
        touch_agent(cx, agent)?;
    }
    let updated = cx.db.execute(
        "UPDATE asks SET status = 'answered', answer = ?2, answered_via = ?3, answered_at = ?4 \
         WHERE id = ?1 AND status = 'open'",
        params![id, answer, via, cx.now_ms()],
    )?;
    if updated == 0 {
        let current = get_ask(cx, id)?;
        require_open(&current)?;
        return Err(bad_transition(
            format!("ask {} is no longer open", current.id),
            "nothing to do; open asks are listed by GET /v1/asks?status=open",
        ));
    }
    let (actor, payload) = match approved {
        None => (
            "user",
            serde_json::json!({ "id": id, "agent": ask.agent, "via": via }),
        ),
        Some((agent, said, device)) => {
            let mut p = serde_json::json!({
                "id": id,
                "agent": ask.agent,
                "via": via,
                "approved": "said",
                "said": said,
            });
            if let Some(device) = device {
                p["device"] = device.as_str().into();
            }
            (agent.as_str(), p)
        }
    };
    cx.emit(
        Some(&ask.board),
        actor,
        EventType::AskAnswered,
        ask.task.as_ref(),
        payload,
    )?;
    if let Some(change) = &ask.change
        && answer.trim() == change.approving_option()
    {
        let approval = match approved {
            None => Approval::Ask {
                id,
                agent: &ask.agent,
            },
            Some((_, said, device)) => Approval::AskSaid {
                id,
                agent: &ask.agent,
                said,
                device,
            },
        };
        boards::update_approved(cx, actor, &ask.board, change, approval)?;
    }
    if let (Some(task_id), Some(tc)) = (&ask.task, &ask.task_change)
        && answer.trim() == tc.approving_option(task_id)
    {
        let approval = match approved {
            None => crate::ops::tasks::DropApproval::Ask {
                id,
                agent: &ask.agent,
            },
            Some((_, said, device)) => crate::ops::tasks::DropApproval::AskSaid {
                id,
                agent: &ask.agent,
                said,
                device,
            },
        };
        crate::ops::tasks::drop_from_ask(cx, actor, task_id, tc, approval)?;
    }
    // Route an answered-ask wake into the sticky wake queue when the asking agent has a
    // live managed run so its hosting device delivers it via `GET /v1/devices/{name}/wakes`.
    crate::ops::runs::enqueue_sticky_wake_for_agent(
        cx,
        &ask.agent,
        "answered",
        serde_json::json!({
            "ask_id": id,
            "board": ask.board,
            "task_id": ask.task,
            "answer": answer,
            "via": via,
        }),
    )?;
    get_ask(cx, id)
}

pub(crate) fn withdraw(cx: &mut Ctx<'_>, id: i64, agent: &AgentId) -> Result<Ask> {
    let ask = get_ask(cx, id)?;
    if ask.agent != *agent {
        return Err(forbidden(
            format!("ask {id} was asked by {}", ask.agent),
            "only the asking agent may withdraw an ask",
        ));
    }
    require_open(&ask)?;
    touch_agent(cx, agent)?;
    let updated = cx.db.execute(
        "UPDATE asks SET status = 'withdrawn' WHERE id = ?1 AND status = 'open'",
        [id],
    )?;
    if updated == 0 {
        let current = get_ask(cx, id)?;
        require_open(&current)?;
        return Err(bad_transition(
            format!("ask {} is no longer open", current.id),
            "nothing to do; open asks are listed by GET /v1/asks?status=open",
        ));
    }
    cx.emit(
        Some(&ask.board),
        agent.as_str(),
        EventType::AskWithdrawn,
        ask.task.as_ref(),
        serde_json::json!({ "id": id }),
    )?;
    get_ask(cx, id)
}

/// Automatically withdraws any `open` asks attached to `task` when `task` transitions to a
/// closed status (`done` or `dropped`). Runs inside the caller's transaction so the task
/// transition, ask status updates, and `EventType::AskWithdrawn` audit events commit
/// atomically and notify SSE / Telegram listeners.
pub(crate) fn withdraw_for_closed_task(
    cx: &mut Ctx<'_>,
    task: &TaskId,
    actor: &str,
    status: TaskStatus,
) -> Result<()> {
    debug_assert!(status.is_closed());
    let open: Vec<(i64, BoardSlug)> = cx
        .db
        .prepare_cached(
            "SELECT id, board FROM asks WHERE task = ?1 AND status = 'open' ORDER BY id",
        )?
        .query_map([task.as_str()], |r| {
            Ok((r.get(0)?, parse_id(&r.get::<_, String>(1)?)?))
        })?
        .collect::<rusqlite::Result<_>>()?;
    if open.is_empty() {
        return Ok(());
    }
    cx.db.execute(
        "UPDATE asks SET status = 'withdrawn' WHERE task = ?1 AND status = 'open'",
        [task.as_str()],
    )?;
    let (cause, status_name) = match status {
        TaskStatus::Done => ("task_done", "done"),
        TaskStatus::Dropped => ("task_dropped", "dropped"),
        other => unreachable!("withdraw_for_closed_task called with non-closed status {other:?}"),
    };
    let reason = format!("task {task} transitioned to {status_name}");
    for (id, board) in open {
        cx.emit(
            Some(&board),
            actor,
            EventType::AskWithdrawn,
            Some(task),
            serde_json::json!({
                "id": id,
                "auto": true,
                "cause": cause,
                "task_status": status_name,
                "reason": reason,
            }),
        )?;
    }
    Ok(())
}

/// Claims sending ask `id` to `chat`: true unless it was already sent, or is being sent,
/// to a chat, or `chat` is no longer the paired one (`paired` is false for a configured
/// chat). The notifier sends an ask both when it is created and when a chat pairs, so this
/// makes exactly one of the two send it, to the current chat. Pairing clears every claim,
/// so the new chat gets the asks again, also those whose send failed.
pub(crate) fn claim_telegram_send(
    cx: &mut Ctx<'_>,
    id: i64,
    chat: i64,
    paired: bool,
) -> Result<bool> {
    let claimed = cx.db.execute(
        "UPDATE asks SET telegram_chat_id = ?2 WHERE id = ?1 AND telegram_chat_id IS NULL \
         AND (NOT ?3 OR ?2 = (SELECT chat_id FROM telegram_chat WHERE id = 1))",
        params![id, chat, paired],
    )?;
    Ok(claimed == 1)
}

/// Releases an unfinished Telegram send claim for ask `id` on `chat` (only while
/// `telegram_message_id` is still `NULL`), so a definitively refused send (such as HTTP
/// 429 after retries or shutdown while waiting on `Retry-After`) does not permanently
/// block future delivery without risking duplicates for a different chat or sent message.
pub(crate) fn release_telegram_send(cx: &mut Ctx<'_>, id: i64, chat: i64) -> Result<()> {
    cx.db.execute(
        "UPDATE asks SET telegram_chat_id = NULL \
         WHERE id = ?1 AND telegram_chat_id = ?2 AND telegram_message_id IS NULL",
        params![id, chat],
    )?;
    Ok(())
}

/// Whether ask `id` is still open and `chat` still holds its unfinished send claim.
pub(crate) fn telegram_send_claim_live(cx: &Ctx<'_>, id: i64, chat: i64) -> Result<bool> {
    let row: Option<(String, Option<i64>, Option<i64>)> = cx
        .db
        .query_row(
            "SELECT status, telegram_chat_id, telegram_message_id FROM asks WHERE id = ?1",
            [id],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .optional()?;
    Ok(matches!(
        row,
        Some((status, Some(claimed), None)) if status == "open" && claimed == chat
    ))
}

/// Records the Telegram message an ask was sent as, so replies to it can be matched; not
/// when pairing another chat dropped the claim meanwhile. Returns the ask's status now,
/// which may have changed while it was being sent.
pub(crate) fn set_telegram_message(
    cx: &mut Ctx<'_>,
    id: i64,
    chat: i64,
    message: i64,
) -> Result<AskStatus> {
    cx.db.execute(
        "UPDATE asks SET telegram_message_id = ?3 WHERE id = ?1 AND telegram_chat_id = ?2",
        params![id, chat, message],
    )?;
    Ok(get_ask(cx, id)?.status)
}

/// The chat and message ask `id` was sent as, if it was sent.
pub(crate) fn telegram_message(cx: &Ctx<'_>, id: i64) -> Result<Option<(i64, i64)>> {
    let (chat, message): (Option<i64>, Option<i64>) = cx.db.query_row(
        "SELECT telegram_chat_id, telegram_message_id FROM asks WHERE id = ?1",
        [id],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )?;
    Ok(chat.zip(message))
}

/// Finds an ask by the chat and message it was sent as, along `asks_telegram_message`.
pub(crate) const BY_TELEGRAM_MESSAGE: &str =
    "SELECT id FROM asks WHERE telegram_chat_id = ?1 AND telegram_message_id = ?2";

/// The ask sent as `message` in `chat`, which a reply to that message answers. Message ids
/// are unique only per chat.
pub(crate) fn by_telegram_message(cx: &Ctx<'_>, chat: i64, message: i64) -> Result<Option<i64>> {
    Ok(cx
        .db
        .prepare_cached(BY_TELEGRAM_MESSAGE)?
        .query_row(params![chat, message], |r| r.get(0))
        .optional()?)
}
