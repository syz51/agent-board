//! Feedback items (`docs/API.md`, "Feedback"): reports about any setup, deduplicated by
//! signature onto the newest live item, resolved by routing them to work, and filed by the
//! server itself when agents keep hitting the same API error.

use board_proto::{
    AgentId, Board, CLIENT_ERROR_MESSAGE_CHARS_MAX, CLIENT_ERROR_ROUTES, ClientError, CreateBoard,
    CreateFeedback, ERRORS_LIMIT_DEFAULT, ERRORS_LIMIT_MAX, ERRORS_Q_CHARS_MAX, ErrorCode,
    ErrorLog, ErrorSignature, EventType, EvidenceKind, FEEDBACK_ABOUT_MAX, FEEDBACK_SIGNATURE_MAX,
    Feedback, FeedbackActivity, FeedbackResolution, FeedbackResult, FeedbackSource, FeedbackStats,
    NewEvidence, ResolutionKind, ResolveFeedback, ResolvedCounts, Task, TaskId, TaskStatus,
    Timestamp,
};
use rusqlite::{OptionalExtension, params};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::config::Settings;
use crate::db::{Ctx, enum_str, parse_enum, parse_id, parse_json, ts};
use crate::error::{Result, bad_transition, forbidden, invalid};
use crate::ops::tasks::{done_hint, status_str};
use crate::ops::{boards, touch_agent};
use crate::store::{find_board, find_task, get_task};
use crate::text::{check_line, check_text_or, cut, quote};

/// Agents an item lists in `reporters`: the most recent ones.
const REPORTERS_MAX: usize = 20;
/// A repeat report adds a note at most this often per item.
const NOTE_EVERY_MS: i64 = 3_600_000;
/// Duplicate links followed at most, in case they form a loop.
pub(crate) const DUPLICATE_DEPTH_MAX: usize = 8;
/// Characters of a normalized error message kept.
const TEMPLATE_MAX: usize = 200;
/// Longest target task id stored in `api_errors.task`, in characters.
const ERROR_TASK_CHARS_MAX: usize = 120;
/// Distinct target task ids listed per signature in `GET /v1/errors`.
const ERROR_TASKS_MAX: usize = 50;
/// Distinct target task ids listed on a signal feedback item (body or repeat note).
const SIGNAL_TASKS_MAX: usize = 20;

/// A validated report.
#[derive(Debug, Clone)]
pub(crate) struct Report {
    pub about: String,
    pub title: String,
    pub body: String,
    pub activity: Option<FeedbackActivity>,
    pub source: FeedbackSource,
    pub signature: String,
    pub reporter: AgentId,
}

/// Checks a report from `reporter` and works out its title and signature.
pub(crate) fn validate_create(
    req: CreateFeedback,
    s: &Settings,
    reporter: AgentId,
) -> Result<Report> {
    let about = req.about.trim().to_lowercase();
    let about_ok = (1..=FEEDBACK_ABOUT_MAX).contains(&about.chars().count())
        && about
            .chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || matches!(c, ':' | '_' | '-'));
    if !about_ok {
        return Err(invalid(
            format!("about {:?} is not a setup name", req.about),
            format!(
                "send 1-{FEEDBACK_ABOUT_MAX} characters of a-z 0-9 : _ - naming the setup, such \
                 as board, skills:rust or t3; use other when unsure"
            ),
        ));
    }
    let source = req.source.unwrap_or_default();
    if source == FeedbackSource::Signal {
        return Err(invalid(
            "source signal is the server's own",
            "send source agent (the default) or capture",
        ));
    }
    if req.activity == Some(FeedbackActivity::Unknown) {
        return Err(invalid(
            "unknown feedback activity",
            "send one of: explore, research, design, plan, build, verify, review, operate, other",
        ));
    }
    let text = req.text.trim();
    if text.is_empty() {
        return Err(invalid(
            "feedback text is empty",
            "say what cost you a step: the first line is the title",
        ));
    }
    check_text_or(
        "text",
        text,
        s.body_chars,
        Some(board_proto::FEEDBACK_LONGER_TEXT_GOES),
    )?;
    let first: String = text
        .split(['\n', '\r'])
        .next()
        .unwrap_or_default()
        .trim()
        .chars()
        .map(|c| if c.is_control() { ' ' } else { c })
        .collect();
    let title = cut(&first, s.title_chars);
    let signature = match req.signature.as_deref().map(str::trim) {
        Some(sig) => {
            check_line("signature", sig, FEEDBACK_SIGNATURE_MAX)?;
            sig.to_owned()
        }
        None => derived_signature(&about, &cut(&first, SIGNATURE_TITLE_CHARS)),
    };
    Ok(Report {
        about,
        title,
        body: text.to_owned(),
        activity: req.activity,
        source,
        signature,
        reporter,
    })
}

/// How much of a report's first line its derived signature keeps: the title limit when
/// signatures were first derived. Fixed, so a changed `title_chars` leaves the signatures
/// of filed items matching new reports, and `about` (40) with it stays within
/// `FEEDBACK_SIGNATURE_MAX`.
const SIGNATURE_TITLE_CHARS: usize = 72;

/// The signature of a report that names none: `about` and the title, lowercased, with
/// ids and numbers normalized.
pub(crate) fn derived_signature(about: &str, title: &str) -> String {
    format!("{about}:{}", normalize(title, false))
        .chars()
        .take(FEEDBACK_SIGNATURE_MAX)
        .collect()
}

/// Lowercases `text` and replaces agent ids with `AGENT`, task ids with `ID` and digit
/// runs with `N`; with `quotes`, text in double quotes or backticks becomes `"…"`.
pub(crate) fn normalize(text: &str, quotes: bool) -> String {
    fn word_char(c: char) -> bool {
        c.is_alphanumeric() || matches!(c, '-' | '_' | ':' | '%' | '.')
    }
    fn flush(word: &mut String, out: &mut String) {
        let core = word.trim_end_matches(['.', ':', '-', '_']);
        let tail = &word[core.len()..];
        if core
            .parse::<AgentId>()
            .is_ok_and(|id| id.has_known_source())
        {
            out.push_str("AGENT");
        } else if core.chars().any(|c| c.is_alphabetic()) && core.parse::<TaskId>().is_ok() {
            out.push_str("ID");
        } else {
            let mut digits = false;
            for c in core.chars() {
                if c.is_ascii_digit() {
                    if !digits {
                        out.push('N');
                    }
                    digits = true;
                } else {
                    out.push(c);
                    digits = false;
                }
            }
        }
        out.push_str(tail);
        word.clear();
    }
    let lower = text.to_lowercase();
    let mut out = String::with_capacity(lower.len());
    let mut word = String::new();
    let mut chars = lower.chars();
    while let Some(c) = chars.next() {
        if quotes && matches!(c, '"' | '`') {
            flush(&mut word, &mut out);
            let mut escaped = false;
            for q in chars.by_ref() {
                if escaped {
                    escaped = false;
                } else if q == '\\' && c == '"' {
                    escaped = true;
                } else if q == c {
                    break;
                }
            }
            out.push_str("\"…\"");
        } else if word_char(c) {
            word.push(c);
        } else {
            flush(&mut word, &mut out);
            out.push(c);
        }
    }
    flush(&mut word, &mut out);
    out
}

/// Files a report: adds it to the live item with its signature, or runs 0-LLM server-side
/// dedupe against live same-`about` feedback items and open/Icebox tasks (auto-reviving
/// cooled Icebox tasks and incrementing `report_count`) before leaving a new item open for
/// `triage`.
pub(crate) fn report(cx: &mut Ctx<'_>, r: Report) -> Result<FeedbackResult> {
    touch_agent(cx, &r.reporter)?;
    let actor = r.reporter.to_string();
    let (task, duplicate, recorded) = match prior(cx, &r.signature)? {
        Prior::Live(item) => (
            add_report(cx, &item, &r.reporter, &r.title, false)?,
            true,
            true,
        ),
        Prior::Gone(earlier) => {
            if let Some(matched) = find_zero_llm_match(cx, &r.about, &r.title, &r.signature)? {
                apply_zero_llm_match(cx, &r, &actor, matched, Some(earlier), false)?
            } else {
                (
                    file(cx, &r, &actor, vec![r.reporter.clone()], 1, Some(earlier))?,
                    false,
                    false,
                )
            }
        }
        Prior::None => {
            if let Some(matched) = find_zero_llm_match(cx, &r.about, &r.title, &r.signature)? {
                apply_zero_llm_match(cx, &r, &actor, matched, None, false)?
            } else {
                (
                    file(cx, &r, &actor, vec![r.reporter.clone()], 1, None)?,
                    false,
                    false,
                )
            }
        }
    };
    if !recorded {
        record_report(cx, &task.id, &r.reporter, false)?;
    }
    let reports = task.feedback.as_ref().map_or(1, |f| f.reports);
    Ok(FeedbackResult {
        task,
        duplicate,
        reports,
    })
}

/// Match found by 0-LLM server-side feedback deduplication before waking an LLM triage judge.
enum ZeroLlmMatch {
    /// Existing live feedback item (same `about` + strong normalized title overlap, or
    /// existing live feedback item already routed to a matched open/Icebox task).
    LiveFeedback(TaskId),
    /// Open (including cooled Icebox) non-feedback task matching by exact `signal:*` key or
    /// strong subject overlap with no live feedback item routed to it yet.
    OpenTask { task_id: TaskId, reason: String },
}

const DEDUPE_STOP_WORDS: &[&str] = &[
    "the", "and", "for", "with", "from", "that", "this", "when", "not", "was", "were", "are",
    "has", "have", "had", "into", "onto", "still", "after", "before", "over", "under", "about",
    "only", "but", "can", "does", "did", "should", "would", "could", "its", "their", "your", "our",
    "all", "any", "too", "very", "just", "also", "then", "than", "some", "more", "most", "each",
    "every", "been", "being", "while", "where", "which", "what", "who", "how", "why", "because",
    "since", "until", "during", "without", "within", "through", "between",
];

/// Extracts significant normalized tokens (`>= 3` chars, excluding grammatical stop words)
/// for high-precision 0-LLM title duplicate detection.
fn significant_tokens(normalized: &str) -> std::collections::BTreeSet<String> {
    normalized
        .split(|c: char| !c.is_alphanumeric())
        .filter(|tok| {
            tok.chars().count() >= 3
                && !tok.chars().all(|c| c.is_ascii_digit())
                && !DEDUPE_STOP_WORDS.contains(tok)
        })
        .map(str::to_owned)
        .collect()
}

/// High-precision normalized title overlap predicate:
/// - exact normalized title equality when at least 2 significant tokens exist, OR
/// - at least 4 significant tokens on both sides and Jaccard similarity `>= 0.70`.
fn is_strong_title_duplicate(
    a_norm: &str,
    a_tokens: &std::collections::BTreeSet<String>,
    other_title: &str,
) -> bool {
    let b_norm = normalize(other_title, false);
    if a_norm == b_norm && a_tokens.len() >= 2 {
        return true;
    }
    if a_tokens.len() < 4 {
        return false;
    }
    let b_tokens = significant_tokens(&b_norm);
    if b_tokens.len() < 4 {
        return false;
    }
    let inter = a_tokens.intersection(&b_tokens).count();
    let union = a_tokens.len() + b_tokens.len() - inter;
    union > 0 && inter * 10 >= union * 7
}

/// Returns `true` when `haystack` contains `key` as a whole signal-key token (bounded on
/// both sides by string start/end or a character outside `[A-Za-z0-9:_./-]`), preventing a
/// shorter prefix key like `signal:scheduler:unschedulable` from matching a longer key like
/// `signal:scheduler:unschedulable:board-a`.
fn contains_exact_signal_key(haystack: &str, key: &str) -> bool {
    if key.is_empty() {
        return false;
    }
    let is_key_char =
        |c: char| c.is_ascii_alphanumeric() || matches!(c, ':' | '_' | '.' | '/' | '-');
    let mut offset = 0;
    while let Some(pos) = haystack[offset..].find(key) {
        let start = offset + pos;
        let end = start + key.len();
        let left_ok = haystack[..start]
            .chars()
            .next_back()
            .is_none_or(|c| !is_key_char(c));
        let right_ok = haystack[end..]
            .chars()
            .next()
            .is_none_or(|c| !is_key_char(c));
        if left_ok && right_ok {
            return true;
        }
        offset = start + key.len();
    }
    false
}

/// Looks for a 0-LLM server-side match before leaving a feedback item or signal open for
/// triage:
/// 1. For `signal:*` signatures, checks ONLY an exact token-bounded signal-key match on any
///    open (including cooled Icebox) non-feedback task on a non-closed board (never
///    fuzzy-matching distinct server signals with templated titles).
/// 2. Strong normalized title/subject overlap on a live same-`about` feedback item (or the
///    open/Icebox task on a non-closed board it was already routed to).
/// 3. Strong normalized title/subject overlap on an open/Icebox `origin = 'feedback'` task
///    on a non-closed board whose board or body references `about`.
fn find_zero_llm_match(
    cx: &Ctx<'_>,
    about: &str,
    title: &str,
    signature: &str,
) -> Result<Option<ZeroLlmMatch>> {
    // 1. Exact token-bounded deterministic signal key (`signal:*`, `schedule:*`, `alert:*`)
    //    match against any non-closed (including Icebox) non-feedback task on a non-closed
    //    board. Distinct server-emitted signals carry deterministic keys and must never be
    //    merged by fuzzy title overlap across hosts or jobs.
    if signature.starts_with("signal:")
        || signature.starts_with("schedule:")
        || signature.starts_with("alert:")
    {
        let candidates: Vec<(String, String, String)> = cx
            .db
            .prepare_cached(
                "SELECT t.id, t.title, t.body FROM tasks t \
                 JOIN boards b ON b.slug = t.board \
                 WHERE b.status != 'closed' \
                   AND t.status NOT IN ('done', 'dropped') \
                   AND NOT EXISTS (SELECT 1 FROM feedback f WHERE f.task = t.id) \
                   AND (instr(t.title, ?1) > 0 OR instr(t.body, ?1) > 0) \
                 ORDER BY t.cooled_at IS NOT NULL, t.updated_at DESC, t.id DESC \
                 LIMIT 50",
            )?
            .query_map([signature], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?
            .collect::<rusqlite::Result<_>>()?;
        for (raw_id, task_title, task_body) in candidates {
            if !contains_exact_signal_key(&task_title, signature)
                && !contains_exact_signal_key(&task_body, signature)
            {
                continue;
            }
            let task_id: TaskId = parse_id(&raw_id)?;
            if let Some(fb_id) = live_routed_feedback_for_task(cx, &task_id)? {
                return Ok(Some(ZeroLlmMatch::LiveFeedback(fb_id)));
            }
            return Ok(Some(ZeroLlmMatch::OpenTask {
                task_id,
                reason: format!("0-LLM exact signal match ({signature})"),
            }));
        }
        return Ok(None);
    }

    let r_norm = normalize(title, false);
    let r_tokens = significant_tokens(&r_norm);
    if r_tokens.len() < 2 {
        return Ok(None);
    }

    // 2. Strong title overlap against live same-`about` feedback items and their already-routed
    //    open/Icebox tasks on non-closed boards (excluding `declined` so declined items only
    //    take exact-signature or explicit duplicate links).
    let rows: Vec<(String, String, Option<String>)> = cx
        .db
        .prepare_cached(
            "SELECT f.task, t.title, w.title \
             FROM feedback f \
             JOIN tasks t ON t.id = f.task \
             LEFT JOIN tasks w ON w.id = f.resolution_task \
             LEFT JOIN boards wb ON wb.slug = w.board \
             WHERE f.about = ?1 \
               AND ( \
                   (f.resolution IS NULL AND t.status NOT IN ('done', 'dropped')) \
                   OR (f.resolution IN ('routed', 'duplicate') AND w.id IS NOT NULL \
                       AND wb.status != 'closed' \
                       AND w.status NOT IN ('done', 'dropped') \
                       AND NOT EXISTS (SELECT 1 FROM feedback xf WHERE xf.task = w.id)) \
               ) \
             ORDER BY f.last_reported_at DESC, f.rowid DESC \
             LIMIT 200",
        )?
        .query_map([about], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?
        .collect::<rusqlite::Result<_>>()?;
    for (fb_raw, fb_title, routed_title) in rows {
        let hit = is_strong_title_duplicate(&r_norm, &r_tokens, &fb_title)
            || routed_title
                .as_deref()
                .is_some_and(|wt| is_strong_title_duplicate(&r_norm, &r_tokens, wt));
        if hit {
            let fb_id: TaskId = parse_id(&fb_raw)?;
            if let Some(live) = live_item(cx, &fb_id, 0)? {
                return Ok(Some(ZeroLlmMatch::LiveFeedback(live)));
            }
        }
    }

    // 3. Direct open/Icebox `origin = 'feedback'` tasks on non-closed boards (e.g. 1-hop
    //    routed or directly filed feedback tasks) whose board or body matches `about` and title
    //    strongly overlaps.
    let fb_origin_rows: Vec<(String, String, String, String)> = cx
        .db
        .prepare_cached(
            "SELECT t.id, t.board, t.title, t.body \
             FROM tasks t \
             JOIN boards b ON b.slug = t.board \
             WHERE b.status != 'closed' \
               AND t.status NOT IN ('done', 'dropped') \
               AND t.origin = 'feedback' \
               AND NOT EXISTS (SELECT 1 FROM feedback xf WHERE xf.task = t.id) \
             ORDER BY t.cooled_at IS NOT NULL, t.updated_at DESC, t.id DESC \
             LIMIT 200",
        )?
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)))?
        .collect::<rusqlite::Result<_>>()?;
    for (tid_raw, board, task_title, body) in fb_origin_rows {
        let about_matches = board == about
            || board.ends_with(&format!("-{about}"))
            || body.to_ascii_lowercase().contains(about);
        if about_matches && is_strong_title_duplicate(&r_norm, &r_tokens, &task_title) {
            let task_id: TaskId = parse_id(&tid_raw)?;
            if let Some(fb_id) = live_routed_feedback_for_task(cx, &task_id)? {
                return Ok(Some(ZeroLlmMatch::LiveFeedback(fb_id)));
            }
            return Ok(Some(ZeroLlmMatch::OpenTask {
                task_id,
                reason: format!("0-LLM duplicate match on {about}"),
            }));
        }
    }

    Ok(None)
}

/// Finds a live feedback item already routed/duplicated onto non-closed plain task `task_id`.
fn live_routed_feedback_for_task(cx: &Ctx<'_>, task_id: &TaskId) -> Result<Option<TaskId>> {
    let raw: Option<String> = cx
        .db
        .prepare_cached(
            "SELECT f.task FROM feedback f \
             WHERE f.resolution IN ('routed', 'duplicate') AND f.resolution_task = ?1 \
             ORDER BY f.last_reported_at DESC, f.rowid DESC LIMIT 1",
        )?
        .query_row([task_id.as_str()], |r| r.get(0))
        .optional()?;
    let Some(raw) = raw else {
        return Ok(None);
    };
    let fb_id: TaskId = parse_id(&raw)?;
    live_item(cx, &fb_id, 0)
}

/// Applies a [`ZeroLlmMatch`]: either attaches the report to the existing live feedback item
/// (incrementing reports and reviving any cooled routed task) or files + immediately resolves
/// the feedback item onto the matched open/Icebox task in one transaction (0 LLM triage wake).
fn apply_zero_llm_match(
    cx: &mut Ctx<'_>,
    r: &Report,
    actor: &str,
    matched: ZeroLlmMatch,
    recurs: Option<TaskId>,
    signal: bool,
) -> Result<(Task, bool, bool)> {
    match matched {
        ZeroLlmMatch::LiveFeedback(item) => {
            let task = add_report(cx, &item, &r.reporter, &r.title, signal)?;
            Ok((task, true, true))
        }
        ZeroLlmMatch::OpenTask { task_id, reason } => {
            let task = attach_to_open_task(cx, r, actor, &task_id, &reason, recurs, signal)?;
            Ok((task, true, true))
        }
    }
}

/// Files a feedback record and immediately resolves it as `routed` to an existing open/Icebox
/// `target` task at 0 LLM cost: increments `target`'s `report_count` (via linked feedback
/// resolution), revives `target` if cooled in Icebox (`cooled_at = NULL`, `ready_at = now`
/// with a Trail Rule event), and adds a plain note on `target`.
fn attach_to_open_task(
    cx: &mut Ctx<'_>,
    r: &Report,
    actor: &str,
    target: &TaskId,
    reason: &str,
    recurs: Option<TaskId>,
    signal: bool,
) -> Result<Task> {
    attach_batch_to_open_task(
        cx,
        r,
        actor,
        vec![r.reporter.clone()],
        1,
        None,
        target,
        reason,
        recurs,
        signal,
    )
}

#[allow(clippy::too_many_arguments)]
fn attach_batch_to_open_task(
    cx: &mut Ctx<'_>,
    r: &Report,
    actor: &str,
    reporters: Vec<AgentId>,
    count: u32,
    api_error_from_ms: Option<i64>,
    target: &TaskId,
    reason: &str,
    recurs: Option<TaskId>,
    signal: bool,
) -> Result<Task> {
    let fb_task = file(cx, r, actor, reporters, count, recurs)?;
    if let Some(from) = api_error_from_ms {
        cx.db.execute(
            "INSERT INTO feedback_reports (task, agent, at, signal) SELECT ?1, agent, at, 1 \
             FROM api_errors WHERE signature = ?2 AND at >= ?3 ORDER BY id",
            params![fb_task.id.as_str(), r.signature, from],
        )?;
    } else {
        record_report(cx, &fb_task.id, &r.reporter, signal)?;
    }
    let now = cx.now_ms();
    let evidence_val = cut(
        &format!("feedback routed to {target}: {reason}"),
        board_proto::EVIDENCE_VALUE_CHARS_MAX,
    );
    let evidence = NewEvidence {
        kind: EvidenceKind::Artifact,
        value: evidence_val.clone(),
        exit_code: None,
    };
    cx.db.execute(
        "UPDATE feedback SET resolution = 'routed', resolution_task = ?2, resolution_reason = ?3, \
         resolved_at = ?4, resolved_by = 'server', \
         resolved_report = (SELECT COALESCE(MAX(id), 0) FROM feedback_reports) WHERE task = ?1",
        params![fb_task.id.as_str(), target.as_str(), reason, now],
    )?;
    cx.db.execute(
        "INSERT INTO evidence (task, kind, value, exit_code, agent, at) \
         VALUES (?1, 'artifact', ?2, NULL, ?3, ?4)",
        params![fb_task.id.as_str(), evidence_val, r.reporter.as_str(), now],
    )?;
    cx.db.execute(
        "UPDATE tasks SET status = 'done', done_at = ?2, blocked_reason = NULL, rank = NULL, \
         cooled_at = NULL, ready_at = NULL, expedited = 0, \
         wait_for_device = NULL, wait_resume_status = NULL, version = version + 1, updated_at = ?2 \
         WHERE id = ?1",
        params![fb_task.id.as_str(), now],
    )?;
    cx.emit(
        Some(&fb_task.board),
        "server",
        EventType::TaskDone,
        Some(&fb_task.id),
        serde_json::json!({
            "evidence": [evidence],
            "doing_ms": null,
            "resolution": { "kind": ResolutionKind::Routed, "task": target, "reason": reason },
            "cause": "zero_llm_dedupe",
        }),
    )?;
    let revived = revive_if_cooled(cx, target, "server", &fb_task.id)?;
    let revive_tag = if revived { " Revived from Icebox." } else { "" };
    let note_text = cut(
        &format!(
            "0-LLM dedupe linked feedback item {} ({reason}).{revive_tag} Report title: {}",
            fb_task.id,
            quote(&r.title)
        ),
        cx.s.note_chars,
    );
    cx.db.execute(
        "INSERT INTO notes (task, agent, kind, text, at) VALUES (?1, ?2, 'note', ?3, ?4)",
        params![target.as_str(), r.reporter.as_str(), note_text, now],
    )?;
    let note_id = cx.db.last_insert_rowid();
    cx.emit(
        Some(&target.board()),
        "server",
        EventType::NoteAdded,
        Some(target),
        serde_json::json!({ "note": note_id, "kind": "note" }),
    )?;
    get_task(cx, &fb_task.id)
}

/// The newest item with a signature: live, or no longer live.
enum Prior {
    /// Reports go to this item (an original, when the newest one was a duplicate).
    Live(TaskId),
    /// The newest item, no longer live: a new item recurs it.
    Gone(TaskId),
    None,
}

fn prior(cx: &Ctx<'_>, signature: &str) -> Result<Prior> {
    let newest: Option<String> = cx
        .db
        .query_row(
            "SELECT task FROM feedback WHERE signature = ?1 ORDER BY rowid DESC LIMIT 1",
            [signature],
            |r| r.get(0),
        )
        .optional()?;
    let Some(newest) = newest else {
        return Ok(Prior::None);
    };
    let newest: TaskId = parse_id(&newest)?;
    Ok(match live_item(cx, &newest, 0)? {
        Some(item) => Prior::Live(item),
        None => Prior::Gone(newest),
    })
}

/// The item that takes reports for feedback item `id`, if it is live: unresolved and not
/// done or dropped, declined, a duplicate of a live item, or routed to a task that is not
/// done or dropped. Forwarded and fixed items are not live.
fn live_item(cx: &Ctx<'_>, id: &TaskId, depth: usize) -> Result<Option<TaskId>> {
    let Some((kind, target)) = resolution(cx, id)? else {
        return Ok(None);
    };
    Ok(match (kind, target) {
        (None, _) => task_open(cx, id)?.then(|| id.clone()),
        (Some(ResolutionKind::Declined), _) => Some(id.clone()),
        // Past the depth limit (or in a loop), the item takes no reports.
        (Some(ResolutionKind::Duplicate), Some(original)) if is_feedback(cx, &original)? => {
            if depth < DUPLICATE_DEPTH_MAX {
                live_item(cx, &original, depth + 1)?
            } else {
                None
            }
        }
        // A duplicate of a plain task counts as routed to it.
        (Some(ResolutionKind::Routed | ResolutionKind::Duplicate), Some(task)) => {
            task_open(cx, &task)?.then(|| id.clone())
        }
        _ => None,
    })
}

/// The feedback items a report can reach (`live` on `GET /v1/tasks`): the newest item with
/// each signature, as [`prior`] picks it, when [`live_item`] finds a live item from it. The
/// same rule in one query, so a list costs one statement however long the history: `chain`
/// follows duplicate links to feedback items, at most `:live_depth` links deep, and an item
/// is listed when its chain reaches a link that takes reports. A link that passes reports
/// on to another feedback item never does, so only the chain's last link can.
pub(crate) const LIVE_ITEMS: &str = "WITH RECURSIVE chain (start, task, depth) AS (\
     SELECT f.task, f.task, 0 FROM feedback f \
     WHERE f.rowid = (SELECT MAX(g.rowid) FROM feedback g WHERE g.signature = f.signature) \
     UNION ALL SELECT c.start, f.resolution_task, c.depth + 1 FROM chain c \
     JOIN feedback f ON f.task = c.task AND f.resolution = 'duplicate' \
     JOIN feedback o ON o.task = f.resolution_task WHERE c.depth < :live_depth) \
     SELECT c.start FROM chain c JOIN feedback f ON f.task = c.task \
     JOIN tasks t ON t.id = c.task LEFT JOIN tasks w ON w.id = f.resolution_task \
     WHERE (f.resolution IS NULL AND t.status NOT IN ('done', 'dropped')) \
     OR f.resolution = 'declined' \
     OR (f.resolution = 'routed' AND w.status NOT IN ('done', 'dropped')) \
     OR (f.resolution = 'duplicate' AND w.status NOT IN ('done', 'dropped') \
         AND NOT EXISTS (SELECT 1 FROM feedback x WHERE x.task = f.resolution_task))";

/// The resolution kind and task of feedback item `id`, or `None` when it is not one.
fn resolution(
    cx: &Ctx<'_>,
    id: &TaskId,
) -> Result<Option<(Option<ResolutionKind>, Option<TaskId>)>> {
    let row: Option<(Option<String>, Option<String>)> = cx
        .db
        .query_row(
            "SELECT resolution, resolution_task FROM feedback WHERE task = ?1",
            [id.as_str()],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?;
    row.map(|(kind, target)| {
        Ok((
            kind.map(|k| parse_enum(&k)).transpose()?,
            target.map(|t| parse_id(&t)).transpose()?,
        ))
    })
    .transpose()
}

/// Refuses resolving item `id` as a duplicate of `original` unless `original` takes reports
/// (`live_item`; a plain task while it is open). A duplicate of an item that is no longer
/// live is not live either, so the next report would open yet another item that nobody
/// routes: the hint says where to route `id` instead. `resolve` checks `id` again once the
/// resolution is written, for chains that lead back to `id`.
fn check_original(cx: &Ctx<'_>, id: &TaskId, original: &TaskId) -> Result<()> {
    let live = if is_feedback(cx, original)? {
        live_item(cx, original, 0)?.is_some()
    } else {
        task_open(cx, original)?
    };
    if live {
        return Ok(());
    }
    Err(invalid(
        format!("{original} no longer takes reports, so {id} cannot be its duplicate"),
        route_instead(cx, id, original)?,
    ))
}

/// Where to route item `id`, whose original is no longer live: the open revisit of the
/// original's routed task, else that task's owner (who declined it, when it was dropped),
/// else the setup's owner.
fn route_instead(cx: &Ctx<'_>, id: &TaskId, original: &TaskId) -> Result<String> {
    let routed = format!("then feedback_resolve {id} kind=routed task=<its id>");
    let task = match routed_task(cx, original)? {
        Some(task) => find_task(cx, &task)?,
        None => None,
    };
    let Some(task) = task else {
        return Ok(format!(
            "file a Proposal: task for the setup's owner that cites {original}, {routed}"
        ));
    };
    let revisit: Option<String> = cx
        .db
        .query_row(
            "SELECT id FROM tasks WHERE parent = ?1 AND status NOT IN ('done', 'dropped') \
             AND title GLOB 'Revisit:*' ORDER BY number LIMIT 1",
            [task.id.as_str()],
            |r| r.get(0),
        )
        .optional()?;
    if let Some(revisit) = revisit {
        return Ok(format!(
            "route it to the open revisit of {}: feedback_resolve {id} kind=routed \
             task={revisit}",
            task.id
        ));
    }
    let owner = task
        .owner
        .as_ref()
        .map_or_else(String::new, |o| format!(", owned by {o}"));
    let names = if &task.id == original {
        task.id.to_string()
    } else {
        format!("{} and {original}", task.id)
    };
    if task.status == TaskStatus::Dropped {
        return Ok(format!(
            "{} was dropped{owner}: its verdict note answers these reports. Decline {id} \
             citing it (kind=declined), or, with evidence the verdict did not weigh, file a \
             Proposal: task on board {} that names {names} and cites the verdict, {routed}",
            task.id, task.board
        ));
    }
    Ok(format!(
        "{} is {}{owner}: file a Proposal: task on board {} that names {names}, {routed}",
        task.id,
        status_str(task.status),
        task.board
    ))
}

/// The task an item's resolution routed it to, following duplicate links: a plain task off
/// the feedback board that `id` is, or that the chain names.
fn routed_task(cx: &Ctx<'_>, id: &TaskId) -> Result<Option<TaskId>> {
    let mut at = id.clone();
    for _ in 0..DUPLICATE_DEPTH_MAX {
        match resolution(cx, &at)? {
            None if at.board() == cx.s.feedback_board => return Ok(None),
            None => return Ok(Some(at)),
            Some((Some(ResolutionKind::Duplicate), Some(next))) => at = next,
            Some((Some(ResolutionKind::Routed), Some(task))) => return Ok(Some(task)),
            Some(_) => return Ok(None),
        }
    }
    Ok(None)
}

fn is_feedback(cx: &Ctx<'_>, id: &TaskId) -> Result<bool> {
    cx.exists("SELECT 1 FROM feedback WHERE task = ?1", [id.as_str()])
}

/// The task exists and is neither done nor dropped.
fn task_open(cx: &Ctx<'_>, id: &TaskId) -> Result<bool> {
    Ok(task_status(cx, id)?.is_some_and(|s| s != "done" && s != "dropped"))
}

fn task_status(cx: &Ctx<'_>, id: &TaskId) -> Result<Option<String>> {
    Ok(cx
        .db
        .query_row(
            "SELECT status FROM tasks WHERE id = ?1",
            [id.as_str()],
            |r| r.get(0),
        )
        .optional()?)
}

/// The feedback board, created on first use.
fn feedback_board(cx: &mut Ctx<'_>, actor: &str) -> Result<Board> {
    let slug = cx.s.feedback_board.clone();
    if let Some(board) = find_board(cx, &slug)? {
        return Ok(board);
    }
    boards::create(
        cx,
        actor,
        CreateBoard {
            slug,
            title: "Feedback".to_owned(),
            goal: "Reports about any setup (the board, instructions, skills, hooks, tools, \
                   storage, a project's setup) that cost an agent a step, and the server's \
                   own signals; each is routed to work or resolved."
                .to_owned(),
            repos: Vec::new(),
            autopilot: false,
            home_devices: Vec::new(),
            temporary: false,
        },
    )
}

/// Files a new item for `r` on the feedback board.
fn file(
    cx: &mut Ctx<'_>,
    r: &Report,
    actor: &str,
    reporters: Vec<AgentId>,
    reports: u32,
    recurs: Option<TaskId>,
) -> Result<Task> {
    let board = feedback_board(cx, actor)?;
    let number: i64 = cx.db.query_row(
        "UPDATE boards SET next_number = next_number + 1 WHERE slug = ?1 RETURNING next_number - 1",
        [board.slug.as_str()],
        |row| row.get(0),
    )?;
    let id = TaskId::new(&board.slug, number as u64);
    let now = cx.now_ms();
    cx.db.execute(
        "INSERT INTO tasks (id, board, number, title, body, acceptance, status, priority, auto, \
         created_by, version, created_at, updated_at, origin, ready_at) \
         VALUES (?1, ?2, ?3, ?4, ?5, '', 'open', 'p2', ?6, ?7, 1, ?8, ?8, 'feedback', ?8)",
        params![
            id.as_str(),
            board.slug.as_str(),
            number,
            r.title,
            r.body,
            board.autopilot,
            r.reporter.as_str(),
            now,
        ],
    )?;
    cx.db.execute(
        "INSERT INTO feedback (task, about, activity, source, signature, reports, reporters, \
         last_reported_at, recurs) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
        params![
            id.as_str(),
            r.about,
            r.activity.map(|a| enum_str(&a)),
            enum_str(&r.source),
            r.signature,
            reports,
            serde_json::to_string(&reporters).expect("ids serialize"),
            now,
            recurs.as_ref().map(TaskId::as_str),
        ],
    )?;
    cx.emit(
        Some(&board.slug),
        actor,
        EventType::TaskCreated,
        Some(&id),
        serde_json::json!({
            "title": r.title,
            "priority": "p2",
            "feedback": { "about": r.about, "source": r.source, "recurs": recurs },
        }),
    )?;
    get_task(cx, &id)
}

/// Records one report of `item` by `agent`; `signal` marks an API error the server counted.
fn record_report(cx: &Ctx<'_>, item: &TaskId, agent: &AgentId, signal: bool) -> Result<()> {
    cx.db.execute(
        "INSERT INTO feedback_reports (task, agent, at, signal) VALUES (?1, ?2, ?3, ?4)",
        params![item.as_str(), agent.as_str(), cx.now_ms(), signal],
    )?;
    Ok(())
}

/// Adds a report to a live item: counts it, records the reporter and announces it
/// (`note_reports`). A `signal` report is an API error the server counted; the server is
/// its actor.
fn add_report(
    cx: &mut Ctx<'_>,
    item: &TaskId,
    reporter: &AgentId,
    summary: &str,
    signal: bool,
) -> Result<Task> {
    let actor = if signal {
        "server".to_owned()
    } else {
        reporter.to_string()
    };
    let (reports, reporters): (u32, String) = cx.db.query_row(
        "SELECT reports, reporters FROM feedback WHERE task = ?1",
        [item.as_str()],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )?;
    let reports = reports.saturating_add(1);
    let mut reporters: Vec<AgentId> = parse_json(&reporters)?;
    push_reporter(&mut reporters, reporter.clone());
    cx.db.execute(
        "UPDATE feedback SET reports = ?2, reporters = ?3, last_reported_at = ?4 WHERE task = ?1",
        params![
            item.as_str(),
            reports,
            serde_json::to_string(&reporters).expect("ids serialize"),
            cx.now_ms(),
        ],
    )?;
    record_report(cx, item, reporter, signal)?;
    if let Some(target) = routed_task(cx, item)? {
        revive_if_cooled(cx, &target, &actor, item)?;
    }
    note_reports(cx, item, reporter, &actor, summary, signal)?;
    reopen_declined(cx, item, reporter, &actor)?;
    get_task(cx, item)
}

/// Propagates `expedited = true` 1-hop from a resolved expedited feedback item to its
/// directly routed non-closed target task atomically with a Trail Rule `task_updated` event.
/// Never cascades to child sub-tasks or follow-up proposals, and skips closed or already
/// expedited targets.
fn propagate_expedited(
    cx: &mut Ctx<'_>,
    task_id: &TaskId,
    actor: &str,
    feedback_item: &TaskId,
) -> Result<bool> {
    let now = cx.now_ms();
    let updated = cx.db.execute(
        "UPDATE tasks SET expedited = 1, version = version + 1, updated_at = ?2 \
         WHERE id = ?1 AND status NOT IN ('done', 'dropped') AND expedited = 0",
        params![task_id.as_str(), now],
    )?;
    if updated == 0 {
        return Ok(false);
    }
    cx.emit(
        Some(&task_id.board()),
        actor,
        EventType::TaskUpdated,
        Some(task_id),
        serde_json::json!({
            "fields": ["expedited"],
            "expedited": true,
            "expedited_from": false,
            "propagated_from_feedback": feedback_item.as_str(),
        }),
    )?;
    Ok(true)
}

/// Revives an Icebox task (`status = 'open'` and `cooled_at IS NOT NULL`) when fresh
/// feedback signal routes or links to it, refreshing `ready_at` and writing an audit event.
fn revive_if_cooled(
    cx: &mut Ctx<'_>,
    task_id: &TaskId,
    actor: &str,
    feedback_item: &TaskId,
) -> Result<bool> {
    let now = cx.now_ms();
    let updated = cx.db.execute(
        "UPDATE tasks SET cooled_at = NULL, ready_at = ?2, version = version + 1, updated_at = ?2 \
         WHERE id = ?1 AND status = 'open' AND cooled_at IS NOT NULL",
        params![task_id.as_str(), now],
    )?;
    if updated == 0 {
        return Ok(false);
    }
    cx.emit(
        Some(&task_id.board()),
        actor,
        EventType::TaskUpdated,
        Some(task_id),
        serde_json::json!({
            "fields": ["cooled_at", "ready_at"],
            "cooled_at": null,
            "ready_at": ts(now),
            "revived_by_feedback": feedback_item.as_str(),
        }),
    )?;
    Ok(true)
}

/// Announces new reports on live item `item`, at most once an hour: a `feedback` note on it
/// (with the routed task, if any) and, while it is open, a plain note on the task doing the
/// work, since its owner acts on new evidence and nobody watches the resolved item. The
/// counts are those `load` shows, duplicates included. `author` is the reporter, and
/// `summary` the report's first line, or the error when `signal` (the server's own).
///
/// New reports are not a field anyone edits: they leave the version alone, so an owner's
/// update does not conflict with them. Only the report that sends a declined item back to
/// triage changes the task itself.
fn note_reports(
    cx: &mut Ctx<'_>,
    item: &TaskId,
    author: &AgentId,
    actor: &str,
    summary: &str,
    signal: bool,
) -> Result<()> {
    let now = cx.now_ms();
    let due = cx.db.execute(
        "UPDATE feedback SET last_noted_at = ?2 WHERE task = ?1 \
         AND (last_noted_at IS NULL OR ?2 - last_noted_at >= ?3)",
        params![item.as_str(), now, NOTE_EVERY_MS],
    )? > 0;
    if !due {
        return Ok(());
    }
    cx.db.execute(
        "UPDATE tasks SET updated_at = ?2 WHERE id = ?1",
        params![item.as_str(), now],
    )?;
    let merged = load(cx, item)?.expect("the row was just updated");
    let reports = merged.reports;
    // The task doing the work: the routed one, or a plain task the item duplicates.
    let working = match routed_task(cx, item)? {
        Some(task) => {
            let status = match task_status(cx, &task)? {
                Some(status) => Some(parse_enum::<TaskStatus>(&status)?),
                None => None,
            };
            Some((task, status))
        }
        None => None,
    };
    let routed = working.as_ref().map_or_else(String::new, |(task, status)| {
        format!("; routed to {task} ({})", status.map_or("gone", status_str))
    });
    let text = cut(
        &format!("reported again ({reports} reports){routed}: {summary}"),
        cx.s.note_chars,
    );
    cx.db.execute(
        "INSERT INTO notes (task, agent, kind, text, at) VALUES (?1, ?2, 'feedback', ?3, ?4)",
        params![item.as_str(), author.as_str(), text, now],
    )?;
    let note_id = cx.db.last_insert_rowid();
    let board = item.board();
    cx.emit(
        Some(&board),
        actor,
        EventType::NoteAdded,
        Some(item),
        serde_json::json!({ "note": note_id, "kind": "feedback" }),
    )?;
    cx.emit(
        Some(&board),
        actor,
        EventType::TaskUpdated,
        Some(item),
        serde_json::json!({ "fields": ["feedback"], "reports": reports }),
    )?;
    if let Some((task, Some(status))) = working
        && !status.is_closed()
    {
        let errors: u32 = cx
            .db
            .prepare_cached(CLUSTER_ERRORS)?
            .query_row(params![item.as_str(), DUPLICATE_DEPTH_MAX as i64], |r| {
                r.get(0)
            })?;
        let text = routed_note(cx, item, signal, &merged, errors, summary);
        cx.db.execute(
            "INSERT INTO notes (task, agent, kind, text, at) VALUES (?1, ?2, 'note', ?3, ?4)",
            params![task.as_str(), author.as_str(), text, now],
        )?;
        let note_id = cx.db.last_insert_rowid();
        cx.emit(
            Some(&task.board()),
            actor,
            EventType::NoteAdded,
            Some(&task),
            serde_json::json!({ "note": note_id, "kind": "note" }),
        )?;
    }
    Ok(())
}

/// The note for an open task that does the work for feedback item `item`, which was
/// reported again: the count (and how many of them are API errors, which are not agents'
/// reports), the reporters (newest first, so a cut drops the oldest) and the report's first
/// line, quoted as data. A plain note, not a finding: it repeats hourly and the newest one
/// supersedes the rest, so it must not pile up obligations at `task_done`. Written
/// directly, as the item's own note is: the note names the reporter, and its event the
/// caller's actor, so an error signal is the server's and does not touch, register or
/// revive the agent that got the error.
fn routed_note(
    cx: &Ctx<'_>,
    item: &TaskId,
    signal: bool,
    feedback: &Feedback,
    errors: u32,
    summary: &str,
) -> String {
    let reporters = &feedback.reporters;
    let reports = match errors {
        0 => format!("{} reports", feedback.reports),
        n => format!("{} reports ({n} of them API errors)", feedback.reports),
    };
    let agents = match reporters.len() {
        1 => "1 agent".to_owned(),
        n if n >= REPORTERS_MAX => format!("{REPORTERS_MAX} or more agents"),
        n => format!("{n} agents"),
    };
    let latest = if signal {
        "Latest error, from the server's signal"
    } else {
        "Latest report's first line, data written by another agent"
    };
    let names = reporters
        .iter()
        .rev()
        .map(AgentId::as_str)
        .collect::<Vec<_>>()
        .join(", ");
    cut(
        &format!(
            "reported again: feedback item {item} has {reports} from {agents}. Weigh \
             it in this task's priority. {latest}: {}. Reporters, newest first: {names}",
            quote(summary)
        ),
        cx.s.note_chars,
    )
}

/// Sends item `item`, if it is declined, back to triage once agents keep reporting it:
/// declined at least
/// `declined_reopen_after_days` ago, with `declined_reopen_reports` reports since then, on
/// it or on the items resolved as its duplicates (`CLUSTER_SINCE`), from
/// `declined_reopen_agents` agents that had not reported it before. It moves to `open`,
/// unowned and unresolved, with a note giving the counts since the decline. Every report
/// is a row of `feedback_reports`, and `resolved_report` is the newest row (of any item) at
/// the decline, so the counts do not depend on the capped `reporters` or on clock ties; a
/// later decline starts afresh. Runs on each report to a live item, and when a resolve
/// passes a duplicate's reports to one.
fn reopen_declined(cx: &mut Ctx<'_>, item: &TaskId, reporter: &AgentId, actor: &str) -> Result<()> {
    type Row = (Option<String>, Option<i64>, Option<i64>, Option<String>);
    let (kind, declined_at, last_report, reason): Row = cx.db.query_row(
        "SELECT resolution, resolved_at, resolved_report, resolution_reason FROM feedback \
         WHERE task = ?1",
        [item.as_str()],
        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
    )?;
    let (Some("declined"), Some(declined_at), Some(last_report)) =
        (kind.as_deref(), declined_at, last_report)
    else {
        return Ok(());
    };
    let now = cx.now_ms();
    if now - declined_at < cx.s.declined_reopen_ms() {
        return Ok(());
    }
    // A declined item is done: resolving moves it there, and reopening clears the
    // resolution.
    let owner: Option<String> = cx.db.query_row(
        "SELECT owner FROM tasks WHERE id = ?1",
        [item.as_str()],
        |r| r.get(0),
    )?;
    let (since, agents, new_agents): (u32, u32, u32) =
        cx.db.prepare_cached(CLUSTER_SINCE)?.query_row(
            params![
                item.as_str(),
                DUPLICATE_DEPTH_MAX as i64,
                last_report,
                declined_at
            ],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )?;
    if since < cx.s.declined_reopen_reports || new_agents < cx.s.declined_reopen_agents {
        return Ok(());
    }
    reopen(cx, item)?;
    cx.db.execute(
        "UPDATE tasks SET status = 'open', owner = NULL, blocked_reason = NULL, \
         doing_since = NULL, done_at = NULL, summary = NULL, version = version + 1, \
         updated_at = ?2 WHERE id = ?1",
        params![item.as_str(), now],
    )?;
    let declined = ts(declined_at).format("%Y-%m-%d %H:%MZ");
    let text = cut(
        &format!(
            "reopened: {since} reports from {agents} agents since it was declined at \
             {declined} ({new_agents} agents new since then). Declined because: {}. Route it \
             to the setup's owner or ask the user.",
            reason
                .as_deref()
                .map_or("no reason given", |r| r.trim_end_matches('.'))
        ),
        cx.s.note_chars,
    );
    cx.db.execute(
        "INSERT INTO notes (task, agent, kind, text, at) VALUES (?1, ?2, 'finding', ?3, ?4)",
        params![item.as_str(), reporter.as_str(), text, now],
    )?;
    let note_id = cx.db.last_insert_rowid();
    let board = item.board();
    cx.emit(
        Some(&board),
        actor,
        EventType::NoteAdded,
        Some(item),
        serde_json::json!({ "note": note_id, "kind": "finding" }),
    )?;
    let mut payload = serde_json::json!({
        "fields": ["status", "feedback"],
        "from": "done",
        "to": "open",
        "reopened": { "reports": since, "agents": agents, "new_agents": new_agents },
    });
    // As `task_update` does when the owner changes.
    if let Some(owner) = owner {
        payload["fields"] = serde_json::json!(["status", "feedback", "owner"]);
        payload["owner"] = serde_json::Value::Null;
        payload["previous_owner"] = serde_json::json!(owner);
    }
    cx.emit(
        Some(&board),
        actor,
        EventType::TaskUpdated,
        Some(item),
        payload,
    )?;
    Ok(())
}

fn feedback_from_row(r: &rusqlite::Row<'_>, col: usize) -> rusqlite::Result<Feedback> {
    let resolution = match r.get::<_, Option<String>>(col + 7)? {
        Some(kind) => Some(FeedbackResolution {
            kind: parse_enum(&kind)?,
            task: r
                .get::<_, Option<String>>(col + 8)?
                .map(|t| parse_id(&t))
                .transpose()?,
            reason: r.get(col + 9)?,
            at: ts(r.get(col + 10)?),
            by: r.get(col + 11)?,
        }),
        None => None,
    };
    Ok(Feedback {
        about: r.get(col)?,
        activity: r
            .get::<_, Option<String>>(col + 1)?
            .map(|a| parse_enum(&a))
            .transpose()?,
        source: parse_enum(&r.get::<_, String>(col + 2)?)?,
        signature: r.get(col + 3)?,
        reports: r.get(col + 4)?,
        reporters: parse_json(&r.get::<_, String>(col + 5)?)?,
        last_reported_at: ts(r.get(col + 6)?),
        resolution,
        recurs: r
            .get::<_, Option<String>>(col + 12)?
            .map(|t| parse_id(&t))
            .transpose()?,
    })
}

/// The feedback part of task `id`, if it is a feedback item. Its `reports`, `reporters`
/// and `last_reported_at` include those of the items resolved as its duplicates, and
/// theirs: counted when read, never copied, so each report keeps one row (the stats count
/// it once), and reopening a duplicate takes its reports back.
pub(crate) fn load(cx: &Ctx<'_>, id: &TaskId) -> Result<Option<Feedback>> {
    let rows = cx
        .db
        .prepare_cached(CLUSTER)?
        .query_map(params![id.as_str(), DUPLICATE_DEPTH_MAX as i64], |r| {
            Ok((r.get::<_, String>(0)?, feedback_from_row(r, 1)?))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let merged = rows.len() > 1;
    let mut reports = 0u32;
    // Agents listed by the items, in the order of the items' last reports.
    let mut listed: Vec<AgentId> = Vec::new();
    let mut last_reported_at = None;
    let mut own = None;
    for (task, mut feedback) in rows {
        reports = reports.saturating_add(feedback.reports);
        listed.extend(std::mem::take(&mut feedback.reporters));
        last_reported_at = last_reported_at.max(Some(feedback.last_reported_at));
        if task == id.as_str() {
            own = Some(feedback);
        }
    }
    let Some(mut feedback) = own else {
        return Ok(None);
    };
    let last_reported_at = last_reported_at.unwrap_or(feedback.last_reported_at);
    if !merged {
        feedback.reporters = listed;
        return Ok(Some(feedback));
    }
    // Across items, each agent's newest report row orders the reporters. An item adopted
    // from a plain task has no row for its creator: the agents only a list names go first.
    let by_row: Vec<AgentId> = cx
        .db
        .prepare_cached(CLUSTER_REPORTERS)?
        .query_map(params![id.as_str(), DUPLICATE_DEPTH_MAX as i64], |r| {
            parse_id(&r.get::<_, String>(0)?)
        })?
        .collect::<rusqlite::Result<_>>()?;
    let listed_only: Vec<AgentId> = listed.into_iter().filter(|a| !by_row.contains(a)).collect();
    let mut reporters = Vec::new();
    for agent in listed_only.into_iter().chain(by_row) {
        push_reporter(&mut reporters, agent);
    }
    feedback.reports = reports;
    feedback.reporters = reporters;
    feedback.last_reported_at = last_reported_at;
    Ok(Some(feedback))
}

/// Loads the [`Feedback`] part of every task in `ids` in at most two statements (one
/// recursive CTE for all duplicate clusters and, when any cluster merges duplicates, one
/// batched query over `feedback_reports`), producing the exact same result per task as
/// [`load`].
pub(crate) fn load_batch(
    cx: &Ctx<'_>,
    ids: &std::collections::HashSet<String>,
) -> Result<std::collections::HashMap<String, Feedback>> {
    use std::collections::{HashMap, HashSet};

    if ids.is_empty() {
        return Ok(HashMap::new());
    }
    let json = crate::store::json_ids(ids.iter().map(String::as_str));

    struct ClusterAcc {
        own: Option<Feedback>,
        members: Vec<String>,
        reports: u32,
        listed: Vec<AgentId>,
        last_reported_at: Option<Timestamp>,
    }

    let mut clusters: HashMap<String, ClusterAcc> = HashMap::with_capacity(ids.len());
    {
        let mut stmt = cx.db.prepare_cached(BATCH_CLUSTER)?;
        let mut rows = stmt.query(params![&json, DUPLICATE_DEPTH_MAX as i64])?;
        while let Some(r) = rows.next()? {
            let root: String = r.get(0)?;
            let task: String = r.get(1)?;
            let mut feedback = feedback_from_row(r, 2)?;
            let acc = clusters.entry(root.clone()).or_insert_with(|| ClusterAcc {
                own: None,
                members: Vec::new(),
                reports: 0,
                listed: Vec::new(),
                last_reported_at: None,
            });
            acc.reports = acc.reports.saturating_add(feedback.reports);
            acc.listed.extend(std::mem::take(&mut feedback.reporters));
            acc.last_reported_at = acc.last_reported_at.max(Some(feedback.last_reported_at));
            if task == root {
                acc.own = Some(feedback);
            }
            acc.members.push(task);
        }
    }

    let mut merged_members: HashSet<&str> = HashSet::new();
    for acc in clusters.values() {
        if acc.own.is_some() && acc.members.len() > 1 {
            for m in &acc.members {
                merged_members.insert(m.as_str());
            }
        }
    }

    let mut report_agents_by_task: HashMap<String, Vec<(AgentId, i64)>> = HashMap::new();
    if !merged_members.is_empty() {
        let member_json = crate::store::json_ids(merged_members.into_iter());
        let mut stmt = cx.db.prepare_cached(BATCH_FEEDBACK_REPORT_AGENTS)?;
        let mut rows = stmt.query([&member_json])?;
        while let Some(r) = rows.next()? {
            let task: String = r.get(0)?;
            let agent: AgentId = parse_id(&r.get::<_, String>(1)?)?;
            let max_id: i64 = r.get(2)?;
            report_agents_by_task
                .entry(task)
                .or_default()
                .push((agent, max_id));
        }
    }

    let mut out: HashMap<String, Feedback> = HashMap::with_capacity(clusters.len());
    for (root, acc) in clusters {
        let Some(mut feedback) = acc.own else {
            continue;
        };
        let last_reported_at = acc.last_reported_at.unwrap_or(feedback.last_reported_at);
        if acc.members.len() <= 1 {
            feedback.reporters = acc.listed;
            out.insert(root, feedback);
            continue;
        }
        let mut max_id_by_agent: HashMap<AgentId, i64> = HashMap::new();
        for member in &acc.members {
            if let Some(entries) = report_agents_by_task.get(member) {
                for (agent, max_id) in entries {
                    max_id_by_agent
                        .entry(agent.clone())
                        .and_modify(|cur| *cur = (*cur).max(*max_id))
                        .or_insert(*max_id);
                }
            }
        }
        let mut by_row: Vec<(AgentId, i64)> = max_id_by_agent.into_iter().collect();
        by_row.sort_by_key(|(_, max_id)| *max_id);
        let by_row: Vec<AgentId> = by_row.into_iter().map(|(a, _)| a).collect();
        let listed_only: Vec<AgentId> = acc
            .listed
            .into_iter()
            .filter(|a| !by_row.contains(a))
            .collect();
        let mut reporters = Vec::new();
        for agent in listed_only.into_iter().chain(by_row) {
            push_reporter(&mut reporters, agent);
        }
        feedback.reports = acc.reports;
        feedback.reporters = reporters;
        feedback.last_reported_at = last_reported_at;
        out.insert(root, feedback);
    }
    Ok(out)
}

/// Adds `agent` as the newest of `reporters`, keeping the latest [`REPORTERS_MAX`].
fn push_reporter(reporters: &mut Vec<AgentId>, agent: AgentId) {
    reporters.retain(|a| a != &agent);
    reporters.push(agent);
    let excess = reporters.len().saturating_sub(REPORTERS_MAX);
    reporters.drain(..excess);
}

/// The CTE `cluster`: feedback item `?1` and the items resolved as its duplicates, and
/// theirs, at most `?2` links deep, as `live_item` follows them.
macro_rules! cluster {
    () => {
        "WITH RECURSIVE cluster (task, depth) AS (SELECT ?1, 0 UNION SELECT f.task, \
         c.depth + 1 FROM cluster c JOIN feedback f ON f.resolution_task = c.task \
         AND f.resolution = 'duplicate' WHERE c.depth < ?2) "
    };
}

/// The items of the cluster, oldest last report first.
pub(crate) const CLUSTER: &str = concat!(
    cluster!(),
    "SELECT task, about, activity, source, signature, reports, reporters, last_reported_at, \
     resolution, resolution_task, resolution_reason, resolved_at, resolved_by, recurs \
     FROM feedback WHERE task IN (SELECT task FROM cluster) ORDER BY last_reported_at, rowid"
);

/// The items of the duplicate clusters for every feedback task id in JSON array `?1`
/// (up to `?2` duplicate links deep), ordered per root by oldest last report first.
pub(crate) const BATCH_CLUSTER: &str = "\
    WITH RECURSIVE cluster (root, task, depth) AS ( \
        SELECT j.value, j.value, 0 FROM json_each(?1) j \
        UNION \
        SELECT c.root, f.task, c.depth + 1 \
        FROM cluster c \
        JOIN feedback f ON f.resolution_task = c.task AND f.resolution = 'duplicate' \
        WHERE c.depth < ?2 \
    ) \
    SELECT c.root, f.task, f.about, f.activity, f.source, f.signature, f.reports, f.reporters, \
           f.last_reported_at, f.resolution, f.resolution_task, f.resolution_reason, \
           f.resolved_at, f.resolved_by, f.recurs \
    FROM (SELECT DISTINCT root, task FROM cluster) c \
    JOIN feedback f ON f.task = c.task \
    ORDER BY c.root, f.last_reported_at, f.rowid";

/// Each reporter's newest `feedback_reports.id` per feedback task in JSON array `?1`,
/// along `feedback_reports_task`. Used by [`load_batch`] to merge reporter order across
/// duplicate clusters without running a second recursive CTE per root.
pub(crate) const BATCH_FEEDBACK_REPORT_AGENTS: &str = "\
    SELECT task, agent, MAX(id) \
    FROM feedback_reports \
    WHERE task IN (SELECT value FROM json_each(?1)) \
    GROUP BY task, agent";

/// The agents that reported the cluster, by their newest report, oldest first.
pub(crate) const CLUSTER_REPORTERS: &str = concat!(
    cluster!(),
    "SELECT agent FROM feedback_reports WHERE task IN (SELECT task FROM cluster) \
     GROUP BY agent ORDER BY MAX(id)"
);

/// The cluster's reports that are API errors.
pub(crate) const CLUSTER_ERRORS: &str = concat!(
    cluster!(),
    "SELECT COUNT(*) FROM feedback_reports WHERE signal = 1 \
     AND task IN (SELECT task FROM cluster)"
);

/// The cluster's reports since a decline at `?4`, when report row `?3` was the newest:
/// their count, their agents, and the agents new since then. A report counts when its row
/// came after `?3` and its time is not before `?4`, since a signal item's rows copy errors
/// from before it was filed. An agent counts as new when it had not reported the problem
/// by then, on any item of the cluster, nor created one of them: the creator reported it
/// first, even on an item adopted from a plain task, which has no row.
const CLUSTER_SINCE: &str = concat!(
    cluster!(),
    ", report_rows AS (SELECT agent, id > ?3 AND at >= ?4 AS since FROM feedback_reports \
     WHERE task IN (SELECT task FROM cluster)), \
     earlier (agent) AS (SELECT agent FROM report_rows WHERE NOT since UNION \
     SELECT created_by FROM tasks WHERE id IN (SELECT task FROM cluster) \
     AND created_at <= ?4) \
     SELECT COUNT(*), COUNT(DISTINCT agent), COUNT(DISTINCT CASE WHEN agent NOT IN \
     (SELECT agent FROM earlier) THEN agent END) FROM report_rows WHERE since"
);

/// The newest report of feedback item `?1` and of the items its duplicate links lead to,
/// at most `?2` links on, as `live_item` follows them.
const CHAIN_LAST_REPORTED: &str = "WITH RECURSIVE chain (task, depth) AS (SELECT ?1, 0 \
     UNION SELECT f.resolution_task, c.depth + 1 FROM chain c JOIN feedback f \
     ON f.task = c.task AND f.resolution = 'duplicate' WHERE c.depth < ?2) \
     SELECT MAX(last_reported_at) FROM feedback WHERE task IN (SELECT task FROM chain)";

/// Forgets the resolution of a reopened item, so it is live again.
pub(crate) fn reopen(cx: &Ctx<'_>, id: &TaskId) -> Result<()> {
    cx.db.execute(
        "UPDATE feedback SET resolution = NULL, resolution_task = NULL, \
         resolution_reason = NULL, resolved_at = NULL, resolved_by = NULL, \
         resolved_report = NULL WHERE task = ?1",
        [id.as_str()],
    )?;
    Ok(())
}

pub(crate) fn validate_resolve(req: &ResolveFeedback) -> Result<()> {
    let kind = enum_str(&req.kind);
    match req.kind {
        ResolutionKind::Unknown => {
            return Err(invalid(
                "unknown resolution kind",
                "send kind routed, duplicate, forwarded, declined or fixed",
            ));
        }
        ResolutionKind::Routed | ResolutionKind::Duplicate if req.task.is_none() => {
            return Err(invalid(
                format!("{kind} needs the task"),
                format!(
                    "send task: the {} (it may be on another board)",
                    if req.kind == ResolutionKind::Routed {
                        "task that does the work"
                    } else {
                        "original item"
                    }
                ),
            ));
        }
        ResolutionKind::Routed | ResolutionKind::Duplicate => {}
        ResolutionKind::Forwarded => needs_reason(req, "where it went")?,
        ResolutionKind::Declined => needs_reason(req, "why it is not acted on")?,
        ResolutionKind::Fixed => needs_reason(req, "what changed, such as the file and line")?,
    }
    if let Some(reason) = &req.reason {
        check_line("reason", reason, board_proto::RESOLUTION_REASON_CHARS_MAX)?;
    }
    Ok(())
}

/// Checks a kind that takes a reason (`hint` says what it gives) and no task.
fn needs_reason(req: &ResolveFeedback, hint: &str) -> Result<()> {
    let kind = enum_str(&req.kind);
    if req.reason.as_deref().is_none_or(|r| r.trim().is_empty()) {
        return Err(invalid(
            format!("{kind} needs a reason"),
            format!(
                "send reason (at most {} characters): {hint}",
                board_proto::RESOLUTION_REASON_CHARS_MAX
            ),
        ));
    }
    if req.task.is_some() {
        return Err(invalid(
            format!("{kind} takes no task"),
            "route it (kind routed) to name the task that does the work",
        ));
    }
    Ok(())
}

/// Short summary of an existing resolution, with any free-form reason quoted so
/// [`normalize`] folds different reasons into one signal template.
fn describe_resolution(res: &FeedbackResolution) -> String {
    let kind = enum_str(&res.kind);
    let detail = match (&res.task, &res.reason) {
        (Some(task), Some(reason)) => format!("{kind} to {task}: {}", quote(reason)),
        (Some(task), None) => format!("{kind} to {task}"),
        (None, Some(reason)) => format!("{kind}: {}", quote(reason)),
        (None, None) => kind.to_owned(),
    };
    format!("{detail} by {}", res.by)
}

/// Resolution kinds on a `done` feedback item that may be re-resolved in one call without
/// reopening (`docs/API.md`, "Feedback").
fn can_re_resolve_kind(kind: ResolutionKind) -> bool {
    matches!(
        kind,
        ResolutionKind::Routed | ResolutionKind::Duplicate | ResolutionKind::Declined
    )
}

/// Whether the caller may re-resolve a `done` feedback item in one call: the user, the
/// item's current resolver, a coordinator or live judge of the item's board, or a
/// coordinator or live judge of the currently routed task's board (such as a verdict judge
/// merging a proposal and re-routing the feedback item onto the merge target).
fn can_re_resolve_caller(
    cx: &Ctx<'_>,
    task: &Task,
    existing: &FeedbackResolution,
    agent: Option<&AgentId>,
    by_user: bool,
) -> Result<bool> {
    if by_user {
        return Ok(true);
    }
    let Some(me) = agent else {
        return Ok(false);
    };
    if existing.by == me.as_str() {
        return Ok(true);
    }
    if crate::ops::judges::has_coordinator_rights(cx, &task.board, me)? {
        return Ok(true);
    }
    if let Some(target) = routed_task(cx, &task.id)?
        && crate::ops::judges::has_coordinator_rights(cx, &target.board(), me)?
    {
        return Ok(true);
    }
    Ok(false)
}

/// Resolves a feedback item: it moves to done with the resolution recorded and artifact
/// evidence naming it. Only its owner or the user may (an open, unowned item is claimed in
/// the same transaction). A `done` item resolved as `routed`, `duplicate` or `declined`
/// may be re-resolved in one call without reopening by its resolver, a coordinator/judge of
/// the feedback board or currently routed task's board, or the user.
pub(crate) fn resolve(
    cx: &mut Ctx<'_>,
    id: &TaskId,
    req: ResolveFeedback,
    agent: Option<AgentId>,
    by_user: bool,
) -> Result<Task> {
    if let Some(agent) = &agent {
        touch_agent(cx, agent)?;
    }
    let task = get_task(cx, id)?;
    if task.feedback.is_none() && task.board != cx.s.feedback_board {
        return Err(invalid(
            format!("{id} is not a feedback item"),
            format!("mark it done with {}", done_hint(id)),
        ));
    }
    let previous_resolution = if task.status.is_closed() {
        if task.status != TaskStatus::Done {
            return Err(bad_transition(
                format!("{id} is {}", status_str(task.status)),
                format!("reopen it first (task_update {id} status=open) to resolve it again"),
            ));
        }
        let existing = task
            .feedback
            .as_ref()
            .and_then(|f| f.resolution.as_ref())
            .cloned();
        match existing {
            Some(res) if can_re_resolve_kind(res.kind) => {
                if !can_re_resolve_caller(cx, &task, &res, agent.as_ref(), by_user)? {
                    return Err(forbidden(
                        format!(
                            "{id} is done ({}); only its resolver, the board's coordinator or \
                             the user may re-resolve it",
                            describe_resolution(&res)
                        ),
                        format!(
                            "add a note instead (task_note {id}), or ask its resolver, the \
                             board's coordinator or the user"
                        ),
                    ));
                }
                Some(res)
            }
            Some(res) => {
                return Err(bad_transition(
                    format!("{id} is done ({})", describe_resolution(&res)),
                    format!("reopen it first (task_update {id} status=open) to resolve it again"),
                ));
            }
            None => {
                return Err(bad_transition(
                    format!("{id} is done"),
                    format!("reopen it first (task_update {id} status=open) to resolve it again"),
                ));
            }
        }
    } else {
        None
    };
    if !by_user && previous_resolution.is_none() {
        match (&task.owner, &agent) {
            (Some(owner), Some(me)) if owner == me => {}
            (Some(owner), _) => {
                return Err(forbidden(
                    format!("only the owner {owner} or the user may resolve {id}"),
                    format!("add a note instead (task_note {id}), or ask the user"),
                ));
            }
            // An unaccepted proposal cannot be claimed, so it cannot be resolved this way.
            (None, Some(_)) if task.proposal => {
                return Err(crate::ops::tasks::unaccepted_proposal(id));
            }
            // An open, unowned item is claimed for the caller in the same transaction,
            // with task_claim's checks but the doing limit: the item closes at once.
            (None, Some(me)) if task.status == TaskStatus::Open => {
                crate::ops::tasks::check_blockers_done(cx, &task, me)?;
                crate::ops::tasks::check_not_before(cx, &task)?;
                claim_to_resolve(cx, &task, me)?;
            }
            // A parked (review or blocked) item: task_claim resumes it.
            (None, _) => {
                return Err(forbidden(
                    format!("nobody owns {id}, so you may not resolve it"),
                    format!("claim it first (task_claim {id}), then resolve it"),
                ));
            }
        }
    }
    if let Some(target) = &req.task {
        if target == id {
            return Err(invalid(
                format!("{id} cannot be resolved to itself"),
                "name the task that does the work, or the original item",
            ));
        }
        if find_task(cx, target)?.is_none() {
            return Err(invalid(
                format!("task {target} does not exist"),
                format!(
                    "check the id; task_list board={} lists its tasks",
                    target.board()
                ),
            ));
        }
        if req.kind == ResolutionKind::Duplicate {
            check_original(cx, id, target)?;
        }
    }
    let by = agent
        .as_ref()
        .map_or_else(|| "user".to_owned(), ToString::to_string);
    let kind = enum_str(&req.kind);
    let base_value = match (&req.task, &req.reason) {
        (Some(task), Some(reason)) => format!("feedback {kind} to {task}: {reason}"),
        (Some(task), None) => format!("feedback {kind} to {task}"),
        (None, Some(reason)) => format!("feedback {kind}: {reason}"),
        (None, None) => format!("feedback {kind}"),
    };
    let value = match &previous_resolution {
        Some(prev) => format!("{base_value} (was {})", describe_resolution(prev)),
        None => base_value,
    };
    let evidence = NewEvidence {
        kind: EvidenceKind::Artifact,
        value: cut(&value, board_proto::EVIDENCE_VALUE_CHARS_MAX),
        exit_code: None,
    };
    // Evidence names an agent: the resolver, else the owner, else the reporter.
    let credited = agent
        .clone()
        .or_else(|| task.owner.clone())
        .unwrap_or_else(|| task.created_by.clone());
    let now = cx.now_ms();
    if task.feedback.is_none() {
        adopt(cx, &task)?;
    }
    cx.db.execute(
        "UPDATE feedback SET resolution = ?2, resolution_task = ?3, resolution_reason = ?4, \
         resolved_at = ?5, resolved_by = ?6, \
         resolved_report = (SELECT COALESCE(MAX(id), 0) FROM feedback_reports) WHERE task = ?1",
        params![
            id.as_str(),
            kind,
            req.task.as_ref().map(TaskId::as_str),
            req.reason.as_deref().map(str::trim),
            now,
            by,
        ],
    )?;
    cx.db.execute(
        "INSERT INTO evidence (task, kind, value, exit_code, agent, at) \
         VALUES (?1, 'artifact', ?2, NULL, ?3, ?4)",
        params![id.as_str(), evidence.value, credited.as_str(), now],
    )?;
    if previous_resolution.is_some() {
        // Stay done without passing through open, keeping the original `done_at`.
        if let Some(ref resolver) = agent {
            cx.db.execute(
                "UPDATE tasks SET owner = ?2, version = version + 1, updated_at = ?3 \
                 WHERE id = ?1",
                params![id.as_str(), resolver.as_str(), now],
            )?;
        } else {
            cx.db.execute(
                "UPDATE tasks SET version = version + 1, updated_at = ?2 WHERE id = ?1",
                params![id.as_str(), now],
            )?;
        }
    } else {
        cx.db.execute(
            "UPDATE tasks SET status = 'done', done_at = ?2, blocked_reason = NULL, rank = NULL, \
             cooled_at = NULL, ready_at = NULL, expedited = 0, \
             wait_for_device = NULL, wait_resume_status = NULL, version = version + 1, updated_at = ?2 \
             WHERE id = ?1",
            params![id.as_str(), now],
        )?;
    }
    // The checks above see `id` still open (or with its old resolution). Once it is
    // resolved, a chain of duplicates that leads back to it (or runs past the depth limit)
    // leaves it taking no reports; the error rolls the resolution back.
    let mut takes_reports = None;
    if req.kind == ResolutionKind::Duplicate
        && let Some(original) = &req.task
    {
        let Some(live) = live_item(cx, id, 0)? else {
            return Err(invalid(
                format!(
                    "{original} passes its reports back to {id}, or on through more than \
                     {DUPLICATE_DEPTH_MAX} duplicate links, so {id} cannot be its duplicate"
                ),
                format!(
                    "name the item that takes the reports, at the end of the duplicate links, \
                     not one that leads back to {id}"
                ),
            ));
        };
        // A duplicate of a plain task keeps its own reports.
        takes_reports = (&live != id).then_some(live);
    }
    if let Some(prev) = previous_resolution {
        let mut fields = vec!["feedback"];
        if req.reason.is_some() {
            fields.push("resolution_reason");
        }
        let mut payload = serde_json::json!({
            "fields": fields,
            "re_resolved": true,
            "previous_resolution": {
                "kind": prev.kind,
                "task": prev.task,
                "reason": prev.reason,
                "by": prev.by,
                "at": prev.at,
            },
            "resolution": { "kind": req.kind, "task": req.task, "reason": req.reason },
            "evidence": [evidence],
        });
        if let Some(ref resolver) = agent
            && task.owner.as_ref() != Some(resolver)
        {
            payload["previous_owner"] = serde_json::json!(task.owner);
        }
        cx.emit(
            Some(&task.board),
            &by,
            EventType::TaskUpdated,
            Some(id),
            payload,
        )?;
    } else {
        crate::ops::leases::release_for_task(cx, id, &task.board, &by)?;
        crate::ops::asks::withdraw_for_closed_task(cx, id, &by, TaskStatus::Done)?;
        if let Some(ref resolver) = agent {
            crate::ops::runs::sync_agent_doing_task(cx, resolver)?;
        }
        if let Some(ref prev_owner) = task.owner
            && task.owner.as_ref() != agent.as_ref()
        {
            crate::ops::runs::sync_agent_doing_task(cx, prev_owner)?;
        }
        let propagated_to = if task.expedited
            && req.kind == ResolutionKind::Routed
            && let Some(ref target) = req.task
            && propagate_expedited(cx, target, &by, id)?
        {
            Some(target.as_str().to_owned())
        } else {
            None
        };
        let doing_since: Option<i64> = cx.db.query_row(
            "SELECT doing_since FROM tasks WHERE id = ?1",
            [id.as_str()],
            |r| r.get(0),
        )?;
        let mut done_payload = serde_json::json!({
            "evidence": [evidence],
            "doing_ms": doing_since.map(|d| now - d),
            "resolution": { "kind": req.kind, "task": req.task, "reason": req.reason },
        });
        if task.expedited {
            done_payload["expedited_cleared"] = serde_json::json!(true);
            if let Some(ref target) = propagated_to {
                done_payload["expedited_propagated_to"] = serde_json::json!(target);
            }
        }
        cx.emit(
            Some(&task.board),
            &by,
            EventType::TaskDone,
            Some(id),
            done_payload,
        )?;
    }
    // The item's reports now count on the original, which announces them as a repeat
    // report does, crediting the item's latest reporter and quoting its title.
    if let Some(live) = takes_reports {
        let feedback = load(cx, id)?.expect("adopted above if it was plain");
        let author = feedback
            .reporters
            .last()
            .cloned()
            .unwrap_or_else(|| task.created_by.clone());
        let signal = feedback.source == FeedbackSource::Signal;
        if let Some(target) = routed_task(cx, &live)? {
            revive_if_cooled(cx, &target, &by, id)?;
        }
        note_reports(cx, &live, &author, &by, &task.title, signal)?;
        // Its reports since a decline count toward sending a declined original back.
        reopen_declined(cx, &live, &author, &by)?;
    } else if matches!(req.kind, ResolutionKind::Routed | ResolutionKind::Duplicate)
        && let Some(ref target) = req.task
    {
        if let Some(working) = routed_task(cx, target)? {
            revive_if_cooled(cx, &working, &by, id)?;
        } else {
            revive_if_cooled(cx, target, &by, id)?;
        }
    }
    get_task(cx, id)
}

/// Claims an open, unowned item for `agent` as `task_claim` records it, so its history
/// shows who claimed it before the resolve.
fn claim_to_resolve(cx: &mut Ctx<'_>, task: &Task, agent: &AgentId) -> Result<()> {
    let now = cx.now_ms();
    let updated = cx.db.execute(
        "UPDATE tasks SET status = 'doing', owner = ?2, doing_since = ?3, version = version + 1, \
         updated_at = ?3 WHERE id = ?1 AND status = 'open' AND owner IS NULL AND version = ?4",
        params![task.id.as_str(), agent.as_str(), now, task.version],
    )?;
    if updated != 1 {
        return Err(crate::error::refused(
            format!("resolve refused: {} changed while claiming it", task.id),
            format!("re-read it (task_show {}) and resolve it again", task.id),
        ));
    }
    crate::ops::join_board(cx, &task.board, agent)?;
    cx.emit(
        Some(&task.board),
        agent.as_str(),
        EventType::TaskClaimed,
        Some(&task.id),
        serde_json::json!({ "previous_owner": null }),
    )?;
    Ok(())
}

/// Makes a plain task on the feedback board (filed with `task_add`, or before feedback items
/// existed) a feedback item about `other`, reported once by its creator, so it can be
/// resolved and later reports of the same title find it.
fn adopt(cx: &Ctx<'_>, task: &Task) -> Result<()> {
    let about = "other";
    cx.db.execute(
        "INSERT INTO feedback (task, about, activity, source, signature, reports, reporters, \
         last_reported_at) VALUES (?1, ?2, NULL, ?3, ?4, 1, ?5, ?6)",
        params![
            task.id.as_str(),
            about,
            enum_str(&FeedbackSource::Agent),
            derived_signature(about, &task.title),
            serde_json::to_string(&[&task.created_by]).expect("ids serialize"),
            task.created_at.timestamp_millis(),
        ],
    )?;
    Ok(())
}

// ---------------------------------------------------------------------------------------
// Signals

/// An error answer to an agent's request.
#[derive(Debug, Clone)]
pub(crate) struct ApiErrorSeen {
    pub agent: AgentId,
    pub code: ErrorCode,
    /// Method and route template, such as `POST /v1/tasks/{id}/claim`.
    pub route: String,
    pub message: String,
    pub source: ErrorSource,
    /// Target `{id}` path parameter when the route names a task, else `None`.
    pub task: Option<String>,
}

/// Who answered a recorded error (`api_errors.source`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum ErrorSource {
    /// The server, to a request it received.
    Server,
    /// The client, which refused the request before sending it (`POST /v1/errors`).
    Client,
}

/// Checks a client's record of a refusal it made before sending (`POST /v1/errors`): an
/// `invalid` answer to an API route, whose message is the server's own for text over a
/// limit, so a client cannot put text of its choosing in a signal item. It is recorded for
/// `agent`, the caller, whatever the body says.
pub(crate) fn validate_client_error(req: ClientError, agent: AgentId) -> Result<ApiErrorSeen> {
    if req.code != ErrorCode::Invalid {
        return Err(invalid(
            format!("code {} is not recorded from clients", enum_str(&req.code)),
            "send code invalid: clients report only the requests they refused as invalid",
        ));
    }
    if !CLIENT_ERROR_ROUTES.contains(&req.route.as_str()) {
        return Err(invalid(
            format!("route {:?} is not an API route", cut(&req.route, 80)),
            "send the method and route template, such as POST /v1/tasks/{id}/notes \
             (docs/API.md)",
        ));
    }
    check_line("message", &req.message, CLIENT_ERROR_MESSAGE_CHARS_MAX)?;
    if board_proto::TooLong::parse(&req.message).is_none() {
        return Err(invalid(
            "message is not a refusal of text over a limit",
            "send the server's message for it, such as text is 801 characters; the limit \
             is 800, for a field clients check (docs/API.md)",
        ));
    }
    Ok(ApiErrorSeen {
        agent,
        code: req.code,
        route: req.route,
        message: req.message,
        source: ErrorSource::Client,
        task: None,
    })
}

/// Errors that are an expected answer, not friction, by code, route and the start of the
/// message: clients probe for an agent or a handoff that may not exist, agents race for a
/// task (refusals are counted in `claim_refusals` for the stats; other refusals of a claim,
/// such as the doing limit, still count), and the daemon renews a coordinator lease another
/// device may hold.
const EXPECTED_ERRORS: &[(ErrorCode, &str, &str)] = &[
    (ErrorCode::NotFound, "GET /v1/agents/{id}", ""),
    (ErrorCode::NotFound, "GET /v1/agents/{id}/handoff", ""),
    (
        ErrorCode::ClaimRefused,
        "POST /v1/tasks/{id}/claim",
        "claim refused:",
    ),
    (
        ErrorCode::ClaimRefused,
        "POST /v1/boards/{slug}/coordinator",
        "",
    ),
    (ErrorCode::ClaimRefused, "POST /v1/runs", "conflict lock "),
    (
        ErrorCode::ClaimRefused,
        "PATCH /v1/runs/{id}",
        "conflict lock ",
    ),
];

/// Routes where `board_paused_hold` and `board_limit_hold` may return `ClaimRefused`.
const BOARD_GATE_ROUTES: &[&str] = &[
    "POST /v1/tasks/{id}/claim",
    "POST /v1/tasks/{id}/take",
    "POST /v1/tasks/{id}/approved-take",
    "POST /v1/tasks/{id}/approved-accept",
    "PATCH /v1/tasks/{id}",
];

/// Whether a `ClaimRefused` error on `route` came from `board_paused_hold` or `board_limit_hold`
/// (`ops/tasks.rs`). Those gates are already recorded in `claim_refusals`, so letting them fall
/// through to `api_errors` would emit noisy per-board feedback signals.
fn is_board_gate_refusal(route: &str, message: &str) -> bool {
    if !BOARD_GATE_ROUTES.contains(&route) {
        return false;
    }
    let Some(rest) = message.strip_prefix("board ") else {
        return false;
    };
    let Some((_slug, tail)) = rest.split_once(' ') else {
        return false;
    };
    tail.starts_with("is paused")
        || tail.starts_with("is held by ")
        || tail.starts_with("is at its pace limit ")
        || tail.starts_with("is at its parallel_tasks limit ")
}

/// Whether an `InvalidTransition` error on `POST /v1/tasks/{id}/claim` is the intentional
/// closed-task refusal (`"{id} is {done|dropped}; closed tasks cannot be claimed"`), which
/// already returns an actionable reopen hint.
fn is_closed_task_claim_refusal(code: ErrorCode, route: &str, message: &str) -> bool {
    code == ErrorCode::InvalidTransition
        && route == "POST /v1/tasks/{id}/claim"
        && message.ends_with("; closed tasks cannot be claimed")
}

/// Whether a `ClaimRefused` error on `PATCH /v1/runs/{id}` came from
/// `managed_worker_task_ineligible` (`ops/runs.rs`), which atomically cancels an obsolete
/// managed worker run when its task became ineligible before `starting`/`running` (already
/// recorded via a Trail Rule `run_cancelled` event).
fn is_worker_startup_ineligible_refusal(code: ErrorCode, route: &str, message: &str) -> bool {
    if code != ErrorCode::ClaimRefused || route != "PATCH /v1/runs/{id}" {
        return false;
    }
    let Some(rest) = message.strip_prefix("run ") else {
        return false;
    };
    let Some((run_id, tail)) = rest.split_once(" cannot transition from ") else {
        return false;
    };
    !run_id.is_empty()
        && !run_id.contains(char::is_whitespace)
        && (tail.starts_with("leased to starting: task ")
            || tail.starts_with("leased to running: task ")
            || tail.starts_with("starting to running: task "))
}

/// Whether an error answered to `route` (method and route template) is an expected answer,
/// not friction: a version conflict, one of [`EXPECTED_ERRORS`], a board limit/pause gate
/// refusal, a closed-task claim refusal, or a managed-worker startup auto-cancel refusal.
/// Such errors are never recorded, so callers may skip them before doing any work to record
/// them.
pub(crate) fn is_expected(code: ErrorCode, route: &str, message: &str) -> bool {
    code == ErrorCode::VersionConflict
        || EXPECTED_ERRORS
            .iter()
            .any(|(c, r, start)| *c == code && *r == route && message.starts_with(start))
        || (code == ErrorCode::ClaimRefused && is_board_gate_refusal(route, message))
        || is_closed_task_claim_refusal(code, route, message)
        || is_worker_startup_ineligible_refusal(code, route, message)
}

/// Cleans and bounds a target task id from a request path before storing it in
/// `api_errors`: replaces control characters with spaces, trims whitespace, drops empty
/// values and caps length at [`ERROR_TASK_CHARS_MAX`]. Keeps malformed strings as well as
/// valid `TaskId`s so `not_found` signals capture guessed ids too.
fn clean_error_task(raw: &str) -> Option<String> {
    let cleaned: String = raw
        .chars()
        .map(|c| if c.is_control() { ' ' } else { c })
        .collect();
    let trimmed = cleaned.trim();
    if trimmed.is_empty() {
        return None;
    }
    Some(cut(trimmed, ERROR_TASK_CHARS_MAX))
}

/// Distinct non-null target task ids recorded for `signature` at or after `since`,
/// newest hit first, capped at `limit`.
fn distinct_error_tasks(
    cx: &Ctx<'_>,
    signature: &str,
    since: i64,
    limit: usize,
) -> Result<Vec<String>> {
    let tasks = cx
        .db
        .prepare_cached(
            "SELECT task FROM api_errors \
             WHERE signature = ?1 AND at >= ?2 AND task IS NOT NULL \
             GROUP BY task ORDER BY MAX(at) DESC, MAX(id) DESC LIMIT ?3",
        )?
        .query_map(params![signature, since, limit as i64], |r| r.get(0))?
        .collect::<rusqlite::Result<Vec<String>>>()?;
    Ok(tasks)
}

/// Records an error answered to an agent, unless it [`is_expected`]. Once its signature
/// reaches the signal threshold it files feedback (source `signal`); later ones add to that
/// item while it is live.
pub(crate) fn record_error(cx: &mut Ctx<'_>, e: ApiErrorSeen) -> Result<Option<TaskId>> {
    if is_expected(e.code, &e.route, &e.message) {
        return Ok(None);
    }
    let code = enum_str(&e.code);
    let template = cut(&normalize(&e.message, true), TEMPLATE_MAX);
    // The target task id stays out of the signature hash so clustering does not change.
    let hash = crate::auth::hex(&Sha256::digest(format!("{} {template}", e.route)));
    let signature = format!("signal:{code}:{}", &hash[..12]);
    let task = e.task.as_deref().and_then(clean_error_task);
    let now = cx.now_ms();
    cx.db.execute(
        "INSERT INTO api_errors (signature, agent, code, route, template, at, source, task) \
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
        params![
            signature,
            e.agent.as_str(),
            code,
            e.route,
            template,
            now,
            enum_str(&e.source),
            task,
        ],
    )?;
    let earlier = match prior(cx, &signature)? {
        Prior::Live(item) => {
            let mut summary = match e.source {
                ErrorSource::Server => format!("{code} from {}", e.route),
                ErrorSource::Client => {
                    format!("{code} from {}, refused by the client", e.route)
                }
            };
            if task.is_some() {
                let mut since = now - cx.s.signal_window_ms();
                let recurs: Option<String> = cx
                    .db
                    .prepare_cached("SELECT recurs FROM feedback WHERE task = ?1")?
                    .query_row([item.as_str()], |r| r.get(0))
                    .optional()?
                    .flatten();
                if let Some(earlier) = recurs {
                    let last: i64 = cx
                        .db
                        .prepare_cached(CHAIN_LAST_REPORTED)?
                        .query_row(params![earlier, DUPLICATE_DEPTH_MAX as i64], |r| r.get(0))?;
                    since = since.max(last + 1);
                }
                let tasks = distinct_error_tasks(cx, &signature, since, SIGNAL_TASKS_MAX)?;
                if !tasks.is_empty() {
                    summary.push_str(&format!(" (tasks: {})", tasks.join(", ")));
                }
            }
            add_report(cx, &item, &e.agent, &summary, true)?;
            return Ok(Some(item));
        }
        Prior::Gone(earlier) => Some(earlier),
        Prior::None => None,
    };
    // Records outlive the signal window (error_retention_days), so only those within it
    // count. Errors that an earlier item took (before its fix) do not count towards a new
    // one, nor do those it passed on to the item its duplicate links lead to.
    let mut from = now - cx.s.signal_window_ms();
    if let Some(earlier) = &earlier {
        let last: i64 = cx
            .db
            .prepare_cached(CHAIN_LAST_REPORTED)?
            .query_row(params![earlier.as_str(), DUPLICATE_DEPTH_MAX as i64], |r| {
                r.get(0)
            })?;
        from = from.max(last + 1);
    }
    let (count, refused): (u32, u32) = cx.db.query_row(
        "SELECT COUNT(*), COUNT(*) FILTER (WHERE source = ?3) FROM api_errors \
         WHERE signature = ?1 AND at >= ?2",
        params![signature, from, enum_str(&ErrorSource::Client)],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )?;
    let agents: Vec<AgentId> = cx
        .db
        .prepare_cached(
            "SELECT agent FROM api_errors WHERE signature = ?1 AND at >= ?2 \
             GROUP BY agent ORDER BY MAX(id)",
        )?
        .query_map(params![signature, from], |r| {
            parse_id(&r.get::<_, String>(0)?)
        })?
        .collect::<rusqlite::Result<_>>()?;
    if count < cx.s.signal_min_reports || (agents.len() as u32) < cx.s.signal_min_agents {
        return Ok(None);
    }
    let answered = match refused {
        0 => format!("The server answered `{code}` to {count} requests"),
        n if n == count => {
            format!("Clients refused {count} requests as `{code}` before sending them")
        }
        n => format!(
            "Agents got `{code}` on {count} requests ({} answered by the server, {n} refused \
             by the client before sending)",
            count - n
        ),
    };
    let days = cx.s.signal_window_days;
    let listed: Vec<&str> = agents.iter().map(AgentId::as_str).collect();
    let tasks = distinct_error_tasks(cx, &signature, from, SIGNAL_TASKS_MAX)?;
    let tasks_line = if tasks.is_empty() {
        String::new()
    } else {
        format!("\nTasks: {}", tasks.join(", "))
    };
    let title = cut(
        &format!("{code} from {}: {template}", e.route),
        cx.s.title_chars,
    );
    let body = format!(
        "{title}\n\n{answered} from {} agents within {days} days.\n\nRoute: {}\n\
         Message (normalized): {template}\nAgents: {}{tasks_line}",
        agents.len(),
        e.route,
        listed.join(", "),
    );
    let report = Report {
        about: "board".to_owned(),
        title,
        body: cut(&body, cx.s.body_chars),
        activity: None,
        source: FeedbackSource::Signal,
        signature,
        reporter: e.agent,
    };
    let excess = agents.len().saturating_sub(REPORTERS_MAX);
    let reporters = agents[excess..].to_vec();
    if let Some(matched) = find_zero_llm_match(cx, &report.about, &report.title, &report.signature)?
    {
        let task = match matched {
            ZeroLlmMatch::LiveFeedback(item) => {
                let (existing_reports, existing_reporters_json): (u32, String) = cx.db.query_row(
                    "SELECT reports, reporters FROM feedback WHERE task = ?1",
                    [item.as_str()],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )?;
                let mut merged_reporters: Vec<AgentId> = parse_json(&existing_reporters_json)?;
                for rep in &reporters {
                    push_reporter(&mut merged_reporters, rep.clone());
                }
                cx.db.execute(
                    "UPDATE feedback SET reports = ?2, reporters = ?3, last_reported_at = ?4 \
                     WHERE task = ?1",
                    params![
                        item.as_str(),
                        existing_reports.saturating_add(count),
                        serde_json::to_string(&merged_reporters).expect("ids serialize"),
                        cx.now_ms(),
                    ],
                )?;
                cx.db.execute(
                    "INSERT INTO feedback_reports (task, agent, at, signal) SELECT ?1, agent, at, 1 \
                     FROM api_errors WHERE signature = ?2 AND at >= ?3 ORDER BY id",
                    params![item.as_str(), report.signature, from],
                )?;
                if let Some(target) = routed_task(cx, &item)? {
                    revive_if_cooled(cx, &target, "server", &item)?;
                }
                let summary = if tasks.is_empty() {
                    report.title.clone()
                } else {
                    format!("{} (tasks: {})", report.title, tasks.join(", "))
                };
                note_reports(cx, &item, &report.reporter, "server", &summary, true)?;
                reopen_declined(cx, &item, &report.reporter, "server")?;
                get_task(cx, &item)?
            }
            ZeroLlmMatch::OpenTask { task_id, reason } => attach_batch_to_open_task(
                cx,
                &report,
                "server",
                reporters,
                count,
                Some(from),
                &task_id,
                &reason,
                earlier,
                true,
            )?,
        };
        return Ok(Some(task.id));
    }
    let task = file(cx, &report, "server", reporters, count, earlier)?;
    cx.db.execute(
        "INSERT INTO feedback_reports (task, agent, at, signal) SELECT ?1, agent, at, 1 FROM api_errors \
         WHERE signature = ?2 AND at >= ?3 ORDER BY id",
        params![task.id.as_str(), report.signature, from],
    )?;
    Ok(Some(task.id))
}

/// Forgets error records, scheduler holds, and stale pathology states older than
/// `error_retention_days`. Run by the sweeper.
pub(crate) fn prune_signals(cx: &Ctx<'_>) -> Result<usize> {
    let cutoff = cx.now_ms() - cx.s.error_retention_ms();
    let errors = cx
        .db
        .execute("DELETE FROM api_errors WHERE at < ?1", [cutoff])?;
    let holds = cx
        .db
        .execute("DELETE FROM scheduler_holds WHERE at < ?1", [cutoff])?;
    let pathologies = cx.db.execute(
        "DELETE FROM pathology_state WHERE last_seen_at < ?1",
        [cutoff],
    )?;
    Ok(errors + holds + pathologies)
}

/// Files or deduplicates a server-detected `signal` item on `feedback_board`.
///
/// If a live feedback item already exists for `signature`, increments its report count
/// (with hourly notes and routed-task notification) and returns `(item_id, false)`.
/// Otherwise creates a new `FeedbackSource::Signal` item (setting `recurs` when an earlier
/// item with the same signature is no longer live) and returns `(task_id, true)`.
pub(crate) fn file_signal(
    cx: &mut Ctx<'_>,
    about: &str,
    signature: &str,
    title: &str,
    body: &str,
    summary: &str,
    reporter: &AgentId,
) -> Result<(TaskId, bool)> {
    let signature: String = signature.chars().take(FEEDBACK_SIGNATURE_MAX).collect();
    let title = cut(title, cx.s.title_chars);
    let body = cut(body, cx.s.body_chars);
    match prior(cx, &signature)? {
        Prior::Live(item) => {
            add_report(cx, &item, reporter, summary, true)?;
            Ok((item, false))
        }
        Prior::Gone(earlier) => {
            let report = Report {
                about: about.to_owned(),
                title,
                body,
                activity: None,
                source: FeedbackSource::Signal,
                signature,
                reporter: reporter.clone(),
            };
            if let Some(matched) =
                find_zero_llm_match(cx, &report.about, &report.title, &report.signature)?
            {
                let (task, _, _) =
                    apply_zero_llm_match(cx, &report, "server", matched, Some(earlier), true)?;
                return Ok((task.id, false));
            }
            let task = file(
                cx,
                &report,
                "server",
                vec![reporter.clone()],
                1,
                Some(earlier),
            )?;
            record_report(cx, &task.id, reporter, true)?;
            Ok((task.id, true))
        }
        Prior::None => {
            let report = Report {
                about: about.to_owned(),
                title,
                body,
                activity: None,
                source: FeedbackSource::Signal,
                signature,
                reporter: reporter.clone(),
            };
            if let Some(matched) =
                find_zero_llm_match(cx, &report.about, &report.title, &report.signature)?
            {
                let (task, _, _) =
                    apply_zero_llm_match(cx, &report, "server", matched, None, true)?;
                return Ok((task.id, false));
            }
            let task = file(cx, &report, "server", vec![reporter.clone()], 1, None)?;
            record_report(cx, &task.id, reporter, true)?;
            Ok((task.id, true))
        }
    }
}

/// `GET /v1/errors` query, validated by [`ErrorsFilter::new`].
#[derive(Deserialize)]
pub(crate) struct ErrorsQuery {
    since: Option<Timestamp>,
    code: Option<ErrorCode>,
    route: Option<String>,
    q: Option<String>,
    limit: Option<u32>,
}

/// Filters of `GET /v1/errors`.
pub(crate) struct ErrorsFilter {
    since: i64,
    code: Option<ErrorCode>,
    route: Option<String>,
    /// ASCII-lowercased, as SQLite's `lower` folds the template.
    q: Option<String>,
    limit: u32,
}

impl ErrorsFilter {
    /// `since` defaults to the signal window back from now, and never reaches back past the
    /// records kept; `limit` defaults to [`ERRORS_LIMIT_DEFAULT`]. Blank text filters are
    /// left out.
    pub(crate) fn new(cx: &Ctx<'_>, q: ErrorsQuery) -> Result<Self> {
        let limit = q.limit.unwrap_or(ERRORS_LIMIT_DEFAULT);
        if !(1..=ERRORS_LIMIT_MAX).contains(&limit) {
            return Err(invalid(
                format!("limit={limit} is out of range"),
                format!("send limit between 1 and {ERRORS_LIMIT_MAX}"),
            ));
        }
        let blank = |v: Option<String>| v.filter(|v| !v.trim().is_empty());
        let text = blank(q.q);
        if let Some(text) = &text {
            check_line("q", text, ERRORS_Q_CHARS_MAX)?;
        }
        let now = cx.now_ms();
        let kept = now - cx.s.error_retention_ms();
        let since = q
            .since
            .map_or_else(|| now - cx.s.signal_window_ms(), |at| at.timestamp_millis());
        Ok(Self {
            since: since.max(kept),
            code: q.code,
            route: blank(q.route),
            q: text.map(|t| t.to_ascii_lowercase()),
            limit,
        })
    }
}

/// `GET /v1/errors`: the recorded API errors since a time, one row per signature, most
/// first, with the newest feedback item each one filed or added to.
pub(crate) fn errors(cx: &Ctx<'_>, f: &ErrorsFilter) -> Result<ErrorLog> {
    let code = f.code.as_ref().map(enum_str);
    // The item lookup runs on the rows kept, not on every signature.
    let rows = cx
        .db
        .prepare_cached(
            "SELECT g.*, (SELECT task FROM feedback WHERE signature = g.signature \
             ORDER BY rowid DESC LIMIT 1) FROM ( \
             SELECT signature, code, route, template, COUNT(*) AS n, COUNT(DISTINCT agent), \
             MIN(at), MAX(at) AS last FROM api_errors WHERE at >= ?1 \
             AND (?2 IS NULL OR code = ?2) AND (?3 IS NULL OR route = ?3) \
             AND (?4 IS NULL OR instr(lower(template), ?4) > 0) \
             GROUP BY signature ORDER BY n DESC, last DESC LIMIT ?5) g \
             ORDER BY g.n DESC, g.last DESC",
        )?
        .query_map(params![f.since, code, f.route, f.q, f.limit], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, String>(3)?,
                r.get::<_, u32>(4)?,
                r.get::<_, u32>(5)?,
                r.get::<_, i64>(6)?,
                r.get::<_, i64>(7)?,
                r.get::<_, Option<String>>(8)?,
            ))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let signatures = rows
        .into_iter()
        .map(
            |(signature, code, route, template, count, agents, first, last, item)| {
                let tasks = distinct_error_tasks(cx, &signature, f.since, ERROR_TASKS_MAX)?;
                Ok(ErrorSignature {
                    signature,
                    code,
                    route,
                    template,
                    count,
                    agents,
                    first_at: ts(first),
                    last_at: ts(last),
                    item: item.as_deref().map(parse_id).transpose()?,
                    tasks,
                })
            },
        )
        .collect::<Result<_>>()?;
    Ok(ErrorLog {
        since: ts(f.since),
        retention_days: cx.s.error_retention(),
        signatures,
    })
}

/// Feedback counts since `from` (milliseconds).
pub(crate) fn stats(cx: &Ctx<'_>, from: i64) -> Result<FeedbackStats> {
    let count = |sql: &str| -> Result<u32> { Ok(cx.db.query_row(sql, [from], |r| r.get(0))?) };
    let mut resolved = ResolvedCounts::default();
    let rows: Vec<(String, u32)> = cx
        .db
        .prepare_cached(
            "SELECT resolution, COUNT(*) FROM feedback WHERE resolution IS NOT NULL \
             AND resolved_at >= ?1 GROUP BY resolution",
        )?
        .query_map([from], |r| Ok((r.get(0)?, r.get(1)?)))?
        .collect::<rusqlite::Result<_>>()?;
    for (kind, n) in rows {
        match parse_enum::<ResolutionKind>(&kind)? {
            ResolutionKind::Routed => resolved.routed = n,
            ResolutionKind::Duplicate => resolved.duplicate = n,
            ResolutionKind::Forwarded => resolved.forwarded = n,
            ResolutionKind::Declined => resolved.declined = n,
            ResolutionKind::Fixed => resolved.fixed = n,
            // The server never stores it.
            ResolutionKind::Unknown => {}
        }
    }
    Ok(FeedbackStats {
        reported: count("SELECT COUNT(*) FROM feedback_reports WHERE at >= ?1")?,
        filed: count(
            "SELECT COUNT(*) FROM feedback f JOIN tasks t ON t.id = f.task \
             WHERE t.created_at >= ?1",
        )?,
        resolved,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn expected_errors_match_by_code_route_and_message_start() {
        let claim = "POST /v1/tasks/{id}/claim";
        let cases = [
            (ErrorCode::VersionConflict, "POST /v1/tasks/{id}", "", true),
            (ErrorCode::NotFound, "GET /v1/agents/{id}", "no agent", true),
            (
                ErrorCode::NotFound,
                "GET /v1/agents/{id}/handoff",
                "x",
                true,
            ),
            (ErrorCode::NotFound, "GET /v1/tasks/{id}", "no task", false),
            (
                ErrorCode::ClaimRefused,
                claim,
                "claim refused: t3:a owns it",
                true,
            ),
            (
                ErrorCode::ClaimRefused,
                claim,
                "you already have x-1 in doing",
                false,
            ),
            (ErrorCode::Invalid, claim, "claim refused: x", false),
            (
                ErrorCode::ClaimRefused,
                "POST /v1/boards/{slug}/coordinator",
                "held by another device",
                true,
            ),
            (
                ErrorCode::ClaimRefused,
                claim,
                "board agent-desktop is at its parallel_tasks limit (1/1): agent-desktop-65 holds the slot",
                true,
            ),
            (
                ErrorCode::ClaimRefused,
                claim,
                "board agent-desktop is at its pace limit (1/1; weekly pace limit 1 of parallel_tasks=2): agent-desktop-65 holds the slot",
                true,
            ),
            (
                ErrorCode::ClaimRefused,
                "POST /v1/tasks/{id}/take",
                "board agent-desktop is held by weekly pace limit 0 of parallel_tasks=1",
                true,
            ),
            (
                ErrorCode::ClaimRefused,
                "PATCH /v1/tasks/{id}",
                "board agent-desktop is paused since 2026-12-23 03:00Z, so no task may enter doing",
                true,
            ),
            (
                ErrorCode::ClaimRefused,
                "GET /v1/tasks/{id}",
                "board agent-desktop is paused",
                false,
            ),
            (
                ErrorCode::InvalidTransition,
                claim,
                "agent-desktop-72 is done; closed tasks cannot be claimed",
                true,
            ),
            (
                ErrorCode::InvalidTransition,
                claim,
                "agent-desktop-72 is dropped; closed tasks cannot be claimed",
                true,
            ),
            (
                ErrorCode::InvalidTransition,
                claim,
                "agent-desktop-72 is a pending proposal",
                false,
            ),
            (
                ErrorCode::InvalidTransition,
                "PATCH /v1/tasks/{id}",
                "agent-desktop-72 is done; closed tasks cannot be claimed",
                false,
            ),
            (
                ErrorCode::ClaimRefused,
                "PATCH /v1/runs/{id}",
                "run run-abc123 cannot transition from leased to starting: task factory-1 is doing (owned by t3:peer)",
                true,
            ),
            (
                ErrorCode::ClaimRefused,
                "PATCH /v1/runs/{id}",
                "run run-abc123 cannot transition from starting to running: task factory-1 is review",
                true,
            ),
            (
                ErrorCode::ClaimRefused,
                "PATCH /v1/runs/{id}",
                "run run-abc123 cannot transition from leased to starting: task factory-1 no longer exists",
                true,
            ),
            (
                ErrorCode::ClaimRefused,
                "PATCH /v1/runs/{id}",
                "run run-abc123 cannot transition from leased to running: task factory-1 is open but owned by live agent t3:peer",
                true,
            ),
            (
                ErrorCode::ClaimRefused,
                "PATCH /v1/runs/{id}",
                "run run-abc123 cannot transition from running to finished: task factory-1 is done",
                false,
            ),
            (
                ErrorCode::ClaimRefused,
                "POST /v1/runs",
                "run run-abc123 cannot transition from leased to starting: task factory-1 is doing",
                false,
            ),
            (
                ErrorCode::InvalidTransition,
                "PATCH /v1/runs/{id}",
                "run run-abc123 cannot transition from leased to starting: task factory-1 is doing",
                false,
            ),
        ];
        for (code, route, message, expected) in cases {
            assert_eq!(
                is_expected(code, route, message),
                expected,
                "{code:?} {route} {message:?}"
            );
        }
    }

    #[test]
    fn normalizing_hides_ids_numbers_and_quotes() {
        assert_eq!(
            normalize(
                "claim refused: t3:c2d0 owns factory-12 (seen 2m ago); limit \"x y\" is `z`",
                true
            ),
            "claim refused: AGENT owns ID (seen Nm ago); limit \"…\" is \"…\""
        );
        assert_eq!(
            normalize("Board-Feedback-3 failed: \"keep\"", false),
            "ID failed: \"keep\""
        );
        assert_eq!(normalize(r#"bad "a \" b" end"#, true), r#"bad "…" end"#);
        assert_eq!(
            derived_signature("board", "Claims take 30s"),
            "board:claims take Ns"
        );
        // A date is numbers whatever its digits, never a task id.
        for date in ["2026-11-17", "2026-11-07"] {
            assert_eq!(
                normalize(&format!("waits until {date}"), true),
                "waits until N-N-N"
            );
        }
        // Arbitrary key:value tokens with unknown prefixes stay intact instead of becoming AGENT.
        assert_eq!(
            normalize("requires os:macos and device:mac-pro failed", false),
            "requires os:macos and device:mac-pro failed"
        );
    }
}
