//! Telegram notifier: sends each new ask to the chat, with its options as buttons, and
//! long-polls the Bot API for answers (a button press, or a reply to the ask's message)
//! from that chat only. A withdrawn ask's message is edited to say so and loses its
//! buttons. No public endpoint is needed. An agent stopped by a usage limit is reported once
//! per runtime and reset time, whichever agents stop on it, and a coordinator paused until
//! further notice each time.
//!
//! Every minute it also reports tasks in doing or review that went quiet past
//! `stuck_after_secs`, in one message per check and once until they change; reports active
//! autopilot boards whose ready work sat unclaimed past `stalled_after_secs`, once until
//! the board stalls anew; reports configured device projects that T3 cannot list past
//! `t3_hold_after_secs`, once per hold spell until T3 lists them again; and sends a daily
//! Needs you digest at `digest_at` (skipped when there is nothing to list). Each is
//! recorded only once sent, so an alert is never lost; a crash between the send and the
//! record repeats it once.
//!
//! The chat is `[telegram] chat_id` when configured, else the one paired in the database:
//! the first private chat that sends `/start <code>` with a live code from `board admin
//! telegram-pair` becomes it (a `--replace` code takes over from a paired chat). Asks
//! created while no chat is paired are sent when one is, with every other open ask.
//!
//! The bot token is part of every Bot API URL, so request errors are logged without their
//! URL and the token never reaches the log.

use std::collections::{BTreeSet, HashSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use board_proto::{
    AgentRole, AskStatus, Event, EventType, Runtime, ScheduleCategory, ScheduleState,
    SecretPromptStatus, Timestamp, redact_tail,
};
use chrono::{DateTime, FixedOffset, NaiveDate, NaiveTime, TimeDelta};
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::sync::{broadcast, watch};
use tokio::task::JoinHandle;

use crate::config::TelegramConfig;
use crate::db::enum_str;
use crate::error::{Error, Result};
use crate::events;
use crate::ops::asks;
use crate::ops::telegram as telegram_ops;
use crate::state::AppState;
use crate::store::{find_task, get_agent, get_ask, get_board};

/// Long-poll timeout passed to `getUpdates`.
const POLL_SECS: u64 = 25;
const RETRY: Duration = Duration::from_secs(5);
/// Maximum `Retry-After` / `parameters.retry_after` wait honored for a single 429 reply,
/// capping runaway values so `Instant` arithmetic cannot overflow.
const MAX_RETRY_AFTER_SECS: u64 = 3_600;
/// Maximum number of retries after HTTP 429 for a single Bot API call before giving up.
const MAX_429_RETRIES: usize = 5;
/// How often the scheduled alerts are checked.
const CHECK_EVERY: Duration = Duration::from_secs(60);
/// Telegram's hard character limit per message.
const TELEGRAM_MAX_CHARS: usize = 4_096;
/// Room for the digest, stuck and stalled texts: Telegram takes at most 4,096 characters per message.
const DIGEST_CHARS: usize = 3_500;
/// How long after its time a day's digest still goes out once the local date has turned.
const DIGEST_GRACE_MINS: i64 = 60;
/// Longest ask question or task title in the digest, in characters.
const DIGEST_LINE_CHARS: usize = 140;
/// Longest `task_change.reason` shown in a Telegram ask notification, in characters.
const ASK_REASON_CHARS: usize = 300;

/// When the scheduled alerts go out, from `[telegram]`.
#[derive(Debug, Clone)]
struct Schedule {
    /// 0 turns the stuck alert off.
    stuck_after_secs: u64,
    /// 0 turns the stalled-board alert off.
    stalled_after_secs: u64,
    /// 0 turns the sustained T3 list-hold alert off.
    t3_hold_after_secs: u64,
    digest_at: Option<NaiveTime>,
    /// Opt-in scheduled-job categories that alert after `schedule_alert_consecutive` reports.
    schedule_alert_categories: BTreeSet<ScheduleCategory>,
    /// Consecutive failing/overdue reports before alerting (>= 1).
    schedule_alert_consecutive: u32,
}

/// Shared outbound rate-limit gate across all clones of [`Bot`]. When any outbound call
/// gets HTTP 429 with `Retry-After` / `parameters.retry_after`, every loop pauses sends
/// until that deadline has elapsed.
#[derive(Default)]
struct RateLimit {
    send_after: Mutex<Option<tokio::time::Instant>>,
}

impl RateLimit {
    fn record_wait(&self, wait: Duration) {
        let until = tokio::time::Instant::now() + wait;
        let mut guard = self
            .send_after
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        *guard = Some(match *guard {
            Some(existing) if existing > until => existing,
            _ => until,
        });
    }

    /// Waits until any active rate-limit deadline has elapsed. Returns `Ok(true)` if it
    /// had to wait, `Ok(false)` if no wait was needed, or `Err(CallError::ShuttingDown)`
    /// if the server stops while waiting.
    async fn wait(&self, state: &AppState) -> std::result::Result<bool, CallError> {
        let mut waited = false;
        loop {
            let until = {
                let guard = self
                    .send_after
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                *guard
            };
            let Some(until) = until else {
                return Ok(waited);
            };
            if tokio::time::Instant::now() >= until {
                return Ok(waited);
            }
            waited = true;
            tokio::select! {
                () = state.stopped() => return Err(CallError::ShuttingDown),
                () = tokio::time::sleep_until(until) => {}
            }
        }
    }
}

#[derive(Clone)]
struct Bot {
    http: reqwest::Client,
    /// `<api_base>/bot<token>`: secret, never logged.
    base: String,
    /// `[telegram] chat_id`, which wins over a paired chat.
    configured: Option<i64>,
    /// Offset that times in messages are shown in.
    utc_offset: FixedOffset,
    /// Shared outbound 429 cooldown across all notifier tasks.
    rate_limit: Arc<RateLimit>,
}

#[derive(Debug, Deserialize)]
struct Reply<T> {
    ok: bool,
    #[serde(default)]
    error_code: Option<u16>,
    result: Option<T>,
    description: Option<String>,
    #[serde(default)]
    parameters: Option<ResponseParameters>,
}

#[derive(Debug, Deserialize)]
struct ResponseParameters {
    #[serde(default)]
    retry_after: Option<i64>,
}

#[derive(Debug)]
enum CallError {
    RateLimited { wait: Duration, description: String },
    Api(String),
    ShuttingDown,
    Transport(String),
}

impl CallError {
    /// Whether Telegram definitively did not accept or send the request, so an
    /// unfinished ask send claim may be safely released without risking a duplicate.
    fn definitely_unsent(&self) -> bool {
        matches!(
            self,
            Self::RateLimited { .. } | Self::Api(_) | Self::ShuttingDown
        )
    }
}

impl std::fmt::Display for CallError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::RateLimited { wait, description } => {
                write!(
                    f,
                    "telegram rate limited (retry after {}s): {description}",
                    wait.as_secs()
                )
            }
            Self::Api(msg) | Self::Transport(msg) => f.write_str(msg),
            Self::ShuttingDown => f.write_str("telegram notifier shutting down"),
        }
    }
}

impl From<CallError> for Error {
    fn from(err: CallError) -> Self {
        Self::Internal(err.to_string())
    }
}

fn parse_retry_after_header(headers: &reqwest::header::HeaderMap) -> Option<u64> {
    headers
        .get(reqwest::header::RETRY_AFTER)?
        .to_str()
        .ok()?
        .trim()
        .parse::<u64>()
        .ok()
}

fn retry_after_duration(body_secs: Option<i64>, header_secs: Option<u64>) -> Duration {
    let body = body_secs.and_then(|s| u64::try_from(s).ok());
    let secs = match (body, header_secs) {
        (Some(a), Some(b)) => a.max(b),
        (a, b) => a.or(b).unwrap_or_else(|| RETRY.as_secs()),
    };
    Duration::from_secs(secs.min(MAX_RETRY_AFTER_SECS))
}

#[derive(Debug, Deserialize)]
struct Update {
    update_id: i64,
    message: Option<Message>,
    callback_query: Option<CallbackQuery>,
}

#[derive(Debug, Deserialize)]
struct Message {
    message_id: i64,
    chat: Chat,
    text: Option<String>,
    reply_to_message: Option<Box<Message>>,
}

#[derive(Debug, Deserialize)]
struct Chat {
    id: i64,
    /// `private`, `group`, `supergroup` or `channel`.
    #[serde(rename = "type", default)]
    kind: Option<String>,
}

#[derive(Debug, Deserialize)]
struct CallbackQuery {
    id: String,
    message: Option<Message>,
    data: Option<String>,
}

impl Bot {
    async fn call_once<T: for<'de> Deserialize<'de>>(
        &self,
        method: &str,
        body: &Value,
    ) -> std::result::Result<T, CallError> {
        let response = self
            .http
            .post(format!("{}/{method}", self.base))
            .json(body)
            .send()
            .await
            .map_err(|e| CallError::Transport(format!("telegram {method}: {}", e.without_url())))?;
        let status = response.status();
        let header_retry_after = parse_retry_after_header(response.headers());
        let reply: Reply<T> = match response.json().await {
            Ok(reply) => reply,
            Err(e) => {
                if status == reqwest::StatusCode::TOO_MANY_REQUESTS {
                    let wait = retry_after_duration(None, header_retry_after);
                    return Err(CallError::RateLimited {
                        wait,
                        description: format!("HTTP 429 ({})", e.without_url()),
                    });
                }
                return Err(CallError::Transport(format!(
                    "telegram {method}: {}",
                    e.without_url()
                )));
            }
        };
        match reply {
            Reply {
                ok: true,
                result: Some(result),
                ..
            } => Ok(result),
            Reply {
                error_code,
                description,
                parameters,
                ..
            } => {
                let description = description.unwrap_or_else(|| "no description".into());
                if status == reqwest::StatusCode::TOO_MANY_REQUESTS || error_code == Some(429) {
                    let body_retry_after = parameters.and_then(|p| p.retry_after);
                    let wait = retry_after_duration(body_retry_after, header_retry_after);
                    return Err(CallError::RateLimited { wait, description });
                }
                Err(CallError::Api(format!(
                    "telegram {method} failed: {description}"
                )))
            }
        }
    }

    async fn call<T: for<'de> Deserialize<'de>>(
        &self,
        state: &AppState,
        method: &str,
        body: &Value,
    ) -> Result<T> {
        let mut retries = 0usize;
        loop {
            self.rate_limit.wait(state).await?;
            match self.call_once(method, body).await {
                Ok(value) => return Ok(value),
                Err(CallError::RateLimited { wait, description }) => {
                    self.rate_limit.record_wait(wait);
                    if retries >= MAX_429_RETRIES {
                        return Err(CallError::RateLimited { wait, description }.into());
                    }
                    retries += 1;
                    tracing::warn!(
                        method,
                        retry_after_secs = wait.as_secs(),
                        attempt = retries,
                        description,
                        "telegram rate limited (429); waiting before retry"
                    );
                }
                Err(other) => return Err(other.into()),
            }
        }
    }

    async fn send(&self, state: &AppState, body: Value) -> Result<Message> {
        self.call(state, "sendMessage", &body).await
    }

    /// The chat to notify and accept answers from: the configured one, else the paired one.
    async fn chat(&self, state: &AppState) -> Result<Option<i64>> {
        if let Some(chat) = self.configured {
            return Ok(Some(chat));
        }
        state.read(telegram_ops::paired_chat).await
    }
}

/// Starts the notifier when a token is configured (`BOARD_TELEGRAM_TOKEN` or
/// `bot_token`); `Ok(None)` otherwise. Runs until the state shuts down. Events committed
/// before it starts are not notified.
pub fn spawn_telegram(state: AppState, config: TelegramConfig) -> Result<Option<JoinHandle<()>>> {
    // Subscribe first, so every event after `since` is either received or replayed.
    let events = state.db().subscribe();
    let since = state
        .db()
        .read(state.now(), state.settings(), |cx| cx.max_seq())?;
    spawn_with(state, config, events, since, CHECK_EVERY, None)
}

/// [`spawn_telegram`] notifying from `events`, starting after event `since`, checking the
/// scheduled alerts every `check_every` and counting finished checks in `checked`; tests
/// pass a small channel here to make the notifier lag, and a short period.
pub(crate) fn spawn_with(
    state: AppState,
    config: TelegramConfig,
    events: broadcast::Receiver<Event>,
    since: i64,
    check_every: Duration,
    checked: Option<watch::Sender<u64>>,
) -> Result<Option<JoinHandle<()>>> {
    let Some(token) = config.token() else {
        return Ok(None);
    };
    let http = reqwest::Client::builder()
        .timeout(Duration::from_secs(POLL_SECS + 15))
        .build()
        .map_err(|e| Error::Internal(format!("telegram client: {}", e.without_url())))?;
    let bot = Bot {
        http,
        base: format!("{}/bot{token}", config.api_base.trim_end_matches('/')),
        configured: config.chat_id,
        utc_offset: config.utc_offset,
        rate_limit: Arc::new(RateLimit::default()),
    };
    if config.chat_id.is_none()
        && state
            .db()
            .read(state.now(), state.settings(), telegram_ops::paired_chat)?
            .is_none()
    {
        tracing::info!(
            "telegram: no chat yet; run `board admin telegram-pair --db <file>` on the host \
             and send the bot `/start <code>` in a private chat"
        );
    }
    let schedule = Schedule {
        stuck_after_secs: config.stuck_after_secs,
        stalled_after_secs: config.stalled_after_secs,
        t3_hold_after_secs: config.t3_hold_after_secs,
        digest_at: config.digest_at,
        schedule_alert_categories: config
            .schedule_alert_categories
            .iter()
            .copied()
            .filter(|c| *c != ScheduleCategory::Unknown)
            .collect(),
        schedule_alert_consecutive: config.schedule_alert_consecutive.max(1),
    };
    let notify = tokio::spawn(notify_loop(state.clone(), bot.clone(), events, since));
    let secret_notices = state.secret_broker().subscribe();
    let secrets = tokio::spawn(secret_notify_loop(
        state.clone(),
        bot.clone(),
        secret_notices,
    ));
    // With every alert off there is nothing to check.
    let alerts = (schedule.stuck_after_secs > 0
        || schedule.stalled_after_secs > 0
        || schedule.t3_hold_after_secs > 0
        || schedule.digest_at.is_some()
        || !schedule.schedule_alert_categories.is_empty())
    .then(|| {
        tokio::spawn(alert_loop(
            state.clone(),
            bot.clone(),
            schedule,
            check_every,
            checked,
        ))
    });
    let poll = tokio::spawn(poll_loop(state, bot));
    Ok(Some(tokio::spawn(async move {
        let alerts = async {
            if let Some(alerts) = alerts {
                let _ = alerts.await;
            }
        };
        let _ = tokio::join!(notify, secrets, alerts, poll);
    })))
}

/// Runs one scheduled Telegram alert check pass synchronously against `config`.
/// Intended for cross-crate integration tests using a [`crate::ManualClock`].
#[doc(hidden)]
pub async fn run_telegram_checks_once(state: &AppState, config: &TelegramConfig) -> Result<()> {
    let Some(token) = config.token() else {
        return Ok(());
    };
    let http = reqwest::Client::builder()
        .timeout(Duration::from_secs(POLL_SECS + 15))
        .build()
        .map_err(|e| Error::Internal(format!("telegram client: {}", e.without_url())))?;
    let bot = Bot {
        http,
        base: format!("{}/bot{token}", config.api_base.trim_end_matches('/')),
        configured: config.chat_id,
        utc_offset: config.utc_offset,
        rate_limit: Arc::new(RateLimit::default()),
    };
    let schedule = Schedule {
        stuck_after_secs: config.stuck_after_secs,
        stalled_after_secs: config.stalled_after_secs,
        t3_hold_after_secs: config.t3_hold_after_secs,
        digest_at: config.digest_at,
        schedule_alert_categories: config
            .schedule_alert_categories
            .iter()
            .copied()
            .filter(|c| *c != ScheduleCategory::Unknown)
            .collect(),
        schedule_alert_consecutive: config.schedule_alert_consecutive.max(1),
    };
    check(state, &bot, &schedule).await;
    Ok(())
}

/// Notifies each event after `last` once. When the live feed lags, the missed events are
/// replayed from the database, as the SSE stream does.
async fn notify_loop(
    state: AppState,
    bot: Bot,
    mut events: broadcast::Receiver<Event>,
    mut last: i64,
) {
    let mut limits = Limits::default();
    loop {
        let received = tokio::select! {
            () = state.stopped() => return,
            received = events.recv() => received,
        };
        match received {
            Ok(event) => {
                if event.seq <= last {
                    continue;
                }
                last = event.seq;
                notify(&state, &bot, &event, &mut limits).await;
            }
            Err(broadcast::error::RecvError::Lagged(n)) => {
                tracing::warn!(
                    missed = n,
                    "telegram notifier fell behind the event feed; replaying"
                );
                if let Err(error) = replay(&state, &bot, &mut last, &mut limits).await {
                    tracing::error!(%error, after = last, "telegram replay failed");
                }
            }
            Err(broadcast::error::RecvError::Closed) => return,
        }
    }
}

/// Notifies the stored events after `last`, advancing it.
async fn replay(state: &AppState, bot: &Bot, last: &mut i64, limits: &mut Limits) -> Result<()> {
    loop {
        let since = *last;
        let page = state
            .read(move |cx| events::page(cx, since, None, &[], events::MAX_LIMIT))
            .await?;
        let full = page.events.len() == events::MAX_LIMIT as usize;
        for event in &page.events {
            *last = event.seq;
            notify(state, bot, event, limits).await;
        }
        if !full {
            return Ok(());
        }
    }
}

async fn notify(state: &AppState, bot: &Bot, event: &Event, limits: &mut Limits) {
    let result = match event.event_type {
        EventType::AskCreated => send_ask(state, bot, event).await,
        EventType::AskWithdrawn => mark_withdrawn(state, bot, event).await,
        EventType::AgentStateChanged => report_paused(state, bot, event, limits).await,
        _ => Ok(()),
    };
    if let Err(error) = result {
        tracing::error!(%error, seq = event.seq, "telegram notification failed");
    }
}

async fn send_ask(state: &AppState, bot: &Bot, event: &Event) -> Result<()> {
    let Some(id) = event.payload.get("id").and_then(Value::as_i64) else {
        return Ok(());
    };
    let Some(chat) = bot.chat(state).await? else {
        tracing::warn!(
            ask = id,
            "telegram: no chat paired; the ask is sent once one is"
        );
        return Ok(());
    };
    send_ask_to(state, bot, chat, id).await
}

/// Sends ask `id` to `chat` if it is still open and not yet sent, and records the
/// message, so replies to it answer the ask.
async fn send_ask_to(state: &AppState, bot: &Bot, chat: i64, id: i64) -> Result<()> {
    let (ask, text) = ask_text(state, id).await?;
    let paired = bot.configured.is_none();
    if ask.status != AskStatus::Open
        || !state
            .write(move |cx| asks::claim_telegram_send(cx, id, chat, paired))
            .await?
    {
        return Ok(());
    }
    let mut body = json!({ "chat_id": chat, "text": text });
    if !ask.options.is_empty() {
        let rows: Vec<Value> = ask
            .options
            .iter()
            .enumerate()
            .map(|(i, option)| {
                json!([{ "text": option, "callback_data": format!("ask:{}:{i}", ask.id) }])
            })
            .collect();
        body["reply_markup"] = json!({ "inline_keyboard": rows });
    }
    let mut retries = 0usize;
    let message = loop {
        let waited = match bot.rate_limit.wait(state).await {
            Ok(waited) => waited,
            Err(err) => {
                let _ = state
                    .write(move |cx| asks::release_telegram_send(cx, id, chat))
                    .await;
                return Err(err.into());
            }
        };
        if waited || retries > 0 {
            // While waiting on Retry-After, the ask may have been answered/withdrawn
            // or another chat may have been paired.
            match state
                .read(move |cx| asks::telegram_send_claim_live(cx, id, chat))
                .await
            {
                Ok(true) => {}
                Ok(false) => {
                    let _ = state
                        .write(move |cx| asks::release_telegram_send(cx, id, chat))
                        .await;
                    return Ok(());
                }
                Err(err) => {
                    let _ = state
                        .write(move |cx| asks::release_telegram_send(cx, id, chat))
                        .await;
                    return Err(err);
                }
            }
        }
        match bot.call_once::<Message>("sendMessage", &body).await {
            Ok(msg) => break msg.message_id,
            Err(CallError::RateLimited { wait, description }) => {
                bot.rate_limit.record_wait(wait);
                if retries >= MAX_429_RETRIES {
                    let _ = state
                        .write(move |cx| asks::release_telegram_send(cx, id, chat))
                        .await;
                    return Err(CallError::RateLimited { wait, description }.into());
                }
                retries += 1;
                tracing::warn!(
                    ask = id,
                    retry_after_secs = wait.as_secs(),
                    attempt = retries,
                    description,
                    "telegram ask send rate limited (429); waiting before retry"
                );
            }
            Err(err) => {
                if err.definitely_unsent() {
                    let _ = state
                        .write(move |cx| asks::release_telegram_send(cx, id, chat))
                        .await;
                }
                return Err(err.into());
            }
        }
    };
    let status = state
        .write(move |cx| asks::set_telegram_message(cx, id, chat, message))
        .await?;
    if status == AskStatus::Withdrawn {
        // Withdrawn while it was being sent, when there was no message to mark yet.
        edit_withdrawn(state, bot, id, chat, message).await?;
    }
    Ok(())
}

/// Marks a withdrawn ask's message as withdrawn and drops its buttons, so the user
/// does not answer it.
async fn mark_withdrawn(state: &AppState, bot: &Bot, event: &Event) -> Result<()> {
    let Some(id) = event.payload.get("id").and_then(Value::as_i64) else {
        return Ok(());
    };
    let Some((chat, message)) = state.read(move |cx| asks::telegram_message(cx, id)).await? else {
        return Ok(());
    };
    edit_withdrawn(state, bot, id, chat, message).await
}

async fn edit_withdrawn(
    state: &AppState,
    bot: &Bot,
    id: i64,
    chat: i64,
    message: i64,
) -> Result<()> {
    let (_, text) = ask_text(state, id).await?;
    bot.call::<Value>(
        state,
        "editMessageText",
        &json!({ "chat_id": chat, "message_id": message, "text": text }),
    )
    .await?;
    Ok(())
}

/// Summarizes an ask's attached server-verified `change` or `task_change`, returning `None`
/// for ordinary asks.
fn ask_action_summary(ask: &board_proto::Ask) -> Option<String> {
    if ask.change.is_none() && ask.task_change.is_none() {
        return None;
    }
    let mut lines = Vec::new();
    if let Some(change) = &ask.change {
        let settings = change.settings();
        if settings.is_empty() {
            lines.push(format!("Board {}: board settings update", ask.board));
        } else {
            lines.push(format!("Board {}: {settings}", ask.board));
        }
    }
    if let Some(tc) = &ask.task_change {
        let summary = match &ask.task {
            Some(task_id) => tc.summary(task_id),
            None if tc.drop => "drop task".to_owned(),
            None => String::new(),
        };
        let action = if summary.is_empty() {
            "update task".to_owned()
        } else {
            summary
        };
        lines.push(format!("Task action: {action}"));
        if let Some(reason) = tc
            .reason
            .as_deref()
            .map(str::trim)
            .filter(|reason| !reason.is_empty())
        {
            lines.push(format!(
                "Reason: {}",
                crate::text::cut(reason, ASK_REASON_CHARS)
            ));
        }
    }
    let heading = if ask.status == AskStatus::Open {
        "Option 1 applies automatically on the server:"
    } else {
        "Attached server action:"
    };
    Some(format!("{heading}\n{}", lines.join("\n")))
}

/// Ask `id` and the text of its Telegram message, which tells the user how to answer it
/// or that it was withdrawn.
async fn ask_text(state: &AppState, id: i64) -> Result<(board_proto::Ask, String)> {
    let (ask, board, task, handle) = state
        .read(move |cx| {
            let ask = get_ask(cx, id)?;
            let board = get_board(cx, &ask.board)?;
            let task = ask
                .task
                .as_ref()
                .map(|t| find_task(cx, t))
                .transpose()?
                .flatten();
            let handle = get_agent(cx, &ask.agent)?.handle;
            Ok((ask, board, task, handle))
        })
        .await?;
    let kind = match ask.kind {
        board_proto::AskKind::Decision => "decision",
        board_proto::AskKind::Action => "action",
    };
    let mut header = format!(
        "Board {} · ask {} ({kind}) from {handle}\n",
        board.slug, ask.id
    );
    if let Some(task) = &task {
        header.push_str(&format!("Task {}: {}\n", task.id, cut(&task.title)));
    }
    header.push('\n');

    let action = ask_action_summary(&ask).map(|summary| format!("\n\n{summary}"));

    let mut footer = String::from("\n\n");
    if ask.status == AskStatus::Withdrawn {
        footer.push_str("Withdrawn by the agent; no answer is needed.");
    } else if ask.options.is_empty() {
        footer.push_str("Reply to this message to answer.");
    } else {
        footer.push_str("Pick an option, or reply to this message to answer freely.");
    }
    if let Some(url) = state.public_url() {
        footer.push_str(&format!("\n{url}/asks/{}", ask.id));
    }

    let fixed_chars = header.chars().count()
        + action.as_deref().map_or(0, |a| a.chars().count())
        + footer.chars().count();
    let question = if fixed_chars + ask.question.chars().count() <= TELEGRAM_MAX_CHARS {
        ask.question.clone()
    } else if TELEGRAM_MAX_CHARS > fixed_chars {
        crate::text::cut(&ask.question, TELEGRAM_MAX_CHARS - fixed_chars)
    } else {
        String::new()
    };

    let mut text = header;
    text.push_str(&question);
    if let Some(action) = action {
        text.push_str(&action);
    }
    text.push_str(&footer);
    if text.chars().count() > TELEGRAM_MAX_CHARS {
        text = crate::text::cut(&text, TELEGRAM_MAX_CHARS);
    }
    Ok((ask, text))
}

/// The usage-limit resets already reported. While a limit holds, every agent that runs
/// stops on it, and one stopped agent may stop again each time it is resumed (T3 closes its
/// idle session, and a message resumes it); the limit is reported once. A limit is told
/// apart by its runtime and reset time. Kept in memory: a restart reports a limit still
/// holding at most once more.
#[derive(Debug, Default)]
struct Limits {
    reported: HashSet<(Runtime, Timestamp)>,
}

impl Limits {
    /// Whether the limit was reported. Limits already reset are forgotten.
    fn reported(&mut self, limit: (Runtime, Timestamp), now: Timestamp) -> bool {
        self.reported.retain(|(_, reset)| *reset > now);
        self.reported.contains(&limit)
    }
}

/// Reports an agent stopped by a usage limit, once per limit; a coordinator paused
/// with no reset time is reported every time, since only the user resumes it.
async fn report_paused(
    state: &AppState,
    bot: &Bot,
    event: &Event,
    limits: &mut Limits,
) -> Result<()> {
    if event.payload.get("to").and_then(Value::as_str) != Some("paused") {
        return Ok(());
    }
    let Ok(id) = event.actor.parse::<board_proto::AgentId>() else {
        return Ok(());
    };
    // The event's reset, not the agent's: the agent may have moved on since.
    let until: Option<Timestamp> = event
        .payload
        .get("paused_until")
        .and_then(|v| serde_json::from_value(v.clone()).ok());
    if until.is_some_and(|until| until <= state.now()) {
        return Ok(());
    }
    let agent = state.read(move |cx| get_agent(cx, &id)).await?;
    let coordinator = agent.role == AgentRole::Coordinator;
    let limit = until.map(|until| (agent.runtime, until));
    match limit {
        Some(limit) if limits.reported(limit, state.now()) => return Ok(()),
        None if !coordinator => return Ok(()),
        _ => {}
    }
    let Some(chat) = bot.chat(state).await? else {
        return Ok(());
    };
    let who = if coordinator && !agent.boards.is_empty() {
        let boards: Vec<String> = agent.boards.iter().map(ToString::to_string).collect();
        format!("Coordinator {} ({})", agent.handle, boards.join(", "))
    } else if coordinator {
        format!("Coordinator {}", agent.handle)
    } else {
        format!("Agent {}", agent.handle)
    };
    let text = match until {
        Some(until) => format!(
            "Usage limit: {who} is paused until {}. Other agents that stop on this limit are \
             not reported, and their tasks are not reported stuck before it resets.",
            local(until, bot.utc_offset)
        ),
        None => format!("{who} is paused until further notice."),
    };
    bot.send(state, json!({ "chat_id": chat, "text": text }))
        .await?;
    // Only once sent, so a limit whose report failed is reported by the next pause on it.
    if let Some(limit) = limit {
        limits.reported.insert(limit);
    }
    Ok(())
}

/// Checks the scheduled alerts every `every` until the state shuts down, and
/// counts each finished check in `checked` (tests wait on it).
async fn alert_loop(
    state: AppState,
    bot: Bot,
    schedule: Schedule,
    every: Duration,
    checked: Option<watch::Sender<u64>>,
) {
    // The first check waits a period, so a starting server does not alert before it settles.
    let mut tick = tokio::time::interval_at(tokio::time::Instant::now() + every, every);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        tokio::select! {
            () = state.stopped() => return,
            _ = tick.tick() => {}
        }
        // Shutdown drops a check in flight: an alert is recorded only once it is sent, so
        // one cut off is sent after the restart.
        tokio::select! {
            () = state.stopped() => return,
            () = check(&state, &bot, &schedule) => {}
        }
        if let Some(checked) = &checked {
            checked.send_modify(|n| *n += 1);
        }
    }
}

async fn check(state: &AppState, bot: &Bot, schedule: &Schedule) {
    // Fast path when no chat is paired: skip alert queries (and `stalled`'s write
    // transaction) until a chat exists. Each helper resolves its target chat inside the
    // same DB transaction as its due-alert query so a concurrent re-pair cannot pair a
    // stale chat with freshly reset sent markers.
    match bot.chat(state).await {
        Ok(Some(_)) => {}
        // Nothing is recorded without a chat, so a chat paired later gets the alerts.
        Ok(None) => return,
        Err(error) => {
            tracing::error!(%error, "telegram: reading the chat failed");
            return;
        }
    }
    if schedule.stuck_after_secs > 0
        && let Err(error) = send_stuck(state, bot, schedule).await
    {
        tracing::error!(%error, "telegram: the stuck-task alert failed; retrying at the next check");
    }
    if schedule.stalled_after_secs > 0
        && let Err(error) = send_stalled(state, bot, schedule).await
    {
        tracing::error!(%error, "telegram: the stalled-board alert failed; retrying at the next check");
    }
    if schedule.t3_hold_after_secs > 0
        && let Err(error) = send_harness_holds(state, bot, schedule).await
    {
        tracing::error!(%error, "telegram: the harness hold alert failed; retrying at the next check");
    }
    if let Some(at) = schedule.digest_at
        && let Err(error) = send_digest(state, bot, at, bot.utc_offset).await
    {
        tracing::error!(%error, "telegram: the digest failed; retrying at the next check");
    }
    if !schedule.schedule_alert_categories.is_empty()
        && let Err(error) = send_schedule_alerts(state, bot, schedule).await
    {
        tracing::error!(%error, "telegram: the scheduled-job alert failed; retrying at the next check");
    }
}

/// Reports the tasks that went quiet past the threshold in one message, each once until it
/// changes. Only what was sent is recorded, so a failed send, or tasks past the message's
/// length, go in the next check's message.
async fn send_stuck(state: &AppState, bot: &Bot, schedule: &Schedule) -> Result<()> {
    let quiet_ms =
        i64::try_from(schedule.stuck_after_secs.saturating_mul(1000)).unwrap_or(i64::MAX);
    let configured = bot.configured;
    let Some((target, stuck)) = state
        .read(move |cx| {
            let Some(target) = telegram_ops::resolve_target(cx, configured)? else {
                return Ok(None);
            };
            Ok(Some((target, telegram_ops::stuck(cx, quiet_ms)?)))
        })
        .await?
    else {
        return Ok(());
    };
    if stuck.is_empty() {
        return Ok(());
    }
    let (text, shown) = stuck_text(state, &stuck, schedule, bot.utc_offset);
    bot.send(state, json!({ "chat_id": target.chat, "text": text }))
        .await?;
    let sent: Vec<_> = stuck
        .into_iter()
        .take(shown)
        .map(|task| (task.id, task.seq))
        .collect();
    state
        .write(move |cx| telegram_ops::record_stuck(cx, target, &sent))
        .await
}

/// The stuck message, and how many of `stuck` it lists.
fn stuck_text(
    state: &AppState,
    stuck: &[telegram_ops::Stuck],
    schedule: &Schedule,
    offset: FixedOffset,
) -> (String, usize) {
    let threshold =
        TimeDelta::seconds(i64::try_from(schedule.stuck_after_secs).unwrap_or(i64::MAX));
    let mut text = format!(
        "Stuck: {} {} with no update for {} or more.\n",
        stuck.len(),
        plural(stuck.len(), "task", "tasks"),
        span(threshold),
    );
    let mut shown = 0;
    for task in stuck {
        let owner = task
            .owner
            .as_deref()
            .map_or_else(|| "no owner".to_owned(), |h| format!("owner {h}"));
        let since = local(task.quiet_since, offset);
        let last = match &task.last {
            Some((kind, actor)) => format!("Last: {kind} by {actor} at {since}."),
            None => format!("Last change at {since}."),
        };
        let mut item = format!(
            "\n{} {}, quiet for {} ({owner}): {}\n{last}\n",
            task.id,
            task.status,
            span(state.now() - task.quiet_since),
            cut(&task.title),
        );
        if let Some(url) = state.public_url() {
            item.push_str(&format!("{url}/tasks/{}\n", task.id));
        }
        // The first task always fits: titles are cut, and the cap leaves room.
        if shown > 0 && text.chars().count() + item.chars().count() > DIGEST_CHARS {
            text.push_str(&format!(
                "\n… and {} more in the next message.",
                stuck.len() - shown
            ));
            break;
        }
        text.push_str(&item);
        shown += 1;
    }
    (text.trim_end().to_owned(), shown)
}

/// Reports the autopilot boards whose ready work sits unclaimed, in one message, each once
/// until it stalls anew. Only what was sent is recorded, so a failed send, or boards past
/// the message's length, go in the next check's message.
async fn send_stalled(state: &AppState, bot: &Bot, schedule: &Schedule) -> Result<()> {
    let quiet_ms =
        i64::try_from(schedule.stalled_after_secs.saturating_mul(1000)).unwrap_or(i64::MAX);
    let configured = bot.configured;
    let Some((target, stalled)) = state
        .write(move |cx| {
            let Some(target) = telegram_ops::resolve_target(cx, configured)? else {
                return Ok(None);
            };
            Ok(Some((target, telegram_ops::stalled(cx, quiet_ms)?)))
        })
        .await?
    else {
        return Ok(());
    };
    if stalled.is_empty() {
        return Ok(());
    }
    let (text, shown) = stalled_text(state, &stalled, schedule, bot.utc_offset);
    bot.send(state, json!({ "chat_id": target.chat, "text": text }))
        .await?;
    let sent: Vec<_> = stalled
        .into_iter()
        .take(shown)
        .map(|b| (b.board, b.since))
        .collect();
    state
        .write(move |cx| telegram_ops::record_stalled(cx, target, &sent))
        .await
}

/// The stalled message, and how many of `stalled` it lists: per board, its ready count,
/// since when it stalled, and the coordinator that holds its lease.
fn stalled_text(
    state: &AppState,
    stalled: &[telegram_ops::Stalled],
    schedule: &Schedule,
    offset: FixedOffset,
) -> (String, usize) {
    let threshold =
        TimeDelta::seconds(i64::try_from(schedule.stalled_after_secs).unwrap_or(i64::MAX));
    let mut text = format!(
        "Stalled: {} autopilot {} with ready work and nothing claimed for {} or more.\n",
        stalled.len(),
        plural(stalled.len(), "board", "boards"),
        span(threshold),
    );
    let mut shown = 0;
    for board in stalled {
        let coordinator = match &board.coordinator {
            Some((handle, agent_state, seen)) => format!(
                "Coordinator {handle}: {agent_state}, last seen {}.",
                local(*seen, offset)
            ),
            None => "No coordinator holds the board.".to_owned(),
        };
        let mut item = format!(
            "\n{}: {} ready auto {}, no task in doing, stalled for {} (since {}).\n{coordinator}\n",
            board.board,
            board.ready,
            plural(board.ready, "task", "tasks"),
            span(state.now() - board.since),
            local(board.since, offset),
        );
        if let Some(url) = state.public_url() {
            item.push_str(&format!("{url}/boards/{}\n", board.board));
        }
        // The first board always fits: slugs and handles are short, and the cap leaves room.
        if shown > 0 && text.chars().count() + item.chars().count() > DIGEST_CHARS {
            text.push_str(&format!(
                "\n… and {} more in the next message.",
                stalled.len() - shown
            ));
            break;
        }
        text.push_str(&item);
        shown += 1;
    }
    (text.trim_end().to_owned(), shown)
}

/// Sends the digest of the local day once its time has passed, unless it was sent; nothing
/// is sent when nothing needs the user. The day is recorded only after the send, so a
/// digest that cannot be sent is tried again at the next check.
async fn send_digest(
    state: &AppState,
    bot: &Bot,
    at: NaiveTime,
    offset: FixedOffset,
) -> Result<()> {
    let Some(day) = digest_day(state.now().with_timezone(&offset), at) else {
        return Ok(());
    };
    let day = day.to_string();
    let day_for_read = day.clone();
    let configured = bot.configured;
    let Some((target, digest)) = state
        .read(move |cx| {
            let Some(target) = telegram_ops::resolve_target(cx, configured)? else {
                return Ok(None);
            };
            let sent = telegram_ops::digest_sent(cx)?;
            // Dates as `YYYY-MM-DD` sort as they compare.
            if sent.is_some_and(|sent| sent >= day_for_read) {
                return Ok(None);
            }
            Ok(Some((target, telegram_ops::digest(cx)?)))
        })
        .await?
    else {
        return Ok(());
    };
    if !digest.is_empty() {
        let text = digest_text(state, &digest, &day);
        bot.send(state, json!({ "chat_id": target.chat, "text": text }))
            .await?;
    }
    state
        .write(move |cx| telegram_ops::record_digest(cx, target, &day))
        .await
}

/// The local day whose digest is due at `now`: today from `at` on, else yesterday for
/// `DIGEST_GRACE_MINS` after yesterday's `at`, so a check delayed past midnight (a slow
/// check, a restart) still sends a late digest.
fn digest_day(now: DateTime<FixedOffset>, at: NaiveTime) -> Option<NaiveDate> {
    let today = now.date_naive();
    if now.time() >= at {
        return Some(today);
    }
    let yesterday = today.pred_opt()?;
    let late = now.naive_local() - yesterday.and_time(at);
    (late <= TimeDelta::minutes(DIGEST_GRACE_MINS)).then_some(yesterday)
}

fn digest_text(state: &AppState, digest: &telegram_ops::Digest, day: &str) -> String {
    let asks: usize = digest.boards.values().map(Vec::len).sum();
    let mut text = format!(
        "Needs you, {day}: {asks} open {}.\n",
        plural(asks, "ask", "asks")
    );
    // Board headings and items; only items count toward "… and N more".
    let mut lines = Vec::new();
    for (board, asks) in &digest.boards {
        lines.push((false, format!("\n{board}")));
        for ask in asks {
            let question = ask.question.lines().next().unwrap_or_default();
            lines.push((true, format!("· ask {}: {}", ask.id, cut(question))));
        }
    }
    let mut left = asks;
    for (item, line) in lines {
        if text.chars().count() + line.chars().count() > DIGEST_CHARS {
            text.push_str(&format!("\n… and {left} more."));
            break;
        }
        text.push_str(&line);
        text.push('\n');
        left -= usize::from(item);
    }
    if let Some(url) = state.public_url() {
        text.push_str(&format!("\n{url}/asks"));
    }
    text
}

/// Reports opted-in scheduled jobs that stayed failing or overdue for at least
/// `schedule_alert_consecutive` consecutive reports, in one message, each once until it
/// recovers. Only what was sent is recorded, so a failed send, or jobs past the message's
/// length, go in the next check's message.
async fn send_schedule_alerts(state: &AppState, bot: &Bot, schedule: &Schedule) -> Result<()> {
    let categories = schedule.schedule_alert_categories.clone();
    let min_consecutive = schedule.schedule_alert_consecutive;
    let configured = bot.configured;
    let Some((target, due)) = state
        .read(move |cx| {
            let Some(target) = telegram_ops::resolve_target(cx, configured)? else {
                return Ok(None);
            };
            Ok(Some((
                target,
                telegram_ops::due_schedule_alerts(cx, &categories, min_consecutive)?,
            )))
        })
        .await?
    else {
        return Ok(());
    };
    if due.is_empty() {
        return Ok(());
    }
    let (text, shown) = schedule_alert_text(state, &due, schedule, bot.utc_offset);
    bot.send(state, json!({ "chat_id": target.chat, "text": text }))
        .await?;
    let sent: Vec<_> = due
        .into_iter()
        .take(shown)
        .map(|job| (job.job_key, job.unhealthy_since))
        .collect();
    state
        .write(move |cx| telegram_ops::record_schedule_alerts(cx, target, &sent))
        .await
}

/// The scheduled-job alert message, and how many of `due` it lists.
fn schedule_alert_text(
    state: &AppState,
    due: &[telegram_ops::ScheduleAlert],
    schedule: &Schedule,
    offset: FixedOffset,
) -> (String, usize) {
    let mut text = format!(
        "Scheduled jobs: {} {} failing or overdue ({}+ consecutive {}).\n",
        due.len(),
        plural(due.len(), "job", "jobs"),
        schedule.schedule_alert_consecutive,
        plural(
            schedule.schedule_alert_consecutive as usize,
            "report",
            "reports"
        ),
    );
    let footer = state
        .public_url()
        .map(|url| format!("\n\n{url}/schedules"))
        .unwrap_or_default();
    let footer_chars = footer.chars().count();
    let mut shown = 0;
    for job in due {
        let state_label = match job.state {
            ScheduleState::Failing => "failing",
            ScheduleState::Overdue => "overdue",
            _ => "unhealthy",
        };
        let category_label = enum_str(&job.category);
        let since = local(job.unhealthy_since, offset);
        let mut item = format!(
            "\n{} · {} ({category_label}, {}): {state_label} ({} consecutive {}, since {since})\n",
            job.host,
            cut(&job.name),
            job.source.as_str(),
            job.unhealthy_reports,
            plural(job.unhealthy_reports as usize, "report", "reports"),
        );
        if job.state == ScheduleState::Failing {
            let tail = job
                .last_error
                .as_deref()
                .and_then(|err| redact_tail(err, 1, 512))
                .map(|line| cut(line.trim()));
            match (job.last_exit_code, tail) {
                (Some(code), Some(err)) => item.push_str(&format!("Exit {code}: {err}\n")),
                (Some(code), None) => item.push_str(&format!("Exit {code}.\n")),
                (None, Some(err)) => item.push_str(&format!("Error: {err}\n")),
                (None, None) => {
                    if let Some(last_run) = job.last_run_at {
                        item.push_str(&format!("Last run at {}.\n", local(last_run, offset)));
                    }
                }
            }
        } else if job.state == ScheduleState::Overdue {
            match (job.next_run_at, job.last_run_at) {
                (Some(due_at), Some(last_run)) => item.push_str(&format!(
                    "Due {} (last run {}).\n",
                    local(due_at, offset),
                    local(last_run, offset)
                )),
                (Some(due_at), None) => {
                    item.push_str(&format!("Due {} (never ran).\n", local(due_at, offset)));
                }
                (None, Some(last_run)) => {
                    item.push_str(&format!("Last run at {}.\n", local(last_run, offset)));
                }
                (None, None) => {}
            }
        }
        // The first job always fits: names and errors are cut, and the cap leaves room.
        if shown > 0 && text.chars().count() + item.chars().count() + footer_chars > DIGEST_CHARS {
            text.push_str(&format!(
                "\n… and {} more in the next message.",
                due.len() - shown
            ));
            break;
        }
        text.push_str(&item);
        shown += 1;
    }
    let mut out = text.trim_end().to_owned();
    out.push_str(&footer);
    (out, shown)
}

/// Reports configured projects that T3 could not list on a device for at least
/// Sends active harness list holds that have lasted at least `t3_hold_after_secs` (alias
/// `harness_hold_after_secs`), in one message per check, once per hold spell until the
/// harness lists the project again (or it is removed from `config.toml`). Only what was sent
/// is recorded, so a failed send, or holds past the message's length, go in the next check's
/// message.
async fn send_harness_holds(state: &AppState, bot: &Bot, schedule: &Schedule) -> Result<()> {
    let hold_ms =
        i64::try_from(schedule.t3_hold_after_secs.saturating_mul(1000)).unwrap_or(i64::MAX);
    let configured = bot.configured;
    let Some((target, holds)) = state
        .read(move |cx| {
            let Some(target) = telegram_ops::resolve_target(cx, configured)? else {
                return Ok(None);
            };
            Ok(Some((
                target,
                telegram_ops::due_harness_holds(cx, hold_ms)?,
            )))
        })
        .await?
    else {
        return Ok(());
    };
    if holds.is_empty() {
        return Ok(());
    }
    let (text, shown) = harness_hold_text(state, &holds, schedule, bot.utc_offset);
    bot.send(state, json!({ "chat_id": target.chat, "text": text }))
        .await?;
    let sent: Vec<_> = holds
        .into_iter()
        .take(shown)
        .map(|h| (h.device, h.harness, h.project, h.since))
        .collect();
    state
        .write(move |cx| telegram_ops::record_harness_holds(cx, target, &sent))
        .await
}

fn harness_display_name(harness: &str) -> &str {
    match harness {
        "t3" => "T3",
        "acp" => "ACP",
        "pi" => "Pi",
        "opencode" => "OpenCode",
        "herder" => "Herder",
        other => other,
    }
}

/// The harness list-hold alert message, and how many of `holds` it lists: per hold, the
/// device, harness (when mixed), project, how long it has been held, the error, and the fix.
fn harness_hold_text(
    state: &AppState,
    holds: &[telegram_ops::HarnessHold],
    schedule: &Schedule,
    offset: FixedOffset,
) -> (String, usize) {
    let threshold =
        TimeDelta::seconds(i64::try_from(schedule.t3_hold_after_secs).unwrap_or(i64::MAX));
    let single_harness = holds
        .first()
        .map(|h| h.harness.as_str())
        .filter(|first| holds.iter().all(|h| h.harness == *first));
    let mut text = match single_harness {
        Some(harness) => {
            let display = harness_display_name(harness);
            format!(
                "{display} hold: {} {} unlisted for {} or more (dispatch is held while {display} cannot list it).\n",
                holds.len(),
                plural(holds.len(), "project", "projects"),
                span(threshold),
            )
        }
        None => format!(
            "Harness hold: {} {} unlisted for {} or more (dispatch is held while the harness cannot list it).\n",
            holds.len(),
            plural(holds.len(), "project", "projects"),
            span(threshold),
        ),
    };
    let footer = state
        .public_url()
        .map(|url| format!("\n\n{url}/fleet"))
        .unwrap_or_default();
    let footer_chars = footer.chars().count();
    let mut shown = 0;
    for hold in holds {
        let display = harness_display_name(&hold.harness);
        let error = redact_tail(&hold.error, 1, 512)
            .map(|line| cut(line.trim()))
            .unwrap_or_else(|| cut(&hold.error));
        let label = if single_harness.is_some() {
            format!("{} · {}", hold.device, cut(&hold.project))
        } else {
            format!("{} · {} · {}", hold.device, display, cut(&hold.project))
        };
        let item = format!(
            "\n{label}: held for {} (since {}).\nError: {error}\nFix: start {display}, or take this entry out of config.toml.\n",
            span(state.now() - hold.since),
            local(hold.since, offset),
        );
        // The first hold always fits: project and error are cut, and the cap leaves room.
        if shown > 0 && text.chars().count() + item.chars().count() + footer_chars > DIGEST_CHARS {
            text.push_str(&format!(
                "\n… and {} more in the next message.",
                holds.len() - shown
            ));
            break;
        }
        text.push_str(&item);
        shown += 1;
    }
    let mut out = text.trim_end().to_owned();
    out.push_str(&footer);
    (out, shown)
}

fn plural<'a>(n: usize, one: &'a str, many: &'a str) -> &'a str {
    if n == 1 { one } else { many }
}

/// `text` cut to `DIGEST_LINE_CHARS` characters.
fn cut(text: &str) -> String {
    if text.chars().count() <= DIGEST_LINE_CHARS {
        return text.to_owned();
    }
    let mut cut: String = text.chars().take(DIGEST_LINE_CHARS - 1).collect();
    cut.push('…');
    cut
}

/// A time as the user reads it: local, to the minute.
fn local(at: Timestamp, offset: FixedOffset) -> String {
    at.with_timezone(&offset)
        .format("%Y-%m-%d %H:%M %:z")
        .to_string()
}

/// A duration in days and hours, or hours and minutes under a day.
fn span(d: TimeDelta) -> String {
    let minutes = d.num_minutes().max(0);
    let (days, hours, mins) = (minutes / 1440, minutes / 60 % 24, minutes % 60);
    if days > 0 {
        format!("{days} d {hours} h")
    } else {
        format!("{hours} h {mins} min")
    }
}

async fn poll_loop(state: AppState, bot: Bot) {
    // The chat answers are accepted from. Only pairing, in this loop, changes it, so it is
    // read once, before the first poll: no update is taken while it is unknown.
    let mut chat = loop {
        match bot.chat(&state).await {
            Ok(chat) => break chat,
            Err(error) => {
                tracing::warn!(%error, "telegram: reading the paired chat failed; retrying");
                tokio::select! {
                    () = state.stopped() => return,
                    () = tokio::time::sleep(RETRY) => {}
                }
            }
        }
    };
    let mut offset: i64 = 0;
    loop {
        let body = json!({
            "offset": offset,
            "timeout": POLL_SECS,
            "allowed_updates": ["message", "callback_query"],
        });
        let updates = tokio::select! {
            () = state.stopped() => return,
            updates = bot.call_once::<Vec<Update>>("getUpdates", &body) => updates,
        };
        match updates {
            Ok(updates) => {
                for update in updates {
                    offset = offset.max(update.update_id + 1);
                    if let Err(error) = handle_update(&state, &bot, &mut chat, update).await {
                        tracing::error!(%error, "telegram update failed");
                    }
                }
            }
            Err(CallError::RateLimited { wait, description }) => {
                tracing::warn!(
                    retry_after_secs = wait.as_secs(),
                    description,
                    "telegram poll rate limited (429); waiting before retry"
                );
                tokio::select! {
                    () = state.stopped() => return,
                    () = tokio::time::sleep(wait) => {}
                }
            }
            Err(error) => {
                tracing::warn!(%error, "telegram poll failed; retrying");
                tokio::select! {
                    () = state.stopped() => return,
                    () = tokio::time::sleep(RETRY) => {}
                }
            }
        }
    }
}

/// Parses callback data `ask:<id>:<option index>`.
fn parse_callback(data: &str) -> Option<(i64, usize)> {
    let mut parts = data.strip_prefix("ask:")?.split(':');
    let id = parts.next()?.parse().ok()?;
    let index = parts.next()?.parse().ok()?;
    parts.next().is_none().then_some((id, index))
}

/// The code in `/start <code>` (or `/start@<bot> <code>`); `None` for anything else.
fn start_code(text: &str) -> Option<&str> {
    let mut words = text.split_whitespace();
    let command = words.next()?;
    if command != "/start" && !command.starts_with("/start@") {
        return None;
    }
    let code = words.next()?;
    words.next().is_none().then_some(code)
}

/// Pairs the chat of a private `/start <code>` message that redeems a live code, and
/// records it in `paired`. Anything else, a wrong or expired code included, gets no
/// answer.
async fn try_pair(
    state: &AppState,
    bot: &Bot,
    paired: &mut Option<i64>,
    message: &Message,
) -> Result<()> {
    if message.chat.kind.as_deref() != Some("private") {
        return Ok(());
    }
    let Some(code) = message.text.as_deref().and_then(start_code) else {
        return Ok(());
    };
    let (code, chat) = (code.to_owned(), message.chat.id);
    if !state
        .write(move |cx| telegram_ops::redeem(cx, &code, chat))
        .await?
    {
        return Ok(());
    }
    *paired = Some(chat);
    tracing::info!("telegram: paired a chat; asks go there from now on");
    bot.send(
        state,
        json!({
            "chat_id": chat,
            "text": "Paired: this chat now receives board asks and may answer them.",
        }),
    )
    .await?;
    // Open asks, including those created while no chat was paired, go to the new chat.
    let open = state
        .read(|cx| asks::list(cx, Some(board_proto::AskStatus::Open), None, None))
        .await?;
    // One failed ask does not keep the others from the new chat.
    for ask in open {
        if let Err(error) = send_ask_to(state, bot, chat, ask.id).await {
            tracing::error!(%error, ask = ask.id, "telegram: sending an open ask failed");
        }
    }
    Ok(())
}

/// Handles an update from Telegram; `chat` is the chat answers are accepted from.
async fn handle_update(
    state: &AppState,
    bot: &Bot,
    chat: &mut Option<i64>,
    update: Update,
) -> Result<()> {
    if let Some(query) = update.callback_query {
        let from_chat = chat.is_some() && query.message.as_ref().map(|m| m.chat.id) == *chat;
        let reply = if !from_chat {
            "Not accepted from this chat.".to_owned()
        } else if let Some((id, index)) = query.data.as_deref().and_then(parse_callback) {
            answer(state, id, Answer::Option(index)).await
        } else {
            "Unknown button.".to_owned()
        };
        let _: Value = bot
            .call(
                state,
                "answerCallbackQuery",
                &json!({ "callback_query_id": query.id, "text": reply }),
            )
            .await?;
        return Ok(());
    }
    let Some(message) = update.message else {
        return Ok(());
    };
    let Some(current) = chat.filter(|c| *c == message.chat.id) else {
        // Another chat may pair (or, with a `--replace` code, re-pair) unless the chat is
        // configured.
        if bot.configured.is_none() {
            try_pair(state, bot, chat, &message).await?;
        }
        return Ok(());
    };
    let (Some(text), Some(original)) = (message.text, message.reply_to_message) else {
        return Ok(());
    };
    let original_id = original.message_id;
    // Secrets are NEVER accepted via Telegram chat text: warn the user immediately without
    // reading, logging, or storing the reply text.
    if state
        .secret_broker()
        .is_telegram_message(current, original_id)
    {
        let _ = bot
            .send(
                state,
                json!({
                    "chat_id": current,
                    "text": "Secrets are never accepted via Telegram chat text. Open the Tailscale Web link above instead.",
                    "reply_parameters": { "message_id": message.message_id },
                }),
            )
            .await;
        return Ok(());
    }
    let found = state
        .read(move |cx| asks::by_telegram_message(cx, current, original_id))
        .await;
    let reply = match found {
        Ok(None) => return Ok(()),
        Ok(Some(id)) => answer(state, id, Answer::Text(text)).await,
        Err(error) => {
            // Which ask the reply answers, if any, is unknown.
            tracing::error!(%error, "telegram: finding the ask a reply answers failed");
            "The board could not read this reply; if it answers an ask, send it again.".to_owned()
        }
    };
    bot.send(
        state,
        json!({
            "chat_id": current,
            "text": reply,
            "reply_parameters": { "message_id": message.message_id },
        }),
    )
    .await
    .map(|_| ())
}

enum Answer {
    Option(usize),
    Text(String),
}

/// Answers an ask from Telegram; returns the acknowledgement to show. When the answer
/// cannot be recorded (say the database is busy), the ask stays open and the
/// acknowledgement asks the user to answer again, since Telegram does not resend the
/// update.
async fn answer(state: &AppState, id: i64, answer: Answer) -> String {
    let result = state
        .write(move |cx| {
            let ask = get_ask(cx, id)?;
            let text = match answer {
                Answer::Option(index) => match ask.options.get(index) {
                    Some(option) => option.clone(),
                    None => {
                        return Err(crate::error::invalid(
                            "no such option",
                            "pick one of the buttons",
                        ));
                    }
                },
                Answer::Text(text) => text,
            };
            asks::validate_answer(
                &board_proto::AnswerAsk {
                    answer: text.clone(),
                },
                cx.s,
            )?;
            asks::answer(cx, id, &text, "telegram")?;
            Ok(text)
        })
        .await;
    match result {
        Ok(text) => format!("Answered ask {id}: {text}"),
        Err(Error::Api(e)) => format!("Ask {id}: {}", e.message),
        Err(error) => {
            tracing::error!(%error, ask = id, "telegram: recording an answer failed");
            format!(
                "Ask {id}: the board could not record this answer; it is still open, so answer again."
            )
        }
    }
}

/// Sends Telegram link-only notifications for in-memory secret prompts and edits those
/// messages when the prompt is saved, declined, cancelled, or expires. Never accepts or
/// transmits secret values via Telegram.
async fn secret_notify_loop(
    state: AppState,
    bot: Bot,
    mut notices: broadcast::Receiver<crate::secret_broker::SecretNotice>,
) {
    loop {
        let notice = tokio::select! {
            () = state.stopped() => return,
            received = notices.recv() => match received {
                Ok(n) => n,
                Err(broadcast::error::RecvError::Lagged(_)) => continue,
                Err(broadcast::error::RecvError::Closed) => return,
            },
        };
        match notice {
            crate::secret_broker::SecretNotice::Created {
                request_id,
                notify_at,
            } => {
                let st = state.clone();
                let b = bot.clone();
                tokio::spawn(async move {
                    let delay = (notify_at - st.now()).to_std().unwrap_or(Duration::ZERO);
                    if !delay.is_zero() {
                        tokio::select! {
                            () = st.stopped() => return,
                            () = tokio::time::sleep(delay) => {}
                        }
                    }
                    if let Err(error) = send_secret_notice(&st, &b, &request_id).await {
                        tracing::error!(%error, request_id = %request_id, "telegram: sending secret notice failed");
                    }
                });
            }
            crate::secret_broker::SecretNotice::Resolved { request_id } => {
                if let Err(error) = edit_resolved_secret_notice(&state, &bot, &request_id).await {
                    tracing::debug!(%error, request_id = %request_id, "telegram: updating resolved secret notice failed");
                }
            }
        }
    }
}

fn secret_notice_text(
    state: &AppState,
    meta: &crate::secret_broker::SecretTelegramMeta,
    utc_offset: FixedOffset,
) -> String {
    let who = meta.agent.as_ref().map_or_else(
        || meta.device.to_string(),
        |a| format!("{a} on {}", meta.device),
    );
    match meta.status {
        SecretPromptStatus::Pending => {
            let mut text = format!(
                "Secret requested ({who})\n{}\n\n{}\n\nExpires at {}.",
                meta.label,
                meta.reason,
                local(meta.expires_at, utc_offset)
            );
            if let Some(url) = state.public_url() {
                text.push_str(&format!(
                    "\n\nOpen the Tailscale link to enter securely (do NOT reply with secrets in Telegram):\n{url}/secrets/{}",
                    meta.request_id
                ));
            } else {
                text.push_str(&format!(
                    "\n\nOpen /secrets/{} in the Tailscale web UI (do NOT reply with secrets in Telegram).",
                    meta.request_id
                ));
            }
            text
        }
        other => {
            let status_label = match other {
                SecretPromptStatus::Saved => "Saved and delivered securely.",
                SecretPromptStatus::Declined => "Declined.",
                SecretPromptStatus::Cancelled => "Cancelled.",
                SecretPromptStatus::TimedOut => "Expired.",
                SecretPromptStatus::Pending | SecretPromptStatus::Unknown => "Closed.",
            };
            format!("Secret request ({who}): {}\n{status_label}", meta.label)
        }
    }
}

async fn send_secret_notice(state: &AppState, bot: &Bot, request_id: &str) -> Result<()> {
    let Some(meta) = state
        .secret_broker()
        .claim_telegram_notify(request_id, state.now())
    else {
        return Ok(());
    };
    let Some(chat) = bot.chat(state).await? else {
        return Ok(());
    };
    let text = secret_notice_text(state, &meta, bot.utc_offset);
    let msg = bot
        .send(state, json!({ "chat_id": chat, "text": text }))
        .await?;
    if let Some(updated) =
        state
            .secret_broker()
            .set_telegram_message(request_id, chat, msg.message_id)
        && updated.status != SecretPromptStatus::Pending
    {
        let edited = secret_notice_text(state, &updated, bot.utc_offset);
        let _ = bot
            .call::<Value>(
                state,
                "editMessageText",
                &json!({ "chat_id": chat, "message_id": msg.message_id, "text": edited }),
            )
            .await;
    }
    Ok(())
}

async fn edit_resolved_secret_notice(state: &AppState, bot: &Bot, request_id: &str) -> Result<()> {
    let Some(meta) = state.secret_broker().telegram_meta(request_id) else {
        return Ok(());
    };
    let Some((chat, message_id)) = meta.telegram_message else {
        return Ok(());
    };
    let text = secret_notice_text(state, &meta, bot.utc_offset);
    let _ = bot
        .call::<Value>(
            state,
            "editMessageText",
            &json!({ "chat_id": chat, "message_id": message_id, "text": text }),
        )
        .await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::{
        MAX_RETRY_AFTER_SECS, RETRY, ask_action_summary, parse_callback, parse_retry_after_header,
        retry_after_duration, start_code,
    };

    #[test]
    fn retry_after_parsing_and_clamping() {
        assert_eq!(retry_after_duration(Some(2), None), Duration::from_secs(2));
        assert_eq!(retry_after_duration(None, Some(3)), Duration::from_secs(3));
        assert_eq!(
            retry_after_duration(Some(2), Some(5)),
            Duration::from_secs(5)
        );
        assert_eq!(
            retry_after_duration(Some(5), Some(2)),
            Duration::from_secs(5)
        );
        assert_eq!(retry_after_duration(None, None), RETRY);
        assert_eq!(
            retry_after_duration(Some(-3), Some(4)),
            Duration::from_secs(4)
        );
        assert_eq!(retry_after_duration(Some(-3), None), RETRY);
        assert_eq!(retry_after_duration(Some(0), None), Duration::from_secs(0));
        assert_eq!(
            retry_after_duration(Some(i64::MAX), None),
            Duration::from_secs(MAX_RETRY_AFTER_SECS)
        );

        let mut headers = reqwest::header::HeaderMap::new();
        assert_eq!(parse_retry_after_header(&headers), None);
        headers.insert(reqwest::header::RETRY_AFTER, " 7 ".parse().unwrap());
        assert_eq!(parse_retry_after_header(&headers), Some(7));
        headers.insert(
            reqwest::header::RETRY_AFTER,
            "not-a-number".parse().unwrap(),
        );
        assert_eq!(parse_retry_after_header(&headers), None);
    }

    #[test]
    fn start_commands_carry_one_code() {
        assert_eq!(start_code("/start abc123"), Some("abc123"));
        assert_eq!(start_code("  /start@board_bot  abc123 "), Some("abc123"));
        assert_eq!(start_code("/start"), None);
        assert_eq!(start_code("/start a b"), None);
        assert_eq!(start_code("/starts abc"), None);
        assert_eq!(start_code("abc123"), None);
    }

    #[test]
    fn callback_data() {
        assert_eq!(parse_callback("ask:7:1"), Some((7, 1)));
        assert_eq!(parse_callback("ask:7"), None);
        assert_eq!(parse_callback("ask:7:1:2"), None);
        assert_eq!(parse_callback("task:7:1"), None);
    }

    #[test]
    fn ask_action_summary_omits_whitespace_only_reason() {
        let ask = board_proto::Ask {
            id: 1,
            board: "factory".parse().unwrap(),
            task: Some("factory-1".parse().unwrap()),
            agent: "t3:alpha".parse().unwrap(),
            kind: board_proto::AskKind::Decision,
            question: "Drop?".into(),
            options: vec!["Apply: drop factory-1".into(), "Keep".into()],
            status: board_proto::AskStatus::Open,
            answer: None,
            answered_via: None,
            created_at: chrono::DateTime::UNIX_EPOCH,
            answered_at: None,
            change: None,
            task_change: Some(board_proto::TaskChange {
                drop: true,
                reason: Some("  \n\t ".into()),
            }),
        };
        let summary = ask_action_summary(&ask).expect("task_change produces summary");
        assert_eq!(
            summary,
            "Option 1 applies automatically on the server:\nTask action: drop factory-1"
        );
    }
}
