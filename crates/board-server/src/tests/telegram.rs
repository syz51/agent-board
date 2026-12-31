use std::collections::VecDeque;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::extract::{Path, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::post;
use axum::{Json, Router};
use serde_json::{Value, json};

use chrono::TimeDelta;

use super::T;
use crate::telegram::spawn_with;
use crate::{TelegramConfig, spawn_telegram};

const CHAT: i64 = 4242;
const TOKEN: &str = "123:test-token";
const A: &str = "t3:alpha";

/// A queued HTTP 429 reply for the fake Bot API.
#[derive(Clone, Debug)]
struct RateLimitReply {
    /// Value for Telegram's `parameters.retry_after` JSON field, if included.
    body_retry_after: Option<u64>,
    /// Value for the HTTP `Retry-After` response header, if included.
    header_retry_after: Option<u64>,
}

/// A fake Bot API: records every call and hands out queued updates.
#[derive(Clone, Default)]
struct Fake {
    calls: Arc<Mutex<Vec<(String, Value)>>>,
    updates: Arc<Mutex<VecDeque<Value>>>,
    /// How long to hold the answer to the "Paired" message, which keeps the notifier
    /// between pairing a chat and sending it the open asks.
    paired_delay: Arc<Mutex<Duration>>,
    /// How many sendMessage calls to refuse next with a non-429 error; refused calls are
    /// not recorded.
    fail_sends: Arc<Mutex<usize>>,
    /// Queued HTTP 429 replies for the next `sendMessage` calls.
    rate_limits: Arc<Mutex<VecDeque<RateLimitReply>>>,
    /// Every `sendMessage` attempt received by the fake API (including 429-refused
    /// attempts), with arrival instant, whether it was refused with 429, and request body.
    send_attempts: Arc<Mutex<Vec<(tokio::time::Instant, bool, Value)>>>,
}

impl Fake {
    fn calls(&self, method: &str) -> Vec<Value> {
        self.calls
            .lock()
            .unwrap()
            .iter()
            .filter(|(m, _)| m == method)
            .map(|(_, body)| body.clone())
            .collect()
    }

    fn push(&self, update: Value) {
        self.updates.lock().unwrap().push_back(update);
    }

    /// Waits until `method` has been called `count` times.
    async fn wait(&self, method: &str, count: usize) -> Vec<Value> {
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                let calls = self.calls(method);
                if calls.len() >= count {
                    return calls;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("{method} called fewer than {count} times"))
    }
    /// Waits until `send_attempts` has at least `count` entries.
    async fn wait_attempts(&self, count: usize) -> Vec<(tokio::time::Instant, bool, Value)> {
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                let attempts = self.send_attempts.lock().unwrap().clone();
                if attempts.len() >= count {
                    return attempts;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("sendMessage attempts fewer than {count}"))
    }
}

async fn bot_api(
    State(fake): State<Fake>,
    Path((bot, method)): Path<(String, String)>,
    Json(body): Json<Value>,
) -> Response {
    assert_eq!(bot, format!("bot{TOKEN}"));
    let paired = method == "sendMessage"
        && body["text"]
            .as_str()
            .is_some_and(|t| t.starts_with("Paired"));
    if method == "sendMessage" {
        if let Some(rl) = fake.rate_limits.lock().unwrap().pop_front() {
            fake.send_attempts
                .lock()
                .unwrap()
                .push((tokio::time::Instant::now(), true, body));
            let mut headers = HeaderMap::new();
            if let Some(secs) = rl.header_retry_after {
                headers.insert(axum::http::header::RETRY_AFTER, HeaderValue::from(secs));
            }
            let mut payload = json!({
                "ok": false,
                "error_code": 429,
                "description": format!(
                    "Too Many Requests: retry after {}",
                    rl.body_retry_after.or(rl.header_retry_after).unwrap_or(1)
                ),
            });
            if let Some(secs) = rl.body_retry_after {
                payload["parameters"] = json!({ "retry_after": secs });
            }
            return (StatusCode::TOO_MANY_REQUESTS, headers, Json(payload)).into_response();
        }
        let mut fail = fake.fail_sends.lock().unwrap();
        if *fail > 0 {
            *fail -= 1;
            return Json(json!({ "ok": false, "description": "Too Many Requests: retry after 1" }))
                .into_response();
        }
        fake.send_attempts
            .lock()
            .unwrap()
            .push((tokio::time::Instant::now(), false, body.clone()));
    }
    fake.calls.lock().unwrap().push((method.clone(), body));
    if paired {
        let delay = *fake.paired_delay.lock().unwrap();
        tokio::time::sleep(delay).await;
    }
    let result = match method.as_str() {
        "getUpdates" => {
            let next = fake.updates.lock().unwrap().pop_front();
            match next {
                Some(update) => json!([update]),
                None => {
                    tokio::time::sleep(Duration::from_millis(50)).await;
                    json!([])
                }
            }
        }
        "sendMessage" => {
            let sent = fake.calls("sendMessage").len();
            json!({ "message_id": 1000 + sent, "chat": { "id": CHAT } })
        }
        _ => json!(true),
    };
    Json(json!({ "ok": true, "result": result })).into_response()
}

async fn wait_for_answer(t: &T, id: i64) -> Value {
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let asks = t.ok("GET", "/v1/asks?status=answered", None, None).await;
            if let Some(ask) = asks.as_array().unwrap().iter().find(|a| a["id"] == id) {
                return ask.clone();
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("ask {id} was not answered"))
}

/// Serves a fake Bot API; returns it and its base URL.
async fn fake_api() -> (Fake, String) {
    let fake = Fake::default();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let api_base = format!("http://{}", listener.local_addr().unwrap());
    let server = Router::new()
        .route("/{bot}/{method}", post(bot_api))
        .with_state(fake.clone());
    tokio::spawn(async move { axum::serve(listener, server).await.unwrap() });
    (fake, api_base)
}

#[tokio::test]
async fn asks_round_trip_through_telegram() {
    let (fake, api_base) = fake_api().await;

    let t = T::with(|c| c.public_url = Some("https://board.example".to_owned()));
    let mut config = TelegramConfig::new(CHAT);
    config.bot_token = Some(TOKEN.to_owned());
    config.api_base = api_base;
    let notifier = spawn_telegram(t.state.clone(), config)
        .unwrap()
        .expect("a token is set");

    t.register(A, None, None).await;
    t.board("factory", &[]).await;
    let task = t.task(A, "factory", "Publish the crate").await;
    let first = t
        .ok(
            "POST",
            "/v1/asks",
            Some(A),
            Some(json!({
                "agent": A, "board": "factory", "task": task, "kind": "decision",
                "question": "Publish now?", "options": ["yes", "later"],
            })),
        )
        .await["id"]
        .as_i64()
        .unwrap();
    let sent = fake.wait("sendMessage", 1).await;
    assert_eq!(sent[0]["chat_id"], CHAT);
    let text = sent[0]["text"].as_str().unwrap();
    assert!(text.contains("Publish now?"), "{text}");
    assert!(text.contains("Task factory-1: Publish the crate"), "{text}");
    assert!(
        text.contains(&format!("https://board.example/asks/{first}")),
        "{text}"
    );
    assert_eq!(
        sent[0]["reply_markup"]["inline_keyboard"][1][0],
        json!({ "text": "later", "callback_data": format!("ask:{first}:1") })
    );

    // A button press from another chat is refused.
    fake.push(json!({
        "update_id": 1,
        "callback_query": {
            "id": "cb-1",
            "data": format!("ask:{first}:0"),
            "message": { "message_id": 1001, "chat": { "id": 666 } },
        },
    }));
    let acks = fake.wait("answerCallbackQuery", 1).await;
    assert_eq!(
        acks[0],
        json!({ "callback_query_id": "cb-1", "text": "Not accepted from this chat." })
    );
    assert_eq!(
        t.ok("GET", "/v1/asks?status=open", None, None)
            .await
            .as_array()
            .unwrap()
            .len(),
        1
    );

    // A button press from the chat answers with the option.
    fake.push(json!({
        "update_id": 2,
        "callback_query": {
            "id": "cb-2",
            "data": format!("ask:{first}:1"),
            "message": { "message_id": 1001, "chat": { "id": CHAT } },
        },
    }));
    let ask = wait_for_answer(&t, first).await;
    assert_eq!(
        (ask["answer"].as_str(), ask["answered_via"].as_str()),
        (Some("later"), Some("telegram"))
    );
    let acks = fake.wait("answerCallbackQuery", 2).await;
    assert_eq!(acks[1]["text"], format!("Answered ask {first}: later"));

    // A reply to an ask's message answers with the reply's text.
    let second = t
        .ok("POST", "/v1/asks", Some(A), Some(json!({
            "agent": A, "board": "factory", "kind": "action", "question": "Log in to the registry",
        })))
        .await["id"]
        .as_i64()
        .unwrap();
    let sent = fake.wait("sendMessage", 2).await;
    assert!(sent[1].get("reply_markup").is_none());
    let message_id = 1002;
    fake.push(json!({
        "update_id": 3,
        "message": {
            "message_id": 77,
            "chat": { "id": CHAT },
            "text": "done, logged in",
            "reply_to_message": { "message_id": message_id, "chat": { "id": CHAT } },
        },
    }));
    let ask = wait_for_answer(&t, second).await;
    assert_eq!(ask["answer"], "done, logged in");
    let sent = fake.wait("sendMessage", 3).await;
    assert_eq!(sent[2]["reply_parameters"]["message_id"], 77);
    assert_eq!(
        sent[2]["text"],
        format!("Answered ask {second}: done, logged in")
    );

    // Offsets advance past handled updates.
    let mut polls = fake.calls("getUpdates");
    while polls.last().unwrap()["offset"] != 4 {
        polls = fake.wait("getUpdates", polls.len() + 1).await;
    }
    assert!(polls.iter().all(|p| p["offset"].as_i64().unwrap() <= 4));
    assert_eq!(
        polls[0]["allowed_updates"],
        json!(["message", "callback_query"])
    );

    t.state.shutdown();
    tokio::time::timeout(Duration::from_secs(10), notifier)
        .await
        .expect("the notifier stops on shutdown")
        .unwrap();
}

#[tokio::test]
async fn a_lagging_notifier_replays_missed_asks_once() {
    let (fake, api_base) = fake_api().await;
    let t = T::new();
    t.register(A, None, None).await;
    t.board("factory", &[]).await;
    let since = t.ok("GET", "/healthz", None, None).await["seq"]
        .as_i64()
        .unwrap();
    let mut asks = Vec::new();
    for n in 0..3 {
        let ask = t
            .ok("POST", "/v1/asks", Some(A), Some(json!({
                "agent": A, "board": "factory", "kind": "action", "question": format!("Step {n}"),
            })))
            .await;
        asks.push(ask["id"].as_i64().unwrap());
    }
    let page = t
        .ok("GET", &format!("/v1/events?since={since}"), None, None)
        .await;
    let events: Vec<board_proto::Event> = serde_json::from_value(page["events"].clone()).unwrap();
    assert_eq!(events.len(), 3);

    // A one-slot feed that already overflowed: the notifier sees a lag first, then the
    // last event again.
    let (feed, events_rx) = tokio::sync::broadcast::channel(1);
    for event in events {
        feed.send(event).unwrap();
    }
    let mut config = TelegramConfig::new(CHAT);
    config.bot_token = Some(TOKEN.to_owned());
    config.api_base = api_base;
    let notifier = spawn_with(
        t.state.clone(),
        config,
        events_rx,
        since,
        Duration::from_secs(60),
        None,
    )
    .unwrap()
    .expect("a token is set");

    let sent = fake.wait("sendMessage", 3).await;
    for (message, n) in sent.iter().zip(0..) {
        let text = message["text"].as_str().unwrap();
        assert!(text.contains(&format!("Step {n}")), "{text}");
    }
    // Later live events still arrive, and nothing is sent twice.
    let before = t.ok("GET", "/healthz", None, None).await["seq"]
        .as_i64()
        .unwrap();
    t.ok(
        "POST",
        "/v1/asks",
        Some(A),
        Some(json!({
            "agent": A, "board": "factory", "kind": "action", "question": "Step 3",
        })),
    )
    .await;
    let page = t
        .ok("GET", &format!("/v1/events?since={before}"), None, None)
        .await;
    let live: Vec<board_proto::Event> = serde_json::from_value(page["events"].clone()).unwrap();
    feed.send(live.last().unwrap().clone()).unwrap();
    let sent = fake.wait("sendMessage", 4).await;
    assert!(sent[3]["text"].as_str().unwrap().contains("Step 3"));
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(fake.calls("sendMessage").len(), 4);

    t.state.shutdown();
    tokio::time::timeout(Duration::from_secs(10), notifier)
        .await
        .expect("the notifier stops on shutdown")
        .unwrap();
}

impl Fake {
    /// Queues `update` and waits until the notifier has handled it: it polls again only
    /// after handling what the last poll returned.
    async fn handle(&self, update: Value) {
        let polls = self.calls("getUpdates").len();
        self.push(update);
        self.wait("getUpdates", polls + 2).await;
    }
}

fn start(update_id: i64, chat: i64, kind: &str, text: &str) -> Value {
    json!({
        "update_id": update_id,
        "message": {
            "message_id": 500 + update_id,
            "chat": { "id": chat, "type": kind },
            "text": text,
        },
    })
}

/// A notifier with a token and no configured chat.
fn unpaired(api_base: String) -> TelegramConfig {
    TelegramConfig {
        bot_token: Some(TOKEN.to_owned()),
        api_base,
        ..TelegramConfig::default()
    }
}

async fn ask(t: &T, question: &str) -> i64 {
    t.ok(
        "POST",
        "/v1/asks",
        Some(A),
        Some(json!({
            "agent": A, "board": "factory", "kind": "action", "question": question,
        })),
    )
    .await["id"]
        .as_i64()
        .unwrap()
}

#[tokio::test]
async fn a_one_time_code_pairs_the_first_private_chat() {
    const PHONE: i64 = 555;
    let (fake, api_base) = fake_api().await;
    let t = T::new();
    t.register(A, None, None).await;
    t.board("factory", &[]).await;
    let notifier = spawn_telegram(t.state.clone(), unpaired(api_base))
        .unwrap()
        .expect("a token alone starts the notifier");

    // Unpaired: asks are not sent, and no code is accepted before one exists.
    let before = ask(&t, "Before pairing").await;
    fake.handle(start(1, PHONE, "private", "/start nothing"))
        .await;
    let code = t.state.create_telegram_pairing(false).unwrap();
    // Wrong codes, groups and other commands get no answer.
    fake.handle(start(2, PHONE, "private", "/start wrongcode123"))
        .await;
    fake.handle(start(3, -42, "group", &format!("/start {code}")))
        .await;
    fake.handle(start(4, PHONE, "private", &code)).await;
    assert!(fake.calls("sendMessage").is_empty());

    // The code pairs the chat and is used up; the ask created while unpaired follows.
    fake.handle(start(
        5,
        PHONE,
        "private",
        &format!("/start {}", code.to_uppercase()),
    ))
    .await;
    let sent = fake.wait("sendMessage", 2).await;
    assert_eq!(sent[0]["chat_id"], PHONE);
    assert!(sent[0]["text"].as_str().unwrap().starts_with("Paired"));
    assert_eq!(sent[1]["chat_id"], PHONE);
    assert!(sent[1]["text"].as_str().unwrap().contains("Before pairing"));

    // From then on only that chat receives asks and may answer.
    let id = ask(&t, "After pairing").await;
    let sent = fake.wait("sendMessage", 3).await;
    assert_eq!(sent[2]["chat_id"], PHONE);
    assert!(sent[2]["text"].as_str().unwrap().contains("After pairing"));
    fake.handle(start(6, 777, "private", &format!("/start {code}")))
        .await;
    fake.handle(json!({
        "update_id": 7,
        "message": {
            "message_id": 90, "chat": { "id": 777, "type": "private" }, "text": "done",
            "reply_to_message": { "message_id": 1003, "chat": { "id": PHONE } },
        },
    }))
    .await;
    assert_eq!(fake.calls("sendMessage").len(), 3);
    fake.push(json!({
        "update_id": 8,
        "message": {
            "message_id": 91, "chat": { "id": PHONE, "type": "private" }, "text": "done",
            "reply_to_message": { "message_id": 1003, "chat": { "id": PHONE } },
        },
    }));
    assert_eq!(wait_for_answer(&t, id).await["answer"], "done");
    let sent = fake.wait("sendMessage", 4).await;
    assert!(sent[3]["text"].as_str().unwrap().starts_with("Answered"));

    // A second code needs --replace while a chat is paired, and the paired chat keeps
    // receiving asks until another chat redeems it.
    assert!(t.state.create_telegram_pairing(false).is_err());
    let code = t.state.create_telegram_pairing(true).unwrap();
    let still = ask(&t, "Still paired").await;
    let sent = fake.wait("sendMessage", 5).await;
    assert_eq!(sent[4]["chat_id"], PHONE);
    assert!(sent[4]["text"].as_str().unwrap().contains("Still paired"));

    // Redeeming it moves the chat: the open asks are sent again, and replies to the old
    // chat's messages no longer answer anything.
    fake.handle(start(9, 777, "private", &format!("/start {code}")))
        .await;
    let sent = fake.wait("sendMessage", 8).await;
    assert!(sent[5..].iter().all(|m| m["chat_id"] == 777));
    assert!(sent[5]["text"].as_str().unwrap().starts_with("Paired"));
    let resent: Vec<&str> = sent[6..]
        .iter()
        .map(|m| m["text"].as_str().unwrap())
        .collect();
    assert!(resent.iter().any(|t| t.contains("Before pairing")));
    assert!(resent.iter().any(|t| t.contains("Still paired")));
    fake.handle(json!({
        "update_id": 10,
        "message": {
            "message_id": 92, "chat": { "id": 777, "type": "private" }, "text": "stale",
            "reply_to_message": { "message_id": 1002, "chat": { "id": PHONE } },
        },
    }))
    .await;
    fake.handle(json!({
        "update_id": 11,
        "message": {
            "message_id": 93, "chat": { "id": PHONE, "type": "private" }, "text": "old chat",
            "reply_to_message": { "message_id": 1005, "chat": { "id": PHONE } },
        },
    }))
    .await;
    assert_eq!(
        fake.calls("sendMessage").len(),
        8,
        "neither reply is answered"
    );
    let open = t.ok("GET", "/v1/asks?status=open", None, None).await;
    let open: Vec<i64> = open
        .as_array()
        .unwrap()
        .iter()
        .map(|a| a["id"].as_i64().unwrap())
        .collect();
    assert!(open.contains(&before) && open.contains(&still));

    t.state.shutdown();
    tokio::time::timeout(Duration::from_secs(10), notifier)
        .await
        .expect("the notifier stops on shutdown")
        .unwrap();
}

#[tokio::test]
async fn pairing_codes_expire_and_a_configured_chat_wins() {
    let (fake, api_base) = fake_api().await;
    let t = T::new();
    t.register(A, None, None).await;
    t.board("factory", &[]).await;
    let notifier = spawn_telegram(t.state.clone(), unpaired(api_base.clone()))
        .unwrap()
        .unwrap();
    let code = t.state.create_telegram_pairing(false).unwrap();
    t.clock.advance(chrono::TimeDelta::minutes(15));
    fake.handle(start(1, 555, "private", &format!("/start {code}")))
        .await;
    assert!(
        fake.calls("sendMessage").is_empty(),
        "an expired code pairs nothing"
    );
    t.state.shutdown();
    notifier.await.unwrap();

    // With `[telegram] chat_id`, a live code changes nothing.
    let (fake, api_base) = fake_api().await;
    let t = T::new();
    t.register(A, None, None).await;
    t.board("factory", &[]).await;
    let mut config = unpaired(api_base);
    config.chat_id = Some(CHAT);
    let notifier = spawn_telegram(t.state.clone(), config).unwrap().unwrap();
    let code = t.state.create_telegram_pairing(false).unwrap();
    fake.handle(start(1, 555, "private", &format!("/start {code}")))
        .await;
    ask(&t, "Configured").await;
    let sent = fake.wait("sendMessage", 1).await;
    assert_eq!(sent[0]["chat_id"], CHAT);
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(fake.calls("sendMessage").len(), 1);
    t.state.shutdown();
    notifier.await.unwrap();
}

#[tokio::test]
async fn a_withdrawn_ask_is_marked_in_telegram() {
    let (fake, api_base) = fake_api().await;
    let t = T::new();
    let mut config = TelegramConfig::new(CHAT);
    config.bot_token = Some(TOKEN.to_owned());
    config.api_base = api_base;
    let notifier = spawn_telegram(t.state.clone(), config)
        .unwrap()
        .expect("a token is set");
    t.register(A, None, None).await;
    t.board("factory", &[]).await;
    let id = t
        .ok(
            "POST",
            "/v1/asks",
            Some(A),
            Some(json!({
                "agent": A, "board": "factory", "kind": "decision",
                "question": "Publish now?", "options": ["yes", "later"],
            })),
        )
        .await["id"]
        .as_i64()
        .unwrap();
    fake.wait("sendMessage", 1).await;
    t.ok(
        "POST",
        &format!("/v1/asks/{id}/withdraw"),
        Some(A),
        Some(json!({ "agent": A })),
    )
    .await;
    let edits = fake.wait("editMessageText", 1).await;
    assert_eq!(
        (
            edits[0]["chat_id"].as_i64(),
            edits[0]["message_id"].as_i64()
        ),
        (Some(CHAT), Some(1001))
    );
    let text = edits[0]["text"].as_str().unwrap();
    assert!(text.contains("Publish now?"), "{text}");
    assert!(
        text.ends_with("Withdrawn by the agent; no answer is needed."),
        "{text}"
    );
    assert!(!text.contains("answer freely"), "{text}");
    assert!(edits[0].get("reply_markup").is_none(), "the buttons go");

    t.state.shutdown();
    tokio::time::timeout(Duration::from_secs(10), notifier)
        .await
        .expect("the notifier stops on shutdown")
        .unwrap();
}

#[tokio::test]
async fn an_ask_auto_withdrawn_when_its_task_drops_is_marked_in_telegram() {
    let (fake, api_base) = fake_api().await;
    let t = T::new();
    let mut config = TelegramConfig::new(CHAT);
    config.bot_token = Some(TOKEN.to_owned());
    config.api_base = api_base;
    let notifier = spawn_telegram(t.state.clone(), config)
        .unwrap()
        .expect("a token is set");
    t.register(A, None, None).await;
    t.board("factory", &[]).await;
    let task = t.task(A, "factory", "Drop me").await;
    t.ok(
        "POST",
        "/v1/asks",
        Some(A),
        Some(json!({
            "agent": A, "board": "factory", "task": task, "kind": "decision",
            "question": "Keep waiting?", "options": ["yes", "no"],
        })),
    )
    .await;
    fake.wait("sendMessage", 1).await;
    let (s, v) = t.patch(A, &task, json!({ "status": "dropped" })).await;
    assert!(s.is_success(), "{v}");
    let edits = fake.wait("editMessageText", 1).await;
    assert_eq!(
        (
            edits[0]["chat_id"].as_i64(),
            edits[0]["message_id"].as_i64()
        ),
        (Some(CHAT), Some(1001))
    );
    let text = edits[0]["text"].as_str().unwrap();
    assert!(text.contains("Keep waiting?"), "{text}");
    assert!(
        text.ends_with("Withdrawn by the agent; no answer is needed."),
        "{text}"
    );
    assert!(edits[0].get("reply_markup").is_none(), "the buttons go");

    t.state.shutdown();
    tokio::time::timeout(Duration::from_secs(10), notifier)
        .await
        .expect("the notifier stops on shutdown")
        .unwrap();
}

#[tokio::test]
async fn an_answer_that_fails_to_record_is_reported_and_stays_answerable() {
    let (fake, api_base) = fake_api().await;
    let t = T::new();
    let mut config = TelegramConfig::new(CHAT);
    config.bot_token = Some(TOKEN.to_owned());
    config.api_base = api_base;
    let notifier = spawn_telegram(t.state.clone(), config).unwrap().unwrap();
    t.register(A, None, None).await;
    t.board("factory", &[]).await;
    let id = t
        .ok(
            "POST",
            "/v1/asks",
            Some(A),
            Some(json!({
                "agent": A, "board": "factory", "kind": "decision",
                "question": "Publish now?", "options": ["yes", "later"],
            })),
        )
        .await["id"]
        .as_i64()
        .unwrap();
    fake.wait("sendMessage", 1).await;

    // The database refuses to record answers for a while.
    let sql = |sql: &'static str| {
        t.state.write(move |cx| {
            cx.db.execute_batch(sql)?;
            Ok(())
        })
    };
    sql(
        "CREATE TRIGGER refuse_answers BEFORE UPDATE OF status ON asks \
         BEGIN SELECT RAISE(ABORT, 'database is locked'); END;",
    )
    .await
    .unwrap();
    let press = |update_id: i64| {
        json!({
            "update_id": update_id,
            "callback_query": {
                "id": format!("cb-{update_id}"),
                "data": format!("ask:{id}:0"),
                "message": { "message_id": 1001, "chat": { "id": CHAT } },
            },
        })
    };
    fake.push(press(1));
    let acks = fake.wait("answerCallbackQuery", 1).await;
    assert_eq!(
        acks[0]["text"],
        format!(
            "Ask {id}: the board could not record this answer; it is still open, so answer again."
        )
    );
    let open = t.ok("GET", "/v1/asks?status=open", None, None).await;
    assert_eq!(open.as_array().unwrap().len(), 1, "{open}");

    // Pressing again once the database is back answers it.
    sql("DROP TRIGGER refuse_answers;").await.unwrap();
    fake.push(press(2));
    assert_eq!(wait_for_answer(&t, id).await["answer"], "yes");
    let acks = fake.wait("answerCallbackQuery", 2).await;
    assert_eq!(acks[1]["text"], format!("Answered ask {id}: yes"));

    t.state.shutdown();
    notifier.await.unwrap();
}

/// Telegram does not resend an update, so a reply whose ask the board cannot look up asks
/// the user to send it again. The paired chat is read once, before the first poll, so
/// answers do not depend on reading it again.
#[tokio::test]
async fn a_reply_that_fails_to_read_is_reported_and_stays_answerable() {
    const PHONE: i64 = 555;
    let (fake, api_base) = fake_api().await;
    let t = T::new();
    t.register(A, None, None).await;
    t.board("factory", &[]).await;
    let notifier = spawn_telegram(t.state.clone(), unpaired(api_base))
        .unwrap()
        .unwrap();
    let code = t.state.create_telegram_pairing(false).unwrap();
    fake.handle(start(1, PHONE, "private", &format!("/start {code}")))
        .await;
    fake.wait("sendMessage", 1).await;
    let id = ask(&t, "Log in to the registry").await;
    fake.wait("sendMessage", 2).await;
    let reply = |update_id: i64| {
        json!({
            "update_id": update_id,
            "message": {
                "message_id": 80 + update_id, "chat": { "id": PHONE, "type": "private" },
                "text": "done", "reply_to_message": { "message_id": 1002, "chat": { "id": PHONE } },
            },
        })
    };
    let sql = |sql: &'static str| {
        t.state.write(move |cx| {
            cx.db.execute_batch(sql)?;
            Ok(())
        })
    };
    sql("ALTER TABLE telegram_chat RENAME TO telegram_chat_away;")
        .await
        .unwrap();

    // The ask a reply answers cannot be looked up.
    sql("ALTER TABLE asks RENAME TO asks_away;").await.unwrap();
    fake.push(reply(2));
    let sent = fake.wait("sendMessage", 3).await;
    assert_eq!(sent[2]["chat_id"], PHONE);
    assert_eq!(
        sent[2]["text"],
        "The board could not read this reply; if it answers an ask, send it again."
    );
    assert_eq!(sent[2]["reply_parameters"]["message_id"], 82);
    sql("ALTER TABLE asks_away RENAME TO asks;").await.unwrap();
    let open = t.ok("GET", "/v1/asks?status=open", None, None).await;
    assert_eq!(open.as_array().unwrap().len(), 1, "{open}");

    // Sending it again once the asks are back answers it, with the paired chat still
    // unreadable.
    fake.push(reply(3));
    assert_eq!(wait_for_answer(&t, id).await["answer"], "done");
    let sent = fake.wait("sendMessage", 4).await;
    assert_eq!(sent[3]["text"], format!("Answered ask {id}: done"));
    sql("ALTER TABLE telegram_chat_away RENAME TO telegram_chat;")
        .await
        .unwrap();

    t.state.shutdown();
    notifier.await.unwrap();
}

#[tokio::test]
async fn an_ask_created_while_a_chat_pairs_is_sent_once() {
    const PHONE: i64 = 555;
    let (fake, api_base) = fake_api().await;
    let t = T::new();
    t.register(A, None, None).await;
    t.board("factory", &[]).await;
    let notifier = spawn_telegram(t.state.clone(), unpaired(api_base))
        .unwrap()
        .unwrap();
    *fake.paired_delay.lock().unwrap() = Duration::from_millis(300);
    let code = t.state.create_telegram_pairing(false).unwrap();
    fake.push(start(1, PHONE, "private", &format!("/start {code}")));
    // The chat is paired once the notifier says so; the open asks follow after it.
    fake.wait("sendMessage", 1).await;
    ask(&t, "Mid-pairing").await;
    let sent = fake.wait("sendMessage", 2).await;
    assert!(sent[1]["text"].as_str().unwrap().contains("Mid-pairing"));
    fake.wait("getUpdates", fake.calls("getUpdates").len() + 2)
        .await;
    assert_eq!(fake.calls("sendMessage").len(), 2, "the ask is sent once");

    t.state.shutdown();
    notifier.await.unwrap();
}

#[tokio::test]
async fn a_send_claim_holds_only_for_the_current_chat() {
    use crate::ops::asks::{
        by_telegram_message, claim_telegram_send, set_telegram_message, telegram_message,
    };
    use crate::ops::telegram::redeem;

    let t = T::new();
    t.register(A, None, None).await;
    t.board("factory", &[]).await;
    let id = ask(&t, "Claimed").await;
    let other = ask(&t, "Configured").await;
    let pair = |chat: i64, replace: bool| {
        let code = t.state.create_telegram_pairing(replace).unwrap();
        t.state.write(move |cx| redeem(cx, &code, chat))
    };
    let claim = |id: i64, chat: i64, paired: bool| {
        t.state
            .write(move |cx| claim_telegram_send(cx, id, chat, paired))
    };
    assert!(pair(1, false).await.unwrap());
    assert!(claim(id, 1, true).await.unwrap());
    assert!(!claim(id, 1, true).await.unwrap(), "claimed once");

    // Pairing another chat while chat 1's send is in flight drops its claim: the message
    // is not recorded, the old chat cannot claim again, and the new one can.
    assert!(pair(2, true).await.unwrap());
    let status = t
        .state
        .write(move |cx| set_telegram_message(cx, id, 1, 500))
        .await
        .unwrap();
    assert_eq!(status, board_proto::AskStatus::Open);
    let sent = |id: i64| t.state.read(move |cx| telegram_message(cx, id));
    assert_eq!(sent(id).await.unwrap(), None);
    assert!(!claim(id, 1, true).await.unwrap(), "not the paired chat");
    assert!(claim(id, 2, true).await.unwrap());
    t.state
        .write(move |cx| set_telegram_message(cx, id, 2, 501))
        .await
        .unwrap();
    assert_eq!(sent(id).await.unwrap(), Some((2, 501)));
    // A reply finds the ask by chat and message: the same message id in another chat is
    // another message.
    let found = |chat: i64| t.state.read(move |cx| by_telegram_message(cx, chat, 501));
    assert_eq!(found(2).await.unwrap(), Some(id));
    assert_eq!(found(1).await.unwrap(), None);

    // A configured chat is not checked against the paired one.
    assert!(claim(other, 9, false).await.unwrap());
}

/// A notifier for a configured chat that checks the scheduled alerts every 20 ms, with the
/// digest off unless `configure` sets it. Events before it starts are not notified.
struct Scheduled {
    handle: tokio::task::JoinHandle<()>,
    checks: tokio::sync::watch::Receiver<u64>,
}

impl Scheduled {
    fn start(t: &T, api_base: String, configure: impl FnOnce(&mut TelegramConfig)) -> Self {
        let mut config = TelegramConfig::new(CHAT);
        config.bot_token = Some(TOKEN.to_owned());
        config.api_base = api_base;
        config.digest_at = None;
        configure(&mut config);
        let events = t.state.db().subscribe();
        let since = t
            .state
            .db()
            .read(t.state.now(), t.state.settings(), |cx| cx.max_seq())
            .unwrap();
        let (checked, checks) = tokio::sync::watch::channel(0);
        let handle = spawn_with(
            t.state.clone(),
            config,
            events,
            since,
            Duration::from_millis(20),
            Some(checked),
        )
        .unwrap()
        .expect("a token is set");
        Self { handle, checks }
    }

    /// The texts sent so far, once a whole check has run after this call, so it saw the
    /// clock as the test left it.
    async fn sent_after_check(&mut self, fake: &Fake) -> Vec<String> {
        let start = *self.checks.borrow_and_update();
        tokio::time::timeout(Duration::from_secs(10), async {
            while *self.checks.borrow_and_update() < start + 2 {
                self.checks.changed().await.unwrap();
            }
        })
        .await
        .expect("the notifier finished no check");
        texts(fake)
    }
}

impl Drop for Scheduled {
    fn drop(&mut self) {
        self.handle.abort();
    }
}

fn texts(fake: &Fake) -> Vec<String> {
    fake.calls("sendMessage")
        .iter()
        .map(|m| m["text"].as_str().unwrap().to_owned())
        .collect()
}

fn stuck_after() -> TimeDelta {
    TimeDelta::seconds(i64::try_from(TelegramConfig::default().stuck_after_secs).unwrap())
}

#[tokio::test]
async fn a_quiet_task_is_reported_stuck_once_until_it_changes() {
    let (fake, api_base) = fake_api().await;
    let t = T::with(|c| c.public_url = Some("https://board.example".to_owned()));
    t.register(A, None, None).await;
    t.board("factory", &[]).await;
    let id = t.task(A, "factory", "Ship the parser").await;
    assert!(t.claim(A, &id).await.0.is_success());
    let mut notifier = Scheduled::start(&t, api_base, |_| {});

    // Just under the threshold: nothing.
    t.advance(stuck_after() - TimeDelta::minutes(1));
    assert!(notifier.sent_after_check(&fake).await.is_empty());

    t.advance(TimeDelta::minutes(2));
    let sent = fake.wait("sendMessage", 1).await;
    assert_eq!(sent[0]["chat_id"], CHAT);
    let text = sent[0]["text"].as_str().unwrap();
    assert!(
        text.starts_with(&format!(
            "Stuck: 1 task with no update for 4 h 0 min or more.\n\n\
             {id} doing, quiet for 4 h 1 min (owner t3:"
        )),
        "{text}"
    );
    assert!(
        text.contains("): Ship the parser\nLast: task_claimed by "),
        "{text}"
    );
    assert!(
        text.ends_with(&format!("https://board.example/tasks/{id}")),
        "{text}"
    );
    // Still quiet: no repeat.
    t.advance(stuck_after());
    assert_eq!(notifier.sent_after_check(&fake).await.len(), 1);

    // A note is a change: the task is reported again once it goes quiet again.
    t.ok(
        "POST",
        &format!("/v1/tasks/{id}/notes"),
        Some(A),
        Some(json!({ "agent": A, "kind": "note", "text": "note: still parsing" })),
    )
    .await;
    t.advance(stuck_after() - TimeDelta::minutes(1));
    assert_eq!(notifier.sent_after_check(&fake).await.len(), 1);
    t.advance(TimeDelta::minutes(2));
    let sent = fake.wait("sendMessage", 2).await;
    let text = sent[1]["text"].as_str().unwrap();
    assert!(text.contains("Last: note_added by "), "{text}");

    // Finished: never again.
    assert!(t.done(A, &id, super::check(0)).await.0.is_success());
    t.advance(stuck_after() * 3);
    assert_eq!(notifier.sent_after_check(&fake).await.len(), 2);
}

#[tokio::test]
async fn quiet_tasks_share_one_message_and_a_failed_send_is_retried() {
    let (fake, api_base) = fake_api().await;
    let t = T::new();
    t.register(A, None, None).await;
    t.board("factory", &[]).await;
    t.board("old", &[]).await;
    let doing = t.task(A, "factory", "Ship the parser").await;
    let review = t.task(A, "factory", "Review the parser").await;
    let closed = t.task(A, "old", "On a closed board").await;
    let open = t.task(A, "factory", "Not started").await;
    t.exec(&format!(
        "UPDATE tasks SET status = 'doing', owner = '{A}' WHERE id IN ('{doing}', '{closed}');
         UPDATE tasks SET status = 'review', owner = '{A}' WHERE id = '{review}';
         UPDATE boards SET status = 'closed' WHERE slug = 'old';"
    ));
    *fake.fail_sends.lock().unwrap() = 1;
    let mut notifier = Scheduled::start(&t, api_base, |_| {});

    t.advance(stuck_after() + TimeDelta::minutes(1));
    // The first send is refused; nothing was recorded, so the next check sends it.
    let sent = fake.wait("sendMessage", 1).await;
    assert_eq!(*fake.fail_sends.lock().unwrap(), 0);
    let text = sent[0]["text"].as_str().unwrap();
    assert!(text.starts_with("Stuck: 2 tasks with no update"), "{text}");
    assert!(
        text.contains(&format!("\n{doing} doing, quiet for ")),
        "{text}"
    );
    assert!(
        text.contains(&format!("\n{review} review, quiet for ")),
        "{text}"
    );
    for id in [&closed, &open] {
        assert!(!text.contains(id.as_str()), "{id}: {text}");
    }
    assert_eq!(notifier.sent_after_check(&fake).await.len(), 1);
}

#[tokio::test]
async fn a_long_stuck_list_continues_in_the_next_message() {
    let (fake, api_base) = fake_api().await;
    let t = T::new();
    t.register(A, None, None).await;
    t.board("factory", &[]).await;
    for _ in 0..24 {
        t.task(A, "factory", "Long").await;
    }
    let long = "x".repeat(130);
    t.exec(&format!(
        "UPDATE tasks SET status = 'doing', title = '{long}' WHERE board = 'factory'"
    ));
    let mut notifier = Scheduled::start(&t, api_base, |_| {});

    t.advance(stuck_after() + TimeDelta::minutes(1));
    let sent = fake.wait("sendMessage", 2).await;
    let listed = |text: &str| {
        text.lines()
            .filter(|l| l.starts_with("factory-"))
            .map(|l| l.split(' ').next().unwrap().to_owned())
            .collect::<Vec<_>>()
    };
    let first = sent[0]["text"].as_str().unwrap();
    assert!(first.starts_with("Stuck: 24 tasks "), "{first}");
    assert!(first.chars().count() <= 4096, "{first}");
    let shown = listed(first);
    assert!(!shown.is_empty() && shown.len() < 24, "{first}");
    assert!(
        first.ends_with(&format!(
            "… and {} more in the next message.",
            24 - shown.len()
        )),
        "{first}"
    );
    // The rest follow at the next check; each task is listed once.
    let second = sent[1]["text"].as_str().unwrap();
    assert!(
        second.starts_with(&format!("Stuck: {} tasks ", 24 - shown.len())),
        "{second}"
    );
    let mut all: Vec<_> = shown.into_iter().chain(listed(second)).collect();
    all.sort();
    all.dedup();
    assert_eq!(all.len(), 24);
    assert_eq!(notifier.sent_after_check(&fake).await.len(), 2);
}

/// Marks `agent` stopped by a usage limit, as its hook does, until `until` (or until
/// further notice).
async fn pause(t: &T, agent: &str, until: Option<chrono::DateTime<chrono::Utc>>) {
    t.ok(
        "POST",
        &format!("/v1/agents/{agent}/state"),
        Some(agent),
        Some(json!({ "state": "paused", "paused_until": until })),
    )
    .await;
}

/// Marks `agent` ended, as the hook does when T3 closes its idle session.
async fn end(t: &T, agent: &str) {
    t.ok(
        "POST",
        &format!("/v1/agents/{agent}/state"),
        Some(agent),
        Some(json!({ "state": "ended" })),
    )
    .await;
}

/// The stuck alerts among `texts`.
fn stuck_only(texts: Vec<String>) -> Vec<String> {
    texts
        .into_iter()
        .filter(|text| text.starts_with("Stuck:"))
        .collect()
}

#[tokio::test]
async fn finished_and_paused_tasks_are_not_reported() {
    let (fake, api_base) = fake_api().await;
    let t = T::new();
    t.register(A, None, None).await;
    t.board("factory", &[]).await;
    let done = t.task(A, "factory", "Finish quickly").await;
    assert!(t.claim(A, &done).await.0.is_success());
    let paused = t.task(A, "factory", "Wait for the reset").await;
    let mut notifier = Scheduled::start(&t, api_base, |_| {});

    // Done before the threshold, and the done event itself: no message.
    assert!(t.done(A, &done, super::check(0)).await.0.is_success());
    assert!(t.claim(A, &paused).await.0.is_success());
    // The owner stops on a usage limit, which has its own message; T3 closes its idle
    // session meanwhile.
    let reset = t.state.now() + stuck_after() * 3;
    pause(&t, A, Some(reset)).await;
    t.advance(TimeDelta::minutes(30));
    end(&t, A).await;
    t.advance(stuck_after() * 2);
    assert_eq!(
        stuck_only(notifier.sent_after_check(&fake).await),
        Vec::<String>::new()
    );
    // Reset less than a quiet period ago: T3 has just resumed it.
    t.advance(stuck_after() * 3 / 2);
    assert_eq!(
        stuck_only(notifier.sent_after_check(&fake).await),
        Vec::<String>::new()
    );
    // Quiet for a whole period after the reset: reported; the done task never is.
    t.advance(stuck_after());
    let texts = stuck_only(notifier.sent_after_check(&fake).await);
    assert_eq!(texts.len(), 1, "{texts:?}");
    assert!(texts[0].contains(&format!("\n{paused} doing")), "{texts:?}");
    assert!(!texts[0].contains(done.as_str()), "{texts:?}");
    assert_eq!(stuck_only(notifier.sent_after_check(&fake).await), texts);
}

#[tokio::test]
async fn an_owner_resumed_before_the_reset_restarts_the_quiet_time_then() {
    let (fake, api_base) = fake_api().await;
    let t = T::new();
    t.register(A, None, None).await;
    t.board("factory", &[]).await;
    let task = t.task(A, "factory", "Wait for the reset").await;
    assert!(t.claim(A, &task).await.0.is_success());
    let mut notifier = Scheduled::start(&t, api_base, |_| {});

    // A weekly limit, days away; the user resumes the owner on another account at once.
    pause(&t, A, Some(t.state.now() + TimeDelta::days(3))).await;
    t.advance(TimeDelta::minutes(1));
    t.ok(
        "POST",
        &format!("/v1/agents/{A}/state"),
        Some(A),
        Some(json!({ "state": "running" })),
    )
    .await;
    t.advance(stuck_after() / 2);
    assert_eq!(
        stuck_only(notifier.sent_after_check(&fake).await),
        Vec::<String>::new()
    );
    // A whole quiet period after the resume, not the reset: reported.
    t.advance(stuck_after());
    let texts = stuck_only(notifier.sent_after_check(&fake).await);
    assert_eq!(texts.len(), 1, "{texts:?}");
    assert!(texts[0].contains(&format!("\n{task} doing")), "{texts:?}");
}

#[tokio::test]
async fn a_coordinator_paused_until_further_notice_holds_back_its_tasks() {
    const W: &str = "t3:worker";
    let (fake, api_base) = fake_api().await;
    let t = T::new();
    t.register(A, None, None).await;
    t.register(W, None, None).await;
    t.board("factory", &[]).await;
    t.set_parallel_tasks("factory", 2).await;
    let coordinator = t.task(A, "factory", "Coordinate").await;
    assert!(t.claim(A, &coordinator).await.0.is_success());
    let worker = t.task(A, "factory", "Build it").await;
    assert!(t.claim(W, &worker).await.0.is_success());
    // With no reset time only the user resumes them: a coordinator's pause is reported and
    // holds its task back; a worker's is not reported, so its task is.
    t.exec(&format!(
        "UPDATE agents SET role = 'coordinator' WHERE id = '{A}'"
    ));
    pause(&t, A, None).await;
    pause(&t, W, None).await;
    let mut notifier = Scheduled::start(&t, api_base, |_| {});

    t.advance(stuck_after() * 2);
    let texts = stuck_only(notifier.sent_after_check(&fake).await);
    assert_eq!(texts.len(), 1, "{texts:?}");
    assert!(texts[0].starts_with("Stuck: 1 task "), "{texts:?}");
    assert!(texts[0].contains(&format!("\n{worker} doing")), "{texts:?}");
    assert_eq!(stuck_only(notifier.sent_after_check(&fake).await), texts);
}

#[tokio::test]
async fn a_usage_limit_is_reported_once_per_reset() {
    const W: &str = "t3:worker";
    let (fake, api_base) = fake_api().await;
    let t = T::new();
    t.register(A, None, None).await;
    t.register(W, None, None).await;
    t.board("factory", &[A]).await;
    t.exec(&format!(
        "UPDATE agents SET role = 'coordinator' WHERE id = '{A}'"
    ));
    let tokyo = chrono::FixedOffset::east_opt(9 * 3600).unwrap();
    let _notifier = Scheduled::start(&t, api_base, |c| {
        c.stuck_after_secs = 0;
        c.utc_offset = tokyo;
    });
    let reset = t.state.now() + TimeDelta::hours(9);

    // A report that fails to send is made by the next pause on the limit.
    *fake.fail_sends.lock().unwrap() = 1;
    pause(&t, A, Some(reset)).await;
    pause(&t, A, Some(reset)).await;
    let sent = fake.wait("sendMessage", 1).await;
    assert_eq!(*fake.fail_sends.lock().unwrap(), 0);
    let first = sent[0]["text"].as_str().unwrap();
    let local = reset
        .with_timezone(&tokyo)
        .format("%Y-%m-%d %H:%M +09:00")
        .to_string();
    assert!(first.starts_with("Usage limit: Coordinator "), "{first}");
    assert!(
        first.contains(&format!(" is paused until {local}. Other agents")),
        "{first}"
    );

    // While the limit holds: its session ends, a wake resumes it and it stops again, and a
    // worker stops on the same limit. None of it is reported again.
    for _ in 0..3 {
        t.advance(TimeDelta::minutes(30));
        end(&t, A).await;
        t.register(A, None, None).await;
        pause(&t, A, Some(reset)).await;
    }
    pause(&t, W, Some(reset)).await;
    // Another limit, with its own reset, is reported, for a worker too.
    pause(&t, W, Some(reset + TimeDelta::hours(1))).await;
    let sent = fake.wait("sendMessage", 2).await;
    let second = sent[1]["text"].as_str().unwrap();
    assert!(second.starts_with("Usage limit: Agent "), "{second}");
    // A coordinator paused until further notice is reported each time; a worker is not.
    pause(&t, W, None).await;
    // (Registering again made it a worker: no board names it coordinator.)
    t.exec(&format!(
        "UPDATE agents SET role = 'coordinator' WHERE id = '{A}'"
    ));
    pause(&t, A, None).await;
    pause(&t, A, None).await;
    let sent = fake.wait("sendMessage", 4).await;
    for message in &sent[2..] {
        let text = message["text"].as_str().unwrap();
        assert!(
            text.starts_with("Coordinator ") && text.ends_with(" is paused until further notice."),
            "{text}"
        );
    }
    // Events are notified in order, so nothing earlier is still on its way.
    assert_eq!(texts(&fake).len(), 4, "{:?}", texts(&fake));
}

fn stalled_after() -> TimeDelta {
    TimeDelta::seconds(i64::try_from(TelegramConfig::default().stalled_after_secs).unwrap())
}

/// Switches autopilot on for `board`, with `A` holding its coordinator lease.
fn autopilot(t: &T, board: &str) {
    let expires = (t.state.now() + TimeDelta::days(365)).timestamp_millis();
    t.exec(&format!(
        "UPDATE boards SET autopilot = 1, coordinator = '{A}', \
         coordinator_expires_at = {expires} WHERE slug = '{board}'"
    ));
}

/// One check of the stalled boards, without sending: the boards due an alert.
async fn stalled_now(t: &T) -> Vec<String> {
    let quiet_ms = stalled_after().num_milliseconds();
    t.state
        .write(move |cx| crate::ops::telegram::stalled(cx, quiet_ms))
        .await
        .unwrap()
        .into_iter()
        .map(|b| b.board)
        .collect()
}

#[tokio::test]
async fn a_stalled_autopilot_board_is_reported_once_until_a_claim() {
    let (fake, api_base) = fake_api().await;
    let t = T::with(|c| c.public_url = Some("https://board.example".to_owned()));
    t.register(A, None, None).await;
    t.board("factory", &[]).await;
    autopilot(&t, "factory");
    let first = t
        .task_with(
            A,
            json!({ "board": "factory", "title": "Ready work", "auto": true }),
        )
        .await;
    let mut notifier = Scheduled::start(&t, api_base, |c| c.stuck_after_secs = 0);
    // The first check sees the board stalled; the clock starts there.
    assert!(notifier.sent_after_check(&fake).await.is_empty());

    // Just under the threshold: nothing.
    t.advance(stalled_after() - TimeDelta::minutes(1));
    assert!(notifier.sent_after_check(&fake).await.is_empty());

    t.advance(TimeDelta::minutes(2));
    let sent = fake.wait("sendMessage", 1).await;
    assert_eq!(sent[0]["chat_id"], CHAT);
    let text = sent[0]["text"].as_str().unwrap();
    assert!(
        text.starts_with(
            "Stalled: 1 autopilot board with ready work and nothing claimed for 2 h 0 min or \
             more.\n\nfactory: 1 ready auto task, no task in doing, stalled for 2 h 1 min \
             (since "
        ),
        "{text}"
    );
    assert!(text.contains(").\nCoordinator t3:"), "{text}");
    assert!(text.contains(", last seen "), "{text}");
    assert!(
        text.ends_with("https://board.example/boards/factory"),
        "{text}"
    );
    // Still stalled: no repeat.
    t.advance(stalled_after() * 2);
    assert_eq!(notifier.sent_after_check(&fake).await.len(), 1);

    // A claim ends it; work in doing never stalls, however long it takes.
    assert!(t.claim(A, &first).await.0.is_success());
    let second = t
        .task_with(
            A,
            json!({ "board": "factory", "title": "More work", "auto": true }),
        )
        .await;
    t.advance(stalled_after() * 3);
    assert_eq!(notifier.sent_after_check(&fake).await.len(), 1);

    // Once the work is done and the rest sits unclaimed again, it is reported again.
    assert!(t.done(A, &first, super::check(0)).await.0.is_success());
    assert_eq!(notifier.sent_after_check(&fake).await.len(), 1);
    t.advance(stalled_after() - TimeDelta::minutes(1));
    assert_eq!(notifier.sent_after_check(&fake).await.len(), 1);
    t.advance(TimeDelta::minutes(2));
    let sent = fake.wait("sendMessage", 2).await;
    let text = sent[1]["text"].as_str().unwrap();
    assert!(text.contains("\nfactory: 1 ready auto task,"), "{text}");
    assert!(
        !text.contains(&second),
        "tasks are counted, not listed: {text}"
    );
}

#[tokio::test]
async fn a_board_stalls_from_when_its_work_became_claimable() {
    let (fake, api_base) = fake_api().await;
    let t = T::new();
    t.register(A, None, None).await;
    // Ready auto work, but no autopilot yet.
    t.board("manual", &[]).await;
    t.task_with(
        A,
        json!({ "board": "manual", "title": "Ready", "auto": true }),
    )
    .await;
    // Autopilot, but only work that waits on the user.
    t.board("waits", &[]).await;
    autopilot(&t, "waits");
    t.task_with(
        A,
        json!({ "board": "waits", "title": "Decide", "auto": false }),
    )
    .await;
    // Autopilot and ready auto work, but a task in doing.
    t.board("busy", &[]).await;
    autopilot(&t, "busy");
    let doing = t.task(A, "busy", "In progress").await;
    assert!(t.claim(A, &doing).await.0.is_success());
    t.task_with(A, json!({ "board": "busy", "title": "Next", "auto": true }))
        .await;
    // Autopilot and an empty board.
    t.board("fresh", &[]).await;
    autopilot(&t, "fresh");
    let mut notifier = Scheduled::start(&t, api_base, |c| c.stuck_after_secs = 0);

    t.advance(stalled_after() * 3);
    assert!(notifier.sent_after_check(&fake).await.is_empty());

    // Work that just became claimable is the coordinator's to claim first, however long
    // the board was quiet or the work waited: a new task, and old work on a board that
    // just switched autopilot on.
    t.task_with(A, json!({ "board": "fresh", "title": "New", "auto": true }))
        .await;
    autopilot(&t, "manual");
    assert!(notifier.sent_after_check(&fake).await.is_empty());
    t.advance(stalled_after() - TimeDelta::minutes(1));
    assert!(notifier.sent_after_check(&fake).await.is_empty());
    t.advance(TimeDelta::minutes(2));
    let sent = fake.wait("sendMessage", 1).await;
    let text = sent[0]["text"].as_str().unwrap();
    assert!(text.starts_with("Stalled: 2 autopilot boards "), "{text}");
    assert!(text.contains("\nfresh: 1 ready auto task,"), "{text}");
    assert!(text.contains("\nmanual: 1 ready auto task,"), "{text}");
}

#[tokio::test]
async fn a_move_through_doing_between_checks_restarts_the_clock() {
    let t = T::new();
    t.register(A, None, None).await;
    t.board("factory", &[]).await;
    autopilot(&t, "factory");
    let id = t
        .task_with(
            A,
            json!({ "board": "factory", "title": "Ready", "auto": true }),
        )
        .await;
    assert!(stalled_now(&t).await.is_empty());

    // Into doing (here without an event) and out by a status change, both between two
    // checks.
    t.advance(stalled_after() - TimeDelta::minutes(1));
    t.exec(&format!(
        "UPDATE tasks SET status = 'doing', owner = '{A}' WHERE id = '{id}'"
    ));
    let (s, v) = t.patch(A, &id, json!({ "status": "open" })).await;
    assert!(s.is_success(), "{v}");
    t.advance(TimeDelta::minutes(2));
    assert!(stalled_now(&t).await.is_empty());
    // A claim and a release do the same.
    t.advance(stalled_after() - TimeDelta::minutes(1));
    assert!(t.claim(A, &id).await.0.is_success());
    t.ok(
        "POST",
        &format!("/v1/tasks/{id}/release"),
        Some(A),
        Some(json!({ "agent": A })),
    )
    .await;
    t.advance(TimeDelta::minutes(2));
    assert!(stalled_now(&t).await.is_empty());
    t.advance(stalled_after());
    assert_eq!(stalled_now(&t).await, ["factory"]);
}

#[tokio::test]
async fn a_board_the_usage_stops_does_not_stall() {
    let t = T::new();
    t.register(A, None, None).await;
    t.board("factory", &[]).await;
    t.ok(
        "PATCH",
        "/v1/boards/factory",
        None,
        Some(json!({ "usage_stop_at": 90 })),
    )
    .await;
    autopilot(&t, "factory");
    t.task_with(
        A,
        json!({ "board": "factory", "title": "Ready", "auto": true }),
    )
    .await;
    // Over the board's stop at 90%: the coordinator is woken when it eases.
    let report = |t: &T, percent: f64| {
        let now = t.state.now();
        Some(json!({
            "seven_day": { "percent": percent, "resets_at": now + TimeDelta::days(3) },
            "read_at": now,
        }))
    };
    t.ok("PUT", "/v1/usage", None, report(&t, 95.0)).await;
    assert!(stalled_now(&t).await.is_empty());
    t.advance(stalled_after() * 2);
    t.ok("PUT", "/v1/usage", None, report(&t, 95.0)).await;
    assert!(stalled_now(&t).await.is_empty());

    // It eases: the clock starts then.
    t.advance(TimeDelta::minutes(1));
    t.ok("PUT", "/v1/usage", None, report(&t, 40.0)).await;
    assert!(stalled_now(&t).await.is_empty());
    t.advance(stalled_after() + TimeDelta::minutes(1));
    assert_eq!(stalled_now(&t).await, ["factory"]);
}

#[tokio::test]
async fn a_paused_or_absent_coordinator_decides_whether_a_board_stalls() {
    let t = T::new();
    t.register(A, None, None).await;
    t.board("factory", &[]).await;
    autopilot(&t, "factory");
    t.task_with(
        A,
        json!({ "board": "factory", "title": "Ready", "auto": true }),
    )
    .await;
    // The coordinator stops on a usage limit until further notice: its pause has its own
    // message, so the board does not stall.
    t.exec(&format!(
        "UPDATE agents SET role = 'coordinator', state = 'paused', paused_until = NULL \
         WHERE id = '{A}'"
    ));
    assert!(stalled_now(&t).await.is_empty());
    t.advance(stalled_after() * 2);
    assert!(stalled_now(&t).await.is_empty());

    // Its lease runs out: no coordinator holds the board, so the clock starts.
    let expired = t.state.now().timestamp_millis();
    t.exec(&format!(
        "UPDATE boards SET coordinator_expires_at = {expired} WHERE slug = 'factory'"
    ));
    assert!(stalled_now(&t).await.is_empty());
    t.advance(stalled_after() + TimeDelta::minutes(1));
    let quiet_ms = stalled_after().num_milliseconds();
    let due = t
        .state
        .write(move |cx| crate::ops::telegram::stalled(cx, quiet_ms))
        .await
        .unwrap();
    assert_eq!(due.len(), 1);
    assert_eq!(due[0].coordinator, None);
}

#[tokio::test]
async fn a_coordinator_ended_during_a_limit_holds_its_board_until_the_reset() {
    let t = T::new();
    t.register(A, None, None).await;
    t.board("factory", &[]).await;
    t.task_with(
        A,
        json!({ "board": "factory", "title": "Ready", "auto": true }),
    )
    .await;
    // T3 closed its session while it waited for the reset, and the daemon named it
    // coordinator again: it keeps the reset, so the board does not stall before it.
    let reset = t.state.now() + stalled_after() * 2;
    pause(&t, A, Some(reset)).await;
    end(&t, A).await;
    autopilot(&t, "factory");
    assert!(stalled_now(&t).await.is_empty());
    t.advance(stalled_after() * 3 / 2);
    assert!(stalled_now(&t).await.is_empty());

    // From the reset on, the clock runs.
    t.advance(stalled_after());
    assert!(stalled_now(&t).await.is_empty());
    t.advance(stalled_after() + TimeDelta::minutes(1));
    assert_eq!(stalled_now(&t).await, ["factory"]);
}

#[tokio::test]
async fn an_ended_coordinator_without_a_limit_does_not_suppress_stalled() {
    let t = T::new();
    t.register(A, None, None).await;
    t.board("factory", &[]).await;
    t.task_with(
        A,
        json!({ "board": "factory", "title": "Ready", "auto": true }),
    )
    .await;
    // T3 closed an idle coordinator session while not paused on a usage limit
    // (state = 'ended', paused_until IS NULL), while the coordinator lease stays live.
    end(&t, A).await;
    autopilot(&t, "factory");

    // First check records the start of the stall; after quiet_ms, the board is due and
    // still reports the ended coordinator holding the live lease.
    assert!(stalled_now(&t).await.is_empty());
    t.advance(stalled_after() + TimeDelta::minutes(1));
    let quiet_ms = stalled_after().num_milliseconds();
    let due = t
        .state
        .write(move |cx| crate::ops::telegram::stalled(cx, quiet_ms))
        .await
        .unwrap();
    assert_eq!(
        due.len(),
        1,
        "ended coordinator with NULL paused_until must stall"
    );
    assert_eq!(due[0].board, "factory");
    assert_eq!(due[0].ready, 1);
    let (_, state, _) = due[0]
        .coordinator
        .as_ref()
        .expect("live coordinator lease should be reported");
    assert_eq!(state, "ended");
}

#[tokio::test]
async fn stalled_alert_skips_board_held_by_antigravity_usage_bucket() {
    let t = T::new();
    t.register(A, None, None).await;
    t.board("factory", &[]).await;
    autopilot(&t, "factory");
    t.task_with(
        A,
        json!({ "board": "factory", "title": "Ready", "auto": true }),
    )
    .await;
    let (s, v) = t
        .as_user(
            "PUT",
            "/v1/usage/antigravity/default/reserve",
            Some(json!({ "reserve": 5.0 })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{v}");
    let now = t.state.now();
    let reset = now + TimeDelta::days(6);
    // Anchor at 0%, then breach soft daily pace line (95/6 = 15.83%) on antigravity/default.
    t.ok(
        "PUT",
        "/v1/usage/antigravity/default",
        None,
        Some(json!({
            "seven_day": { "percent": 0.0, "resets_at": reset.to_rfc3339() },
            "read_at": now.to_rfc3339(),
        })),
    )
    .await;
    t.advance(TimeDelta::minutes(1));
    t.ok(
        "PUT",
        "/v1/usage/antigravity/default",
        None,
        Some(json!({
            "seven_day": { "percent": 25.0, "resets_at": reset.to_rfc3339() },
            "read_at": t.state.now().to_rfc3339(),
        })),
    )
    .await;

    // Board is held by antigravity/default (even with no anthropic/default reading): never stalled.
    assert!(stalled_now(&t).await.is_empty());
    t.advance(stalled_after() + TimeDelta::minutes(5));
    // Still within the same pace day (measured 25% >= 15.83% holds monotonically even when stale).
    assert!(stalled_now(&t).await.is_empty());

    // When a second bucket exists and is NOT held (even if also stale), a single stale held
    // bucket must not suppress stalled alerts via `.any(...)`.
    let now2 = t.state.now();
    t.ok(
        "PUT",
        "/v1/usage",
        None,
        Some(json!({
            "seven_day": { "percent": 5.0, "resets_at": (now2 + TimeDelta::days(5)).to_rfc3339() },
            "read_at": now2.to_rfc3339(),
        })),
    )
    .await;
    // Advance past freshness (35m) so both buckets are stale: anthropic is unheld while
    // antigravity still holds monotonically. Stalled clock must now start and fire!
    t.advance(TimeDelta::minutes(35));
    assert!(stalled_now(&t).await.is_empty());
    t.advance(stalled_after() + TimeDelta::minutes(1));
    assert_eq!(stalled_now(&t).await, ["factory"]);
}

#[tokio::test]
async fn a_new_chat_gets_the_stalled_alert_and_a_long_list_continues() {
    let (fake, api_base) = fake_api().await;
    let t = T::new();
    t.register(A, None, None).await;
    let slug = |n: usize| format!("{}-{n:02}", "s".repeat(36));
    for n in 0..30 {
        t.board(&slug(n), &[]).await;
        autopilot(&t, &slug(n));
        t.task_with(
            A,
            json!({ "board": slug(n), "title": "Ready", "auto": true }),
        )
        .await;
    }
    let mut notifier = Scheduled::start(&t, api_base, |c| c.stuck_after_secs = 0);
    assert!(notifier.sent_after_check(&fake).await.is_empty());

    t.advance(stalled_after() + TimeDelta::minutes(1));
    let sent = fake.wait("sendMessage", 2).await;
    let listed = |text: &str| {
        text.lines()
            .filter(|l| l.starts_with("ssss"))
            .map(|l| l.split(':').next().unwrap().to_owned())
            .collect::<Vec<_>>()
    };
    let first = sent[0]["text"].as_str().unwrap();
    assert!(
        first.starts_with("Stalled: 30 autopilot boards "),
        "{first}"
    );
    assert!(first.chars().count() <= 4096, "{first}");
    let shown = listed(first);
    assert!(!shown.is_empty() && shown.len() < 30, "{first}");
    assert!(
        first.ends_with(&format!(
            "… and {} more in the next message.",
            30 - shown.len()
        )),
        "{first}"
    );
    let mut all: Vec<_> = shown
        .into_iter()
        .chain(listed(sent[1]["text"].as_str().unwrap()))
        .collect();
    all.sort();
    all.dedup();
    assert_eq!(all.len(), 30);
    assert_eq!(notifier.sent_after_check(&fake).await.len(), 2);

    // A new chat is paired: it gets the alert too, without waiting the threshold again.
    let code = t
        .state
        .write(|cx| crate::ops::telegram::create_code(cx, true))
        .await
        .unwrap();
    assert!(
        t.state
            .write(move |cx| crate::ops::telegram::redeem(cx, &code, 7))
            .await
            .unwrap()
    );
    assert_eq!(stalled_now(&t).await.len(), 30);
}

#[tokio::test]
async fn the_digest_goes_out_once_a_day_at_the_set_time() {
    let (fake, api_base) = fake_api().await;
    let t = T::with(|c| c.public_url = Some("https://board.example".to_owned()));
    t.register(A, None, None).await;
    t.board("factory", &[]).await;
    t.board("zeta", &[]).await;
    let asked = t.task(A, "factory", "Pick a licence").await;
    let ask = t
        .ok(
            "POST",
            "/v1/asks",
            Some(A),
            Some(json!({
                "agent": A, "board": "factory", "task": asked, "kind": "decision",
                "question": "MIT or Apache?\nDetails follow.", "options": ["MIT", "Apache"],
            })),
        )
        .await["id"]
        .as_i64()
        .unwrap();
    let waits = t
        .task_with(
            A,
            json!({ "board": "factory", "title": "Sign the form", "auto": false }),
        )
        .await;
    let proposal = t
        .task_with(
            A,
            json!({ "board": "factory", "title": "Cache builds", "auto": false,
                    "body": "Proposal: cache the builds." }),
        )
        .await;
    let ready = t
        .task_with(
            A,
            json!({ "board": "factory", "title": "Ordinary work", "auto": true }),
        )
        .await;
    let blocked = t.task(A, "zeta", "Renew the domain").await;
    let (s, v) = t
        .patch(
            A,
            &blocked,
            json!({ "status": "blocked", "blocked_reason": "waits on the registrar" }),
        )
        .await;
    assert!(s.is_success(), "{v}");
    let zeta_ask = t
        .ok(
            "POST",
            "/v1/asks",
            Some(A),
            Some(json!({
                "agent": A, "board": "zeta", "kind": "action",
                "question": "Log in to the registrar.",
            })),
        )
        .await["id"]
        .as_i64()
        .unwrap();

    // 12:00 UTC is 14:00 at +02:00; the digest is set for 15:00 there.
    let mut notifier = Scheduled::start(&t, api_base, |c| {
        c.digest_at = chrono::NaiveTime::from_hms_opt(15, 0, 0);
        c.utc_offset = "+02:00".parse().unwrap();
    });
    assert!(notifier.sent_after_check(&fake).await.is_empty());

    t.advance(TimeDelta::hours(1));
    let sent = fake.wait("sendMessage", 1).await;
    let text = sent[0]["text"].as_str().unwrap();
    assert!(
        text.starts_with("Needs you, 2026-11-06: 2 open asks."),
        "{text}"
    );
    let factory = text.find("\nfactory\n").expect(text);
    let zeta = text.find("\nzeta\n").expect(text);
    assert!(factory < zeta, "{text}");
    assert!(
        text.contains(&format!("· ask {ask}: MIT or Apache?\n")),
        "{text}"
    );
    assert!(
        text.contains(&format!("· ask {zeta_ask}: Log in to the registrar.\n")),
        "{text}"
    );
    // Only asks wait on the user: a task is never listed, not even blocked or non-auto ones.
    for id in [&asked, &waits, &proposal, &ready, &blocked] {
        assert!(!text.contains(&format!("· {id} ")), "{id}: {text}");
    }
    assert!(text.ends_with("https://board.example/asks"), "{text}");
    // Once a day.
    t.advance(TimeDelta::hours(8));
    assert_eq!(notifier.sent_after_check(&fake).await.len(), 1);
    // The next local day, at 15:00 again.
    t.advance(TimeDelta::hours(14));
    assert_eq!(notifier.sent_after_check(&fake).await.len(), 1);
    t.advance(TimeDelta::hours(2));
    let sent = fake.wait("sendMessage", 2).await;
    assert!(
        sent[1]["text"]
            .as_str()
            .unwrap()
            .starts_with("Needs you, 2026-11-07:"),
        "{}",
        sent[1]["text"]
    );
}

#[tokio::test]
async fn an_empty_digest_is_skipped() {
    let (fake, api_base) = fake_api().await;
    let t = T::new();
    t.register(A, None, None).await;
    t.board("factory", &[]).await;
    t.task_with(
        A,
        json!({ "board": "factory", "title": "Ordinary work", "auto": true }),
    )
    .await;
    // Tasks without an ask do not wait on the user, so they send nothing either.
    t.task_with(
        A,
        json!({ "board": "factory", "title": "Sign the form", "auto": false }),
    )
    .await;
    let blocked = t.task(A, "factory", "Renew the domain").await;
    let (s, v) = t
        .patch(
            A,
            &blocked,
            json!({ "status": "blocked", "blocked_reason": "waits on the registrar" }),
        )
        .await;
    assert!(s.is_success(), "{v}");
    let mut notifier = Scheduled::start(&t, api_base, |c| {
        c.digest_at = chrono::NaiveTime::from_hms_opt(9, 0, 0);
    });
    t.advance(TimeDelta::days(1));
    assert_eq!(notifier.sent_after_check(&fake).await, Vec::<String>::new());
}

#[tokio::test]
async fn a_long_digest_counts_the_items_it_leaves_out() {
    let (fake, api_base) = fake_api().await;
    let t = T::new();
    t.register(A, None, None).await;
    let long = "x".repeat(130);
    for board in ["factory", "zeta"] {
        t.board(board, &[]).await;
        for _ in 0..20 {
            t.ok(
                "POST",
                "/v1/asks",
                Some(A),
                Some(json!({
                    "agent": A, "board": board, "kind": "action", "question": long,
                })),
            )
            .await;
        }
    }
    let mut notifier = Scheduled::start(&t, api_base, |c| {
        c.digest_at = chrono::NaiveTime::from_hms_opt(9, 0, 0);
    });
    t.advance(TimeDelta::days(1));
    let sent = notifier.sent_after_check(&fake).await;
    assert_eq!(sent.len(), 1, "{sent:?}");
    let text = &sent[0];
    assert!(text.chars().count() <= 4096, "{text}");
    let shown = text.lines().filter(|l| l.starts_with("· ")).count();
    assert!(shown > 0 && shown < 40, "{text}");
    // Board headings are not items.
    assert!(
        text.ends_with(&format!("… and {} more.", 40 - shown)),
        "{text}"
    );
}

#[tokio::test]
async fn a_digest_due_just_before_midnight_still_goes_out_after_it() {
    let (fake, api_base) = fake_api().await;
    let t = T::new();
    t.register(A, None, None).await;
    t.board("factory", &[]).await;
    ask(&t, "Sign the form").await;
    // The clock starts at 12:00 UTC on 2026-11-06; the digest is due at 23:59.
    let mut notifier = Scheduled::start(&t, api_base, |c| {
        c.digest_at = chrono::NaiveTime::from_hms_opt(23, 59, 0);
    });
    assert!(notifier.sent_after_check(&fake).await.is_empty());
    // The first check after 23:59 runs at 00:00:30 on the next day.
    t.advance(TimeDelta::hours(12) + TimeDelta::seconds(30));
    let sent = fake.wait("sendMessage", 1).await;
    let text = sent[0]["text"].as_str().unwrap();
    assert!(text.starts_with("Needs you, 2026-11-06: "), "{text}");
    // Once only, and not again before the next 23:59.
    t.advance(TimeDelta::hours(2));
    assert_eq!(notifier.sent_after_check(&fake).await.len(), 1);
}

#[tokio::test]
async fn the_digest_lists_only_open_asks_not_done_tasks() {
    let (fake, api_base) = fake_api().await;
    let t = T::new();
    t.register(A, None, None).await;
    t.board("factory", &[]).await;
    let before = t.task(A, "factory", "Done before").await;
    assert!(t.claim(A, &before).await.0.is_success());
    assert!(t.done(A, &before, super::check(0)).await.0.is_success());
    t.advance(TimeDelta::minutes(1));
    let (s, v) = t
        .as_user(
            "PUT",
            "/v1/updates/seen",
            Some(json!({ "at": super::iso(t.state.now()) })),
        )
        .await;
    assert!(s.is_success(), "{v}");
    t.advance(TimeDelta::minutes(1));
    for title in ["First after", "Second after"] {
        let id = t.task(A, "factory", title).await;
        assert!(t.claim(A, &id).await.0.is_success());
        assert!(t.done(A, &id, super::check(0)).await.0.is_success());
    }
    let mut notifier = Scheduled::start(&t, api_base, |c| {
        c.digest_at = chrono::NaiveTime::from_hms_opt(9, 0, 0);
    });
    t.advance(TimeDelta::days(1));
    // No client moves the seen cursor any more, so done tasks alone send nothing.
    assert!(notifier.sent_after_check(&fake).await.is_empty());
}

#[tokio::test]
async fn stalled_alert_fires_for_reserve_exempt_board_under_pace_hold_but_skips_usage_stop_at() {
    let t = T::new();
    t.register(A, None, None).await;
    t.board("exempt", &[]).await;
    autopilot(&t, "exempt");
    let (s, v) = t
        .as_user(
            "PATCH",
            "/v1/boards/exempt",
            Some(json!({ "reserve_exempt": true, "usage_stop_at": 90 })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{v}");
    t.task_with(
        A,
        json!({ "board": "exempt", "title": "Ready", "auto": true }),
    )
    .await;
    let (s, v) = t
        .as_user(
            "PUT",
            "/v1/usage/antigravity/default/reserve",
            Some(json!({ "reserve": 5.0 })),
        )
        .await;
    assert_eq!(s.as_u16(), 200, "{v}");
    let now = t.state.now();
    let reset = now + TimeDelta::days(6);
    // Anchor at 0%, then breach soft pace line (25% >= 15.83%) while below usage_stop_at (90%).
    t.ok(
        "PUT",
        "/v1/usage/antigravity/default",
        None,
        Some(json!({
            "seven_day": { "percent": 0.0, "resets_at": reset.to_rfc3339() },
            "read_at": now.to_rfc3339(),
        })),
    )
    .await;
    t.advance(TimeDelta::minutes(1));
    t.ok(
        "PUT",
        "/v1/usage/antigravity/default",
        None,
        Some(json!({
            "seven_day": { "percent": 25.0, "resets_at": reset.to_rfc3339() },
            "read_at": t.state.now().to_rfc3339(),
        })),
    )
    .await;

    // Exempt board is NOT held by pace_limit == 0, so the stalled clock starts and fires!
    assert!(stalled_now(&t).await.is_empty());
    t.advance(stalled_after() + TimeDelta::minutes(1));
    let due = stalled_now(&t).await;
    assert_eq!(
        due,
        vec!["exempt"],
        "reserve_exempt board must fire stalled under pace hold"
    );

    // Once over usage_stop_at (95% >= 90%), even a reserve_exempt board is skipped.
    t.ok(
        "PUT",
        "/v1/usage/antigravity/default",
        None,
        Some(json!({
            "five_hour": { "percent": 95.0, "resets_at": (t.state.now() + TimeDelta::hours(2)).to_rfc3339() },
            "seven_day": { "percent": 25.0, "resets_at": reset.to_rfc3339() },
            "read_at": t.state.now().to_rfc3339(),
        })),
    )
    .await;
    assert!(stalled_now(&t).await.is_empty());
}

#[tokio::test]
async fn ask_text_truncates_long_task_title_under_telegram_limit() {
    let (fake, api_base) = fake_api().await;
    let t = T::with(|c| c.public_url = Some("https://board.example".to_owned()));
    let mut config = TelegramConfig::new(CHAT);
    config.bot_token = Some(TOKEN.to_owned());
    config.api_base = api_base;
    let notifier = spawn_telegram(t.state.clone(), config)
        .unwrap()
        .expect("a token is set");

    t.register(A, None, None).await;
    t.board("factory", &[]).await;
    let title = format!("Long title prefix {}", "t".repeat(282));
    assert_eq!(title.chars().count(), 300);
    let task = t.task(A, "factory", &title).await;
    let question = "q".repeat(1500);
    t.ok(
        "POST",
        "/v1/asks",
        Some(A),
        Some(json!({
            "agent": A, "board": "factory", "task": task, "kind": "decision",
            "question": question, "options": ["Approve", "Reject"],
        })),
    )
    .await;

    let sent = fake.wait("sendMessage", 1).await;
    let text = sent[0]["text"].as_str().unwrap();
    assert!(
        text.chars().count() < 4096,
        "Telegram ask message must fit under 4096 chars (got {})",
        text.chars().count()
    );
    let task_line = text
        .lines()
        .find(|line| line.starts_with("Task factory-1: "))
        .expect("ask message should include task line");
    let shown_title = task_line.strip_prefix("Task factory-1: ").unwrap();
    assert_eq!(shown_title.chars().count(), 140, "{task_line}");
    assert!(shown_title.ends_with('…'), "{task_line}");
    assert!(
        !text.contains(&title),
        "full 300-char title must be truncated"
    );
    assert!(
        text.contains(&question),
        "1500-char question must stay intact"
    );

    t.state.shutdown();
    notifier.await.unwrap();
}

async fn post_schedules(t: &T, host: &str, source: &str, jobs: Value) {
    let (status, body) = t
        .as_user(
            "POST",
            &format!("/v1/hosts/{host}/schedules"),
            Some(json!({
                "source": source,
                "jobs": jobs,
            })),
        )
        .await;
    assert!(status.is_success(), "{status} {body}");
}

async fn post_health(t: &T, host: &str, ttl_secs: u64, sleepable: Option<bool>) {
    let mut body = json!({
        "collector": "host",
        "ttl_secs": ttl_secs,
    });
    if let Some(sleepable) = sleepable {
        body["sleepable"] = json!(sleepable);
    }
    let (status, resp) = t
        .as_user("POST", &format!("/v1/hosts/{host}/health"), Some(body))
        .await;
    assert!(status.is_success(), "{status} {resp}");
}

#[tokio::test]
async fn schedule_alerts_are_opt_in_per_category_and_deduplicate_until_recovery() {
    use board_proto::ScheduleCategory;

    // 1. Default config (no categories opted in) stays completely silent.
    let (fake_off, api_off) = fake_api().await;
    let t_off = T::new();
    let mut notifier_off = Scheduled::start(&t_off, api_off, |c| {
        c.stuck_after_secs = 0;
        c.stalled_after_secs = 0;
        c.t3_hold_after_secs = 0;
        c.digest_at = Some(chrono::NaiveTime::from_hms_opt(9, 0, 0).unwrap());
    });
    for _ in 0..3 {
        post_schedules(
            &t_off,
            "mac",
            "launchd",
            json!([{
                "id": "dev.backup.daily",
                "name": "Daily backup",
                "category": "backup",
                "enabled": true,
                "schedule_human": "daily",
                "state": "failing",
                "last_exit_code": 1,
                "last_error": "disk full",
            }]),
        )
        .await;
    }
    assert!(notifier_off.sent_after_check(&fake_off).await.is_empty());
    drop(notifier_off);

    // 2. Opt-in for backup + security only (with stuck/stalled/digest all off, proving
    //    alert_loop starts for schedule_alert_categories alone).
    let (fake, api_base) = fake_api().await;
    let t = T::with(|c| c.public_url = Some("https://board.example".to_owned()));
    let mut notifier = Scheduled::start(&t, api_base, |c| {
        c.stuck_after_secs = 0;
        c.stalled_after_secs = 0;
        c.t3_hold_after_secs = 0;
        c.digest_at = None;
        c.schedule_alert_categories = vec![ScheduleCategory::Backup, ScheduleCategory::Security];
    });

    let report_both_failing = || {
        json!([
            {
                "id": "dev.backup.daily",
                "name": "Daily backup",
                "category": "backup",
                "enabled": true,
                "schedule_human": "daily at 02:00",
                "state": "failing",
                "last_exit_code": 2,
                "last_error": "Authorization: Bearer super-secret-token\nrestic failed: repo locked",
            },
            {
                "id": "dev.maint.gc",
                "name": "Cache GC",
                "category": "maintenance",
                "enabled": true,
                "schedule_human": "hourly",
                "state": "failing",
                "last_exit_code": 1,
                "last_error": "cleanup failed",
            },
        ])
    };

    // Report 1: streak = 1 (< 2) -> no alert yet.
    post_schedules(&t, "mac", "launchd", report_both_failing()).await;
    assert!(notifier.sent_after_check(&fake).await.is_empty());

    // Report 2: streak = 2 -> alerts for opted-in `backup` only (never `maintenance`).
    t.advance(TimeDelta::minutes(5));
    post_schedules(&t, "mac", "launchd", report_both_failing()).await;
    let sent = fake.wait("sendMessage", 1).await;
    let text = sent[0]["text"].as_str().unwrap();
    assert!(
        text.starts_with("Scheduled jobs: 1 job failing or overdue (2+ consecutive reports)."),
        "{text}"
    );
    assert!(
        text.contains("mac · Daily backup (backup, launchd): failing (2 consecutive reports"),
        "{text}"
    );
    assert!(
        text.contains("Exit 2: restic failed: repo locked"),
        "{text}"
    );
    assert!(!text.contains("super-secret-token"), "{text}");
    assert!(!text.contains("Cache GC"), "{text}");
    assert!(text.ends_with("https://board.example/schedules"), "{text}");

    // Reports 3 & 4 while still failing -> deduplicated (no second message).
    for _ in 0..2 {
        t.advance(TimeDelta::minutes(5));
        post_schedules(&t, "mac", "launchd", report_both_failing()).await;
        assert_eq!(notifier.sent_after_check(&fake).await.len(), 1);
    }

    // Brief `running` then `failing` again while already alerted -> still deduplicated.
    t.advance(TimeDelta::minutes(5));
    post_schedules(
        &t,
        "mac",
        "launchd",
        json!([{
            "id": "dev.backup.daily",
            "name": "Daily backup",
            "category": "backup",
            "enabled": true,
            "schedule_human": "daily at 02:00",
            "state": "running",
        }]),
    )
    .await;
    assert_eq!(notifier.sent_after_check(&fake).await.len(), 1);
    t.advance(TimeDelta::minutes(5));
    post_schedules(&t, "mac", "launchd", report_both_failing()).await;
    assert_eq!(notifier.sent_after_check(&fake).await.len(), 1);

    // Recovery to `ok` resets streak and dedup state.
    t.advance(TimeDelta::minutes(5));
    post_schedules(
        &t,
        "mac",
        "launchd",
        json!([{
            "id": "dev.backup.daily",
            "name": "Daily backup",
            "category": "backup",
            "enabled": true,
            "schedule_human": "daily at 02:00",
            "state": "ok",
            "last_exit_code": 0,
        }]),
    )
    .await;
    assert_eq!(notifier.sent_after_check(&fake).await.len(), 1);

    // New incident after recovery requires 2 consecutive failing reports again.
    t.advance(TimeDelta::minutes(5));
    post_schedules(&t, "mac", "launchd", report_both_failing()).await;
    assert_eq!(notifier.sent_after_check(&fake).await.len(), 1);

    t.advance(TimeDelta::minutes(5));
    post_schedules(&t, "mac", "launchd", report_both_failing()).await;
    let sent = fake.wait("sendMessage", 2).await;
    let second = sent[1]["text"].as_str().unwrap();
    assert!(
        second.contains("Daily backup (backup, launchd): failing (2 consecutive reports"),
        "{second}"
    );
}

#[tokio::test]
async fn schedule_alerts_suppress_flapping_and_preserve_streak_across_running() {
    use board_proto::ScheduleCategory;

    let (fake, api_base) = fake_api().await;
    let t = T::new();
    let mut notifier = Scheduled::start(&t, api_base, |c| {
        c.stuck_after_secs = 0;
        c.stalled_after_secs = 0;
        c.t3_hold_after_secs = 0;
        c.digest_at = None;
        c.schedule_alert_categories = vec![ScheduleCategory::Security];
    });

    let job = |state: &str, err: Option<&str>| {
        json!([{
            "id": "sec.audit",
            "name": "Security audit",
            "category": "security",
            "enabled": true,
            "schedule_human": "every 10m",
            "state": state,
            "last_exit_code": if state == "failing" { json!(1) } else { json!(0) },
            "last_error": err,
        }])
    };

    // Flapping `failing -> ok -> failing -> ok -> failing -> running -> ok`: zero alerts.
    for (state, err) in [
        ("failing", Some("transient timeout")),
        ("ok", None),
        ("failing", Some("transient timeout")),
        ("ok", None),
        ("failing", Some("transient timeout")),
        ("running", None),
        ("ok", None),
    ] {
        t.advance(TimeDelta::minutes(5));
        post_schedules(&t, "mac", "systemd", job(state, err)).await;
        assert!(
            notifier.sent_after_check(&fake).await.is_empty(),
            "flapping state {state} must not alert"
        );
    }

    // `failing -> running -> failing` reaches 2 consecutive failing reports and alerts once.
    t.advance(TimeDelta::minutes(5));
    post_schedules(
        &t,
        "mac",
        "systemd",
        job("failing", Some("Authorization: Bearer secret123")),
    )
    .await;
    assert!(notifier.sent_after_check(&fake).await.is_empty());

    t.advance(TimeDelta::minutes(5));
    post_schedules(&t, "mac", "systemd", job("running", None)).await;
    assert!(notifier.sent_after_check(&fake).await.is_empty());

    t.advance(TimeDelta::minutes(5));
    post_schedules(
        &t,
        "mac",
        "systemd",
        job("failing", Some("Authorization: Bearer secret123")),
    )
    .await;
    let sent = fake.wait("sendMessage", 1).await;
    let text = sent[0]["text"].as_str().unwrap();
    assert!(
        text.contains("mac · Security audit (security, systemd): failing (2 consecutive reports"),
        "{text}"
    );
    assert!(text.contains("Authorization: Bearer <redacted>"), "{text}");
    assert!(!text.contains("secret123"), "{text}");
}

#[tokio::test]
async fn schedule_alerts_cover_overdue_jobs_and_suppress_while_host_asleep_or_stale() {
    use board_proto::ScheduleCategory;

    let (fake, api_base) = fake_api().await;
    let t = T::new();
    let mut notifier = Scheduled::start(&t, api_base, |c| {
        c.stuck_after_secs = 0;
        c.stalled_after_secs = 0;
        c.t3_hold_after_secs = 0;
        c.digest_at = None;
        c.schedule_alert_categories = vec![ScheduleCategory::Backup];
    });

    let due_at = t.state.now();
    let last_run = due_at - TimeDelta::hours(1);
    let overdue_job = |id: &str, name: &str, next: chrono::DateTime<chrono::Utc>| {
        json!({
            "id": id,
            "name": name,
            "category": "backup",
            "enabled": true,
            "schedule_human": "hourly",
            "expected_interval_secs": 3600,
            "state": "ok",
            "last_run_at": last_run.to_rfc3339(),
            "next_run_at": next.to_rfc3339(),
        })
    };

    // Host online and job is not yet past due + 15m grace.
    post_health(&t, "mac", 300, Some(false)).await;
    post_schedules(
        &t,
        "mac",
        "systemd",
        json!([overdue_job("restic.hourly", "Restic hourly", due_at)]),
    )
    .await;
    assert!(notifier.sent_after_check(&fake).await.is_empty());

    // Advance past due + 15m grace: Report 1 overdue -> streak 1 -> no alert yet.
    t.advance(TimeDelta::minutes(20));
    post_health(&t, "mac", 300, Some(false)).await;
    post_schedules(
        &t,
        "mac",
        "systemd",
        json!([overdue_job("restic.hourly", "Restic hourly", due_at)]),
    )
    .await;
    assert!(notifier.sent_after_check(&fake).await.is_empty());

    // Report 2 overdue while host is fresh -> alerts once.
    t.advance(TimeDelta::minutes(4));
    post_health(&t, "mac", 300, Some(false)).await;
    post_schedules(
        &t,
        "mac",
        "systemd",
        json!([overdue_job("restic.hourly", "Restic hourly", due_at)]),
    )
    .await;
    let sent = fake.wait("sendMessage", 1).await;
    let text = sent[0]["text"].as_str().unwrap();
    assert!(
        text.contains("mac · Restic hourly (backup, systemd): overdue (2 consecutive reports"),
        "{text}"
    );
    assert!(text.contains("Due "), "{text}");

    // Report 3 still overdue -> deduplicated.
    t.advance(TimeDelta::minutes(4));
    post_health(&t, "mac", 300, Some(false)).await;
    post_schedules(
        &t,
        "mac",
        "systemd",
        json!([overdue_job("restic.hourly", "Restic hourly", due_at)]),
    )
    .await;
    assert_eq!(notifier.sent_after_check(&fake).await.len(), 1);

    // Recovery (next_run_at in the future) clears the alert.
    let future = t.state.now() + TimeDelta::hours(1);
    t.advance(TimeDelta::minutes(4));
    post_health(&t, "mac", 300, Some(false)).await;
    post_schedules(
        &t,
        "mac",
        "systemd",
        json!([overdue_job("restic.hourly", "Restic hourly", future)]),
    )
    .await;
    assert_eq!(notifier.sent_after_check(&fake).await.len(), 1);

    // Sleepable host whose health snapshot expires (asleep/stale): overdue reports do NOT alert.
    post_health(&t, "mac", 300, Some(true)).await;
    t.advance(TimeDelta::hours(2));
    for _ in 0..2 {
        post_schedules(
            &t,
            "mac",
            "systemd",
            json!([overdue_job("restic.hourly", "Restic hourly", future)]),
        )
        .await;
        assert_eq!(notifier.sent_after_check(&fake).await.len(), 1);
    }
}

#[tokio::test]
async fn schedule_alerts_retry_failed_sends_paginate_long_lists_and_replay_on_re_pair() {
    use board_proto::ScheduleCategory;

    let (fake, api_base) = fake_api().await;
    let t = T::with(|c| c.public_url = Some("https://board.example".to_owned()));

    // Pair chat 4242 dynamically so we can also test re-pairing.
    let code = t
        .state
        .db()
        .create_telegram_pairing(false, t.state.now())
        .unwrap();
    let mut notifier = Scheduled::start(&t, api_base, |c| {
        c.chat_id = None;
        c.stuck_after_secs = 0;
        c.stalled_after_secs = 0;
        c.t3_hold_after_secs = 0;
        c.digest_at = None;
        c.schedule_alert_categories = vec![ScheduleCategory::Backup];
    });
    fake.push(json!({
        "update_id": 1,
        "message": { "message_id": 1, "chat": { "id": CHAT, "type": "private" }, "text": format!("/start {code}") }
    }));
    fake.wait("sendMessage", 1).await; // "Paired..."

    // Create 20 failing backup jobs with long names so the batch exceeds DIGEST_CHARS and
    // splits cleanly across two messages.
    let long = "b".repeat(120);
    let jobs: Value = (0..20)
        .map(|i| {
            json!({
                "id": format!("job-{i:02}"),
                "name": format!("Backup {i:02} {long}"),
                "category": "backup",
                "enabled": true,
                "schedule_human": "hourly",
                "state": "failing",
                "last_exit_code": 1,
                "last_error": format!("failed on shard {i:02}"),
            })
        })
        .collect();

    // First report -> streak 1. Second report -> streak 2. Refuse first send to test retry.
    post_schedules(&t, "mac", "launchd", jobs.clone()).await;
    *fake.fail_sends.lock().unwrap() = 1;
    t.advance(TimeDelta::minutes(5));
    post_schedules(&t, "mac", "launchd", jobs).await;

    // Message 0 is "Paired...", messages 1 and 2 are the paginated schedule alert batch.
    let sent = fake.wait("sendMessage", 3).await;
    assert_eq!(*fake.fail_sends.lock().unwrap(), 0);
    let first = sent[1]["text"].as_str().unwrap();
    let second = sent[2]["text"].as_str().unwrap();
    assert!(
        first.starts_with("Scheduled jobs: 20 jobs failing or overdue"),
        "{first}"
    );
    assert!(first.chars().count() <= 4096, "{first}");
    assert!(first.contains("… and "), "{first}");
    assert!(second.starts_with("Scheduled jobs: "), "{second}");
    assert!(second.chars().count() <= 4096, "{second}");

    let shown_first: Vec<_> = first
        .lines()
        .filter(|l| l.starts_with("mac · Backup "))
        .collect();
    let shown_second: Vec<_> = second
        .lines()
        .filter(|l| l.starts_with("mac · Backup "))
        .collect();
    assert!(!shown_first.is_empty());
    assert!(!shown_second.is_empty());
    assert_eq!(shown_first.len() + shown_second.len(), 20);
    // Steady state: no further messages.
    assert_eq!(notifier.sent_after_check(&fake).await.len(), 3);

    // Re-pairing a new chat resets `telegram_schedule_alerts` so the new chat receives active alerts.
    let replace_code = t
        .state
        .db()
        .create_telegram_pairing(true, t.state.now())
        .unwrap();
    fake.push(json!({
        "update_id": 2,
        "message": { "message_id": 2, "chat": { "id": 9999, "type": "private" }, "text": format!("/start {replace_code}") }
    }));
    // `poll_loop` ("Paired...") and `alert_loop` (replayed paginated schedule alerts) send
    // concurrently once `redeem` commits, so the three messages to chat 9999 may arrive in
    // any interleaved order (while the two alert pages stay ordered relative to each other).
    let sent = fake.wait("sendMessage", 6).await;
    let replayed = &sent[3..];
    assert!(
        replayed.iter().all(|m| m["chat_id"] == 9999),
        "expected all post-re-pair messages to go to chat 9999: {replayed:?}"
    );
    assert!(
        replayed
            .iter()
            .any(|m| m["text"].as_str().is_some_and(|t| t.starts_with("Paired"))),
        "expected Paired confirmation for chat 9999: {replayed:?}"
    );
    let replayed_alerts: Vec<&str> = replayed
        .iter()
        .filter_map(|m| m["text"].as_str())
        .filter(|text| text.starts_with("Scheduled jobs: "))
        .collect();
    assert_eq!(
        replayed_alerts.len(),
        2,
        "expected both paginated schedule alert pages for chat 9999: {replayed:?}"
    );
    assert!(
        replayed_alerts[0].starts_with("Scheduled jobs: 20 jobs failing or overdue"),
        "{}",
        replayed_alerts[0]
    );
    assert_eq!(notifier.sent_after_check(&fake).await.len(), 6);
}

fn t3_hold_after() -> TimeDelta {
    TimeDelta::seconds(i64::try_from(TelegramConfig::default().t3_hold_after_secs).unwrap())
}

async fn put_heartbeat(t: &T, device: &str, holds: Option<Value>) {
    let mut body = json!({
        "os": "macos",
        "arch": "arm64",
        "free_units": 4,
        "runners": ["t3"],
    });
    if let Some(holds) = holds {
        body["t3_list_holds"] = holds;
    }
    let (status, resp) = t
        .as_user(
            "PUT",
            &format!("/v1/devices/{device}/heartbeat"),
            Some(body),
        )
        .await;
    assert!(status.is_success(), "{status} {resp}");
}

#[tokio::test]
async fn t3_hold_alert_names_device_project_error_fix_deduplicates_and_ends_when_listed() {
    let (fake, api_base) = fake_api().await;
    let t = T::with(|c| c.public_url = Some("https://board.example".to_owned()));
    let _tok = t
        .state
        .create_device(&"mac-pro".parse().unwrap(), false)
        .unwrap();
    let mut notifier = Scheduled::start(&t, api_base, |c| {
        c.stuck_after_secs = 0;
        c.stalled_after_secs = 0;
        c.digest_at = None;
    });

    // 1. Short T3 outage (< 15 min) that recovers sends no message.
    put_heartbeat(
        &t,
        "mac-pro",
        Some(json!([{ "project": "/work/app", "error": "connection refused" }])),
    )
    .await;
    assert!(notifier.sent_after_check(&fake).await.is_empty());
    t.advance(t3_hold_after() - TimeDelta::minutes(1));
    put_heartbeat(
        &t,
        "mac-pro",
        Some(json!([{ "project": "/work/app", "error": "connection refused" }])),
    )
    .await;
    assert!(notifier.sent_after_check(&fake).await.is_empty());

    // T3 lists the project again before the threshold -> clears the spell; later checks stay quiet.
    put_heartbeat(&t, "mac-pro", Some(json!([]))).await;
    t.advance(t3_hold_after() * 2);
    assert!(notifier.sent_after_check(&fake).await.is_empty());

    // 2. Lasting T3 outage (>= 15 min) sends one Telegram message naming device, project,
    //    redacted error, and fix.
    put_heartbeat(
        &t,
        "mac-pro",
        Some(json!([{
            "project": "/work/app",
            "error": "Authorization: Bearer super-secret-tok connection refused",
        }])),
    )
    .await;
    t.advance(t3_hold_after() - TimeDelta::minutes(1));
    assert!(notifier.sent_after_check(&fake).await.is_empty());

    t.advance(TimeDelta::minutes(1));
    let sent = fake.wait("sendMessage", 1).await;
    let text = sent[0]["text"].as_str().unwrap();
    assert!(
        text.starts_with("T3 hold: 1 project unlisted for 0 h 15 min or more"),
        "{text}"
    );
    assert!(text.contains("mac-pro · /work/app: held for "), "{text}");
    assert!(text.contains("Authorization: Bearer <redacted>"), "{text}");
    assert!(!text.contains("super-secret-tok"), "{text}");
    assert!(
        text.contains("Fix: start T3, or take this entry out of config.toml."),
        "{text}"
    );
    assert!(text.contains("https://board.example/fleet"), "{text}");

    // 3. Repeated heartbeats (even with updated error wording) or legacy heartbeats omitting
    //    `t3_list_holds` during the same spell send no second message.
    t.advance(t3_hold_after() * 2);
    put_heartbeat(
        &t,
        "mac-pro",
        Some(json!([{ "project": "/work/app", "error": "still refused" }])),
    )
    .await;
    assert_eq!(notifier.sent_after_check(&fake).await.len(), 1);

    put_heartbeat(&t, "mac-pro", None).await;
    t.advance(t3_hold_after());
    assert_eq!(notifier.sent_after_check(&fake).await.len(), 1);

    // 4. T3 lists the project again -> ends the spell. A new spell lasting >= 15 min sends again.
    put_heartbeat(&t, "mac-pro", Some(json!([]))).await;
    assert_eq!(notifier.sent_after_check(&fake).await.len(), 1);

    t.advance(TimeDelta::minutes(5));
    put_heartbeat(
        &t,
        "mac-pro",
        Some(json!([{ "project": "/work/app", "error": "socket closed" }])),
    )
    .await;
    t.advance(t3_hold_after());
    let sent = fake.wait("sendMessage", 2).await;
    let second = sent[1]["text"].as_str().unwrap();
    assert!(second.contains("mac-pro · /work/app:"), "{second}");
    assert!(second.contains("Error: socket closed"), "{second}");
    assert!(
        second.contains("Fix: start T3, or take this entry out of config.toml."),
        "{second}"
    );
}

#[tokio::test]
async fn t3_hold_alert_survives_server_restart_without_second_message() {
    use crate::telegram::spawn_with;
    use crate::{AppState, Db, ManualClock, ServerConfig};
    use tokio::sync::watch;

    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("board.db");
    let clock = Arc::new(ManualClock::new("2026-11-18T10:00:00Z".parse().unwrap()));
    let (fake, api_base) = fake_api().await;

    let make_config = || {
        let mut cfg = ServerConfig::new(db_path.clone());
        cfg.users = vec!["u@test".into()];
        cfg.trust_identity_header = true;
        cfg
    };
    let make_tg = || {
        let mut tg = TelegramConfig::new(CHAT);
        tg.bot_token = Some(TOKEN.into());
        tg.api_base = api_base.clone();
        tg.stuck_after_secs = 0;
        tg.stalled_after_secs = 0;
        tg.digest_at = None;
        tg
    };

    // First server instance: create device, report hold, pass 15m -> 1 alert sent.
    {
        let db = Db::open(&db_path).unwrap();
        let state = AppState::new(db, &make_config(), clock.clone());
        let dev: board_proto::DeviceName = "mac-pro".parse().unwrap();
        state
            .write(move |cx| crate::ops::devices::create(cx, &dev, crate::DeviceTokenKind::Device))
            .await
            .unwrap();
        let events = state.db().subscribe();
        let (tx, mut rx) = watch::channel(0u64);
        let task = spawn_with(
            state.clone(),
            make_tg(),
            events,
            0,
            Duration::from_millis(5),
            Some(tx),
        )
        .unwrap()
        .expect("notifier starts");

        let dev: board_proto::DeviceName = "mac-pro".parse().unwrap();
        state
            .write(move |cx| {
                let req = crate::ops::devices::validate_heartbeat(board_proto::DeviceHeartbeat {
                    t3_list_holds: Some(vec![board_proto::T3ListHold {
                        project: "/work/app".into(),
                        error: "T3 not running".into(),
                    }]),
                    ..board_proto::DeviceHeartbeat::default()
                })?;
                crate::ops::devices::heartbeat(cx, &dev, req)
            })
            .await
            .unwrap();

        clock.advance(t3_hold_after());
        let sent = fake.wait("sendMessage", 1).await;
        assert!(sent[0]["text"].as_str().unwrap().contains("/work/app"));
        let before = *rx.borrow();
        let _ = rx.wait_for(|&n| n > before).await;

        state.shutdown();
        task.await.unwrap();
    }

    // Second server instance (reopened from same SQLite DB): same spell still reported -> NO 2nd alert.
    {
        let db = Db::open(&db_path).unwrap();
        let state = AppState::new(db, &make_config(), clock.clone());
        let events = state.db().subscribe();
        let (tx, mut rx) = watch::channel(0u64);
        let task = spawn_with(
            state.clone(),
            make_tg(),
            events,
            0,
            Duration::from_millis(5),
            Some(tx),
        )
        .unwrap()
        .expect("notifier starts");

        clock.advance(t3_hold_after());
        let dev: board_proto::DeviceName = "mac-pro".parse().unwrap();
        state
            .write(move |cx| {
                let req = crate::ops::devices::validate_heartbeat(board_proto::DeviceHeartbeat {
                    t3_list_holds: Some(vec![board_proto::T3ListHold {
                        project: "/work/app".into(),
                        error: "T3 still not running".into(),
                    }]),
                    ..board_proto::DeviceHeartbeat::default()
                })?;
                crate::ops::devices::heartbeat(cx, &dev, req)
            })
            .await
            .unwrap();

        let before = *rx.borrow();
        let _ = rx.wait_for(|&n| n >= before + 2).await;
        assert_eq!(
            fake.calls("sendMessage").len(),
            1,
            "server restart during an active spell must not send a second Telegram message"
        );

        state.shutdown();
        task.await.unwrap();
    }
}

#[tokio::test]
async fn t3_hold_alert_off_when_zero_suppresses_sleepable_replays_on_re_pair_and_validates() {
    // 1. Validation rejects empty project/error and control characters with actionable next.
    let t = T::new();
    let _tok = t
        .state
        .create_device(&"mac-air".parse().unwrap(), false)
        .unwrap();
    for bad in [
        json!([{ "project": "   ", "error": "boom" }]),
        json!([{ "project": "/work/app", "error": "  " }]),
        json!([{ "project": "/work/app", "error": "line1\nline2" }]),
    ] {
        let (status, body) = t
            .as_user(
                "PUT",
                "/v1/devices/mac-air/heartbeat",
                Some(json!({ "t3_list_holds": bad })),
            )
            .await;
        assert_eq!(status, axum::http::StatusCode::BAD_REQUEST, "{body}");
        assert!(
            body["next"].as_str().is_some_and(|n| !n.is_empty()),
            "validation error must carry actionable next: {body}"
        );
    }

    // 2. t3_hold_after_secs = 0 disables the alert (isolated server state so this hold
    //    spell does not leak into step 3's sleepable test).
    let (fake_off, api_off) = fake_api().await;
    let t_off = T::new();
    let _tok_off = t_off
        .state
        .create_device(&"mac-air".parse().unwrap(), false)
        .unwrap();
    let mut notifier_off = Scheduled::start(&t_off, api_off, |c| {
        c.stuck_after_secs = 0;
        c.stalled_after_secs = 0;
        c.t3_hold_after_secs = 0;
        c.digest_at = Some(chrono::NaiveTime::from_hms_opt(9, 0, 0).unwrap());
    });
    put_heartbeat(
        &t_off,
        "mac-air",
        Some(json!([{ "project": "/work/app", "error": "down" }])),
    )
    .await;
    t_off.advance(t3_hold_after() * 2);
    assert!(notifier_off.sent_after_check(&fake_off).await.is_empty());
    t_off.state.shutdown();
    drop(notifier_off);

    // 3. Sleepable device suppressed while stale/asleep; alerts once awake and re-pair replays it.
    let (status, body) = t
        .as_user(
            "PATCH",
            "/v1/admin/devices/mac-air",
            Some(json!({ "sleepable": true })),
        )
        .await;
    assert!(status.is_success(), "{status} {body}");

    let (fake, api_base) = fake_api().await;
    let code = t
        .state
        .db()
        .create_telegram_pairing(false, t.state.now())
        .unwrap();
    let mut notifier = Scheduled::start(&t, api_base, |c| {
        c.chat_id = None;
        c.stuck_after_secs = 0;
        c.stalled_after_secs = 0;
        c.digest_at = None;
    });
    fake.push(json!({
        "update_id": 1,
        "message": { "message_id": 1, "chat": { "id": CHAT, "type": "private" }, "text": format!("/start {code}") }
    }));
    fake.wait("sendMessage", 1).await; // "Paired..."

    // Device reports hold, then goes to sleep (no heartbeat for 15+ minutes -> stale).
    put_heartbeat(
        &t,
        "mac-air",
        Some(json!([{ "project": "/work/app", "error": "down" }])),
    )
    .await;
    assert_eq!(
        notifier.sent_after_check(&fake).await.len(),
        1,
        "fresh hold below threshold must not trigger T3 hold alert"
    );
    t.advance(t3_hold_after());
    assert_eq!(
        notifier.sent_after_check(&fake).await.len(),
        1,
        "asleep/stale sleepable device must not trigger T3 hold alert"
    );

    // Device wakes up and still fails to list the project -> alerts immediately.
    put_heartbeat(
        &t,
        "mac-air",
        Some(json!([{ "project": "/work/app", "error": "down" }])),
    )
    .await;
    let sent = fake.wait("sendMessage", 2).await;
    assert!(
        sent[1]["text"]
            .as_str()
            .unwrap()
            .contains("mac-air · /work/app")
    );
    // Confirm the alert is recorded once (no duplicate on subsequent checks) before re-pairing.
    assert_eq!(notifier.sent_after_check(&fake).await.len(), 2);

    // Re-pairing a new chat resets `telegram_t3_holds.sent_at` so the new chat receives active holds.
    let replace_code = t
        .state
        .db()
        .create_telegram_pairing(true, t.state.now())
        .unwrap();
    fake.push(json!({
        "update_id": 2,
        "message": { "message_id": 2, "chat": { "id": 9999, "type": "private" }, "text": format!("/start {replace_code}") }
    }));
    let sent = fake.wait("sendMessage", 4).await;
    // `poll_loop` ("Paired...") and `alert_loop` (replayed T3 hold) send concurrently once
    // `redeem` commits, so the two messages to chat 9999 may arrive in either order.
    let replayed = &sent[2..];
    assert!(
        replayed.iter().all(|m| m["chat_id"] == 9999),
        "expected both post-re-pair messages to go to chat 9999: {replayed:?}"
    );
    assert!(
        replayed
            .iter()
            .any(|m| m["text"].as_str().is_some_and(|t| t.starts_with("Paired"))),
        "expected Paired confirmation for chat 9999: {replayed:?}"
    );
    assert!(
        replayed.iter().any(|m| {
            m["text"]
                .as_str()
                .is_some_and(|t| t.contains("mac-air · /work/app"))
        }),
        "expected replayed T3 hold alert for chat 9999: {replayed:?}"
    );
    t.state.shutdown();
}

#[tokio::test]
async fn stale_paired_target_does_not_overwrite_re_pair_reset_for_scheduled_alerts() {
    use std::collections::BTreeSet;

    use crate::ops::telegram as telegram_ops;
    use board_proto::ScheduleCategory;

    let t = T::new();
    let _tok = t
        .state
        .create_device(&"mac-air".parse().unwrap(), false)
        .unwrap();
    t.register(A, None, None).await;
    t.board("factory", &[]).await;
    t.board("stuck-board", &[]).await;
    // Enable autopilot on `factory` with one ready auto task (and nothing in doing) for the stalled-board alert.
    let (status, body) = t
        .as_user(
            "PATCH",
            "/v1/boards/factory",
            Some(json!({ "autopilot": true })),
        )
        .await;
    assert!(status.is_success(), "{status} {body}");
    let ready_task = t
        .task_with(
            A,
            json!({ "board": "factory", "title": "Ready task", "auto": true }),
        )
        .await;
    let stuck_task = t.task(A, "stuck-board", "Stuck task").await;
    let (status, body) = t.claim(A, &stuck_task).await;
    assert!(status.is_success(), "{status} {body}");
    // One open ask for digest.
    let _ask_id = ask(&t, "Need a decision").await;

    // Pair initial chat 4242.
    let code = t
        .state
        .db()
        .create_telegram_pairing(false, t.state.now())
        .unwrap();
    let paired = t
        .state
        .write(move |cx| telegram_ops::redeem(cx, &code, CHAT))
        .await
        .unwrap();
    assert!(paired);

    // Seed stalled-board tracking, a T3 hold, and two consecutive failing schedule reports.
    let _ = t
        .state
        .write(|cx| telegram_ops::stalled(cx, 60_000))
        .await
        .unwrap();
    put_heartbeat(
        &t,
        "mac-air",
        Some(json!([{ "project": "/work/app", "error": "down" }])),
    )
    .await;
    let job = json!([{
        "id": "nightly",
        "name": "Nightly backup",
        "category": "backup",
        "enabled": true,
        "schedule_human": "daily",
        "state": "failing",
        "last_exit_code": 1,
        "last_error": "boom",
    }]);
    post_schedules(&t, "mac-air", "launchd", job.clone()).await;
    t.advance(t3_hold_after() * 2);
    put_heartbeat(
        &t,
        "mac-air",
        Some(json!([{ "project": "/work/app", "error": "down" }])),
    )
    .await;
    post_schedules(&t, "mac-air", "launchd", job).await;

    let categories: BTreeSet<_> = [ScheduleCategory::Backup].into_iter().collect();
    let cats_for_read = categories.clone();
    let (stale_target, stuck, stalled, due_sched, due_holds) = t
        .state
        .write(move |cx| {
            let target = telegram_ops::resolve_target(cx, None)?.expect("chat 4242 paired");
            let stuck = telegram_ops::stuck(cx, 60_000)?;
            let stalled = telegram_ops::stalled(cx, 60_000)?;
            let due_sched = telegram_ops::due_schedule_alerts(cx, &cats_for_read, 2)?;
            let due_holds = telegram_ops::due_harness_holds(cx, 60_000)?;
            Ok((target, stuck, stalled, due_sched, due_holds))
        })
        .await
        .unwrap();
    assert_eq!(stale_target.chat, CHAT);
    assert_eq!(stuck.len(), 1);
    assert_eq!(stalled.len(), 1);
    assert_eq!(due_sched.len(), 1);
    assert_eq!(due_holds.len(), 1);

    // Concurrent re-pair to chat 9999 happens while sends to chat 4242 are in flight.
    let replace = t
        .state
        .db()
        .create_telegram_pairing(true, t.state.now())
        .unwrap();
    let replaced = t
        .state
        .write(move |cx| telegram_ops::redeem(cx, &replace, 9999))
        .await
        .unwrap();
    assert!(replaced);

    // Late record_* calls carrying stale_target (chat 4242) must not suppress chat 9999.
    let stuck_sent: Vec<_> = stuck.iter().map(|s| (s.id.clone(), s.seq)).collect();
    let stalled_sent: Vec<_> = stalled.iter().map(|s| (s.board.clone(), s.since)).collect();
    let sched_sent: Vec<_> = due_sched
        .iter()
        .map(|s| (s.job_key.clone(), s.unhealthy_since))
        .collect();
    let holds_sent: Vec<_> = due_holds
        .iter()
        .map(|h| {
            (
                h.device.clone(),
                h.harness.clone(),
                h.project.clone(),
                h.since,
            )
        })
        .collect();

    let (ss, sts, scs, hs) = (
        stuck_sent.clone(),
        stalled_sent.clone(),
        sched_sent.clone(),
        holds_sent.clone(),
    );
    t.state
        .write(move |cx| {
            telegram_ops::record_stuck(cx, stale_target, &ss)?;
            telegram_ops::record_stalled(cx, stale_target, &sts)?;
            telegram_ops::record_digest(cx, stale_target, "2026-12-23")?;
            telegram_ops::record_schedule_alerts(cx, stale_target, &scs)?;
            telegram_ops::record_harness_holds(cx, stale_target, &hs)?;
            Ok(())
        })
        .await
        .unwrap();

    // Every alert must still be due for newly paired chat 9999.
    let cats_for_check = categories.clone();
    let (new_target, stuck2, stalled2, digest2, sched2, holds2) = t
        .state
        .write(move |cx| {
            let target = telegram_ops::resolve_target(cx, None)?.expect("chat 9999 paired");
            Ok((
                target,
                telegram_ops::stuck(cx, 60_000)?,
                telegram_ops::stalled(cx, 60_000)?,
                telegram_ops::digest_sent(cx)?,
                telegram_ops::due_schedule_alerts(cx, &cats_for_check, 2)?,
                telegram_ops::due_harness_holds(cx, 60_000)?,
            ))
        })
        .await
        .unwrap();
    assert_eq!(new_target.chat, 9999);
    assert_eq!(stuck2.len(), 1, "stale record_stuck suppressed new chat");
    assert_eq!(
        stalled2.len(),
        1,
        "stale record_stalled suppressed new chat"
    );
    assert!(digest2.is_none(), "stale record_digest suppressed new chat");
    assert_eq!(
        sched2.len(),
        1,
        "stale record_schedule_alerts suppressed new chat"
    );
    assert_eq!(holds2.len(), 1, "stale record_t3_holds suppressed new chat");
    assert!(!ready_task.is_empty());

    // Recording with the current target (chat 9999) succeeds and suppresses duplicates.
    let (ss, sts, scs, hs) = (
        stuck_sent.clone(),
        stalled_sent.clone(),
        sched_sent.clone(),
        holds_sent.clone(),
    );
    t.state
        .write(move |cx| {
            telegram_ops::record_stuck(cx, new_target, &ss)?;
            telegram_ops::record_stalled(cx, new_target, &sts)?;
            telegram_ops::record_digest(cx, new_target, "2026-12-23")?;
            telegram_ops::record_schedule_alerts(cx, new_target, &scs)?;
            telegram_ops::record_harness_holds(cx, new_target, &hs)?;
            Ok(())
        })
        .await
        .unwrap();

    let cats_for_after = categories.clone();
    let (stuck3, stalled3, digest3, sched3, holds3) = t
        .state
        .write(move |cx| {
            Ok((
                telegram_ops::stuck(cx, 60_000)?,
                telegram_ops::stalled(cx, 60_000)?,
                telegram_ops::digest_sent(cx)?,
                telegram_ops::due_schedule_alerts(cx, &cats_for_after, 2)?,
                telegram_ops::due_harness_holds(cx, 60_000)?,
            ))
        })
        .await
        .unwrap();
    assert!(stuck3.is_empty());
    assert!(stalled3.is_empty());
    assert_eq!(digest3.as_deref(), Some("2026-12-23"));
    assert!(sched3.is_empty());
    assert!(holds3.is_empty());

    // A configured chat_id target ignores paired-chat changes and records regardless.
    let replace2 = t
        .state
        .db()
        .create_telegram_pairing(true, t.state.now())
        .unwrap();
    let configured = t
        .state
        .read(|cx| telegram_ops::resolve_target(cx, Some(7777)))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(configured.chat, 7777);
    t.state
        .write(move |cx| {
            assert!(telegram_ops::redeem(cx, &replace2, 8888)?);
            telegram_ops::record_harness_holds(cx, configured, &holds_sent)?;
            Ok(())
        })
        .await
        .unwrap();
    let holds4 = t
        .state
        .read(|cx| telegram_ops::due_harness_holds(cx, 60_000))
        .await
        .unwrap();
    assert!(
        holds4.is_empty(),
        "configured chat_id target must record even if paired chat changes"
    );
}

#[tokio::test]
async fn harness_list_holds_supports_non_t3_and_mixed_harnesses_and_preserves_legacy_t3() {
    let (fake, api_base) = fake_api().await;
    let t = T::with(|c| c.public_url = Some("https://board.example".to_owned()));
    let _tok = t
        .state
        .create_device(&"mac-pro".parse().unwrap(), false)
        .unwrap();
    let mut notifier = Scheduled::start(&t, api_base, |c| {
        c.stuck_after_secs = 0;
        c.stalled_after_secs = 0;
        c.digest_at = None;
    });

    // 1. Validation rejects invalid harness names with an actionable next hint.
    let (status, bad) = t
        .as_user(
            "PUT",
            "/v1/devices/mac-pro/heartbeat",
            Some(json!({
                "harness_list_holds": [{ "harness": "bad harness!", "project": "/work/a", "error": "down" }]
            })),
        )
        .await;
    assert_eq!(status, axum::http::StatusCode::BAD_REQUEST, "{bad}");
    assert!(!bad["next"].as_str().unwrap_or("").is_empty(), "{bad}");

    // 2. Non-T3 harness hold (herder) alerts with Herder wording and fix.
    let (status, resp) = t
        .as_user(
            "PUT",
            "/v1/devices/mac-pro/heartbeat",
            Some(json!({
                "harness_list_holds": [{
                    "harness": "herder",
                    "project": "/work/herder-repo",
                    "error": "socket unreachable"
                }]
            })),
        )
        .await;
    assert!(status.is_success(), "{status} {resp}");
    t.advance(t3_hold_after());
    let sent = fake.wait("sendMessage", 1).await;
    let text = sent[0]["text"].as_str().unwrap();
    assert!(
        text.starts_with("Herder hold: 1 project unlisted for 0 h 15 min or more"),
        "{text}"
    );
    assert!(text.contains("mac-pro · /work/herder-repo:"), "{text}");
    assert!(
        text.contains("Fix: start Herder, or take this entry out of config.toml."),
        "{text}"
    );

    // 3. Legacy `t3_list_holds: []` only clears `harness='t3'` holds and does NOT clobber herder's hold.
    put_heartbeat(&t, "mac-pro", Some(json!([]))).await;
    assert_eq!(
        t.count("SELECT COUNT(*) FROM telegram_harness_holds WHERE device = 'mac-pro' AND harness = 'herder'"),
        1
    );

    // 4. Mixed harnesses (t3 + pi) use generic Harness hold header and label each harness.
    let (status, resp) = t
        .as_user(
            "PUT",
            "/v1/devices/mac-pro/heartbeat",
            Some(json!({
                "harness_list_holds": [
                    { "harness": "t3", "project": "/work/t3-repo", "error": "t3 down" },
                    { "harness": "pi", "project": "/work/pi-repo", "error": "pi down" }
                ]
            })),
        )
        .await;
    assert!(status.is_success(), "{status} {resp}");
    t.advance(t3_hold_after());
    let sent = fake.wait("sendMessage", 2).await;
    let mixed = sent[1]["text"].as_str().unwrap();
    assert!(
        mixed.starts_with("Harness hold: 2 projects unlisted for 0 h 15 min or more"),
        "{mixed}"
    );
    assert!(mixed.contains("mac-pro · T3 · /work/t3-repo:"), "{mixed}");
    assert!(mixed.contains("mac-pro · Pi · /work/pi-repo:"), "{mixed}");
    assert!(
        mixed.contains("Fix: start T3, or take this entry out of config.toml."),
        "{mixed}"
    );
    assert!(
        mixed.contains("Fix: start Pi, or take this entry out of config.toml."),
        "{mixed}"
    );

    // 5. `harness_list_holds: []` clears holds across all harnesses on the device.
    let (status, resp) = t
        .as_user(
            "PUT",
            "/v1/devices/mac-pro/heartbeat",
            Some(json!({ "harness_list_holds": [] })),
        )
        .await;
    assert!(status.is_success(), "{status} {resp}");
    assert_eq!(
        t.count("SELECT COUNT(*) FROM telegram_harness_holds WHERE device = 'mac-pro'"),
        0
    );

    // 6. `harness_hold_after_secs` TOML alias parses identically to `t3_hold_after_secs`.
    let cfg = crate::ServerConfig::from_toml(
        "db = \"/tmp/board.db\"\n[telegram]\nchat_id = 1\nharness_hold_after_secs = 300\n",
    )
    .unwrap();
    assert_eq!(cfg.telegram.unwrap().t3_hold_after_secs, 300);

    let _ = notifier.sent_after_check(&fake).await;
}

#[tokio::test]
async fn ask_text_renders_attached_change_and_task_change_and_omits_on_ordinary_asks() {
    let (fake, api_base) = fake_api().await;
    let t = T::with(|c| {
        c.public_url = Some("https://board.example".to_owned());
        c.defaults.question_chars = 4_500;
    });
    let mut config = TelegramConfig::new(CHAT);
    config.bot_token = Some(TOKEN.to_owned());
    config.api_base = api_base;
    let notifier = spawn_telegram(t.state.clone(), config)
        .unwrap()
        .expect("a token is set");

    t.register(A, None, None).await;
    t.board("factory", &[]).await;
    let task_id = t.task(A, "factory", "Legacy adapter cleanup").await;

    // 1. Ordinary ask omits the server-action block.
    t.ok(
        "POST",
        "/v1/asks",
        Some(A),
        Some(json!({
            "agent": A, "board": "factory", "task": task_id, "kind": "decision",
            "question": "Use SQLite WAL mode?", "options": ["Yes", "No"],
        })),
    )
    .await;
    let sent = fake.wait("sendMessage", 1).await;
    let ordinary = sent[0]["text"].as_str().unwrap();
    assert!(ordinary.contains("Use SQLite WAL mode?"), "{ordinary}");
    assert!(!ordinary.contains("Option 1 applies"), "{ordinary}");
    assert!(!ordinary.contains("Attached server action"), "{ordinary}");
    assert!(!ordinary.contains("Task action:"), "{ordinary}");
    assert!(!ordinary.contains("Reason:"), "{ordinary}");

    // 2. Ask with attached board change (including until) renders BoardChange::settings()
    //    and notices that option 1 applies automatically on the server.
    let until = t.state.now() + TimeDelta::hours(4);
    let expected_until = until.format("%Y-%m-%d %H:%MZ").to_string();
    let change_ask = t
        .ok(
            "POST",
            "/v1/asks",
            Some(A),
            Some(json!({
                "agent": A, "board": "factory", "kind": "decision",
                "question": "Raise concurrency for the release sprint?",
                "options": ["Keep current"],
                "change": {
                    "parallel_tasks": 4,
                    "usage_stop_at": 90,
                    "temporary": true,
                    "reserve_exempt": true,
                    "until": until.to_rfc3339(),
                },
            })),
        )
        .await["id"]
        .as_i64()
        .unwrap();
    let sent = fake.wait("sendMessage", 2).await;
    let change_text = sent[1]["text"].as_str().unwrap();
    let expected_settings = format!(
        "parallel_tasks=4, usage_stop_at=90, temporary=true, reserve_exempt=true until {expected_until}"
    );
    assert!(
        change_text.contains("Option 1 applies automatically on the server:"),
        "{change_text}"
    );
    assert!(
        change_text.contains(&format!("Board factory: {expected_settings}")),
        "{change_text}"
    );
    assert_eq!(
        sent[1]["reply_markup"]["inline_keyboard"][0][0]["text"],
        format!("Apply: {expected_settings}")
    );

    // Withdrawing the board-change ask relabels the block and removes option buttons.
    t.ok(
        "POST",
        &format!("/v1/asks/{change_ask}/withdraw"),
        Some(A),
        Some(json!({ "agent": A })),
    )
    .await;
    let edits = fake.wait("editMessageText", 1).await;
    let withdrawn_change = edits[0]["text"].as_str().unwrap();
    assert!(
        withdrawn_change.contains("Attached server action:"),
        "{withdrawn_change}"
    );
    assert!(
        !withdrawn_change.contains("Option 1 applies automatically on the server:"),
        "{withdrawn_change}"
    );
    assert!(
        withdrawn_change.contains(&format!("Board factory: {expected_settings}")),
        "{withdrawn_change}"
    );
    assert!(
        withdrawn_change.contains("Withdrawn by the agent; no answer is needed."),
        "{withdrawn_change}"
    );
    assert!(edits[0].get("reply_markup").is_none());

    // 3. Ask with task_change and no reason omits the Reason line.
    t.ok(
        "POST",
        "/v1/asks",
        Some(A),
        Some(json!({
            "agent": A, "board": "factory", "task": task_id, "kind": "decision",
            "question": "Drop this task without extra notes?",
            "options": ["Keep open"],
            "task_change": { "drop": true },
        })),
    )
    .await;
    let sent = fake.wait("sendMessage", 3).await;
    let drop_no_reason = sent[2]["text"].as_str().unwrap();
    assert!(
        drop_no_reason.contains("Option 1 applies automatically on the server:"),
        "{drop_no_reason}"
    );
    assert!(
        drop_no_reason.contains(&format!("Task action: drop {task_id}")),
        "{drop_no_reason}"
    );
    assert!(!drop_no_reason.contains("Reason:"), "{drop_no_reason}");

    // 3b. Short task_change reason is trimmed and rendered intact without truncation.
    t.ok(
        "POST",
        "/v1/asks",
        Some(A),
        Some(json!({
            "agent": A, "board": "factory", "task": task_id, "kind": "decision",
            "question": "Drop duplicate task?",
            "options": ["Keep open"],
            "task_change": { "drop": true, "reason": "  Superseded by factory-2.  " },
        })),
    )
    .await;
    let sent = fake.wait("sendMessage", 4).await;
    let drop_short_reason = sent[3]["text"].as_str().unwrap();
    assert!(
        drop_short_reason.contains("\nReason: Superseded by factory-2.\n"),
        "{drop_short_reason}"
    );

    // 4. Ask with task_change and a trimmed, bounded reason, plus a long question, stays
    //    within Telegram's 4096-char limit while preserving the server-action block.
    let long_reason = format!("   Superseded by factory-9: {}   ", "r".repeat(600));
    let long_question = format!("Should we drop this task? {}", "q".repeat(4_000));
    let drop_ask = t
        .ok(
            "POST",
            "/v1/asks",
            Some(A),
            Some(json!({
                "agent": A, "board": "factory", "task": task_id, "kind": "decision",
                "question": long_question,
                "options": ["Keep open"],
                "task_change": { "drop": true, "reason": long_reason },
            })),
        )
        .await["id"]
        .as_i64()
        .unwrap();
    let sent = fake.wait("sendMessage", 5).await;
    let drop_with_reason = sent[4]["text"].as_str().unwrap();
    assert!(
        drop_with_reason.chars().count() <= 4_096,
        "got {} chars",
        drop_with_reason.chars().count()
    );
    assert!(
        drop_with_reason.contains("Option 1 applies automatically on the server:"),
        "{drop_with_reason}"
    );
    assert!(
        drop_with_reason.contains(&format!("Task action: drop {task_id}")),
        "{drop_with_reason}"
    );
    let reason_line = drop_with_reason
        .lines()
        .find(|line| line.starts_with("Reason: "))
        .expect("task_change reason line should be present");
    let shown_reason = reason_line.strip_prefix("Reason: ").unwrap();
    assert!(
        shown_reason.starts_with("Superseded by factory-9: "),
        "{reason_line}"
    );
    assert_eq!(shown_reason.chars().count(), 300, "{reason_line}");
    assert!(shown_reason.ends_with('…'), "{reason_line}");
    assert!(
        drop_with_reason.contains(&format!("https://board.example/asks/{drop_ask}")),
        "{drop_with_reason}"
    );

    // Withdrawing the task_change ask keeps the summary and reason under the withdrawn label.
    t.ok(
        "POST",
        &format!("/v1/asks/{drop_ask}/withdraw"),
        Some(A),
        Some(json!({ "agent": A })),
    )
    .await;
    let edits = fake.wait("editMessageText", 2).await;
    let withdrawn_drop = edits[1]["text"].as_str().unwrap();
    assert!(
        withdrawn_drop.chars().count() <= 4_096,
        "got {} chars",
        withdrawn_drop.chars().count()
    );
    assert!(
        withdrawn_drop.contains("Attached server action:"),
        "{withdrawn_drop}"
    );
    assert!(
        !withdrawn_drop.contains("Option 1 applies automatically on the server:"),
        "{withdrawn_drop}"
    );
    assert!(
        withdrawn_drop.contains(&format!("Task action: drop {task_id}")),
        "{withdrawn_drop}"
    );
    assert!(
        withdrawn_drop.contains("Reason: Superseded by factory-9: "),
        "{withdrawn_drop}"
    );
    assert!(
        withdrawn_drop.contains("Withdrawn by the agent; no answer is needed."),
        "{withdrawn_drop}"
    );

    t.state.shutdown();
    tokio::time::timeout(Duration::from_secs(10), notifier)
        .await
        .expect("the notifier stops on shutdown")
        .unwrap();
}

#[tokio::test]
async fn a_429_honors_parameters_retry_after_and_retries_the_ask() {
    let (fake, api_base) = fake_api().await;
    fake.rate_limits.lock().unwrap().push_back(RateLimitReply {
        body_retry_after: Some(1),
        header_retry_after: None,
    });

    let t = T::new();
    let mut config = TelegramConfig::new(CHAT);
    config.bot_token = Some(TOKEN.to_owned());
    config.api_base = api_base;
    let notifier = spawn_telegram(t.state.clone(), config)
        .unwrap()
        .expect("a token is set");

    t.register(A, None, None).await;
    t.board("factory", &[]).await;
    let ask_id = t
        .ok(
            "POST",
            "/v1/asks",
            Some(A),
            Some(json!({
                "agent": A, "board": "factory", "kind": "decision",
                "question": "Ship after rate limit?", "options": ["yes", "no"],
            })),
        )
        .await["id"]
        .as_i64()
        .unwrap();

    // First sendMessage gets 429 with parameters.retry_after = 1; the ask is still sent
    // after retry_after (not lost to the send-once claim).
    let sent = fake.wait("sendMessage", 1).await;
    assert_eq!(sent[0]["chat_id"], CHAT);
    assert!(
        sent[0]["text"]
            .as_str()
            .unwrap()
            .contains("Ship after rate limit?")
    );

    let attempts = fake.send_attempts.lock().unwrap().clone();
    assert_eq!(attempts.len(), 2, "expected 1 refused 429 + 1 retry");
    assert!(attempts[0].1, "first attempt should be refused with 429");
    assert!(!attempts[1].1, "second attempt should succeed");
    let elapsed = attempts[1].0.duration_since(attempts[0].0);
    assert!(
        elapsed >= Duration::from_secs(1),
        "retry sent too early after 429: {elapsed:?}"
    );

    // The retried ask records its telegram_message_id so replying/pressing a button works.
    fake.push(json!({
        "update_id": 1,
        "callback_query": {
            "id": "cb-retry",
            "data": format!("ask:{ask_id}:0"),
            "message": { "message_id": 1001, "chat": { "id": CHAT } },
        },
    }));
    let answered = wait_for_answer(&t, ask_id).await;
    assert_eq!(answered["answer"], "yes");

    t.state.shutdown();
    tokio::time::timeout(Duration::from_secs(10), notifier)
        .await
        .expect("the notifier stops on shutdown")
        .unwrap();
}

#[tokio::test]
async fn a_429_pauses_other_sends_until_retry_after_and_honors_header() {
    let (fake, api_base) = fake_api().await;
    fake.rate_limits.lock().unwrap().push_back(RateLimitReply {
        body_retry_after: None,
        header_retry_after: Some(1),
    });

    let t = T::new();
    t.register(A, None, None).await;
    t.board("factory", &[]).await;
    let task = t.task(A, "factory", "Quiet task").await;
    assert!(t.claim(A, &task).await.0.is_success());

    // Scheduled alert loop ticks every 20 ms; a 429 with HTTP Retry-After: 1 must pause
    // both the alert retry and any concurrent ask send until the full 1s has elapsed.
    let _notifier = Scheduled::start(&t, api_base, |_| {});
    t.advance(stuck_after() + TimeDelta::minutes(1));

    let refused = fake.wait_attempts(1).await;
    assert!(
        refused[0].1,
        "first attempt should be the 429 on stuck alert"
    );
    let rate_limited_at = refused[0].0;

    // Give the alert loop a moment to process the localhost 429 reply and arm the shared
    // cooldown gate, while staying well inside the 1s Retry-After window.
    tokio::time::sleep(Duration::from_millis(50)).await;

    // Create an ask immediately during the cooldown window.
    ask(&t, "Ask created during 429 cooldown").await;

    let sent = fake.wait("sendMessage", 2).await;
    let texts: Vec<&str> = sent.iter().map(|m| m["text"].as_str().unwrap()).collect();
    assert!(
        texts.iter().any(|t| t.starts_with("Stuck: 1 task")),
        "{texts:?}"
    );
    assert!(
        texts
            .iter()
            .any(|t| t.contains("Ask created during 429 cooldown")),
        "{texts:?}"
    );

    let attempts = fake.send_attempts.lock().unwrap().clone();
    assert_eq!(
        attempts.len(),
        3,
        "1 refused + 2 delivered after retry_after"
    );
    for (i, (at, was_refused, _)) in attempts.iter().enumerate().skip(1) {
        assert!(!was_refused, "attempt {i} should succeed");
        let elapsed = at.duration_since(rate_limited_at);
        assert!(
            elapsed >= Duration::from_secs(1),
            "sendMessage attempt {i} fired before Retry-After elapsed: {elapsed:?}"
        );
    }
}

#[tokio::test]
async fn an_ask_withdrawn_during_retry_after_is_not_sent_and_releases_claim() {
    use crate::ops::asks::claim_telegram_send;

    let (fake, api_base) = fake_api().await;
    fake.rate_limits.lock().unwrap().push_back(RateLimitReply {
        body_retry_after: Some(1),
        header_retry_after: None,
    });

    let t = T::new();
    let mut config = TelegramConfig::new(CHAT);
    config.bot_token = Some(TOKEN.to_owned());
    config.api_base = api_base;
    let notifier = spawn_telegram(t.state.clone(), config)
        .unwrap()
        .expect("a token is set");

    t.register(A, None, None).await;
    t.board("factory", &[]).await;
    let ask_id = ask(&t, "Withdraw while waiting on 429").await;

    let attempts = fake.wait_attempts(1).await;
    assert!(attempts[0].1);

    t.ok(
        "POST",
        &format!("/v1/asks/{ask_id}/withdraw"),
        Some(A),
        Some(json!({ "agent": A })),
    )
    .await;

    // Wait until retry_after passes and the notifier releases the claim rather than
    // sending the withdrawn ask.
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let live = t
                .state
                .read(move |cx| {
                    let chat: Option<i64> = cx
                        .db
                        .query_row(
                            "SELECT telegram_chat_id FROM asks WHERE id = ?1",
                            [ask_id],
                            |r| r.get(0),
                        )
                        .unwrap();
                    Ok(chat)
                })
                .await
                .unwrap();
            if live.is_none() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("claim should be released after retry_after elapses");
    assert!(
        fake.calls("sendMessage").is_empty(),
        "withdrawn ask should not be sent after retry_after"
    );
    assert_eq!(fake.send_attempts.lock().unwrap().len(), 1);
    assert!(fake.calls("editMessageText").is_empty());
    let can_claim_again = t
        .state
        .write(move |cx| claim_telegram_send(cx, ask_id, CHAT, false))
        .await
        .unwrap();
    assert!(can_claim_again, "claim should have been released");

    t.state.shutdown();
    tokio::time::timeout(Duration::from_secs(10), notifier)
        .await
        .expect("the notifier stops on shutdown")
        .unwrap();
}

#[tokio::test]
async fn shutdown_during_long_retry_after_stops_promptly_and_releases_claim() {
    use crate::ops::asks::claim_telegram_send;

    let (fake, api_base) = fake_api().await;
    fake.rate_limits.lock().unwrap().push_back(RateLimitReply {
        body_retry_after: Some(60),
        header_retry_after: None,
    });

    let t = T::new();
    let mut config = TelegramConfig::new(CHAT);
    config.bot_token = Some(TOKEN.to_owned());
    config.api_base = api_base;
    let notifier = spawn_telegram(t.state.clone(), config)
        .unwrap()
        .expect("a token is set");

    t.register(A, None, None).await;
    t.board("factory", &[]).await;
    let ask_id = ask(&t, "Shutdown during 60s retry_after").await;

    let attempts = fake.wait_attempts(1).await;
    assert!(attempts[0].1);

    t.state.shutdown();
    tokio::time::timeout(Duration::from_secs(2), notifier)
        .await
        .expect("notifier should stop immediately rather than wait 60s")
        .unwrap();

    let can_claim_again = t
        .state
        .write(move |cx| claim_telegram_send(cx, ask_id, CHAT, false))
        .await
        .unwrap();
    assert!(
        can_claim_again,
        "unfinished send claim should be released on shutdown"
    );
}
