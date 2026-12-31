//! The event feed: a JSON page, or a server-sent event stream that resumes from
//! `Last-Event-ID`.

use std::convert::Infallible;

use axum::response::sse::{Event as SseEvent, KeepAlive, Sse};
use board_proto::{
    BoardSlug, EVENTS_LIMIT_DEFAULT, EVENTS_LIMIT_MAX, Event, EventType, EventsPage,
    RUN_EVENTS_LIMIT_MAX, RunEventRecord, RunId,
};
use futures_util::{Stream, StreamExt};
use tokio::sync::{broadcast, mpsc};
use tokio_stream::wrappers::ReceiverStream;

use crate::db::{Ctx, enum_str};
use crate::error::Result;
use crate::ops::runs;
use crate::ops::tasks::Since;
use crate::state::AppState;
use crate::store::{
    NamedParams, latest_events, latest_events_since_at, load_events, load_events_since_at,
};

/// Events per page when the request names no limit, and the most it may ask for.
pub(crate) const DEFAULT_LIMIT: u32 = EVENTS_LIMIT_DEFAULT;
pub(crate) const MAX_LIMIT: u32 = EVENTS_LIMIT_MAX;

pub(crate) fn page(
    cx: &Ctx<'_>,
    since: i64,
    board: Option<&BoardSlug>,
    types: &[EventType],
    limit: u32,
) -> Result<EventsPage> {
    page_query(
        cx,
        Some(Since::Seq(since)),
        None,
        board,
        types,
        limit,
        false,
    )
}

pub(crate) fn page_query(
    cx: &Ctx<'_>,
    since: Option<Since>,
    before: Option<i64>,
    board: Option<&BoardSlug>,
    types: &[EventType],
    limit: u32,
    latest: bool,
) -> Result<EventsPage> {
    let type_names: Vec<String> = types.iter().map(enum_str).collect();
    let type_param_names: Vec<String> =
        (0..type_names.len()).map(|i| format!(":type{i}")).collect();
    let board_str = board.map(BoardSlug::as_str);
    let mut clauses: Vec<String> = Vec::new();
    let mut params: NamedParams<'_> = Vec::new();
    if let Some(ref b) = before {
        clauses.push("seq < :before".to_owned());
        params.push((":before", b));
    }
    if let Some(ref b) = board_str {
        clauses.push("board = :board".to_owned());
        params.push((":board", b));
    }
    if !type_names.is_empty() {
        clauses.push(format!("type IN ({})", type_param_names.join(", ")));
        for (name, val) in type_param_names.iter().zip(type_names.iter()) {
            params.push((name.as_str(), val));
        }
    }
    let filter = if clauses.is_empty() {
        "1 = 1".to_owned()
    } else {
        clauses.join(" AND ")
    };
    let events = match (since, latest) {
        (None, false) => load_events(cx, &filter, &params, 0, limit)?,
        (Some(Since::Seq(seq)), false) => load_events(cx, &filter, &params, seq, limit)?,
        (Some(Since::At(at)), false) => {
            load_events_since_at(cx, &filter, &params, at.timestamp_millis(), limit)?
        }
        (None, true) => {
            let mut ev = latest_events(cx, &filter, &params, 0, limit)?;
            ev.reverse();
            ev
        }
        (Some(Since::Seq(seq)), true) => {
            let mut ev = latest_events(cx, &filter, &params, seq, limit)?;
            ev.reverse();
            ev
        }
        (Some(Since::At(at)), true) => {
            let mut ev =
                latest_events_since_at(cx, &filter, &params, at.timestamp_millis(), limit)?;
            ev.reverse();
            ev
        }
    };
    let next_since = match events.last() {
        Some(last) => last.seq,
        None => match (since, latest) {
            (None, false) => 0,
            (Some(Since::Seq(seq)), _) => seq,
            (Some(Since::At(_)), _) | (None, true) => cx.max_seq()?,
        },
    };
    Ok(EventsPage { events, next_since })
}

fn to_sse(event: &Event) -> SseEvent {
    SseEvent::default()
        .id(event.seq.to_string())
        .data(serde_json::to_string(event).expect("events serialize"))
}

/// Streams events after `since`: first the backlog from the database, then live events as
/// they commit. Ends when the client goes away or the server shuts down.
pub(crate) fn stream(
    state: AppState,
    since: i64,
    board: Option<BoardSlug>,
    types: Vec<EventType>,
) -> Sse<impl Stream<Item = std::result::Result<SseEvent, Infallible>>> {
    let (tx, rx) = mpsc::channel::<Event>(256);
    // Subscribe before reading the backlog so nothing committed in between is missed;
    // duplicates are dropped by sequence number.
    let mut live = state.db().subscribe();
    tokio::spawn(async move {
        let mut last = since;
        if !send_backlog(&state, &tx, &mut last, board.as_ref(), &types).await {
            return;
        }
        loop {
            tokio::select! {
                () = state.stopped() => return,
                () = tx.closed() => return,
                received = live.recv() => match received {
                    Ok(event) => {
                        if event.seq <= last {
                            continue;
                        }
                        last = event.seq;
                        let wanted = board.as_ref().is_none_or(|b| event.board.as_ref() == Some(b))
                            && (types.is_empty() || types.contains(&event.event_type));
                        if wanted && tx.send(event).await.is_err() {
                            return;
                        }
                    }
                    Err(broadcast::error::RecvError::Lagged(_)) => {
                        if !send_backlog(&state, &tx, &mut last, board.as_ref(), &types).await {
                            return;
                        }
                    }
                    Err(broadcast::error::RecvError::Closed) => return,
                },
            }
        }
    });
    Sse::new(ReceiverStream::new(rx).map(|event| Ok(to_sse(&event))))
        .keep_alive(KeepAlive::default())
}

/// Sends stored events after `last`; false when the stream should end.
async fn send_backlog(
    state: &AppState,
    tx: &mpsc::Sender<Event>,
    last: &mut i64,
    board: Option<&BoardSlug>,
    types: &[EventType],
) -> bool {
    loop {
        let since = *last;
        let board_owned = board.cloned();
        let types_owned = types.to_vec();
        let page = match state
            .read(move |cx| page(cx, since, board_owned.as_ref(), &types_owned, MAX_LIMIT))
            .await
        {
            Ok(page) => page,
            Err(error) => {
                tracing::error!(%error, "event stream backlog failed");
                return false;
            }
        };
        let full = page.events.len() as u32 == MAX_LIMIT;
        for event in page.events {
            *last = event.seq;
            if tx.send(event).await.is_err() {
                return false;
            }
        }
        if !full {
            return true;
        }
    }
}

fn run_event_to_sse(event: &RunEventRecord) -> SseEvent {
    SseEvent::default()
        .id(event.seq.to_string())
        .data(serde_json::to_string(event).expect("run events serialize"))
}

/// Streams live structured events for `run_id` after `after_seq`: subscribes before reading
/// the stored backlog so nothing committed in between is missed, drops duplicates by `seq`,
/// and recovers from broadcast lag by re-reading the backlog. Ends when the client
/// disconnects or the server shuts down.
pub(crate) fn run_stream(
    state: AppState,
    run_id: RunId,
    after_seq: i64,
) -> Sse<impl Stream<Item = std::result::Result<SseEvent, Infallible>>> {
    let (tx, rx) = mpsc::channel::<RunEventRecord>(256);
    let mut live = state.db().subscribe_run_events();
    tokio::spawn(async move {
        let mut last = after_seq;
        if !send_run_backlog(&state, &tx, &run_id, &mut last).await {
            return;
        }
        loop {
            tokio::select! {
                () = state.stopped() => return,
                () = tx.closed() => return,
                received = live.recv() => match received {
                    Ok(event) => {
                        if event.run_id != run_id || event.seq <= last {
                            continue;
                        }
                        last = event.seq;
                        if tx.send(event).await.is_err() {
                            return;
                        }
                    }
                    Err(broadcast::error::RecvError::Lagged(_)) => {
                        if !send_run_backlog(&state, &tx, &run_id, &mut last).await {
                            return;
                        }
                    }
                    Err(broadcast::error::RecvError::Closed) => return,
                },
            }
        }
    });
    Sse::new(ReceiverStream::new(rx).map(|event| Ok(run_event_to_sse(&event))))
        .keep_alive(KeepAlive::default())
}

async fn send_run_backlog(
    state: &AppState,
    tx: &mpsc::Sender<RunEventRecord>,
    run_id: &RunId,
    last: &mut i64,
) -> bool {
    loop {
        let after = *last;
        let id = run_id.clone();
        let batch = match state
            .read(move |cx| runs::list_events(cx, &id, Some(after), RUN_EVENTS_LIMIT_MAX))
            .await
        {
            Ok(batch) => batch,
            Err(error) => {
                tracing::error!(%error, "run event stream backlog failed");
                return false;
            }
        };
        let full = batch.len() as u32 == RUN_EVENTS_LIMIT_MAX;
        for event in batch {
            *last = event.seq;
            if tx.send(event).await.is_err() {
                return false;
            }
        }
        if !full {
            return true;
        }
    }
}
