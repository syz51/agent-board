//! Minimal WHATWG Server-Sent Events (`text/event-stream`) parser for byte streams.
//!
//! Replaces `eventsource-stream` (affected by RUSTSEC-2026-0733: panics when a stream begins
//! with a UTF-8 byte order mark). Handles leading UTF-8 BOMs across arbitrary chunk
//! boundaries, `\r\n` / `\n` / `\r` line endings, and multi-byte UTF-8 sequences split across
//! chunks without `unsafe` code.

use std::fmt;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;

use futures_util::Stream;

const UTF8_BOM: [u8; 3] = [0xEF, 0xBB, 0xBF];
const SHRINK_THRESHOLD: usize = 64 * 1024;
const SHRINK_TARGET: usize = 8 * 1024;
const COMPACT_THRESHOLD: usize = 4096;

/// One dispatched Server-Sent Event.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Event {
    /// Event type (`"message"` when no `event:` field was set).
    pub event: String,
    /// Joined `data:` lines for this event.
    pub data: String,
    /// Last event ID in effect when this event was dispatched.
    pub id: String,
    /// Reconnection time specified by a `retry:` field in this event, if any.
    pub retry: Option<Duration>,
}

/// Failure reading or decoding an SSE stream.
#[derive(Debug)]
pub enum EventStreamError<E> {
    /// A line in the stream was not valid UTF-8.
    Utf8(std::str::Utf8Error),
    /// The underlying byte stream returned an error.
    Transport(E),
}

impl<E: fmt::Display> fmt::Display for EventStreamError<E> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Utf8(err) => write!(f, "UTF-8 error: {err}"),
            Self::Transport(err) => write!(f, "transport error: {err}"),
        }
    }
}

impl<E: std::error::Error + 'static> std::error::Error for EventStreamError<E> {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Utf8(err) => Some(err),
            Self::Transport(err) => Some(err),
        }
    }
}

/// Extension trait turning any byte-chunk stream into an [`EventStream`].
pub trait Eventsource: Sized {
    /// Parses this stream of byte chunks as Server-Sent Events.
    fn eventsource(self) -> EventStream<Self>;
}

impl<S, B, E> Eventsource for S
where
    S: Stream<Item = Result<B, E>>,
    B: AsRef<[u8]>,
{
    fn eventsource(self) -> EventStream<Self> {
        EventStream::new(self)
    }
}

#[derive(Default)]
struct ParserState {
    event_type: String,
    data: String,
    last_event_id: String,
    retry: Option<Duration>,
}

impl ParserState {
    fn handle_line(&mut self, line: &str) -> Option<Event> {
        if line.is_empty() {
            return self.dispatch();
        }
        if line.starts_with(':') {
            return None;
        }
        let (field, value) = match line.split_once(':') {
            Some((field, rest)) => (field, rest.strip_prefix(' ').unwrap_or(rest)),
            None => (line, ""),
        };
        match field {
            "event" => {
                self.event_type.clear();
                self.event_type.push_str(value);
            }
            "data" => {
                self.data.push_str(value);
                self.data.push('\n');
            }
            "id" => {
                if !value.contains('\0') {
                    self.last_event_id.clear();
                    self.last_event_id.push_str(value);
                }
            }
            "retry" => {
                if !value.is_empty()
                    && value.bytes().all(|b| b.is_ascii_digit())
                    && let Ok(ms) = value.parse::<u64>()
                {
                    self.retry = Some(Duration::from_millis(ms));
                }
            }
            _ => {}
        }
        None
    }

    fn dispatch(&mut self) -> Option<Event> {
        if self.data.is_empty() {
            self.event_type.clear();
            self.retry = None;
            return None;
        }
        if self.data.ends_with('\n') {
            self.data.pop();
        }
        let event = if self.event_type.is_empty() {
            "message".to_owned()
        } else {
            std::mem::take(&mut self.event_type)
        };
        let data = std::mem::take(&mut self.data);
        let retry = self.retry.take();
        Some(Event {
            event,
            data,
            id: self.last_event_id.clone(),
            retry,
        })
    }
}

/// Streaming WHATWG SSE parser over a chunked byte stream.
pub struct EventStream<S> {
    stream: Pin<Box<S>>,
    raw: Vec<u8>,
    pos: usize,
    checked_bom: bool,
    skip_leading_lf: bool,
    eof: bool,
    parser: ParserState,
}

impl<S> EventStream<S> {
    /// Creates an SSE parser wrapping `stream`.
    pub fn new(stream: S) -> Self {
        Self {
            stream: Box::pin(stream),
            raw: Vec::new(),
            pos: 0,
            checked_bom: false,
            skip_leading_lf: false,
            eof: false,
            parser: ParserState::default(),
        }
    }

    fn remaining(&self) -> &[u8] {
        &self.raw[self.pos..]
    }

    fn consume(&mut self, n: usize) {
        self.pos += n;
        if self.pos >= self.raw.len() {
            self.raw.clear();
            self.pos = 0;
            if self.raw.capacity() > SHRINK_THRESHOLD {
                self.raw.shrink_to(SHRINK_TARGET);
            }
        }
    }

    fn push_bytes(&mut self, bytes: &[u8]) {
        if bytes.is_empty() {
            return;
        }
        if self.pos >= COMPACT_THRESHOLD && self.pos * 2 >= self.raw.len() {
            self.raw.drain(..self.pos);
            self.pos = 0;
        }
        self.raw.extend_from_slice(bytes);
    }

    /// Strips at most one leading UTF-8 BOM (`EF BB BF`) from the beginning of the stream.
    /// Returns `false` only when more bytes are needed to decide whether the stream starts with
    /// a BOM.
    fn resolve_leading_bom(&mut self) -> bool {
        if self.checked_bom {
            return true;
        }
        let rem = self.remaining();
        if rem.len() >= UTF8_BOM.len() {
            if rem.starts_with(&UTF8_BOM) {
                self.consume(UTF8_BOM.len());
            }
            self.checked_bom = true;
            return true;
        }
        if !self.eof && UTF8_BOM.starts_with(rem) {
            return false;
        }
        self.checked_bom = true;
        true
    }

    /// Extracts the next complete line (`\r\n`, `\n`, or `\r`), returning `None` when more bytes
    /// are needed.
    fn next_line_bounds(&mut self) -> Option<(usize, usize, usize)> {
        if self.skip_leading_lf {
            let rem = self.remaining();
            if rem.is_empty() {
                return None;
            }
            if rem[0] == b'\n' {
                self.consume(1);
            }
            self.skip_leading_lf = false;
        }

        let rem = self.remaining();
        let rel_end = rem.iter().position(|&b| b == b'\r' || b == b'\n')?;
        let start = self.pos;
        let end = start + rel_end;
        let ended_with_cr = rem[rel_end] == b'\r';
        if ended_with_cr {
            self.skip_leading_lf = true;
        }
        Some((start, end, rel_end + 1))
    }
}

impl<S, B, E> Stream for EventStream<S>
where
    S: Stream<Item = Result<B, E>>,
    B: AsRef<[u8]>,
{
    type Item = Result<Event, EventStreamError<E>>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        loop {
            if this.resolve_leading_bom() {
                while let Some((start, end, advance)) = this.next_line_bounds() {
                    let parsed = match std::str::from_utf8(&this.raw[start..end]) {
                        Ok(line) => Ok(this.parser.handle_line(line)),
                        Err(err) => Err(EventStreamError::Utf8(err)),
                    };
                    this.consume(advance);
                    match parsed {
                        Ok(Some(event)) => return Poll::Ready(Some(Ok(event))),
                        Ok(None) => {}
                        Err(err) => return Poll::Ready(Some(Err(err))),
                    }
                }
            }

            if this.eof {
                if this.skip_leading_lf && this.remaining().first() == Some(&b'\n') {
                    this.consume(1);
                }
                this.skip_leading_lf = false;
                if !this.remaining().is_empty() {
                    let utf8 = std::str::from_utf8(this.remaining()).err();
                    this.raw.clear();
                    this.pos = 0;
                    if let Some(err) = utf8 {
                        return Poll::Ready(Some(Err(EventStreamError::Utf8(err))));
                    }
                }
                return Poll::Ready(None);
            }

            match this.stream.as_mut().poll_next(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Some(Ok(chunk))) => this.push_bytes(chunk.as_ref()),
                Poll::Ready(Some(Err(err))) => {
                    return Poll::Ready(Some(Err(EventStreamError::Transport(err))));
                }
                Poll::Ready(None) => {
                    this.eof = true;
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::convert::Infallible;
    use std::time::Duration;

    use futures_util::{StreamExt, stream};

    use super::{Event, EventStreamError, Eventsource};

    async fn collect_chunks(
        chunks: Vec<&[u8]>,
    ) -> Vec<Result<Event, EventStreamError<Infallible>>> {
        let s = stream::iter(chunks.into_iter().map(Ok::<_, Infallible>));
        s.eventsource().collect().await
    }

    #[tokio::test]
    async fn strips_leading_utf8_bom_without_panicking() {
        // RUSTSEC-2026-0733 regression: single chunk starting with UTF-8 BOM.
        let events = collect_chunks(vec![b"\xEF\xBB\xBFid: 1\ndata: {\"ok\":true}\n\n"]).await;
        assert_eq!(events.len(), 1);
        let ev = events[0].as_ref().unwrap();
        assert_eq!(ev.event, "message");
        assert_eq!(ev.id, "1");
        assert_eq!(ev.data, "{\"ok\":true}");
    }

    #[tokio::test]
    async fn strips_leading_utf8_bom_split_across_chunks() {
        let events = collect_chunks(vec![
            &[0xEF],
            &[0xBB],
            &[0xBF],
            b"data: after split bom\n\n",
        ])
        .await;
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].as_ref().unwrap().data, "after split bom");
    }

    #[tokio::test]
    async fn strips_only_one_leading_utf8_bom() {
        // Per WHATWG SSE, only one leading BOM is removed; a second BOM stays part of the line.
        let events = collect_chunks(vec![
            b"\xEF\xBB\xBF\xEF\xBB\xBFdata: ignored\ndata: kept\n\n",
        ])
        .await;
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].as_ref().unwrap().data, "kept");
    }

    #[tokio::test]
    async fn preserves_non_bom_multibyte_utf8_at_start_and_across_chunks() {
        // U+FEC0 is EF BB 80 (shares first two bytes with BOM); U+FFFD is EF BF BD; '中' is E4 B8 AD.
        let leading_near_bom = collect_chunks(vec![
            &[0xEF, 0xBB],
            &[0x80, b'\n'],
            b"data: after near bom\n\n",
        ])
        .await;
        assert_eq!(leading_near_bom.len(), 1);
        assert_eq!(leading_near_bom[0].as_ref().unwrap().data, "after near bom");

        let events = collect_chunks(vec![
            b"data: ",
            &[0xE4, 0xB8],
            &[0xAD, b' '],
            &[0xEF, 0xBF],
            &[0xBD],
            b"\n\n",
        ])
        .await;
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].as_ref().unwrap().data, "中 \u{FFFD}");
    }

    #[tokio::test]
    async fn handles_crlf_lf_and_cr_line_endings_across_chunks() {
        let events = collect_chunks(vec![
            b"data: line1\r",
            b"\ndata: line2\r\n\r",
            b"\ndata: second\r\r",
            b"data: third\n\n",
        ])
        .await;
        let datas: Vec<&str> = events
            .iter()
            .map(|r| r.as_ref().unwrap().data.as_str())
            .collect();
        assert_eq!(datas, vec!["line1\nline2", "second", "third"]);
    }

    #[tokio::test]
    async fn implements_whatwg_field_and_dispatch_rules() {
        let input = concat!(
            ": keep-alive comment\n\n",
            "event: custom\n",
            "id: 42\n",
            "retry: 1500\n",
            "data:  two leading spaces\n",
            ": comment inside event\n",
            "data:\ttab\n",
            "unknown: ignored\n\n",
            "event: orphan\n\n",
            "id: bad\0id\n",
            "retry: nope\n",
            "data\n\n",
            "id:\n",
            "data: reset-id\n\n",
            "data: incomplete-at-eof",
        );
        let events = collect_chunks(vec![input.as_bytes()]).await;
        assert_eq!(events.len(), 3);

        let e0 = events[0].as_ref().unwrap();
        assert_eq!(e0.event, "custom");
        assert_eq!(e0.id, "42");
        assert_eq!(e0.retry, Some(Duration::from_millis(1500)));
        assert_eq!(e0.data, " two leading spaces\n\ttab");

        // Orphan event type was reset; NUL id was ignored (kept "42"); empty `data` dispatches "".
        let e1 = events[1].as_ref().unwrap();
        assert_eq!(e1.event, "message");
        assert_eq!(e1.id, "42");
        assert_eq!(e1.retry, None);
        assert_eq!(e1.data, "");

        let e2 = events[2].as_ref().unwrap();
        assert_eq!(e2.event, "message");
        assert_eq!(e2.id, "");
        assert_eq!(e2.data, "reset-id");
    }

    #[tokio::test]
    async fn reports_transport_and_utf8_errors() {
        let s = stream::iter(vec![
            Ok::<&[u8], &str>(b"data: ok\n\n"),
            Err("connection reset"),
        ]);
        let items: Vec<_> = s.eventsource().collect().await;
        assert_eq!(items.len(), 2);
        assert_eq!(items[0].as_ref().unwrap().data, "ok");
        assert!(matches!(
            items[1],
            Err(EventStreamError::Transport("connection reset"))
        ));

        let bad_eof = collect_chunks(vec![&[0xEF, 0xBB]]).await;
        assert_eq!(bad_eof.len(), 1);
        assert!(matches!(bad_eof[0], Err(EventStreamError::Utf8(_))));

        let bad_line = collect_chunks(vec![b"data: \xFF\ndata: ok\n\n"]).await;
        assert_eq!(bad_line.len(), 2);
        assert!(matches!(bad_line[0], Err(EventStreamError::Utf8(_))));
        assert_eq!(bad_line[1].as_ref().unwrap().data, "ok");
    }

    #[tokio::test]
    async fn handles_single_byte_streaming_without_stalling() {
        let payload = b"\xEF\xBB\xBF: ping\n\nid: 7\ndata: {\"seq\":7}\n\n";
        let chunks: Vec<&[u8]> = payload.chunks(1).collect();
        let events = collect_chunks(chunks).await;
        assert_eq!(events.len(), 1);
        let ev = events[0].as_ref().unwrap();
        assert_eq!(ev.id, "7");
        assert_eq!(ev.data, "{\"seq\":7}");
    }
}
