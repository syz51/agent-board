//! Compact, lossless-drilldown reader for ACP JSONL run transcripts
//! (`$BOARD_HOME/state/transcripts/<run-id>.jsonl` and archived `transcript_uri` objects).
//!
//! Coalesces streaming JSON-RPC chunks (`agent_message_chunk`, `tool_call`, `tool_call_update`,
//! prompts/steers, terminal/RPC errors, runner records, stderr) into 1-based numbered entries
//! (`#1`, `#2`, …). The default view bounds verbose passing tool outputs and long initial prompts
//! while preserving final assistant replies and failure details, marking every clipped entry with
//! its `#N` index and exact omitted size (chars and lines). `--entry <N>` prints that single
//! entry completely unclipped, and `--raw` outputs the raw JSONL verbatim.

use anyhow::{Context, Result, anyhow, bail};
use serde::Serialize;
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::collections::{HashMap, HashSet};
use std::fmt::Write as _;
use std::path::{Path, PathBuf};
use std::time::Duration;

use crate::config::ArchiveConfig;

/// Default timeout for `[archive] fetch_command` when fetching a cross-device transcript.
const ARCHIVE_FETCH_TIMEOUT: Duration = Duration::from_secs(60);

/// Default bounding thresholds for the compact `--transcript` view.
const PROMPT_MAX_CHARS: usize = 600;
const PROMPT_MAX_LINES: usize = 12;
const STEER_MAX_CHARS: usize = 1_200;
const STEER_MAX_LINES: usize = 20;
const PASSING_TOOL_MAX_CHARS: usize = 400;
const PASSING_TOOL_MAX_LINES: usize = 8;
const PASSING_TOOL_INPUT_MAX_CHARS: usize = 240;
const ERROR_OR_INTERMEDIATE_MAX_CHARS: usize = 4_000;
const ERROR_OR_INTERMEDIATE_MAX_LINES: usize = 60;
const FAILING_TOOL_INPUT_MAX_CHARS: usize = 500;

/// Where the raw transcript bytes were loaded from.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum TranscriptSource {
    Local,
    Archive,
}

impl TranscriptSource {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Local => "local",
            Self::Archive => "archive",
        }
    }
}

/// Kind of a coalesced numbered entry in a parsed ACP transcript.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum EntryKind {
    Prompt,
    Steer,
    Assistant,
    Tool,
    Error,
    Runner,
    Stderr,
}

impl EntryKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Prompt => "prompt",
            Self::Steer => "steer",
            Self::Assistant => "assistant",
            Self::Tool => "tool",
            Self::Error => "error",
            Self::Runner => "runner",
            Self::Stderr => "stderr",
        }
    }
}

/// Token usage summary extracted from ACP `session/prompt` results or `usage_update` events.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct TranscriptUsage {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub input_tokens: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub output_tokens: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cached_read_tokens: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub thought_tokens: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub total_tokens: Option<u64>,
}

impl TranscriptUsage {
    pub fn is_empty(&self) -> bool {
        self.input_tokens.is_none()
            && self.output_tokens.is_none()
            && self.cached_read_tokens.is_none()
            && self.thought_tokens.is_none()
            && self.total_tokens.is_none()
    }
}

/// One full, unclipped coalesced entry in a transcript.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TranscriptEntry {
    pub index: usize,
    pub at: Option<String>,
    pub kind: EntryKind,
    pub title: Option<String>,
    pub status: Option<String>,
    pub is_error: bool,
    pub tool_name: Option<String>,
    pub tool_call_id: Option<String>,
    pub exit_code: Option<i32>,
    pub input: Option<String>,
    pub body: String,
}

/// Coalesced transcript parsed from raw ACP JSONL.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParsedTranscript {
    pub entries: Vec<TranscriptEntry>,
    pub total_records: usize,
    pub thought_chunks: usize,
    pub stop_reason: Option<String>,
    pub usage: TranscriptUsage,
}

/// Rendered (possibly bounded) view of a single entry, also used for `--json` output.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct EntryView {
    pub index: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub at: Option<String>,
    pub kind: EntryKind,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub status: Option<String>,
    pub is_error: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tool_name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub exit_code: Option<i32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub input: Option<String>,
    pub text: String,
    pub clipped: bool,
    pub total_chars: usize,
    pub total_lines: usize,
    pub omitted_chars: usize,
    pub omitted_lines: usize,
}

/// Structured `--json` envelope for `board logs <run-id> --transcript`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct TranscriptView {
    pub run_id: String,
    pub source: TranscriptSource,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub transcript_uri: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub transcript_sha256: Option<String>,
    pub total_records: usize,
    pub total_entries: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub stop_reason: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub usage: Option<TranscriptUsage>,
    pub entries: Vec<EntryView>,
}

/// Structured `--json` envelope for `board logs <run-id> --transcript --entry <N>`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct SingleEntryView {
    pub run_id: String,
    pub source: TranscriptSource,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub transcript_uri: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub transcript_sha256: Option<String>,
    pub total_entries: usize,
    pub entry: EntryView,
}

/// Parses raw ACP JSONL transcript text into coalesced 1-based entries.
pub fn parse_acp_jsonl(raw: &str) -> ParsedTranscript {
    let mut entries: Vec<TranscriptEntry> = Vec::new();
    let mut total_records = 0usize;
    let mut thought_chunks = 0usize;
    let mut stop_reason: Option<String> = None;
    let mut prompt_usage = TranscriptUsage::default();
    let mut update_usage = TranscriptUsage::default();

    let mut prompt_count = 0usize;
    let mut prompt_rpc_ids: HashSet<String> = HashSet::new();
    let mut open_assistant: Option<(Option<String>, usize)> = None;
    let mut open_stderr: Option<usize> = None;
    let mut open_stdout_raw: Option<usize> = None;
    let mut tool_entries: HashMap<String, usize> = HashMap::new();

    for (line_idx, raw_line) in raw.lines().enumerate() {
        let trimmed = raw_line.trim();
        if trimmed.is_empty() {
            continue;
        }
        total_records += 1;

        let Ok(rec) = serde_json::from_str::<Value>(trimmed) else {
            open_assistant = None;
            open_stderr = None;
            open_stdout_raw = None;
            entries.push(TranscriptEntry {
                index: 0,
                at: None,
                kind: EntryKind::Error,
                title: Some(format!("malformed jsonl line {}", line_idx + 1)),
                status: None,
                is_error: true,
                tool_name: None,
                tool_call_id: None,
                exit_code: None,
                input: None,
                body: trimmed.to_owned(),
            });
            continue;
        };

        let at = rec.get("at").and_then(Value::as_str).map(str::to_owned);
        let dir = rec.get("dir").and_then(Value::as_str).unwrap_or("");
        let payload = rec.get("payload").unwrap_or(&rec);

        match dir {
            "stderr" => {
                open_assistant = None;
                open_stdout_raw = None;
                let line = payload
                    .get("line")
                    .and_then(Value::as_str)
                    .map(str::to_owned)
                    .unwrap_or_else(|| compact_json(payload));
                if let Some(idx) = open_stderr {
                    if !entries[idx].body.is_empty() {
                        entries[idx].body.push('\n');
                    }
                    entries[idx].body.push_str(&line);
                } else {
                    let idx = entries.len();
                    entries.push(TranscriptEntry {
                        index: 0,
                        at,
                        kind: EntryKind::Stderr,
                        title: Some("stderr".to_owned()),
                        status: None,
                        is_error: true,
                        tool_name: None,
                        tool_call_id: None,
                        exit_code: None,
                        input: None,
                        body: line,
                    });
                    open_stderr = Some(idx);
                }
            }
            "stdout_raw" => {
                open_assistant = None;
                open_stderr = None;
                let line = payload
                    .get("line")
                    .and_then(Value::as_str)
                    .map(str::to_owned)
                    .unwrap_or_else(|| compact_json(payload));
                if let Some(idx) = open_stdout_raw {
                    if !entries[idx].body.is_empty() {
                        entries[idx].body.push('\n');
                    }
                    entries[idx].body.push_str(&line);
                } else {
                    let idx = entries.len();
                    entries.push(TranscriptEntry {
                        index: 0,
                        at,
                        kind: EntryKind::Runner,
                        title: Some("stdout_raw".to_owned()),
                        status: None,
                        is_error: false,
                        tool_name: None,
                        tool_call_id: None,
                        exit_code: None,
                        input: None,
                        body: line,
                    });
                    open_stdout_raw = Some(idx);
                }
            }
            "runner" => {
                open_assistant = None;
                open_stderr = None;
                open_stdout_raw = None;
                entries.push(parse_runner_entry(at, payload));
            }
            "client" => {
                open_stderr = None;
                open_stdout_raw = None;
                let method = payload.get("method").and_then(Value::as_str);
                match method {
                    Some("session/prompt") => {
                        open_assistant = None;
                        prompt_count += 1;
                        if let Some(rpc_id) = rpc_id_key(payload.get("id")) {
                            prompt_rpc_ids.insert(rpc_id);
                        }
                        let kind = if prompt_count == 1 {
                            EntryKind::Prompt
                        } else {
                            EntryKind::Steer
                        };
                        let body = extract_prompt_text(payload.get("params"));
                        entries.push(TranscriptEntry {
                            index: 0,
                            at,
                            kind,
                            title: None,
                            status: None,
                            is_error: false,
                            tool_name: None,
                            tool_call_id: None,
                            exit_code: None,
                            input: None,
                            body,
                        });
                    }
                    Some("session/cancel") => {
                        open_assistant = None;
                        entries.push(TranscriptEntry {
                            index: 0,
                            at,
                            kind: EntryKind::Runner,
                            title: Some("session/cancel".to_owned()),
                            status: Some("cancelled".to_owned()),
                            is_error: true,
                            tool_name: None,
                            tool_call_id: None,
                            exit_code: None,
                            input: None,
                            body: payload
                                .get("params")
                                .map(compact_json)
                                .unwrap_or_else(|| "cancel requested".to_owned()),
                        });
                    }
                    _ => {
                        // Handshake (`initialize`, `session/new`, `session/load`,
                        // `session/set_config_option`) and permission RPC replies are
                        // protocol scaffolding; runner permission records capture decisions.
                        if let Some(err_obj) = payload.get("error") {
                            open_assistant = None;
                            entries.push(parse_rpc_error_entry(at, "client", payload, err_obj));
                        }
                    }
                }
            }
            "agent" => {
                open_stderr = None;
                open_stdout_raw = None;
                if let Some(err_obj) = payload.get("error") {
                    open_assistant = None;
                    entries.push(parse_rpc_error_entry(at, "agent", payload, err_obj));
                    continue;
                }

                let method = payload.get("method").and_then(Value::as_str);
                if method == Some("session/update") {
                    let params = payload.get("params").unwrap_or(&Value::Null);
                    let update = params.get("update").unwrap_or(params);
                    let update_type = update
                        .get("sessionUpdate")
                        .or_else(|| update.get("type"))
                        .or_else(|| update.get("kind"))
                        .and_then(Value::as_str)
                        .unwrap_or("");
                    match update_type {
                        "agent_message_chunk" => {
                            let text = extract_chunk_text(update);
                            if text.is_empty() {
                                continue;
                            }
                            let msg_id = update
                                .get("messageId")
                                .or_else(|| update.get("message_id"))
                                .and_then(Value::as_str)
                                .map(str::to_owned);
                            let can_append = match &open_assistant {
                                Some((Some(prev_id), _)) => {
                                    msg_id.as_deref() == Some(prev_id.as_str())
                                }
                                Some((None, _)) => msg_id.is_none(),
                                None => false,
                            };
                            if can_append && let Some((_, idx)) = &open_assistant {
                                entries[*idx].body.push_str(&text);
                            } else {
                                let idx = entries.len();
                                entries.push(TranscriptEntry {
                                    index: 0,
                                    at,
                                    kind: EntryKind::Assistant,
                                    title: None,
                                    status: None,
                                    is_error: false,
                                    tool_name: None,
                                    tool_call_id: None,
                                    exit_code: None,
                                    input: None,
                                    body: text,
                                });
                                open_assistant = Some((msg_id, idx));
                            }
                        }
                        "agent_thought_chunk" => {
                            thought_chunks += 1;
                        }
                        "usage_update" => {
                            merge_usage(&mut update_usage, update);
                        }
                        "available_commands_update" | "session_info_update" => {}
                        "tool_call" | "tool_call_update" => {
                            open_assistant = None;
                            upsert_tool_entry(&mut entries, &mut tool_entries, at, update);
                        }
                        _ => {}
                    }
                } else if let Some(result) = payload.get("result") {
                    let is_prompt_resp = rpc_id_key(payload.get("id"))
                        .is_some_and(|id| prompt_rpc_ids.contains(&id))
                        || result.get("stopReason").is_some()
                        || result.get("stop_reason").is_some();
                    if is_prompt_resp {
                        open_assistant = None;
                        if let Some(sr) = result
                            .get("stopReason")
                            .or_else(|| result.get("stop_reason"))
                            .and_then(Value::as_str)
                        {
                            stop_reason = Some(sr.to_owned());
                            if sr != "end_turn" {
                                entries.push(TranscriptEntry {
                                    index: 0,
                                    at,
                                    kind: EntryKind::Error,
                                    title: Some(format!("stop_reason: {sr}")),
                                    status: Some(sr.to_owned()),
                                    is_error: true,
                                    tool_name: None,
                                    tool_call_id: None,
                                    exit_code: None,
                                    input: None,
                                    body: compact_json(result),
                                });
                            }
                        }
                        if let Some(usage) = result.get("usage") {
                            merge_usage(&mut prompt_usage, usage);
                        }
                    }
                }
            }
            _ => {
                // Unknown envelope direction (or non-ACP JSONL record): preserve concisely.
                open_assistant = None;
                open_stderr = None;
                open_stdout_raw = None;
                let summary = rec
                    .get("summary")
                    .and_then(Value::as_str)
                    .map(str::to_owned)
                    .unwrap_or_else(|| compact_json(&rec));
                let kind_label = rec
                    .get("kind")
                    .and_then(Value::as_str)
                    .map(str::to_owned)
                    .or_else(|| (!dir.is_empty()).then(|| dir.to_owned()));
                let is_err = matches!(
                    rec.get("kind").and_then(Value::as_str),
                    Some("error" | "failed")
                );
                entries.push(TranscriptEntry {
                    index: 0,
                    at,
                    kind: if is_err {
                        EntryKind::Error
                    } else {
                        EntryKind::Runner
                    },
                    title: kind_label,
                    status: None,
                    is_error: is_err,
                    tool_name: None,
                    tool_call_id: None,
                    exit_code: None,
                    input: None,
                    body: summary,
                });
            }
        }
    }

    for (i, entry) in entries.iter_mut().enumerate() {
        entry.index = i + 1;
    }

    let usage = if !prompt_usage.is_empty() {
        prompt_usage
    } else {
        update_usage
    };

    ParsedTranscript {
        entries,
        total_records,
        thought_chunks,
        stop_reason,
        usage,
    }
}

/// Builds a bounded `TranscriptView` for the default `--transcript` output.
pub fn build_transcript_view(
    run_id: &str,
    source: TranscriptSource,
    transcript_uri: Option<&str>,
    transcript_sha256: Option<&str>,
    parsed: &ParsedTranscript,
) -> TranscriptView {
    let last_assistant_idx = parsed
        .entries
        .iter()
        .rposition(|e| e.kind == EntryKind::Assistant);

    let entries = parsed
        .entries
        .iter()
        .enumerate()
        .map(|(pos, entry)| {
            let is_final_assistant = last_assistant_idx == Some(pos);
            build_entry_view(entry, false, is_final_assistant)
        })
        .collect::<Vec<_>>();

    TranscriptView {
        run_id: run_id.to_owned(),
        source,
        transcript_uri: transcript_uri.map(str::to_owned),
        transcript_sha256: transcript_sha256.map(str::to_owned),
        total_records: parsed.total_records,
        total_entries: parsed.entries.len(),
        stop_reason: parsed.stop_reason.clone(),
        usage: (!parsed.usage.is_empty()).then(|| parsed.usage.clone()),
        entries,
    }
}

/// Builds an unclipped `SingleEntryView` for `--transcript --entry <N>`.
pub fn build_single_entry_view(
    run_id: &str,
    source: TranscriptSource,
    transcript_uri: Option<&str>,
    transcript_sha256: Option<&str>,
    parsed: &ParsedTranscript,
    entry_index: usize,
) -> Result<SingleEntryView> {
    if entry_index == 0 || entry_index > parsed.entries.len() {
        if parsed.entries.is_empty() {
            bail!("entry #{entry_index} out of range (transcript for {run_id} has 0 entries)");
        }
        bail!(
            "entry #{entry_index} out of range (transcript for {run_id} has {} entries: #1..=#{})",
            parsed.entries.len(),
            parsed.entries.len()
        );
    }
    let entry = &parsed.entries[entry_index - 1];
    Ok(SingleEntryView {
        run_id: run_id.to_owned(),
        source,
        transcript_uri: transcript_uri.map(str::to_owned),
        transcript_sha256: transcript_sha256.map(str::to_owned),
        total_entries: parsed.entries.len(),
        entry: build_entry_view(entry, true, true),
    })
}

/// Renders a bounded `TranscriptView` as compact human/agent-readable text.
pub fn render_transcript_view(view: &TranscriptView) -> String {
    let mut out = String::new();
    let _ = write!(
        out,
        "transcript: {} ({}) · {} entries ({} raw records)",
        view.run_id,
        view.source.as_str(),
        view.total_entries,
        view.total_records
    );
    if let Some(sr) = &view.stop_reason {
        let _ = write!(out, " · stop: {sr}");
    }
    if let Some(u) = &view.usage {
        let mut parts = Vec::new();
        if let Some(v) = u.input_tokens {
            parts.push(format!("in {v}"));
        }
        if let Some(v) = u.output_tokens {
            parts.push(format!("out {v}"));
        }
        if let Some(v) = u.cached_read_tokens {
            parts.push(format!("cached {v}"));
        }
        if !parts.is_empty() {
            let _ = write!(out, " · tokens: {}", parts.join(" "));
        }
    }
    if let Some(uri) = &view.transcript_uri {
        let _ = write!(out, "\nuri: {uri}");
        if let Some(sha) = &view.transcript_sha256 {
            let _ = write!(out, " (sha256: {sha})");
        }
    }

    if view.entries.is_empty() {
        out.push_str("\n(no coalesced entries; pass --raw to inspect raw JSONL)");
        return out;
    }

    for entry in &view.entries {
        out.push('\n');
        render_entry_block(&mut out, &view.run_id, entry);
    }
    out
}

/// Renders one unclipped `SingleEntryView` for `--transcript --entry <N>`.
pub fn render_single_entry_view(view: &SingleEntryView) -> String {
    let mut out = format!(
        "transcript: {} ({}) · entry #{}/{}",
        view.run_id,
        view.source.as_str(),
        view.entry.index,
        view.total_entries
    );
    out.push('\n');
    render_entry_block(&mut out, &view.run_id, &view.entry);
    out
}

fn render_entry_block(out: &mut String, run_id: &str, entry: &EntryView) {
    let _ = write!(out, "#{}", entry.index);
    if let Some(at) = &entry.at {
        let short_at = format_short_timestamp(at);
        let _ = write!(out, " {short_at}");
    }
    match (entry.kind, entry.tool_name.as_deref()) {
        (EntryKind::Tool, Some(name)) => {
            let _ = write!(out, " [tool:{name}]");
        }
        (kind, _) => {
            let _ = write!(out, " [{}]", kind.as_str());
        }
    }
    if let Some(status) = &entry.status {
        let _ = write!(out, " {status}");
    }
    if let Some(code) = entry.exit_code {
        let _ = write!(out, " (exit {code})");
    }
    if let Some(title) = &entry.title {
        let clean_title = single_line_snippet(title, 140);
        if !clean_title.is_empty() {
            let _ = write!(out, " · {clean_title}");
        }
    }

    if let Some(input) = &entry.input
        && !input.trim().is_empty()
    {
        for line in input.lines() {
            let _ = write!(out, "\n  in: {line}");
        }
    }

    if !entry.text.is_empty() {
        for line in entry.text.lines() {
            let _ = write!(out, "\n  {line}");
        }
    }

    if entry.clipped {
        let size_note = if entry.omitted_lines > 0 {
            format!(
                "{} chars, {} lines",
                entry.omitted_chars, entry.omitted_lines
            )
        } else {
            format!("{} chars", entry.omitted_chars)
        };
        let _ = write!(
            out,
            "\n  ... [clipped #{}: omitted {} — run `board logs {} --transcript --entry {}`]",
            entry.index, size_note, run_id, entry.index
        );
    }
}

fn build_entry_view(
    entry: &TranscriptEntry,
    unclipped: bool,
    is_final_assistant: bool,
) -> EntryView {
    let total_chars = entry.body.chars().count();
    let total_lines = line_count(&entry.body);

    let (input_text, input_clipped) = match (&entry.input, unclipped) {
        (None, _) => (None, false),
        (Some(inp), true) => (Some(inp.clone()), false),
        (Some(inp), false) => {
            let max_in = if entry.is_error {
                FAILING_TOOL_INPUT_MAX_CHARS
            } else {
                PASSING_TOOL_INPUT_MAX_CHARS
            };
            let (clipped_in, was_clipped) = clip_inline(inp, max_in);
            (Some(clipped_in), was_clipped)
        }
    };

    let body_limits = if unclipped || (entry.kind == EntryKind::Assistant && is_final_assistant) {
        None
    } else {
        match entry.kind {
            EntryKind::Prompt => Some((PROMPT_MAX_CHARS, PROMPT_MAX_LINES)),
            EntryKind::Steer => Some((STEER_MAX_CHARS, STEER_MAX_LINES)),
            EntryKind::Tool if !entry.is_error => {
                Some((PASSING_TOOL_MAX_CHARS, PASSING_TOOL_MAX_LINES))
            }
            EntryKind::Tool
            | EntryKind::Assistant
            | EntryKind::Error
            | EntryKind::Runner
            | EntryKind::Stderr => Some((
                ERROR_OR_INTERMEDIATE_MAX_CHARS,
                ERROR_OR_INTERMEDIATE_MAX_LINES,
            )),
        }
    };

    let (text, body_clipped, omitted_chars, omitted_lines) = match body_limits {
        None => (entry.body.clone(), false, 0, 0),
        Some((max_chars, max_lines)) => clip_text(&entry.body, max_chars, max_lines),
    };

    let clipped = body_clipped || input_clipped;
    let omitted_chars = if body_clipped {
        omitted_chars
    } else if input_clipped {
        entry
            .input
            .as_deref()
            .map_or(0, |s| s.chars().count())
            .saturating_sub(
                input_text
                    .as_deref()
                    .map_or(0, |s| s.chars().count().saturating_sub(1)),
            )
    } else {
        0
    };

    EntryView {
        index: entry.index,
        at: entry.at.clone(),
        kind: entry.kind,
        title: entry.title.clone(),
        status: entry.status.clone(),
        is_error: entry.is_error,
        tool_name: entry.tool_name.clone(),
        exit_code: entry.exit_code,
        input: input_text,
        text,
        clipped,
        total_chars,
        total_lines,
        omitted_chars,
        omitted_lines,
    }
}

/// Fetches a remote archived transcript using `[archive] fetch_command` into a unique temp
/// directory, optionally verifies its SHA-256 digest, reads its raw bytes, and unconditionally
/// removes the temp directory before returning.
pub async fn fetch_archived_transcript(
    archive: Option<&ArchiveConfig>,
    run_id: &str,
    uri: &str,
    expected_sha256: Option<&str>,
) -> Result<String> {
    let trimmed_uri = uri.trim();
    if trimmed_uri.is_empty()
        || trimmed_uri != uri
        || trimmed_uri.starts_with('-')
        || trimmed_uri
            .chars()
            .any(|c| c.is_control() || c.is_whitespace())
    {
        bail!(
            "refusing to fetch invalid transcript_uri {:?} for run {run_id}",
            uri
        );
    }

    let Some(template) = archive
        .and_then(|cfg| cfg.fetch_command.as_deref())
        .filter(|cmd| !cmd.is_empty())
    else {
        bail!(
            "cannot fetch archived transcript {trimmed_uri} for run {run_id}: `[archive] fetch_command` is not configured in config.toml (for example `fetch_command = [\"aws\", \"s3\", \"cp\", \"{{uri}}\", \"{{file}}\"]`)"
        );
    };
    let timeout = archive
        .and_then(|cfg| cfg.timeout_secs)
        .filter(|&s| s > 0)
        .map(Duration::from_secs)
        .unwrap_or(ARCHIVE_FETCH_TIMEOUT);

    let guard = TempDirGuard::new(run_id)?;
    let local_file = guard.dir.join(format!("{}.jsonl", safe_filename(run_id)));
    let file_str = local_file.to_string_lossy();
    let substitute = |part: &str| -> String {
        part.replace("{uri}", trimmed_uri)
            .replace("{file}", &file_str)
            .replace("{run_id}", run_id)
    };
    let program = substitute(&template[0]);
    if program.trim().is_empty() {
        bail!(
            "cannot fetch archived transcript {trimmed_uri} for run {run_id}: `[archive] fetch_command` program is empty"
        );
    }
    let args: Vec<String> = template[1..].iter().map(|a| substitute(a)).collect();

    let output = tokio::time::timeout(
        timeout,
        tokio::process::Command::new(&program)
            .args(&args)
            .kill_on_drop(true)
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped())
            .output(),
    )
    .await
    .map_err(|_| {
        anyhow!(
            "fetching archived transcript {trimmed_uri} via {:?} timed out after {}s",
            program,
            timeout.as_secs()
        )
    })?
    .with_context(|| {
        format!(
            "spawning {:?} to fetch archived transcript {trimmed_uri} (check `[archive] fetch_command` in config.toml)",
            program
        )
    })?;

    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        let snippet: String = stderr.trim().chars().take(400).collect();
        bail!(
            "archive fetch command {:?} failed for {trimmed_uri} ({}): {}",
            program,
            output.status,
            if snippet.is_empty() {
                "no stderr output"
            } else {
                &snippet
            }
        );
    }

    let bytes = std::fs::read(&local_file).with_context(|| {
        format!(
            "reading fetched transcript from {} after running `{program}` for {trimmed_uri}",
            local_file.display()
        )
    })?;

    if let Some(expected) = expected_sha256 {
        let actual = sha256_hex(&bytes);
        if !actual.eq_ignore_ascii_case(expected.trim()) {
            bail!(
                "archived transcript SHA-256 mismatch for {run_id} ({trimmed_uri}): expected {}, got {actual}",
                expected.trim()
            );
        }
    }

    let text = String::from_utf8(bytes).with_context(|| {
        format!("archived transcript {trimmed_uri} for {run_id} is not valid UTF-8")
    })?;
    drop(guard);
    Ok(text)
}

/// RAII temporary directory guard that removes the directory and its contents on drop.
struct TempDirGuard {
    dir: PathBuf,
}

impl TempDirGuard {
    fn new(run_id: &str) -> Result<Self> {
        let suffix: u64 = rand::random();
        let dir = std::env::temp_dir().join(format!(
            "board-transcript-{}-{}-{suffix:016x}",
            safe_filename(run_id),
            std::process::id(),
        ));
        std::fs::create_dir_all(&dir)
            .with_context(|| format!("creating temp transcript dir {}", dir.display()))?;
        Ok(Self { dir })
    }
}

impl Drop for TempDirGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

fn safe_filename(raw: &str) -> String {
    let cleaned: String = raw
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || matches!(c, '-' | '_') {
                c
            } else {
                '_'
            }
        })
        .collect();
    if cleaned.is_empty() {
        "run".to_owned()
    } else {
        cleaned
    }
}

fn sha256_hex(bytes: &[u8]) -> String {
    let mut hasher = Sha256::new();
    hasher.update(bytes);
    crate::config::hex(&hasher.finalize())
}

fn upsert_tool_entry(
    entries: &mut Vec<TranscriptEntry>,
    tool_entries: &mut HashMap<String, usize>,
    at: Option<String>,
    update: &Value,
) {
    let tool_call_id = update
        .get("toolCallId")
        .or_else(|| update.get("tool_call_id"))
        .and_then(Value::as_str)
        .map(str::to_owned);
    let tool_name = update
        .get("name")
        .or_else(|| update.get("kind"))
        .and_then(Value::as_str)
        .map(str::to_owned);
    let status = update
        .get("status")
        .and_then(Value::as_str)
        .map(str::to_owned);
    let input = extract_tool_input(tool_name.as_deref(), update);
    let title = extract_tool_title(tool_name.as_deref(), update);
    let output = extract_tool_output(update);
    let exit_code = output.as_deref().and_then(parse_command_exit_code);
    let status_is_err = matches!(
        status.as_deref(),
        Some("failed" | "error" | "cancelled" | "denied")
    );
    let is_error = status_is_err || exit_code.is_some_and(|c| c != 0);

    if let Some(id) = tool_call_id.as_deref()
        && let Some(&existing_idx) = tool_entries.get(id)
    {
        let entry = &mut entries[existing_idx];
        if entry.at.is_none() {
            entry.at = at;
        }
        if let Some(name) = tool_name {
            entry.tool_name = Some(name);
        }
        if let Some(st) = status {
            entry.status = Some(st);
        }
        if title.is_some() {
            entry.title = title;
        }
        if input.is_some() {
            entry.input = input;
        }
        if let Some(out) = output
            && !out.is_empty()
        {
            entry.body = out;
        }
        if exit_code.is_some() {
            entry.exit_code = exit_code;
        }
        entry.is_error = entry.is_error || is_error;
        return;
    }

    let idx = entries.len();
    entries.push(TranscriptEntry {
        index: 0,
        at,
        kind: EntryKind::Tool,
        title,
        status,
        is_error,
        tool_name,
        tool_call_id: tool_call_id.clone(),
        exit_code,
        input,
        body: output.unwrap_or_default(),
    });
    if let Some(id) = tool_call_id {
        tool_entries.insert(id, idx);
    }
}

fn extract_tool_title(tool_name: Option<&str>, update: &Value) -> Option<String> {
    let args = update.get("args").or_else(|| update.get("rawInput"));
    if let Some(summary) = args
        .and_then(|a| a.get("toolSummary"))
        .and_then(Value::as_str)
        .filter(|s| !s.trim().is_empty())
    {
        return Some(summary.trim().to_owned());
    }
    if let Some(title) = update
        .get("title")
        .and_then(Value::as_str)
        .filter(|s| !s.trim().is_empty())
    {
        return Some(title.trim().to_owned());
    }
    if tool_name == Some("read_file")
        && let Some(path) = args.and_then(|a| a.get("Path")).and_then(Value::as_str)
    {
        return Some(path.to_owned());
    }
    None
}

fn extract_tool_input(tool_name: Option<&str>, update: &Value) -> Option<String> {
    let args = update.get("args").or_else(|| update.get("rawInput"))?;
    if args.is_null() {
        return None;
    }
    if let Some(cmd) = args
        .get("CommandLine")
        .or_else(|| args.get("command"))
        .and_then(Value::as_str)
    {
        return Some(cmd.to_owned());
    }
    if matches!(
        tool_name,
        Some("read_file" | "edit_file" | "write_file" | "view_file")
    ) && let Some(path) = args
        .get("Path")
        .or_else(|| args.get("path"))
        .and_then(Value::as_str)
    {
        let start = args.get("StartLine").and_then(Value::as_u64);
        let end = args.get("EndLine").and_then(Value::as_u64);
        return match (start, end) {
            (Some(s), Some(e)) => Some(format!("{path}:{s}-{e}")),
            (Some(s), None) => Some(format!("{path}:{s}-")),
            _ => Some(path.to_owned()),
        };
    }
    if let Some(obj) = args.as_object()
        && obj.is_empty()
    {
        return None;
    }
    Some(compact_json(args))
}

fn extract_tool_output(update: &Value) -> Option<String> {
    if let Some(items) = update.get("content").and_then(Value::as_array) {
        let mut parts = Vec::new();
        for item in items {
            if let Some(t) = item.get("text").and_then(Value::as_str) {
                parts.push(t.to_owned());
            } else if let Some(inner) = item.get("content")
                && let Some(t) = inner.get("text").and_then(Value::as_str)
            {
                parts.push(t.to_owned());
            } else if item.get("type").and_then(Value::as_str) == Some("diff") {
                let path = item
                    .get("path")
                    .and_then(Value::as_str)
                    .unwrap_or("<unknown>");
                let old_lines = item
                    .get("oldText")
                    .and_then(Value::as_str)
                    .map_or(0, line_count);
                let new_text = item.get("newText").and_then(Value::as_str).unwrap_or("");
                let new_lines = line_count(new_text);
                parts.push(format!(
                    "diff {path} ({old_lines} -> {new_lines} lines)\n{new_text}"
                ));
            }
        }
        if !parts.is_empty() {
            return Some(parts.join("\n"));
        }
    } else if let Some(text) = update.get("content").and_then(Value::as_str)
        && !text.is_empty()
    {
        return Some(text.to_owned());
    }

    if let Some(raw_out) = update.get("rawOutput") {
        if let Some(s) = raw_out.as_str() {
            if !s.is_empty() {
                return Some(s.to_owned());
            }
        } else if !raw_out.is_null() {
            return Some(compact_json(raw_out));
        }
    }
    None
}

fn parse_command_exit_code(output: &str) -> Option<i32> {
    let prefix = "Command exited with code ";
    for line in output.lines().take(5) {
        if let Some(rest) = line.trim().strip_prefix(prefix) {
            let digits: String = rest
                .chars()
                .take_while(|c| c.is_ascii_digit() || *c == '-')
                .collect();
            if let Ok(code) = digits.parse::<i32>() {
                return Some(code);
            }
        }
    }
    None
}

fn extract_prompt_text(params: Option<&Value>) -> String {
    let Some(params) = params else {
        return String::new();
    };
    if let Some(arr) = params.get("prompt").and_then(Value::as_array) {
        let parts: Vec<&str> = arr
            .iter()
            .filter_map(|item| {
                item.get("text")
                    .and_then(Value::as_str)
                    .or_else(|| item.as_str())
            })
            .collect();
        if !parts.is_empty() {
            return parts.join("\n");
        }
    }
    if let Some(text) = params
        .get("prompt")
        .or_else(|| params.get("text"))
        .and_then(Value::as_str)
    {
        return text.to_owned();
    }
    compact_json(params)
}

fn extract_chunk_text(update: &Value) -> String {
    if let Some(text) = update
        .get("content")
        .and_then(|c| c.get("text"))
        .and_then(Value::as_str)
    {
        return text.to_owned();
    }
    if let Some(text) = update
        .get("text")
        .or_else(|| update.get("delta"))
        .and_then(Value::as_str)
    {
        return text.to_owned();
    }
    String::new()
}

fn parse_runner_entry(at: Option<String>, payload: &Value) -> TranscriptEntry {
    let event = payload
        .get("event")
        .or_else(|| payload.get("kind"))
        .and_then(Value::as_str)
        .unwrap_or("runner");
    let reason = payload.get("reason").and_then(Value::as_str);
    let teardown = payload.get("teardown").and_then(Value::as_str);
    let outcome = payload.get("outcome").and_then(Value::as_str);

    let is_error = matches!(
        event,
        "turn_timeout"
            | "idle_timeout"
            | "loop_guard"
            | "cancelled"
            | "error"
            | "process_exit"
            | "protocol_error"
    ) || matches!(outcome, Some("denied" | "cancelled" | "rejected"));

    let body = match (reason, teardown) {
        (Some(r), Some(t)) => format!("{r} (teardown: {t})"),
        (Some(r), None) => r.to_owned(),
        (None, _) => compact_json(payload),
    };

    TranscriptEntry {
        index: 0,
        at,
        kind: EntryKind::Runner,
        title: Some(event.to_owned()),
        status: outcome.map(str::to_owned),
        is_error,
        tool_name: payload
            .get("tool_name")
            .and_then(Value::as_str)
            .map(str::to_owned),
        tool_call_id: None,
        exit_code: None,
        input: None,
        body,
    }
}

fn parse_rpc_error_entry(
    at: Option<String>,
    dir: &str,
    payload: &Value,
    err_obj: &Value,
) -> TranscriptEntry {
    let code = err_obj.get("code").and_then(Value::as_i64);
    let message = err_obj
        .get("message")
        .and_then(Value::as_str)
        .unwrap_or("JSON-RPC error");
    let data = err_obj.get("data");
    let mut body = match code {
        Some(c) => format!("RPC error ({c}): {message}"),
        None => format!("RPC error: {message}"),
    };
    if let Some(d) = data
        && !d.is_null()
    {
        let _ = write!(body, "\ndata: {}", compact_json(d));
    }
    let title = match rpc_id_key(payload.get("id")) {
        Some(id) => format!("{dir} rpc error (id={id})"),
        None => format!("{dir} rpc error"),
    };
    TranscriptEntry {
        index: 0,
        at,
        kind: EntryKind::Error,
        title: Some(title),
        status: Some("error".to_owned()),
        is_error: true,
        tool_name: None,
        tool_call_id: None,
        exit_code: None,
        input: None,
        body,
    }
}

fn merge_usage(dst: &mut TranscriptUsage, value: &Value) {
    let get = |camel: &str, snake: &str| {
        value
            .get(camel)
            .or_else(|| value.get(snake))
            .and_then(Value::as_u64)
    };
    if let Some(v) = get("inputTokens", "input_tokens") {
        dst.input_tokens = Some(dst.input_tokens.unwrap_or(0).max(v));
    }
    if let Some(v) = get("outputTokens", "output_tokens") {
        dst.output_tokens = Some(dst.output_tokens.unwrap_or(0).max(v));
    }
    if let Some(v) = get("cachedReadTokens", "cached_read_tokens") {
        dst.cached_read_tokens = Some(dst.cached_read_tokens.unwrap_or(0).max(v));
    }
    if let Some(v) = get("thoughtTokens", "thought_tokens") {
        dst.thought_tokens = Some(dst.thought_tokens.unwrap_or(0).max(v));
    }
    if let Some(v) = get("totalTokens", "total_tokens") {
        dst.total_tokens = Some(dst.total_tokens.unwrap_or(0).max(v));
    }
}

fn rpc_id_key(id: Option<&Value>) -> Option<String> {
    let id = id?;
    if id.is_null() {
        return None;
    }
    if let Some(n) = id.as_i64() {
        return Some(n.to_string());
    }
    if let Some(n) = id.as_u64() {
        return Some(n.to_string());
    }
    id.as_str().map(str::to_owned)
}

fn compact_json(value: &Value) -> String {
    serde_json::to_string(value).unwrap_or_default()
}

fn line_count(text: &str) -> usize {
    if text.is_empty() {
        0
    } else {
        text.lines().count()
    }
}

fn format_short_timestamp(at: &str) -> &str {
    // Turn `2026-12-22T18:34:32.123456Z` into `18:34:32` for compact scannability.
    if let Some((_, time_part)) = at.split_once('T')
        && time_part.len() >= 8
        && time_part.is_char_boundary(8)
    {
        return &time_part[..8];
    }
    at
}

fn single_line_snippet(text: &str, max_chars: usize) -> String {
    let flat: String = text
        .replace(['\r', '\n'], " ")
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ");
    let (s, _) = clip_inline(&flat, max_chars);
    s
}

fn clip_inline(text: &str, max_chars: usize) -> (String, bool) {
    let total = text.chars().count();
    if total <= max_chars {
        return (text.to_owned(), false);
    }
    let cut_byte = text
        .char_indices()
        .nth(max_chars.saturating_sub(1))
        .map_or(text.len(), |(idx, _)| idx);
    (format!("{}…", &text[..cut_byte]), true)
}

/// Clips `text` to at most `max_chars` characters and `max_lines` lines (UTF-8 safe).
/// Returns `(kept_text, clipped, omitted_chars, omitted_lines)`.
pub fn clip_text(text: &str, max_chars: usize, max_lines: usize) -> (String, bool, usize, usize) {
    let total_chars = text.chars().count();
    let total_lines = line_count(text);
    if total_chars <= max_chars && total_lines <= max_lines {
        return (text.to_owned(), false, 0, 0);
    }

    let mut kept = String::new();
    let mut kept_chars = 0usize;
    let mut kept_lines = 0usize;

    for line in text.lines() {
        if kept_lines >= max_lines {
            break;
        }
        let sep_len = usize::from(kept_lines > 0);
        if kept_chars + sep_len >= max_chars {
            break;
        }
        if sep_len > 0 {
            kept.push('\n');
            kept_chars += 1;
        }
        let remaining = max_chars - kept_chars;
        let line_chars = line.chars().count();
        if line_chars <= remaining {
            kept.push_str(line);
            kept_chars += line_chars;
            kept_lines += 1;
        } else {
            let cut_byte = line
                .char_indices()
                .nth(remaining)
                .map_or(line.len(), |(idx, _)| idx);
            kept.push_str(&line[..cut_byte]);
            kept_chars += remaining;
            kept_lines += 1;
            break;
        }
    }

    let omitted_chars = total_chars.saturating_sub(kept_chars);
    let omitted_lines = total_lines.saturating_sub(kept_lines);
    (kept, true, omitted_chars, omitted_lines)
}

/// Loads raw transcript text from `$BOARD_HOME/state/transcripts/<run-id>.jsonl` when present,
/// otherwise fetches via `[archive] fetch_command` when `transcript_uri` is recorded.
pub async fn load_raw_transcript(
    local_path: &Path,
    archive: Option<&ArchiveConfig>,
    run_id: &str,
    transcript_uri: Option<&str>,
    transcript_sha256: Option<&str>,
    missing_context: &str,
) -> Result<(String, TranscriptSource)> {
    if local_path.is_file() {
        let raw = std::fs::read_to_string(local_path)
            .with_context(|| format!("reading local transcript {}", local_path.display()))?;
        return Ok((raw, TranscriptSource::Local));
    }
    let Some(uri) = transcript_uri else {
        bail!(
            "no local transcript at {} and {missing_context} has no archived transcript_uri",
            local_path.display()
        );
    };
    let raw = fetch_archived_transcript(archive, run_id, uri, transcript_sha256).await?;
    Ok((raw, TranscriptSource::Archive))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn make_record(at: &str, dir: &str, payload: Value) -> String {
        serde_json::to_string(&json!({
            "at": at,
            "dir": dir,
            "run_id": "run-test01",
            "session_id": "sess-1",
            "payload": payload,
        }))
        .unwrap()
    }

    fn realistic_acp_jsonl() -> String {
        let long_prompt = (1..=30)
            .map(|i| format!("Prompt line {i}: detailed brief instructions for the agent."))
            .collect::<Vec<_>>()
            .join("\n");
        let long_read_output = (1..=40)
            .map(|i| format!("line {i:02}: fn helper_{i}() {{ println!(\"ok\"); }}"))
            .collect::<Vec<_>>()
            .join("\n");
        let failing_cmd_output = "Command exited with code 1.\n\nCommand output:\nerror[E0308]: mismatched types\n  --> crates/board/src/ops.rs:42:9\n   | expected `String`, found `i32`";

        let lines = vec![
            // Protocol handshake (skipped in compact entries)
            make_record(
                "2026-12-22T18:34:31.000Z",
                "client",
                json!({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {}}),
            ),
            make_record(
                "2026-12-22T18:34:31.100Z",
                "agent",
                json!({"jsonrpc": "2.0", "id": 1, "result": {"protocolVersion": 1}}),
            ),
            make_record(
                "2026-12-22T18:34:31.200Z",
                "client",
                json!({"jsonrpc": "2.0", "id": 2, "method": "session/new", "params": {}}),
            ),
            make_record(
                "2026-12-22T18:34:32.000Z",
                "agent",
                json!({"jsonrpc": "2.0", "id": 2, "result": {"sessionId": "sess-1"}}),
            ),
            // Entry #1: initial prompt
            make_record(
                "2026-12-22T18:34:32.100Z",
                "client",
                json!({
                    "jsonrpc": "2.0",
                    "id": 3,
                    "method": "session/prompt",
                    "params": {"prompt": [{"type": "text", "text": long_prompt}]}
                }),
            ),
            // Noise updates (skipped; usage captured)
            make_record(
                "2026-12-22T18:34:32.200Z",
                "agent",
                json!({
                    "jsonrpc": "2.0",
                    "method": "session/update",
                    "params": {"update": {"sessionUpdate": "available_commands_update"}}
                }),
            ),
            make_record(
                "2026-12-22T18:34:33.000Z",
                "agent",
                json!({
                    "jsonrpc": "2.0",
                    "method": "session/update",
                    "params": {"update": {
                        "sessionUpdate": "agent_thought_chunk",
                        "messageId": "step-1",
                        "content": {"type": "text", "text": "Internal reasoning chunk 1..."}
                    }}
                }),
            ),
            make_record(
                "2026-12-22T18:34:34.000Z",
                "agent",
                json!({
                    "jsonrpc": "2.0",
                    "method": "session/update",
                    "params": {"update": {
                        "sessionUpdate": "usage_update",
                        "inputTokens": 1200,
                        "outputTokens": 300
                    }}
                }),
            ),
            // Entry #2 & #3: parallel tool calls followed by out-of-order updates
            make_record(
                "2026-12-22T18:34:40.000Z",
                "agent",
                json!({
                    "jsonrpc": "2.0",
                    "method": "session/update",
                    "params": {"update": {
                        "sessionUpdate": "tool_call",
                        "toolCallId": "call_read_1",
                        "name": "read_file",
                        "kind": "read",
                        "status": "in_progress",
                        "title": "File crates/board/src/ops.rs",
                        "args": {"Path": "crates/board/src/ops.rs", "StartLine": 1, "EndLine": 40}
                    }}
                }),
            ),
            make_record(
                "2026-12-22T18:34:40.100Z",
                "agent",
                json!({
                    "jsonrpc": "2.0",
                    "method": "session/update",
                    "params": {"update": {
                        "sessionUpdate": "tool_call",
                        "toolCallId": "call_cmd_2",
                        "name": "run_command",
                        "kind": "execute",
                        "status": "in_progress",
                        "title": "cargo test -p board",
                        "args": {"CommandLine": "cargo test -p board", "toolSummary": "Run board unit tests"}
                    }}
                }),
            ),
            make_record(
                "2026-12-22T18:34:41.000Z",
                "agent",
                json!({
                    "jsonrpc": "2.0",
                    "method": "session/update",
                    "params": {"update": {
                        "sessionUpdate": "tool_call_update",
                        "toolCallId": "call_read_1",
                        "name": "read_file",
                        "kind": "read",
                        "status": "completed",
                        "title": "File crates/board/src/ops.rs",
                        "args": {"Path": "crates/board/src/ops.rs", "StartLine": 1, "EndLine": 40},
                        "content": [{"type": "content", "content": {"type": "text", "text": long_read_output}}]
                    }}
                }),
            ),
            // Failing command (status=completed with non-zero exit code, as emitted by Antigravity)
            make_record(
                "2026-12-22T18:34:42.000Z",
                "agent",
                json!({
                    "jsonrpc": "2.0",
                    "method": "session/update",
                    "params": {"update": {
                        "sessionUpdate": "tool_call_update",
                        "toolCallId": "call_cmd_2",
                        "name": "run_command",
                        "kind": "execute",
                        "status": "completed",
                        "title": "cargo test -p board",
                        "args": {"CommandLine": "cargo test -p board", "toolSummary": "Run board unit tests"},
                        "content": [{"type": "content", "content": {"type": "text", "text": failing_cmd_output}}]
                    }}
                }),
            ),
            // Entry #4: steer prompt
            make_record(
                "2026-12-22T18:34:45.000Z",
                "client",
                json!({
                    "jsonrpc": "2.0",
                    "id": 4,
                    "method": "session/prompt",
                    "params": {"prompt": [{"type": "text", "text": "Fix the type mismatch in ops.rs"}]}
                }),
            ),
            // Entry #5: streamed final assistant reply across 3 chunks
            make_record(
                "2026-12-22T18:35:00.000Z",
                "agent",
                json!({
                    "jsonrpc": "2.0",
                    "method": "session/update",
                    "params": {"update": {
                        "sessionUpdate": "agent_message_chunk",
                        "messageId": "step-5",
                        "content": {"type": "text", "text": "Fixed the type mismatch "}
                    }}
                }),
            ),
            make_record(
                "2026-12-22T18:35:00.100Z",
                "agent",
                json!({
                    "jsonrpc": "2.0",
                    "method": "session/update",
                    "params": {"update": {
                        "sessionUpdate": "agent_message_chunk",
                        "messageId": "step-5",
                        "content": {"type": "text", "text": "in ops.rs and "}
                    }}
                }),
            ),
            make_record(
                "2026-12-22T18:35:00.200Z",
                "agent",
                json!({
                    "jsonrpc": "2.0",
                    "method": "session/update",
                    "params": {"update": {
                        "sessionUpdate": "agent_message_chunk",
                        "messageId": "step-5",
                        "content": {"type": "text", "text": "verified all tests pass."}
                    }}
                }),
            ),
            // Final prompt result with usage & stopReason
            make_record(
                "2026-12-22T18:35:01.000Z",
                "agent",
                json!({
                    "jsonrpc": "2.0",
                    "id": 4,
                    "result": {
                        "stopReason": "end_turn",
                        "usage": {
                            "inputTokens": 4200,
                            "outputTokens": 850,
                            "cachedReadTokens": 19000
                        }
                    }
                }),
            ),
        ];

        lines.join("\n")
    }

    #[test]
    fn coalesces_real_shaped_acp_jsonl_and_bounds_passing_outputs() {
        let raw = realistic_acp_jsonl();
        let parsed = parse_acp_jsonl(&raw);

        assert_eq!(parsed.total_records, 17);
        assert_eq!(parsed.thought_chunks, 1);
        assert_eq!(parsed.stop_reason.as_deref(), Some("end_turn"));
        assert_eq!(parsed.usage.input_tokens, Some(4200));
        assert_eq!(parsed.usage.output_tokens, Some(850));
        assert_eq!(parsed.usage.cached_read_tokens, Some(19000));
        assert_eq!(parsed.entries.len(), 5);

        assert_eq!(parsed.entries[0].kind, EntryKind::Prompt);
        assert_eq!(parsed.entries[1].kind, EntryKind::Tool);
        assert_eq!(parsed.entries[1].tool_name.as_deref(), Some("read_file"));
        assert!(!parsed.entries[1].is_error);

        assert_eq!(parsed.entries[2].kind, EntryKind::Tool);
        assert_eq!(parsed.entries[2].tool_name.as_deref(), Some("run_command"));
        assert_eq!(parsed.entries[2].exit_code, Some(1));
        assert!(parsed.entries[2].is_error);

        assert_eq!(parsed.entries[3].kind, EntryKind::Steer);
        assert_eq!(parsed.entries[3].body, "Fix the type mismatch in ops.rs");

        assert_eq!(parsed.entries[4].kind, EntryKind::Assistant);
        assert_eq!(
            parsed.entries[4].body,
            "Fixed the type mismatch in ops.rs and verified all tests pass."
        );

        let view = build_transcript_view(
            "run-test01",
            TranscriptSource::Local,
            Some("cloud:archive/agent-board/runs/agent-board/run-test01.jsonl"),
            Some("deadbeef"),
            &parsed,
        );

        // #1 prompt and #2 passing read_file are clipped with exact omitted sizes.
        assert!(view.entries[0].clipped);
        assert!(view.entries[0].omitted_chars > 0);
        assert!(view.entries[0].omitted_lines > 0);

        assert!(view.entries[1].clipped);
        assert!(view.entries[1].omitted_chars > 0);
        assert!(view.entries[1].omitted_lines > 0);
        assert_eq!(
            view.entries[1].text.chars().count() + view.entries[1].omitted_chars,
            view.entries[1].total_chars
        );

        // #3 failing command preserves its full error details unclipped.
        assert!(!view.entries[2].clipped);
        assert!(view.entries[2].text.contains("error[E0308]"));

        // #5 final assistant reply is preserved unclipped.
        assert!(!view.entries[4].clipped);
        assert_eq!(
            view.entries[4].text,
            "Fixed the type mismatch in ops.rs and verified all tests pass."
        );

        let rendered = render_transcript_view(&view);
        assert!(rendered.contains("transcript: run-test01 (local) · 5 entries (17 raw records)"));
        assert!(rendered.contains("stop: end_turn · tokens: in 4200 out 850 cached 19000"));
        assert!(rendered.contains("[clipped #1: omitted "));
        assert!(rendered.contains("[clipped #2: omitted "));
        assert!(rendered.contains("--transcript --entry 2"));
        assert!(rendered.contains("#3 18:34:40 [tool:run_command] completed (exit 1)"));
        assert!(rendered.contains("error[E0308]: mismatched types"));
        assert!(
            rendered.contains("Fixed the type mismatch in ops.rs and verified all tests pass.")
        );

        // `--json` serializes cleanly with exact clipped/omitted fields.
        let json_val = serde_json::to_value(&view).unwrap();
        assert_eq!(json_val["run_id"], "run-test01");
        assert_eq!(json_val["source"], "local");
        assert_eq!(json_val["total_entries"], 5);
        assert_eq!(json_val["entries"][1]["index"], 2);
        assert_eq!(json_val["entries"][1]["clipped"], true);
        assert!(json_val["entries"][1]["omitted_chars"].as_u64().unwrap() > 0);
        assert!(json_val["entries"][1]["omitted_lines"].as_u64().unwrap() > 0);
        assert_eq!(json_val["entries"][2]["exit_code"], 1);
        assert_eq!(json_val["entries"][2]["is_error"], true);
    }

    #[test]
    fn single_entry_drilldown_returns_unclipped_entry_and_rejects_out_of_range() {
        let parsed = parse_acp_jsonl(&realistic_acp_jsonl());
        let single = build_single_entry_view(
            "run-test01",
            TranscriptSource::Archive,
            None,
            None,
            &parsed,
            2,
        )
        .unwrap();

        assert_eq!(single.entry.index, 2);
        assert!(!single.entry.clipped);
        assert_eq!(single.entry.omitted_chars, 0);
        assert_eq!(single.entry.omitted_lines, 0);
        assert!(single.entry.text.contains("line 01:"));
        assert!(single.entry.text.contains("line 40:"));

        let rendered = render_single_entry_view(&single);
        assert!(rendered.contains("entry #2/5"));
        assert!(rendered.contains("line 40:"));
        assert!(!rendered.contains("[clipped"));

        let err = build_single_entry_view(
            "run-test01",
            TranscriptSource::Local,
            None,
            None,
            &parsed,
            99,
        )
        .unwrap_err();
        assert!(err.to_string().contains("#99 out of range"));
    }

    #[test]
    fn captures_terminal_rpc_errors_runner_timeouts_and_stderr() {
        let raw = [
            make_record(
                "2026-12-22T18:00:00Z",
                "agent",
                json!({
                    "jsonrpc": "2.0",
                    "id": 2,
                    "error": {"code": -32000, "message": "Authentication required"}
                }),
            ),
            make_record(
                "2026-12-22T18:00:01Z",
                "stderr",
                json!({"line": "fatal: token expired"}),
            ),
            make_record(
                "2026-12-22T18:00:02Z",
                "stderr",
                json!({"line": "exiting with code 1"}),
            ),
            make_record(
                "2026-12-22T18:30:00Z",
                "runner",
                json!({
                    "event": "turn_timeout",
                    "reason": "ACP turn exceeded 1800000ms timeout",
                    "teardown": "sigterm"
                }),
            ),
        ]
        .join("\n");

        let parsed = parse_acp_jsonl(&raw);
        assert_eq!(parsed.entries.len(), 3);
        assert_eq!(parsed.entries[0].kind, EntryKind::Error);
        assert!(parsed.entries[0].is_error);
        assert!(parsed.entries[0].body.contains("Authentication required"));

        assert_eq!(parsed.entries[1].kind, EntryKind::Stderr);
        assert_eq!(
            parsed.entries[1].body,
            "fatal: token expired\nexiting with code 1"
        );

        assert_eq!(parsed.entries[2].kind, EntryKind::Runner);
        assert!(parsed.entries[2].is_error);
        assert!(
            parsed.entries[2]
                .body
                .contains("ACP turn exceeded 1800000ms timeout (teardown: sigterm)")
        );
    }

    #[test]
    fn clip_text_handles_multibyte_utf8_safely() {
        let text = "中文测试内容第一行\n第二行包含更多字符用于截断测试";
        let (kept, clipped, omitted_chars, omitted_lines) = clip_text(text, 6, 1);
        assert!(clipped);
        assert_eq!(kept, "中文测试内容");
        assert_eq!(omitted_chars, text.chars().count() - 6);
        assert_eq!(omitted_lines, 1);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn fetch_archived_transcript_runs_configured_fetch_command_verifies_sha_and_cleans_up_temp()
     {
        let tmp = tempfile::tempdir().unwrap();
        let record_path = tmp.path().join("recorded-dest.txt");
        let payload = "{\"at\":\"2026-12-22T18:00:00Z\",\"dir\":\"runner\",\"payload\":{\"event\":\"done\"}}\n";
        let expected_sha = sha256_hex(payload.as_bytes());
        let src_file = tmp.path().join("source.jsonl");
        std::fs::write(&src_file, payload).unwrap();

        let fake_bin = tmp.path().join("fake-archive-fetch");
        let script = format!(
            "#!/bin/sh\n\
             if [ \"$1\" != \"get\" ]; then echo \"bad subcmd $1\" >&2; exit 2; fi\n\
             printf '%s' \"$3\" > \"{}\"\n\
             cp \"{}\" \"$3\"\n",
            record_path.display(),
            src_file.display()
        );
        crate::test_script::write_script(&fake_bin, &script);

        // Missing `[archive] fetch_command` returns an actionable configuration error.
        let unconfigured_err = fetch_archived_transcript(
            None,
            "run-cross01",
            "s3://example-bucket/agent-board/runs/agent-board/run-cross01.jsonl",
            Some(&expected_sha),
        )
        .await
        .unwrap_err();
        assert!(
            unconfigured_err
                .to_string()
                .contains("[archive] fetch_command"),
            "{unconfigured_err:#}"
        );

        let archive_cfg = ArchiveConfig {
            fetch_command: Some(vec![
                fake_bin.to_string_lossy().into_owned(),
                "get".into(),
                "{uri}".into(),
                "{file}".into(),
            ]),
            ..ArchiveConfig::default()
        };

        let fetched = fetch_archived_transcript(
            Some(&archive_cfg),
            "run-cross01",
            "s3://example-bucket/agent-board/runs/agent-board/run-cross01.jsonl",
            Some(&expected_sha),
        )
        .await
        .unwrap();
        assert_eq!(fetched, payload);

        // Temp file and its parent temp directory were removed immediately after read.
        let temp_file_used = PathBuf::from(std::fs::read_to_string(&record_path).unwrap());
        assert!(
            !temp_file_used.exists(),
            "temp transcript file {} was not removed",
            temp_file_used.display()
        );
        assert!(
            !temp_file_used.parent().unwrap().exists(),
            "temp transcript dir {} was not removed",
            temp_file_used.parent().unwrap().display()
        );

        // SHA-256 mismatch is rejected AND still cleans up its temp directory.
        let err = fetch_archived_transcript(
            Some(&archive_cfg),
            "run-cross01",
            "s3://example-bucket/agent-board/runs/agent-board/run-cross01.jsonl",
            Some("0000000000000000000000000000000000000000000000000000000000000000"),
        )
        .await
        .unwrap_err();
        assert!(err.to_string().contains("SHA-256 mismatch"));
        let mismatch_temp = PathBuf::from(std::fs::read_to_string(&record_path).unwrap());
        assert!(!mismatch_temp.exists());
        assert!(!mismatch_temp.parent().unwrap().exists());
    }
}
