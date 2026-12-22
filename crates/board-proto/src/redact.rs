//! Pure-Rust secret redaction and bounded log tail helpers shared by host collectors
//! (`board report-host`) and server-side health/schedule feedback filing (`board-server`).

/// Strips ANSI escapes, control chars, Bearer tokens, URL credentials, env/CLI/JSON secret
/// values, and known token prefixes before telemetry leaves a host or enters feedback text.
pub fn redact_secrets(raw: &str) -> String {
    let cleaned = strip_ansi_and_controls(raw);
    let mut out_lines = Vec::new();
    for line in cleaned.lines() {
        out_lines.push(redact_line(line));
    }
    out_lines.join("\n")
}

/// Redacts secrets and retains the tail (last `max_lines` lines, at most `max_bytes` UTF-8 bytes)
/// so the actual failure line at the end of a log is preserved.
pub fn redact_tail(raw: &str, max_lines: usize, max_bytes: usize) -> Option<String> {
    let redacted = redact_secrets(raw);
    let trimmed = redacted.trim();
    if trimmed.is_empty() {
        return None;
    }
    let lines: Vec<&str> = trimmed.lines().collect();
    let start = lines.len().saturating_sub(max_lines);
    let joined = lines[start..].join("\n");
    if joined.len() <= max_bytes {
        return Some(joined);
    }
    let mut byte_start = joined.len() - max_bytes;
    while byte_start < joined.len() && !joined.is_char_boundary(byte_start) {
        byte_start += 1;
    }
    Some(joined[byte_start..].to_owned())
}

fn strip_ansi_and_controls(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    let mut chars = raw.chars().peekable();
    while let Some(c) = chars.next() {
        match c {
            '\u{1b}' => match chars.next() {
                Some('[') => {
                    for next in chars.by_ref() {
                        if ('@'..='~').contains(&next) {
                            break;
                        }
                    }
                }
                Some(']') => {
                    while let Some(next) = chars.next() {
                        if next == '\u{7}'
                            || (next == '\u{1b}' && chars.next_if_eq(&'\\').is_some())
                        {
                            break;
                        }
                    }
                }
                _ => {}
            },
            '\r' => {}
            '\n' | '\t' => out.push(c),
            c if c.is_control() => {}
            c => out.push(c),
        }
    }
    out
}

fn redact_line(line: &str) -> String {
    // 1. Redact URL credentials: scheme://user:pass@host -> scheme://<redacted>@host.
    let mut text = redact_url_credentials(line);

    // 2. Redact JSON secret keys: `"token": "..."`, `"api_key": "..."`, etc.
    text = redact_json_secret_fields(&text);

    // 3. Token-by-token redaction for Bearer headers, CLI flags, env vars, and known prefixes.
    let mut out: Vec<String> = Vec::new();
    let mut redact_next = false;

    for word in text.split_ascii_whitespace() {
        let lower = word.to_ascii_lowercase();
        if redact_next {
            // Preserve the auth scheme after `Authorization:` and keep `redact_next = true`
            // so the credential token that follows the scheme is redacted.
            if matches!(lower.as_str(), "bearer" | "basic" | "token" | "digest") {
                out.push(word.to_owned());
                continue;
            }
            out.push("<redacted>".to_owned());
            redact_next = false;
            continue;
        }
        if matches!(lower.as_str(), "bearer" | "basic" | "token" | "digest") {
            out.push(word.to_owned());
            redact_next = true;
            continue;
        }
        if matches!(
            lower.as_str(),
            "--token"
                | "--secret"
                | "--password"
                | "--api-key"
                | "--apikey"
                | "-p"
                | "authorization:"
                | "x-api-key:"
        ) {
            out.push(word.to_owned());
            redact_next = true;
            continue;
        }
        if let Some((lhs, _rhs)) = word.split_once('=')
            && is_secret_key_name(lhs)
        {
            out.push(format!("{lhs}=<redacted>"));
            continue;
        }
        if let Some((lhs, rhs)) = word.split_once(':')
            && !rhs.is_empty()
            && !rhs.starts_with("//")
            && is_secret_key_name(lhs)
        {
            out.push(format!("{lhs}:<redacted>"));
            continue;
        }
        if looks_like_secret_token(word) {
            out.push("<redacted>".to_owned());
            continue;
        }
        out.push(word.to_owned());
    }
    out.join(" ")
}

fn is_secret_key_name(raw: &str) -> bool {
    let key = raw
        .trim_matches(|c: char| !c.is_ascii_alphanumeric() && c != '_' && c != '-')
        .to_ascii_lowercase();
    if key.is_empty() {
        return false;
    }
    const SENSITIVE: &[&str] = &[
        "token",
        "secret",
        "password",
        "passwd",
        "apikey",
        "api_key",
        "api-key",
        "auth",
        "authorization",
        "credential",
        "private_key",
        "access_key",
        "session_key",
        "cookie",
        "restic_password",
        "board_token",
    ];
    SENSITIVE.iter().any(|needle| key.contains(needle))
}

fn looks_like_secret_token(word: &str) -> bool {
    let clean =
        word.trim_matches(|c: char| matches!(c, '"' | '\'' | ',' | ';' | ')' | '(' | '[' | ']'));
    const PREFIXES: &[&str] = &[
        "ghp_",
        "gho_",
        "ghs_",
        "ghu_",
        "github_pat_",
        "sk-",
        "sk_live_",
        "sk_test_",
        "xoxb-",
        "xoxp-",
        "xapp-",
        "AIza",
        "AKIA",
        "ASIA",
        "hvs.",
        "hvb.",
    ];
    if PREFIXES
        .iter()
        .any(|p| clean.starts_with(p) && clean.len() >= p.len() + 8)
    {
        return true;
    }
    // JWT (`eyJ... . eyJ... . ...`)
    if clean.starts_with("eyJ") {
        let parts: Vec<&str> = clean.split('.').collect();
        if parts.len() == 3 && parts.iter().all(|p| p.len() >= 8) {
            return true;
        }
    }
    false
}

fn redact_url_credentials(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    let mut rest = input;
    while let Some(idx) = rest.find("://") {
        out.push_str(&rest[..idx + 3]);
        rest = &rest[idx + 3..];
        let end = rest
            .find(|c: char| c.is_whitespace() || matches!(c, '"' | '\'' | ')' | '>'))
            .unwrap_or(rest.len());
        let url_body = &rest[..end];
        let authority_end = url_body.find('/').unwrap_or(url_body.len());
        let authority = &url_body[..authority_end];
        if let Some(at_pos) = authority.rfind('@') {
            out.push_str("<redacted>@");
            out.push_str(&url_body[at_pos + 1..]);
        } else {
            out.push_str(url_body);
        }
        rest = &rest[end..];
    }
    out.push_str(rest);
    out
}

fn redact_json_secret_fields(input: &str) -> String {
    let mut out = input.to_owned();
    // ASCII lowercasing is 1:1 on byte length, so byte offsets match `out` even around
    // multi-byte UTF-8 characters whose Unicode lowercase changes byte length (e.g. 'İ', 'K').
    let mut lower = out.to_ascii_lowercase();
    for key in [
        "token",
        "access_token",
        "refresh_token",
        "api_key",
        "apikey",
        "secret",
        "password",
        "webhook_secret",
        "authorization",
    ] {
        let pattern = format!("\"{key}\"");
        let mut search_from = 0usize;
        while let Some(rel) = lower[search_from..].find(&pattern) {
            let pos = search_from + rel + pattern.len();
            let after_key = &out[pos..];
            let trimmed_ws = after_key.trim_start();
            let ws_len = after_key.len() - trimmed_ws.len();
            if let Some(after_colon) = trimmed_ws.strip_prefix(':') {
                let after_colon_trim = after_colon.trim_start();
                let ws2_len = after_colon.len() - after_colon_trim.len();
                if let Some(val_rest) = after_colon_trim.strip_prefix('"')
                    && let Some(end_quote) = find_unescaped_quote(val_rest)
                {
                    let val_start = pos + ws_len + 1 + ws2_len + 1;
                    let val_end = val_start + end_quote;
                    out.replace_range(val_start..val_end, "<redacted>");
                    lower.replace_range(val_start..val_end, "<redacted>");
                    search_from = val_start + "<redacted>".len();
                    continue;
                }
            }
            search_from = pos;
        }
    }
    out
}

fn find_unescaped_quote(s: &str) -> Option<usize> {
    let mut escaped = false;
    for (idx, ch) in s.char_indices() {
        if escaped {
            escaped = false;
            continue;
        }
        if ch == '\\' {
            escaped = true;
        } else if ch == '"' {
            return Some(idx);
        }
    }
    None
}
