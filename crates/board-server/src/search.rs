//! Han/CJK script folding, tokenization, FTS5 query construction, and snippet highlighting
//! for task search (`GET /v1/tasks?q=...`).
//!
//! Traditional, Hong Kong, and Taiwan Han variants are folded context-free to a single
//! canonical character via [`crate::han_fold::HAN_FOLD`] (derived from OpenCC v1.1.9).
//! Han text is indexed into dedicated `title_han`, `body_han`, and `notes_han` columns of
//! `task_search` as space-separated single Han characters so any 1-, 2-, or multi-character
//! word inside a longer Han run matches via FTS5 phrase queries, while pure-Latin documents
//! leave the `*_han` columns empty and preserve existing Latin BM25 ranking and snippets.

use board_proto::TaskId;

use crate::han_fold::HAN_FOLD;

/// Longest snippet returned for a search result, in characters (matches `store.rs`).
pub(crate) const SNIPPET_CHARS_MAX: usize = 200;

/// Context characters shown before the first matched Han term in a snippet.
const HAN_SNIPPET_CONTEXT_BEFORE: usize = 24;

/// Target window width in original characters for a Han snippet before ellipsis/brackets.
const HAN_SNIPPET_WINDOW_CHARS: usize = 80;

/// Returns whether `c` is a Han ideograph (including CJK Unified Ideographs Extensions A–I,
/// CJK Compatibility Ideographs, and ideographic zero `〇`).
pub(crate) fn is_han(c: char) -> bool {
    matches!(
        c,
        '\u{3007}'
            | '\u{3400}'..='\u{4DBF}'
            | '\u{4E00}'..='\u{9FFF}'
            | '\u{F900}'..='\u{FAFF}'
            | '\u{20000}'..='\u{2A6DF}'
            | '\u{2A700}'..='\u{2B73F}'
            | '\u{2B740}'..='\u{2B81F}'
            | '\u{2B820}'..='\u{2CEAF}'
            | '\u{2CEB0}'..='\u{2EBEF}'
            | '\u{2EBF0}'..='\u{2EE5F}'
            | '\u{2F800}'..='\u{2FA1F}'
            | '\u{30000}'..='\u{3134F}'
            | '\u{31350}'..='\u{323AF}'
    )
}

/// Folds a Han character to its canonical Simplified/variant form; non-variant characters
/// are returned unchanged.
pub(crate) fn fold_han(c: char) -> char {
    HAN_FOLD
        .binary_search_by_key(&c, |&(from, _)| from)
        .map_or(c, |i| HAN_FOLD[i].1)
}

/// Returns whether `text` contains at least one Han character.
pub(crate) fn contains_han(text: &str) -> bool {
    text.chars().any(is_han)
}

/// Converts `text` into the token stream stored in `task_search`'s `*_han` columns.
///
/// Pure non-Han text produces `""` so Latin-only tasks add zero index entries.
/// Text containing Han characters is tokenized into three pairwise-disjoint alphabets:
/// 1. Each Han character folded via [`fold_han`], emitted as its own token.
/// 2. Each maximal contiguous run of non-Han alphanumeric characters prefixed with `'a'`
///    (so mixed words such as `第3章` or `v2版本` stay adjacent in the token stream).
/// 3. A single `'0'` boundary sentinel between non-adjacent runs (punctuation, whitespace,
///    or line breaks), preventing a phrase query from bridging across separators.
///
/// Because every non-Han token starts with `'a'` and every Han token is a Han character,
/// no query can ever produce `'0'`.
pub(crate) fn han_index(text: &str) -> String {
    if !contains_han(text) {
        return String::new();
    }
    let mut out = String::with_capacity(text.len() + text.len() / 2);
    let mut need_sep = false;
    let mut pending_break = false;
    let mut chars = text.chars().peekable();

    while let Some(c) = chars.next() {
        if is_han(c) {
            if pending_break && need_sep {
                out.push_str(" 0");
            }
            if need_sep {
                out.push(' ');
            }
            out.push(fold_han(c));
            need_sep = true;
            pending_break = false;
        } else if c.is_alphanumeric() {
            if pending_break && need_sep {
                out.push_str(" 0");
            }
            if need_sep {
                out.push(' ');
            }
            out.push('a');
            out.push(c);
            while let Some(&next) = chars.peek() {
                if next.is_alphanumeric() && !is_han(next) {
                    out.push(next);
                    chars.next();
                } else {
                    break;
                }
            }
            need_sep = true;
            pending_break = false;
        } else if need_sep {
            pending_break = true;
        }
    }
    out
}

/// Tokenizes one contiguous alphanumeric segment of a Han-containing query word into the
/// exact token alphabet emitted by [`han_index`]. Returns `(phrase_tokens, ends_with_non_han)`.
fn han_segment_phrase(segment: &str) -> (String, bool) {
    let mut out = String::with_capacity(segment.len() * 2);
    let mut need_sep = false;
    let mut ends_with_non_han = false;
    let mut chars = segment.chars().peekable();

    while let Some(c) = chars.next() {
        if is_han(c) {
            if need_sep {
                out.push(' ');
            }
            out.push(fold_han(c));
            need_sep = true;
            ends_with_non_han = false;
        } else if c.is_alphanumeric() {
            if need_sep {
                out.push(' ');
            }
            out.push('a');
            out.push(c);
            while let Some(&next) = chars.peek() {
                if next.is_alphanumeric() && !is_han(next) {
                    out.push(next);
                    chars.next();
                } else {
                    break;
                }
            }
            need_sep = true;
            ends_with_non_han = true;
        }
    }
    (out, ends_with_non_han)
}

/// Splits a query word into its maximal contiguous alphanumeric segments.
fn alnum_segments(word: &str) -> impl Iterator<Item = &str> {
    word.split(|c: char| !c.is_alphanumeric())
        .filter(|seg| !seg.is_empty())
}

/// Builds the FTS5 query of search words:
/// - A task id is searched whole across all columns (`factory-12` does not find `factory-120`).
/// - A word containing Han characters is folded and tokenized into `*_han` phrase queries so
///   words inside a longer Han run and in either Traditional or Simplified script match.
/// - A non-Han word is searched in `{title body notes}` (skipping `id`, where a board's slug
///   would match every task of that board), as a stemmed prefix phrase when `prefix` is
///   `true` or a whole stemmed word when `prefix` is `false`.
/// - A word without a letter or digit holds nothing the index stores: it is left out, and a
///   search of such words alone is `None`, which finds nothing.
fn search_query_with(words: &[String], any: bool, prefix: bool) -> Option<String> {
    let suffix = if prefix { "*" } else { "" };
    let terms: Vec<String> = words
        .iter()
        .filter(|w| w.chars().any(char::is_alphanumeric))
        .filter_map(|w| {
            if w.parse::<TaskId>().is_ok() {
                Some(format!("\"{w}\""))
            } else if contains_han(w) {
                let phrases: Vec<String> = alnum_segments(w)
                    .map(|seg| {
                        let (phrase, trailing_non_han) = han_segment_phrase(seg);
                        let escaped = phrase.replace('"', "\"\"");
                        if trailing_non_han && prefix {
                            format!("\"{escaped}\"*")
                        } else {
                            format!("\"{escaped}\"")
                        }
                    })
                    .collect();
                match phrases.as_slice() {
                    [] => None,
                    [one] => Some(format!("{{title_han body_han notes_han}} : {one}")),
                    many => Some(format!(
                        "({{title_han body_han notes_han}} : ({}))",
                        many.join(" AND ")
                    )),
                }
            } else {
                Some(format!(
                    "{{title body notes}} : \"{}\"{suffix}",
                    w.replace('"', "\"\"")
                ))
            }
        })
        .collect();
    (!terms.is_empty()).then(|| terms.join(if any { " OR " } else { " AND " }))
}

/// Builds the prefix-matching FTS5 query for search words.
pub(crate) fn search_query(words: &[String], any: bool) -> Option<String> {
    search_query_with(words, any, true)
}

/// Builds the whole-word FTS5 query for search words, returning `None` when it would match
/// identically to [`search_query`] (for example pure Han or task-id searches with no `*`).
pub(crate) fn exact_search_query(words: &[String], any: bool) -> Option<String> {
    let prefix = search_query_with(words, any, true)?;
    let exact = search_query_with(words, any, false)?;
    (exact != prefix).then_some(exact)
}

/// 1-to-1 character folding used to map snippet matches back to original character indices.
fn fold_snippet_char(c: char) -> char {
    if is_han(c) {
        fold_han(c)
    } else {
        c.to_ascii_lowercase()
    }
}

/// Extracts folded character sequences to highlight in snippets for queries containing Han
/// words. Returns an empty `Vec` for pure non-Han searches so Latin search takes the
/// unchanged FTS5 snippet path.
pub(crate) fn han_highlight_terms(words: &[String]) -> Vec<Vec<char>> {
    let mut terms = Vec::new();
    for w in words {
        if !contains_han(w) {
            continue;
        }
        for seg in alnum_segments(w) {
            let folded: Vec<char> = seg.chars().map(fold_snippet_char).collect();
            if !folded.is_empty() && !terms.contains(&folded) {
                terms.push(folded);
            }
        }
    }
    terms
}

/// Builds a one-line snippet from `raw_text` highlighting occurrences of any folded term in
/// `terms` using `[...]` while preserving the original script in `raw_text`. Returns `None`
/// when `raw_text` holds none of `terms`.
pub(crate) fn han_snippet(raw_text: &str, terms: &[Vec<char>]) -> Option<String> {
    if terms.is_empty() || raw_text.is_empty() {
        return None;
    }
    let line = raw_text.split_whitespace().collect::<Vec<_>>().join(" ");
    if line.is_empty() {
        return None;
    }
    let orig: Vec<char> = line.chars().collect();
    let folded: Vec<char> = orig.iter().map(|&c| fold_snippet_char(c)).collect();

    let mut spans: Vec<(usize, usize)> = Vec::new();
    for term in terms {
        let len = term.len();
        if len == 0 || len > folded.len() {
            continue;
        }
        let starts_non_han = !is_han(term[0]);
        for start in 0..=folded.len() - len {
            if starts_non_han
                && start > 0
                && orig[start - 1].is_alphanumeric()
                && !is_han(orig[start - 1])
            {
                continue;
            }
            if folded[start..start + len] == term[..] {
                spans.push((start, start + len));
            }
        }
    }
    if spans.is_empty() {
        return None;
    }

    spans.sort_unstable();
    let mut merged: Vec<(usize, usize)> = Vec::with_capacity(spans.len());
    for (start, end) in spans {
        if let Some(last) = merged.last_mut()
            && start <= last.1
        {
            last.1 = last.1.max(end);
        } else {
            merged.push((start, end));
        }
    }

    let first = merged[0];
    let mut win_start = first.0.saturating_sub(HAN_SNIPPET_CONTEXT_BEFORE);
    let win_end = (win_start + HAN_SNIPPET_WINDOW_CHARS)
        .min(orig.len())
        .max(first.1.min(orig.len()));
    if win_end == orig.len() {
        win_start = win_end
            .saturating_sub(HAN_SNIPPET_WINDOW_CHARS)
            .min(first.0);
    }

    let mut marked = String::new();
    if win_start > 0 {
        marked.push('…');
    }
    let mut span_idx = 0;
    while span_idx < merged.len() && merged[span_idx].1 <= win_start {
        span_idx += 1;
    }
    let mut in_span = false;
    for (i, &ch) in orig.iter().enumerate().take(win_end).skip(win_start) {
        if !in_span && span_idx < merged.len() && i >= merged[span_idx].0 && i < merged[span_idx].1
        {
            marked.push('[');
            in_span = true;
        }
        marked.push(ch);
        if in_span && i + 1 >= merged[span_idx].1 {
            marked.push(']');
            in_span = false;
            span_idx += 1;
        }
    }
    if in_span {
        marked.push(']');
    }
    if win_end < orig.len() {
        marked.push('…');
    }

    // Enforce the same character cap and bracket-closing rule as FTS5 snippets.
    let mut open = false;
    let mut snippet = String::new();
    for ch in marked.chars().take(SNIPPET_CHARS_MAX) {
        match ch {
            '[' => open = true,
            ']' => open = false,
            _ => {}
        }
        snippet.push(ch);
    }
    if open {
        snippet.push(']');
    }
    Some(snippet)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fold_table_is_sorted_han_only_and_idempotent() {
        assert!(!HAN_FOLD.is_empty());
        for pair in HAN_FOLD.windows(2) {
            assert!(
                pair[0].0 < pair[1].0,
                "HAN_FOLD not strictly sorted at {:?} >= {:?}",
                pair[0],
                pair[1]
            );
        }
        for &(from, to) in HAN_FOLD {
            assert_ne!(from, to, "self-mapping for {from}");
            assert!(is_han(from), "non-Han key {from} (U+{:04X})", from as u32);
            assert!(is_han(to), "non-Han value {to} (U+{:04X})", to as u32);
            assert_eq!(
                fold_han(to),
                to,
                "not idempotent: {from} -> {to} -> {}",
                fold_han(to)
            );
        }
    }

    #[test]
    fn script_folding_normalizes_traditional_simplified_and_regional_variants() {
        let fold = |s: &str| -> String { s.chars().map(fold_han).collect() };
        for (a, b) in [
            ("阜陽", "阜阳"),
            ("石經", "石经"),
            ("出土於阜陽的石經殘片", "出土于阜阳的石经残片"),
            ("衛國", "衞國"),
            ("衛國", "卫国"),
            ("裏面", "裡面"),
            ("裏面", "里面"),
            ("看著", "看着"),
            ("回覆", "回复"),
            ("乾隆", "干隆"),
            ("臺灣", "台湾"),
            ("台灣", "台湾"),
        ] {
            assert_eq!(fold(a), fold(b), "{a} vs {b}");
        }
    }

    #[test]
    fn han_index_separates_han_chars_preserves_mixed_runs_and_blocks_cross_separator_matches() {
        assert_eq!(han_index("Restart the daemon"), "");
        assert_eq!(han_index("阜陽"), "阜 阳");
        assert_eq!(
            han_index("出土於阜阳的石經殘片"),
            "出 土 于 阜 阳 的 石 经 残 片"
        );
        assert_eq!(han_index("阜，阳"), "阜 0 阳");
        assert_eq!(han_index("《周易》第3章"), "周 易 0 第 a3 章");
        assert_eq!(han_index("  v2版本  "), "av2 版 本");
        assert_eq!(han_index("0石經"), "a0 石 经");
    }

    #[test]
    fn search_query_handles_han_latin_mixed_and_punctuation() {
        assert_eq!(
            search_query(&["阜陽".into()], false).as_deref(),
            Some("{title_han body_han notes_han} : \"阜 阳\"")
        );
        assert_eq!(
            search_query(&["石经".into()], false).as_deref(),
            Some("{title_han body_han notes_han} : \"石 经\"")
        );
        assert_eq!(
            search_query(&["classics".into(), "石經".into()], false).as_deref(),
            Some(
                "{title body notes} : \"classics\"* AND {title_han body_han notes_han} : \"石 经\""
            )
        );
        assert_eq!(
            search_query(&["classics".into(), "石經".into()], true).as_deref(),
            Some(
                "{title body notes} : \"classics\"* OR {title_han body_han notes_han} : \"石 经\""
            )
        );
        assert_eq!(
            search_query(&["「石經」".into()], false).as_deref(),
            Some("{title_han body_han notes_han} : \"石 经\"")
        );
        assert_eq!(
            search_query(&["阜陽、石經".into()], false).as_deref(),
            Some("({title_han body_han notes_han} : (\"阜 阳\" AND \"石 经\"))")
        );
        assert_eq!(
            search_query(&["第3章".into()], false).as_deref(),
            Some("{title_han body_han notes_han} : \"第 a3 章\"")
        );
        assert_eq!(
            search_query(&["石經v2".into()], false).as_deref(),
            Some("{title_han body_han notes_han} : \"石 经 av2\"*")
        );
        assert_eq!(search_query(&["「」、。".into()], false), None);
    }

    #[test]
    fn exact_search_query_drops_prefix_star_and_skips_unchanged_queries() {
        assert_eq!(
            exact_search_query(&["Pro".into()], false).as_deref(),
            Some("{title body notes} : \"Pro\"")
        );
        assert_eq!(
            exact_search_query(&["Pro".into(), "snap".into()], false).as_deref(),
            Some("{title body notes} : \"Pro\" AND {title body notes} : \"snap\"")
        );
        assert_eq!(
            exact_search_query(&["Pro".into(), "snap".into()], true).as_deref(),
            Some("{title body notes} : \"Pro\" OR {title body notes} : \"snap\"")
        );
        assert_eq!(
            exact_search_query(&["石經v2".into()], false).as_deref(),
            Some("{title_han body_han notes_han} : \"石 经 av2\"")
        );
        assert_eq!(
            exact_search_query(&["classics".into(), "石經".into()], false).as_deref(),
            Some(
                "{title body notes} : \"classics\" AND {title_han body_han notes_han} : \"石 经\""
            )
        );
        // Pure Han, task ids, and punctuation-only queries carry no `*`, so exact == prefix.
        assert_eq!(exact_search_query(&["石經".into()], false), None);
        assert_eq!(exact_search_query(&["factory-12".into()], false), None);
        assert_eq!(exact_search_query(&["「」、。".into()], false), None);
    }

    #[test]
    fn han_snippet_highlights_original_script_and_trims_long_text() {
        let terms = han_highlight_terms(&["石经".into()]);
        assert_eq!(
            han_snippet("出土於阜阳的石經殘片", &terms).as_deref(),
            Some("出土於阜阳的[石經]殘片")
        );
        assert_eq!(han_snippet("没有匹配内容", &terms), None);

        let long = format!(
            "{}出土於阜阳的石經殘片{}",
            "前文描述".repeat(20),
            "后续说明".repeat(20)
        );
        let snip = han_snippet(&long, &terms).unwrap();
        assert!(snip.starts_with('…'), "{snip}");
        assert!(snip.ends_with('…'), "{snip}");
        assert!(snip.contains("[石經]"), "{snip}");
        assert!(snip.chars().count() <= SNIPPET_CHARS_MAX + 1, "{snip}");
    }
}
