//! Repo keys: the normalized form of a git origin URL, or a local-only repository key
//! (`local://<name>`), that boards, agents, leases and touches are matched by.

use std::borrow::Cow;

/// The longest repo key accepted.
pub const REPO_KEY_MAX: usize = 200;

/// Prefix of a local-only repository key (`local://<name>`), used for git checkouts
/// without an `origin` remote.
///
/// Remote URLs always normalize to `<host>/<path>` with no `://` prefix, so a local repo
/// key can never equal any key derived from a remote URL.
pub const LOCAL_REPO_PREFIX: &str = "local://";

/// Validates and lowercases the single `<name>` segment of a local repo key.
fn normalize_local_name(raw: &str) -> Option<String> {
    if raw.is_empty()
        || raw
            .chars()
            .any(|c| matches!(c, '/' | '\\' | ':') || c.is_whitespace() || c.is_control())
    {
        return None;
    }
    let lower = raw.to_ascii_lowercase();
    let name = lower.strip_suffix(".git").unwrap_or(&lower);
    if matches!(name, "" | "." | ".." | "~") {
        return None;
    }
    Some(name.to_owned())
}

/// Returns `true` when `key` is already a normalized local-only repository key
/// (`local://<name>`).
pub fn is_local_repo_key(key: &str) -> bool {
    key.len() <= REPO_KEY_MAX
        && key
            .strip_prefix(LOCAL_REPO_PREFIX)
            .is_some_and(|name| normalize_local_name(name).is_some_and(|norm| norm == name))
}

/// Normalizes a single local repository name (such as an origin-less checkout's repository
/// folder name) into a local repo key `local://<name>`.
///
/// Lowercases ASCII, strips a trailing `.git` suffix, and refuses empty names, `.`, `..`,
/// `~`, path separators (`/` or `\`), colons (`:`), whitespace, control characters, and
/// keys longer than [`REPO_KEY_MAX`]. Absolute device paths (POSIX `/...` or Windows
/// `C:\...`) and multi-segment paths are therefore always rejected.
pub fn local_repo_key(name: &str) -> Option<String> {
    let normalized = normalize_local_name(name)?;
    let key = format!("{LOCAL_REPO_PREFIX}{normalized}");
    (key.len() <= REPO_KEY_MAX).then_some(key)
}

/// Normalizes a git remote URL, or an already normalized remote key, to `<host>/<path>`
/// such as `github.com/owner/repo`.
///
/// Never returns a local repo key (`local://<name>`); use [`normalize_repo`] to accept
/// both remote URLs and local repo keys.
///
/// Accepts `scheme://[user[:password]@]host[:port]/path` (`https`, `http`, `ssh`, `git`,
/// `git+ssh`, …), scp-like `[user@]host:path` and the bare key `host/path`. Only a scheme
/// URL has a port: in scp form everything after the colon is the path, so
/// `git@host:12345/repo` keeps `12345` as the owner. The user, port, a `.git` suffix and
/// leading and trailing slashes are dropped, and the whole key is lowercased (ASCII), so
/// every checkout of a repo yields the same key whatever case its URL was written in.
///
/// Returns `None` for local paths (`/srv/repo.git`, `./repo`, `../repo`, `file://…`),
/// `local://…` keys, and anything else that is not a remote: an empty host or path, `.`
/// or `..` segments, whitespace, control characters or backslashes, or a key longer than
/// [`REPO_KEY_MAX`].
pub fn normalize_remote_repo(raw: &str) -> Option<String> {
    let raw = raw.trim();
    let (host, path) = if let Some((scheme, rest)) = raw.split_once("://") {
        let scheme_ok = !scheme.is_empty()
            && scheme
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, '+' | '-' | '.'));
        if !scheme_ok || scheme.eq_ignore_ascii_case("file") || scheme.eq_ignore_ascii_case("local")
        {
            return None;
        }
        let (authority, path) = rest.split_once('/').unwrap_or((rest, ""));
        let host = authority.rsplit_once('@').map_or(authority, |(_, h)| h);
        match host.split_once(':') {
            Some((h, port)) if port.chars().all(|c| c.is_ascii_digit()) => (h, path.to_owned()),
            // `ssh://host:owner/repo`: scp-style path inside a scheme URL.
            Some((h, first)) => (h, format!("{first}/{path}")),
            None => (host, path.to_owned()),
        }
    } else if let Some((authority, path)) = raw
        .split_once(':')
        .filter(|(authority, _)| !authority.contains('/'))
    {
        // scp-like `[user@]host:path`; a colon after a slash belongs to a local path.
        let host = authority.rsplit_once('@').map_or(authority, |(_, h)| h);
        (host, path.to_owned())
    } else {
        // A bare key `host/path`, as this function returns it.
        let (host, path) = raw.split_once('/')?;
        (host, path.to_owned())
    };
    let path = path.trim_matches('/');
    let path = path
        .strip_suffix(".git")
        .unwrap_or(path)
        .trim_end_matches('/');
    let host_ok = !host.is_empty()
        && !host.starts_with('.')
        && !host.ends_with('.')
        && host
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '-' | '_'));
    let path_ok = !path.is_empty()
        && path.split('/').all(|seg| !matches!(seg, "" | "." | ".."))
        && !path
            .chars()
            .any(|c| c.is_whitespace() || c.is_control() || c == '\\');
    if !host_ok || !path_ok {
        return None;
    }
    let key = format!("{host}/{path}").to_ascii_lowercase();
    (key.len() <= REPO_KEY_MAX).then_some(key)
}

/// Normalizes a git origin URL, an already normalized remote key (`<host>/<path>`), or a
/// local-only repository key (`local://<name>`).
///
/// A normalized key is its own normalization. Local keys (`local://<name>`) are disjoint
/// from all remote keys and never accept absolute or multi-segment paths.
pub fn normalize_repo(raw: &str) -> Option<String> {
    let raw = raw.trim();
    if let Some((scheme, rest)) = raw.split_once("://")
        && scheme.eq_ignore_ascii_case("local")
    {
        return local_repo_key(rest);
    }
    normalize_remote_repo(raw)
}

/// Extracts unique normalized repository keys from lease events in a task's chronological
/// history (oldest first), preferring currently active leases (created with `ids` and not
/// subsequently released or expired) and falling back to all historical `lease_created`
/// repos when no active leases remain, preserving first-seen order.
pub fn lease_repos_from_history(history: &[crate::Event]) -> Vec<String> {
    let mut active: Vec<(i64, String)> = Vec::new();
    let mut historical: Vec<String> = Vec::new();
    for event in history {
        match event.event_type {
            crate::EventType::LeaseCreated => {
                let Some(raw) = event.payload.get("repo").and_then(|v| v.as_str()) else {
                    continue;
                };
                let key = normalize_repo(raw).unwrap_or_else(|| raw.to_ascii_lowercase());
                if !historical.contains(&key) {
                    historical.push(key.clone());
                }
                if let Some(ids) = event.payload.get("ids").and_then(|v| v.as_array()) {
                    for id in ids.iter().filter_map(|v| v.as_i64()) {
                        if let Some(existing) = active.iter_mut().find(|(eid, _)| *eid == id) {
                            existing.1 = key.clone();
                        } else {
                            active.push((id, key.clone()));
                        }
                    }
                }
            }
            crate::EventType::LeaseReleased | crate::EventType::LeaseExpired => {
                if let Some(id) = event.payload.get("id").and_then(|v| v.as_i64()) {
                    active.retain(|(eid, _)| *eid != id);
                }
            }
            _ => {}
        }
    }
    if !active.is_empty() {
        let mut active_repos = Vec::new();
        for (_, key) in active {
            if !active_repos.contains(&key) {
                active_repos.push(key);
            }
        }
        return active_repos;
    }
    historical
}

/// Returns `true` when a normalized remote key looks like a bare `owner/repo` shorthand
/// missing its host prefix: not a `local://` key, exactly two `/`-separated segments, and
/// the first segment contains no `.` (distinguishing `owner/repo` from `example.com/repo`).
fn is_bare_owner_repo(norm: &str) -> bool {
    if is_local_repo_key(norm) {
        return false;
    }
    let Some((owner, repo)) = norm.split_once('/') else {
        return false;
    };
    !owner.is_empty() && !owner.contains('.') && !repo.is_empty() && !repo.contains('/')
}

/// Normalizes a task repository string and canonicalizes bare `owner/repo` shorthands
/// (no scheme `://`, no scp `:`, two slash-separated segments whose first segment has no
/// `.`, such as `"acme/app"` or `"Acme/App.git"`):
///
/// 1. Validates and normalizes `raw` via [`normalize_repo`] (returning `None` if invalid).
/// 2. If `raw` carried an explicit scheme (`://`) or scp host (`:`), or does not have the
///    bare `owner/repo` shape (e.g. `github.com/o/r`, `gitea/o/r`, `example.com/repo`,
///    `local://name`), returns the normalized key unchanged.
/// 3. If any normalized entry in `board_repos` equals the 2-segment key verbatim (e.g. a
///    board explicitly configured with `local/masters`), keeps that exact key.
/// 4. If a unique normalized entry in `board_repos` has `<host>/<owner>/<repo>` matching
///    this `owner/repo` (e.g. `gitlab.com/org/repo` or `github.com/org/repo`), returns
///    that canonical board repo key.
/// 5. Otherwise, unless `owner` is `"localhost"`, prepends `github.com/` (returning
///    `github.com/<owner>/<repo>`, or `None` if that exceeds [`REPO_KEY_MAX`]).
pub fn canonicalize_task_repo(raw: &str, board_repos: &[String]) -> Option<String> {
    let trimmed = raw.trim();
    let norm = normalize_repo(trimmed)?;
    if trimmed.contains("://") || trimmed.contains(':') || !is_bare_owner_repo(&norm) {
        return Some(norm);
    }
    let norm_board_repos: Vec<String> = board_repos
        .iter()
        .map(|r| normalize_repo(r).unwrap_or_else(|| r.to_ascii_lowercase()))
        .collect();
    if norm_board_repos.iter().any(|r| r == &norm) {
        return Some(norm);
    }
    let mut matched: Option<&str> = None;
    let mut ambiguous = false;
    for r in &norm_board_repos {
        if !is_local_repo_key(r)
            && r.split_once('/')
                .is_some_and(|(_, path)| path == norm.as_str())
        {
            match matched {
                None => matched = Some(r.as_str()),
                Some(prev) if prev == r.as_str() => {}
                Some(_) => {
                    ambiguous = true;
                    break;
                }
            }
        }
    }
    if let Some(m) = matched
        && !ambiguous
    {
        return Some(m.to_owned());
    }
    if norm.starts_with("localhost/") {
        return Some(norm);
    }
    let canonical = format!("github.com/{norm}");
    (canonical.len() <= REPO_KEY_MAX).then_some(canonical)
}

/// Normalizes a task repository string on a client before sending it to `POST /v1/tasks`
/// or `PATCH /v1/tasks/{id}`, preserving server-side [`canonicalize_task_repo`] semantics:
///
/// - Validates and normalizes `raw` via [`normalize_repo`] (stripping credentials, ports,
///   `.git`, and leading/trailing slashes, and lowercasing ASCII).
/// - Leaves bare `owner/repo` shorthands unprefixed so the server resolves them against
///   `board.repos` (non-GitHub boards, explicit 2-segment board repos, or `github.com/`).
/// - When an explicit scheme (`://`) or scp (`:`) URL normalizes to a 2-segment dotless
///   key (such as `https://local/masters` or `git@local:masters` -> `local/masters`),
///   encodes it in credential-free scp form (`local:masters`) so the server preserves the
///   explicit single-label host instead of mistaking it for a bare `owner/repo` shorthand.
pub fn normalize_task_repo_input(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    let norm = normalize_repo(trimmed)?;
    if (trimmed.contains("://") || trimmed.contains(':'))
        && is_bare_owner_repo(&norm)
        && let Some((host, path)) = norm.split_once('/')
    {
        return Some(format!("{host}:{path}"));
    }
    Some(norm)
}

/// Resolves the effective target repository for a task on a board:
/// 1. Explicit `task_repo` when set, canonicalizing bare `owner/repo` values against
///    `board_repos` or `github.com/<owner>/<repo>` via [`canonicalize_task_repo`].
/// 2. Unambiguous inference from `board_repos` via [`infer_task_repo`] when `board_repos` has
///    multiple repositories.
/// 3. Fallback to `board_repos.first()`.
pub fn resolve_task_repo<'a>(
    task_repo: Option<&'a str>,
    board_repos: &'a [String],
    title: &str,
    body: &str,
    acceptance: &str,
    lease_repos: &[String],
) -> Option<Cow<'a, str>> {
    if let Some(repo) = task_repo {
        if let Some(canon) = canonicalize_task_repo(repo, board_repos) {
            return Some(if canon == repo {
                Cow::Borrowed(repo)
            } else {
                Cow::Owned(canon)
            });
        }
        return Some(Cow::Borrowed(repo));
    }
    if let Some(inferred) = infer_task_repo(board_repos, title, body, acceptance, lease_repos) {
        return Some(Cow::Borrowed(inferred));
    }
    board_repos.first().map(|r| Cow::Borrowed(r.as_str()))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TierMatch {
    None,
    One(usize),
    Ambiguous,
}

impl TierMatch {
    fn from_indices(iter: impl IntoIterator<Item = usize>) -> Self {
        let mut found: Option<usize> = None;
        for idx in iter {
            match found {
                None => found = Some(idx),
                Some(prev) if prev == idx => {}
                Some(_) => return Self::Ambiguous,
            }
        }
        match found {
            Some(idx) => Self::One(idx),
            None => Self::None,
        }
    }
}

struct RepoCandidate {
    norm: String,
    scp_form: Option<String>,
    owner_name: Option<String>,
    short_name: Option<String>,
}

fn build_repo_candidates(board_repos: &[String]) -> Vec<RepoCandidate> {
    let norms: Vec<String> = board_repos
        .iter()
        .map(|r| normalize_repo(r).unwrap_or_else(|| r.to_ascii_lowercase()))
        .collect();

    let raw_owners: Vec<Option<String>> = norms
        .iter()
        .map(|norm| {
            if is_local_repo_key(norm) {
                return None;
            }
            let (_, rest) = norm.split_once('/')?;
            rest.contains('/').then(|| rest.to_owned())
        })
        .collect();

    let raw_shorts: Vec<Option<String>> = norms
        .iter()
        .map(|norm| {
            let short = if let Some(local) = norm.strip_prefix(LOCAL_REPO_PREFIX) {
                local
            } else {
                norm.rsplit_once('/').map(|(_, tail)| tail)?
            };
            (short.len() >= 2).then(|| short.to_owned())
        })
        .collect();

    norms
        .into_iter()
        .enumerate()
        .map(|(i, norm)| {
            let scp_form = if is_local_repo_key(&norm) {
                None
            } else {
                norm.split_once('/')
                    .map(|(host, path)| format!("{host}:{path}"))
            };
            let owner_name = raw_owners[i].as_ref().and_then(|o| {
                let unique = raw_owners
                    .iter()
                    .enumerate()
                    .all(|(j, other)| j == i || other.as_deref() != Some(o.as_str()));
                unique.then(|| o.clone())
            });
            let short_name = raw_shorts[i].as_ref().and_then(|s| {
                let unique = raw_shorts
                    .iter()
                    .enumerate()
                    .all(|(j, other)| j == i || other.as_deref() != Some(s.as_str()));
                unique.then(|| s.clone())
            });
            RepoCandidate {
                norm,
                scp_form,
                owner_name,
                short_name,
            }
        })
        .collect()
}

fn is_ident_byte(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_' || b == b'-'
}

fn contains_ident_ci(haystack_lower: &str, needle_lower: &str) -> bool {
    if needle_lower.is_empty() {
        return false;
    }
    let bytes = haystack_lower.as_bytes();
    let mut offset = 0;
    while let Some(rel) = haystack_lower[offset..].find(needle_lower) {
        let start = offset + rel;
        let end = start + needle_lower.len();
        let before_ok = start == 0 || !is_ident_byte(bytes[start - 1]);
        let after_ok = end == bytes.len() || !is_ident_byte(bytes[end]);
        if before_ok && after_ok {
            return true;
        }
        let step = haystack_lower[start..]
            .chars()
            .next()
            .map_or(1, char::len_utf8);
        offset = start + step;
    }
    false
}

fn matches_repo_key_or_owner(text_lower: &str, cand: &RepoCandidate) -> bool {
    contains_ident_ci(text_lower, &cand.norm)
        || cand
            .scp_form
            .as_deref()
            .is_some_and(|s| contains_ident_ci(text_lower, s))
        || cand
            .owner_name
            .as_deref()
            .is_some_and(|o| contains_ident_ci(text_lower, o))
}

fn strip_title_boilerplate(mut title: &str) -> &str {
    loop {
        let trimmed = title.trim_start();
        let has_prefix = trimmed.is_char_boundary(9)
            && (trimmed[..9].eq_ignore_ascii_case("proposal:")
                || trimmed[..9].eq_ignore_ascii_case("feedback:"));
        if has_prefix {
            title = &trimmed[9..];
        } else {
            return trimmed;
        }
    }
}

fn match_title_scope_prefix(title: &str, candidates: &[RepoCandidate]) -> Option<usize> {
    let trimmed = strip_title_boilerplate(title);
    let prefix = if let Some(rest) = trimmed.strip_prefix('[') {
        rest.split_once(']').map(|(p, _)| p.trim())
    } else if let Some(rest) = trimmed.strip_prefix('(') {
        rest.split_once(')').map(|(p, _)| p.trim())
    } else {
        let mut candidate_prefix = None;
        for sep in [":", " - ", " — ", " – ", "/"] {
            if let Some((head, _)) = trimmed.split_once(sep) {
                let head = head.trim_matches(['`', '"', '\'']);
                if !head.is_empty() && !head.chars().any(char::is_whitespace) {
                    candidate_prefix = Some(head);
                    break;
                }
            }
        }
        candidate_prefix
    }?;
    let prefix_lower = prefix.to_ascii_lowercase();
    candidates
        .iter()
        .position(|c| c.short_name.as_deref() == Some(prefix_lower.as_str()))
}

fn contains_backticked_ident(text_lower: &str, short_name: &str) -> bool {
    let needle = format!("`{short_name}`");
    let bytes = text_lower.as_bytes();
    let mut offset = 0;
    while let Some(rel) = text_lower[offset..].find(&needle) {
        let start = offset + rel;
        let end = start + needle.len();
        let before_ok = start == 0 || bytes[start - 1] != b'`';
        let after_ok = end == bytes.len() || bytes[end] != b'`';
        if before_ok && after_ok {
            return true;
        }
        offset = start + 1;
    }
    false
}

fn contains_explicit_repo_phrase(text_lower: &str, short_name: &str) -> bool {
    // Explicit `repo:` / `repository:` / `target repo:` forms (optionally quoted/backticked).
    for prefix in [
        "target repo:",
        "repository:",
        "repository=",
        "repo:",
        "repo=",
    ] {
        let mut offset = 0;
        while let Some(rel) = text_lower[offset..].find(prefix) {
            let start = offset + rel;
            let before_ok = start == 0 || !is_ident_byte(text_lower.as_bytes()[start - 1]);
            if before_ok {
                let after = text_lower[start + prefix.len()..].trim_start();
                let after = after.trim_start_matches(['`', '"', '\'']);
                if let Some(rest) = after.strip_prefix(short_name) {
                    let next_ok = rest.as_bytes().first().is_none_or(|b| !is_ident_byte(*b));
                    if next_ok {
                        return true;
                    }
                }
            }
            offset = start + prefix.len();
        }
    }
    // Natural phrases naming a repo explicitly: `<name> repo`, `<name> repository`,
    // `<name> worktree`, `<name> checkout`.
    for suffix in [" repo", " repository", " worktree", " checkout"] {
        let phrase = format!("{short_name}{suffix}");
        if contains_ident_ci(text_lower, &phrase) {
            return true;
        }
    }
    false
}

fn strip_path_wrappers(raw: &str) -> &str {
    raw.trim_matches([
        '`', '\'', '"', '(', ')', '[', ']', '<', '>', ',', ';', ':', '!', '?',
    ])
    .trim_end_matches('.')
}

fn is_url_like(tok: &str) -> bool {
    tok.starts_with("http://")
        || tok.starts_with("https://")
        || tok.starts_with("mailto:")
        || tok.starts_with("file://")
        || tok.starts_with("ssh://")
        || tok.starts_with("git://")
        || tok.starts_with("git@")
}

fn match_path_token(raw_lower: &str, candidates: &[RepoCandidate]) -> Option<usize> {
    let tok = strip_path_wrappers(raw_lower);
    if tok.is_empty() || is_url_like(tok) {
        return None;
    }
    // Absolute or home-relative path (`~/...` or `/...`): take the first path segment matching
    // any candidate short name so nested subdirectories inside a repo (such as
    // `~/code/agentprof/docs/papers/foo.md`) resolve to the outer repo root.
    if tok.starts_with("~/") || tok.starts_with('/') {
        for seg in tok.split('/').skip(1) {
            if seg.is_empty() || seg == "~" {
                continue;
            }
            if let Some(idx) = candidates
                .iter()
                .position(|c| c.short_name.as_deref() == Some(seg))
            {
                return Some(idx);
            }
        }
        return None;
    }
    // Relative path starting with `<short_name>/...` or `./<short_name>/...`.
    let rel = tok.strip_prefix("./").unwrap_or(tok);
    let (first, rest) = rel.split_once('/')?;
    if rest.is_empty() {
        return None;
    }
    candidates
        .iter()
        .position(|c| c.short_name.as_deref() == Some(first))
}

fn collect_path_matches(text_lower: &str, candidates: &[RepoCandidate], out: &mut Vec<usize>) {
    for raw in text_lower.split_whitespace() {
        if let Some((label, target)) = raw.split_once("](") {
            if let Some(idx) = match_path_token(label, candidates) {
                out.push(idx);
            }
            if let Some(idx) = match_path_token(target, candidates) {
                out.push(idx);
            }
            continue;
        }
        for part in raw.split(',') {
            if let Some(idx) = match_path_token(part, candidates) {
                out.push(idx);
            } else if let Some((_, rhs)) = part.split_once('=')
                && let Some(idx) = match_path_token(rhs, candidates)
            {
                out.push(idx);
            }
        }
    }
}

/// Infers the target repository from `board_repos` for a task whose explicit `task.repo` is
/// unset, using `lease_repos` (active or prior leases on the task) and the task's `title`,
/// `body`, and `acceptance`.
///
/// Returns `Some(repo)` only when a single repository in `board_repos` matches unambiguously
/// in the highest-precedence matching tier:
/// 1. `lease_repos` matching `board_repos`
/// 2. Full repo key, git URL, or unique `owner/name` in `title`
/// 3. Title scope prefix (`[repo]`, `(repo)`, `repo:`, `repo -`, `repo/`) or unique short
///    repo name in `title`
/// 4. Full repo key, git URL, or unique `owner/name` in `body` or `acceptance`
/// 5. Explicit repo phrases (`repo: <name>`, `<name> repo`), backticked `` `<name>` ``, or
///    path references (`<name>/...`, `~/.../<name>`) in `body` or `acceptance`
///
/// Returns `None` when `board_repos` has fewer than 2 entries, when no repository matches, or
/// when multiple repositories match in the same signal tier (ambiguous / multi-repo task).
pub fn infer_task_repo<'a>(
    board_repos: &'a [String],
    title: &str,
    body: &str,
    acceptance: &str,
    lease_repos: &[String],
) -> Option<&'a str> {
    if board_repos.len() < 2 {
        return None;
    }
    let candidates = build_repo_candidates(board_repos);

    // Tier 1: active or prior lease repos recorded for the task.
    if !lease_repos.is_empty() {
        let lease_matches = lease_repos.iter().filter_map(|raw| {
            let norm = normalize_repo(raw).unwrap_or_else(|| raw.to_ascii_lowercase());
            candidates.iter().position(|c| c.norm == norm)
        });
        match TierMatch::from_indices(lease_matches) {
            TierMatch::One(idx) => return Some(board_repos[idx].as_str()),
            TierMatch::Ambiguous => return None,
            TierMatch::None => {}
        }
    }

    let title_lower = title.to_ascii_lowercase();

    // Tier 2: full repo key / git URL / unique `owner/name` in title.
    let title_key_matches = candidates
        .iter()
        .enumerate()
        .filter(|(_, c)| matches_repo_key_or_owner(&title_lower, c))
        .map(|(i, _)| i);
    match TierMatch::from_indices(title_key_matches) {
        TierMatch::One(idx) => return Some(board_repos[idx].as_str()),
        TierMatch::Ambiguous => return None,
        TierMatch::None => {}
    }

    // Tier 3a: explicit title scope prefix (`[repo]`, `repo:`, `(repo)`, `repo - `, `repo/`).
    if let Some(idx) = match_title_scope_prefix(title, &candidates) {
        return Some(board_repos[idx].as_str());
    }

    // Tier 3b: unique short repo name in title on identifier boundaries.
    let title_short_matches = candidates
        .iter()
        .enumerate()
        .filter(|(_, c)| {
            c.short_name
                .as_deref()
                .is_some_and(|s| contains_ident_ci(&title_lower, s))
        })
        .map(|(i, _)| i);
    match TierMatch::from_indices(title_short_matches) {
        TierMatch::One(idx) => return Some(board_repos[idx].as_str()),
        TierMatch::Ambiguous => return None,
        TierMatch::None => {}
    }

    let body_lower = body.to_ascii_lowercase();
    let acceptance_lower = acceptance.to_ascii_lowercase();

    // Tier 4: full repo key / git URL / unique `owner/name` in body or acceptance.
    let body_key_matches = candidates
        .iter()
        .enumerate()
        .filter(|(_, c)| {
            matches_repo_key_or_owner(&body_lower, c)
                || matches_repo_key_or_owner(&acceptance_lower, c)
        })
        .map(|(i, _)| i);
    match TierMatch::from_indices(body_key_matches) {
        TierMatch::One(idx) => return Some(board_repos[idx].as_str()),
        TierMatch::Ambiguous => return None,
        TierMatch::None => {}
    }

    // Tier 5: explicit repo phrases, backticked identifiers, or paths in body/acceptance.
    let mut strong_matches = Vec::new();
    for (i, c) in candidates.iter().enumerate() {
        let Some(short) = c.short_name.as_deref() else {
            continue;
        };
        if contains_explicit_repo_phrase(&body_lower, short)
            || contains_explicit_repo_phrase(&acceptance_lower, short)
            || contains_backticked_ident(&body_lower, short)
            || contains_backticked_ident(&acceptance_lower, short)
        {
            strong_matches.push(i);
        }
    }
    collect_path_matches(&body_lower, &candidates, &mut strong_matches);
    collect_path_matches(&acceptance_lower, &candidates, &mut strong_matches);
    match TierMatch::from_indices(strong_matches) {
        TierMatch::One(idx) => Some(board_repos[idx].as_str()),
        TierMatch::Ambiguous | TierMatch::None => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn remote_urls_normalize_to_host_owner_repo() {
        for url in [
            "git@github.com:syz51/agent-board.git",
            "git@github.com:syz51/agent-board",
            "ssh://git@github.com/syz51/agent-board.git",
            "ssh://git@github.com:22/syz51/agent-board.git",
            "ssh://git@GitHub.com:22/syz51/agent-board/",
            "ssh://git@github.com:syz51/agent-board.git",
            "git+ssh://git@github.com/syz51/agent-board.git",
            "https://github.com/syz51/agent-board.git",
            "https://github.com/syz51/agent-board/",
            "https://user:pw@github.com/Syz51/Agent-Board",
            "http://github.com:443/syz51/agent-board.git",
            "git://github.com/syz51/agent-board.git",
            "github.com/syz51/agent-board",
            "  git@github.com:syz51/agent-board.git\n",
        ] {
            assert_eq!(
                normalize_repo(url).as_deref(),
                Some("github.com/syz51/agent-board"),
                "{url}"
            );
        }
        assert_eq!(
            normalize_repo("http://user@example.com/a/b").as_deref(),
            Some("example.com/a/b")
        );
        assert_eq!(
            normalize_repo("git@gitlab.com:group/sub/repo.git").as_deref(),
            Some("gitlab.com/group/sub/repo")
        );
        assert_eq!(
            normalize_repo("git@gitea:o/r.git").as_deref(),
            Some("gitea/o/r")
        );
    }

    #[test]
    fn keys_are_lowercase_whatever_the_url_case() {
        let want = Some("github.com/myorg/repo");
        for url in [
            "github.com/MyOrg/Repo",
            "https://GitHub.com/MyOrg/Repo.git",
            "git@github.com:MyOrg/Repo.git",
            "github.com/myorg/repo",
        ] {
            assert_eq!(normalize_repo(url).as_deref(), want, "{url}");
        }
    }

    #[test]
    fn scp_paths_never_hold_a_port() {
        assert_eq!(
            normalize_repo("git@github.com:12345/repo.git").as_deref(),
            Some("github.com/12345/repo")
        );
        assert_eq!(
            normalize_repo("github.com:12345/repo").as_deref(),
            Some("github.com/12345/repo")
        );
        // Only a scheme URL has a port.
        assert_eq!(
            normalize_repo("ssh://git@github.com:12345/repo.git").as_deref(),
            Some("github.com/repo")
        );
    }

    #[test]
    fn local_paths_and_garbage_have_no_key() {
        for bad in [
            "",
            "   ",
            "https://",
            "https://github.com",
            "https://github.com/",
            "a b/c",
            "github.com/a b",
            "/abs/path",
            "/srv/git/repo.git",
            "./repo",
            "../repo",
            "repo",
            "file:///srv/repo.git",
            "FILE:///srv/repo.git",
            "git@github.com:",
            ":owner/repo",
            "git@github.com:a/../b",
            "github.com/a//b",
            "C:\\src\\repo",
            "ht tp://github.com/a/b",
        ] {
            assert_eq!(normalize_repo(bad), None, "{bad:?}");
        }
        let long = format!("github.com/{}", "a".repeat(REPO_KEY_MAX));
        assert_eq!(normalize_repo(&long), None);
    }

    #[test]
    fn normalized_keys_are_fixed_points() {
        for url in [
            "git@github.com:12345/Repo.git",
            "https://GitHub.com/MyOrg/Repo",
            "git@gitea:o/r",
        ] {
            let key = normalize_repo(url).unwrap();
            assert_eq!(normalize_repo(&key).as_deref(), Some(key.as_str()), "{url}");
        }
    }

    #[test]
    fn local_repo_keys_normalize_and_are_fixed_points() {
        for (raw, want) in [
            ("local://masters", "local://masters"),
            ("LOCAL://Masters", "local://masters"),
            ("  local://masters.git\n", "local://masters"),
            ("local://my-course_work.2026", "local://my-course_work.2026"),
        ] {
            let key = normalize_repo(raw).unwrap_or_else(|| panic!("expected key for {raw:?}"));
            assert_eq!(key, want, "{raw:?}");
            assert!(is_local_repo_key(&key), "{key:?}");
            assert_eq!(normalize_repo(&key).as_deref(), Some(key.as_str()));
        }
        assert_eq!(
            local_repo_key("Masters").as_deref(),
            Some("local://masters")
        );
        assert_eq!(
            local_repo_key("masters.git").as_deref(),
            Some("local://masters")
        );
        assert!(!is_local_repo_key("github.com/o/r"));
        assert!(!is_local_repo_key("local/masters"));
        assert!(!is_local_repo_key("local://Masters"));
        assert!(!is_local_repo_key("local://masters.git"));
    }

    #[test]
    fn no_remote_url_maps_to_a_local_repo_key() {
        let local_key = local_repo_key("masters").unwrap();
        assert_eq!(local_key, "local://masters");
        for remote in [
            "local:masters",
            "local:masters.git",
            "git@local:masters",
            "git@local:masters.git",
            "https://local/masters",
            "https://local/masters.git",
            "http://local:8080/masters",
            "ssh://git@local/masters.git",
            "ssh://local/masters",
            "git://local/masters",
            "git+ssh://git@local/masters.git",
            "local/masters",
            "github.com/local/masters",
            "https://example.com/local:masters",
            "git@github.com:syz51/agent-board.git",
        ] {
            let norm = normalize_repo(remote).unwrap_or_else(|| panic!("remote {remote:?}"));
            assert_eq!(
                normalize_remote_repo(remote).as_deref(),
                Some(norm.as_str())
            );
            assert_ne!(norm, local_key, "remote {remote:?} collided with local key");
            assert!(
                !is_local_repo_key(&norm),
                "remote {remote:?} normalized to local key {norm:?}"
            );
            assert!(
                !norm.starts_with(LOCAL_REPO_PREFIX),
                "remote {remote:?} started with local prefix: {norm:?}"
            );
        }
        assert_eq!(normalize_repo("https://example.com/local://masters"), None);
        // `normalize_remote_repo` never accepts a `local://` input.
        assert_eq!(normalize_remote_repo("local://masters"), None);
        assert_eq!(normalize_remote_repo("local://host/path"), None);
        assert_eq!(normalize_remote_repo("LOCAL://masters"), None);
    }

    #[test]
    fn local_repo_keys_refuse_absolute_and_multi_segment_paths() {
        for bad in [
            "local://",
            "local://   ",
            "local://.",
            "local://..",
            "local://~",
            "local://.git",
            "local://..git",
            "local://...git",
            "local:///Users/alice/project",
            "local://Users/alice/project",
            "local://masters/sub",
            "local://a/b",
            "local://../masters",
            "local://./masters",
            "local://~/masters",
            "local://C:\\Users\\alice\\project",
            "local://C:/Users/alice/project",
            "local://a\\b",
            "local://host:masters",
            "local:// masters",
            "local://a b",
            "local://a\nb",
            "local://a\tb",
            "/Users/alice/project",
            "file:///Users/alice/project",
        ] {
            assert_eq!(normalize_repo(bad), None, "{bad:?}");
        }
        for bad_name in [
            "",
            ".",
            "..",
            "~",
            ".git",
            "/Users/alice/project",
            "a/b",
            "a\\b",
            "C:masters",
            "my project",
            "a\nb",
        ] {
            assert_eq!(local_repo_key(bad_name), None, "{bad_name:?}");
        }
        let long_name = "a".repeat(REPO_KEY_MAX - LOCAL_REPO_PREFIX.len() + 1);
        assert_eq!(local_repo_key(&long_name), None);
        assert_eq!(
            normalize_repo(&format!("{LOCAL_REPO_PREFIX}{long_name}")),
            None
        );
        let max_name = "a".repeat(REPO_KEY_MAX - LOCAL_REPO_PREFIX.len());
        let max_key = local_repo_key(&max_name).unwrap();
        assert_eq!(max_key.len(), REPO_KEY_MAX);
        assert!(is_local_repo_key(&max_key));
    }

    fn multi_repos() -> Vec<String> {
        vec![
            "github.com/acme/research-lab".to_owned(),
            "github.com/acme/profiler".to_owned(),
            "github.com/acme/claimcheck".to_owned(),
            "github.com/acme/papers".to_owned(),
        ]
    }

    #[test]
    fn resolve_task_repo_prefers_explicit_repo_and_handles_small_boards() {
        let repos = multi_repos();
        assert_eq!(
            resolve_task_repo(
                Some("github.com/acme/claimcheck"),
                &repos,
                "profiler: fix crash",
                "in github.com/acme/profiler",
                "",
                &["github.com/acme/profiler".to_owned()],
            )
            .as_deref(),
            Some("github.com/acme/claimcheck")
        );
        assert_eq!(
            resolve_task_repo(None, &[], "profiler: fix", "", "", &[]).as_deref(),
            None
        );
        let single = vec!["github.com/acme/only".to_owned()];
        assert_eq!(
            resolve_task_repo(None, &single, "anything", "", "", &[]).as_deref(),
            Some("github.com/acme/only")
        );
        assert_eq!(infer_task_repo(&single, "only", "", "", &[]), None);
    }

    #[test]
    fn canonicalize_task_repo_normalizes_bare_owner_repo() {
        let gh_board = vec!["github.com/acme/app".to_owned()];
        assert_eq!(
            canonicalize_task_repo("acme/app", &gh_board).as_deref(),
            Some("github.com/acme/app")
        );
        assert_eq!(
            canonicalize_task_repo("Acme/App.git", &gh_board).as_deref(),
            Some("github.com/acme/app")
        );
        assert_eq!(
            canonicalize_task_repo("  acme/app/  ", &[]).as_deref(),
            Some("github.com/acme/app")
        );
        // Resolves against a non-GitHub board host when unique.
        let gl_board = vec!["gitlab.com/acme/app".to_owned()];
        assert_eq!(
            canonicalize_task_repo("acme/app", &gl_board).as_deref(),
            Some("gitlab.com/acme/app")
        );
        // Falls back to github.com when multiple hosts share owner/repo.
        let dual_board = vec![
            "github.com/acme/app".to_owned(),
            "gitlab.com/acme/app".to_owned(),
        ];
        assert_eq!(
            canonicalize_task_repo("acme/app", &dual_board).as_deref(),
            Some("github.com/acme/app")
        );
        // Preserves explicit board 2-segment keys, explicit schemes/scp, dotted hosts,
        // 3-segment single-label hosts, localhost, and local:// keys.
        assert_eq!(
            canonicalize_task_repo("local/masters", &["local/masters".to_owned()]).as_deref(),
            Some("local/masters")
        );
        assert_eq!(
            canonicalize_task_repo("https://local/masters", &[]).as_deref(),
            Some("local/masters")
        );
        assert_eq!(
            canonicalize_task_repo("git@local:masters", &[]).as_deref(),
            Some("local/masters")
        );
        assert_eq!(
            canonicalize_task_repo("example.com/repo", &[]).as_deref(),
            Some("example.com/repo")
        );
        assert_eq!(
            canonicalize_task_repo("gitea/org/repo", &[]).as_deref(),
            Some("gitea/org/repo")
        );
        assert_eq!(
            canonicalize_task_repo("localhost/app", &[]).as_deref(),
            Some("localhost/app")
        );
        assert_eq!(
            canonicalize_task_repo("local://masters", &[]).as_deref(),
            Some("local://masters")
        );
        // Rejects invalid inputs and keys that would exceed REPO_KEY_MAX after prefixing.
        assert_eq!(canonicalize_task_repo("/abs/path", &gh_board), None);
        assert_eq!(canonicalize_task_repo("only-one-segment", &gh_board), None);
        let too_long = format!("org/{}", "a".repeat(REPO_KEY_MAX - "org/".len() - 2));
        assert_eq!(canonicalize_task_repo(&too_long, &[]), None);
    }

    #[test]
    fn normalize_task_repo_input_preserves_canonicalization_semantics() {
        assert_eq!(
            normalize_task_repo_input("acme/widget").as_deref(),
            Some("acme/widget")
        );
        assert_eq!(
            normalize_task_repo_input("Acme/Widget.git").as_deref(),
            Some("acme/widget")
        );
        assert_eq!(
            normalize_task_repo_input("local/masters").as_deref(),
            Some("local/masters")
        );
        assert_eq!(
            normalize_task_repo_input("https://local/masters").as_deref(),
            Some("local:masters")
        );
        assert_eq!(
            normalize_task_repo_input("git@local:masters").as_deref(),
            Some("local:masters")
        );
        assert_eq!(
            normalize_task_repo_input("https://user:secret@local:8443/masters.git").as_deref(),
            Some("local:masters")
        );
        assert_eq!(
            normalize_task_repo_input("https://github.com/Acme/App.git").as_deref(),
            Some("github.com/acme/app")
        );
        assert_eq!(
            normalize_task_repo_input("git@github.com:Acme/App.git").as_deref(),
            Some("github.com/acme/app")
        );
        assert_eq!(
            normalize_task_repo_input("local://masters").as_deref(),
            Some("local://masters")
        );
        assert_eq!(normalize_task_repo_input("/abs/path"), None);

        let inputs = [
            "acme/widget",
            "Acme/Widget.git",
            "local/masters",
            "https://local/masters",
            "git@local:masters",
            "https://user:secret@local:8443/masters.git",
            "localhost/app",
            "https://localhost/app",
            "example.com/repo",
            "gitea/org/repo",
            "https://github.com/Acme/App.git",
            "git@gitlab.com:Acme/Widget.git",
            "local://masters",
            "acme/a:b",
        ];
        let board_sets: &[&[&str]] = &[
            &[],
            &["github.com/acme/widget"],
            &["gitlab.com/acme/widget"],
            &["local/masters"],
            &["github.com/acme/widget", "gitlab.com/acme/widget"],
        ];
        for raw in inputs {
            let wire = normalize_task_repo_input(raw)
                .unwrap_or_else(|| panic!("expected valid input for {raw:?}"));
            assert_eq!(
                normalize_repo(&wire),
                normalize_repo(raw),
                "older server normalize_repo parity failed for {raw:?} -> {wire:?}"
            );
            for set in board_sets {
                let board_repos: Vec<String> = set.iter().map(|s| (*s).to_owned()).collect();
                assert_eq!(
                    canonicalize_task_repo(&wire, &board_repos),
                    canonicalize_task_repo(raw, &board_repos),
                    "server canonicalization mismatch for {raw:?} -> {wire:?} with board_repos={board_repos:?}"
                );
            }
        }
    }

    #[test]
    fn resolve_task_repo_canonicalizes_stored_bare_owner_repo() {
        let gh_board = vec!["github.com/acme/app".to_owned()];
        assert_eq!(
            resolve_task_repo(Some("acme/app"), &gh_board, "Fix bug", "", "", &[]).as_deref(),
            Some("github.com/acme/app")
        );
        let gl_board = vec!["gitlab.com/acme/app".to_owned()];
        assert_eq!(
            resolve_task_repo(Some("acme/app"), &gl_board, "Fix bug", "", "", &[]).as_deref(),
            Some("gitlab.com/acme/app")
        );
        // Works even when board.repos does not list the repo yet.
        assert_eq!(
            resolve_task_repo(Some("acme/other"), &gh_board, "Fix bug", "", "", &[]).as_deref(),
            Some("github.com/acme/other")
        );
    }

    #[test]
    fn infer_task_repo_uses_leases_and_respects_ambiguity() {
        let repos = multi_repos();
        assert_eq!(
            infer_task_repo(
                &repos,
                "Fix empty trace handling",
                "Crashes on zero-byte files",
                "",
                &["github.com/acme/profiler".to_owned()],
            ),
            Some("github.com/acme/profiler")
        );
        // Leases in two board repos are ambiguous and stop inference.
        assert_eq!(
            infer_task_repo(
                &repos,
                "profiler: sync schemas",
                "",
                "",
                &[
                    "github.com/acme/profiler".to_owned(),
                    "github.com/acme/claimcheck".to_owned(),
                ],
            ),
            None
        );
        // Lease in an unrelated repo is ignored so text signals still work.
        assert_eq!(
            infer_task_repo(
                &repos,
                "profiler: fix parser",
                "",
                "",
                &["github.com/other/unrelated".to_owned()],
            ),
            Some("github.com/acme/profiler")
        );
    }

    #[test]
    fn infer_task_repo_matches_title_prefixes_keys_and_short_names() {
        let repos = multi_repos();
        for title in [
            "profiler: fix crash on empty log",
            "[profiler] fix crash on empty log",
            "(profiler) fix crash on empty log",
            "Proposal: profiler: export JSON for research-lab runner",
            "profiler - add summary flag",
            "profiler/src/main.rs: fix panic",
            "Fix profiler session parser",
            "Fix github.com/acme/profiler session parser",
            "Fix acme/profiler session parser",
        ] {
            assert_eq!(
                infer_task_repo(&repos, title, "", "", &[]),
                Some("github.com/acme/profiler"),
                "title={title:?}"
            );
        }
        // Ambiguous title mentioning two repos without a scope prefix returns None.
        assert_eq!(
            infer_task_repo(
                &repos,
                "Sync profiler and claimcheck schemas",
                "Edit profiler/src/lib.rs",
                "",
                &[],
            ),
            None
        );
        // Task IDs sharing the primary board/repo name (`research-lab-845`) must not
        // collide with the repo name `research-lab`.
        assert_eq!(
            infer_task_repo(
                &repos,
                "Fix research-lab-845 regression in profiler",
                "",
                "",
                &[],
            ),
            Some("github.com/acme/profiler")
        );
    }

    #[test]
    fn infer_task_repo_matches_body_and_avoids_prose_false_positives() {
        let repos = multi_repos();
        for body in [
            "In github.com/acme/profiler, src/main.rs panics on empty trace.",
            "Remote git@github.com:acme/profiler.git needs a parser guard.",
            "See acme/profiler for the failing fixture.",
            "Repo: profiler\nFix empty trace handling.",
            "In the profiler repo, add a guard for empty traces.",
            "Edit `profiler` so empty traces do not panic.",
            "Edit profiler/src/parser.rs and add a test.",
            "Checkout at ~/code/profiler/docs/papers/note.md needs cleanup.",
            "See [parser](profiler/src/parser.rs) for the bug.",
            "Follow-up to research-lab-840; fix in profiler/src/lib.rs.",
        ] {
            assert_eq!(
                infer_task_repo(&repos, "Fix empty trace crash", body, "", &[]),
                Some("github.com/acme/profiler"),
                "body={body:?}"
            );
        }
        // Common prose words or nested subdirs or unrelated URLs must NOT false-match `papers`.
        for prose in [
            "When summarizing papers, cache extracted text in SQLite.",
            "Read docs/papers/2026.md before changing the schema.",
            "Fetch metadata from https://example.org/papers/1234.",
            "Update research-lab-845 and research-lab-846 after deploy.",
        ] {
            assert_eq!(
                infer_task_repo(&repos, "Add PDF summary cache", prose, "", &[]),
                None,
                "prose={prose:?}"
            );
            assert_eq!(
                resolve_task_repo(None, &repos, "Add PDF summary cache", prose, "", &[]).as_deref(),
                Some("github.com/acme/research-lab"),
                "prose={prose:?}"
            );
        }
        // Duplicate short names across different orgs cannot match by short name alone,
        // only by full key or unique owner/name.
        let dup_short = vec![
            "github.com/org-a/tool".to_owned(),
            "github.com/org-b/tool".to_owned(),
        ];
        assert_eq!(
            infer_task_repo(&dup_short, "tool: fix bug", "", "", &[]),
            None
        );
        assert_eq!(
            infer_task_repo(&dup_short, "Fix org-b/tool bug", "", "", &[]),
            Some("github.com/org-b/tool")
        );
    }

    #[test]
    fn lease_repos_from_history_extracts_unique_normalized_lease_repos() {
        let now = chrono::DateTime::from_timestamp(1_700_000_000, 0).unwrap();
        let history = vec![
            crate::Event {
                seq: 1,
                at: now,
                board: None,
                actor: "t3:a".to_owned(),
                event_type: crate::EventType::TaskCreated,
                task: None,
                payload: serde_json::json!({}),
            },
            crate::Event {
                seq: 2,
                at: now,
                board: None,
                actor: "t3:a".to_owned(),
                event_type: crate::EventType::LeaseCreated,
                task: None,
                payload: serde_json::json!({"repo": "https://github.com/Acme/Profiler.git"}),
            },
            crate::Event {
                seq: 3,
                at: now,
                board: None,
                actor: "t3:a".to_owned(),
                event_type: crate::EventType::LeaseCreated,
                task: None,
                payload: serde_json::json!({"repo": "github.com/acme/profiler"}),
            },
        ];
        assert_eq!(
            lease_repos_from_history(&history),
            vec!["github.com/acme/profiler".to_owned()]
        );
    }

    #[test]
    fn lease_repos_from_history_prefers_active_leases_over_released_or_expired() {
        let now = chrono::DateTime::from_timestamp(1_700_000_000, 0).unwrap();
        let ev =
            |seq: i64, event_type: crate::EventType, payload: serde_json::Value| crate::Event {
                seq,
                at: now,
                board: None,
                actor: "t3:a".to_owned(),
                event_type,
                task: None,
                payload,
            };
        // Lease 1 in repo A released, lease 2 in repo A expired, lease 3 in repo B active:
        // must return only [repo B] (matching server `load_lease_repos_for_ids`).
        let active_secondary = vec![
            ev(
                1,
                crate::EventType::LeaseCreated,
                serde_json::json!({"repo": "github.com/acme/research-lab", "ids": [1, 2]}),
            ),
            ev(
                2,
                crate::EventType::LeaseReleased,
                serde_json::json!({"id": 1, "repo": "github.com/acme/research-lab"}),
            ),
            ev(
                3,
                crate::EventType::LeaseExpired,
                serde_json::json!({"id": 2, "repo": "github.com/acme/research-lab"}),
            ),
            ev(
                4,
                crate::EventType::LeaseCreated,
                serde_json::json!({"repo": "github.com/acme/profiler", "ids": [3]}),
            ),
        ];
        assert_eq!(
            lease_repos_from_history(&active_secondary),
            vec!["github.com/acme/profiler".to_owned()]
        );

        // Once lease 3 is also released, no active leases remain -> fall back to all historical
        // `lease_created` repos in first-seen order.
        let mut all_released = active_secondary;
        all_released.push(ev(
            5,
            crate::EventType::LeaseReleased,
            serde_json::json!({"id": 3, "repo": "github.com/acme/profiler"}),
        ));
        assert_eq!(
            lease_repos_from_history(&all_released),
            vec![
                "github.com/acme/research-lab".to_owned(),
                "github.com/acme/profiler".to_owned(),
            ]
        );
    }
}
