//! Repo keys: the normalized form of a git origin URL, or a local-only repository key
//! (`local://<name>`), that boards, agents, leases and touches are matched by.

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
}
