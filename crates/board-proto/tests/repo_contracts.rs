//! Repository-level structural contracts mechanized from contributor rules:
//! 1. Crate dependency boundaries (`board-proto` stays pure wire types; `board-server` never
//!    depends on `board`).
//! 2. Workspace vs. crate dependency placement (external deps in `[workspace.dependencies]` are
//!    shared across >=2 crates, and crates reference workspace deps via `.workspace = true`).
//! 3. Public-repository placeholder & secret hygiene (no private keys, real API tokens, real
//!    tailnet hostnames, personal `com.syz51.*` job IDs, non-`agent-board` `syz51/*` repos,
//!    personal home paths, personal hostnames, private repo/project names, or private local
//!    tooling references in tracked files).

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};

fn repo_root() -> Option<PathBuf> {
    let manifest_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let root = manifest_dir.parent()?.parent()?.to_path_buf();
    root.join("Cargo.toml").is_file().then_some(root)
}

/// Extracts dependency names declared under a single TOML `[section]` table (ignoring
/// comments and blank lines) without adding a `toml` dev-dependency to `board-proto`.
fn parse_toml_section_keys(content: &str, section: &str) -> BTreeMap<String, String> {
    let mut out = BTreeMap::new();
    let header = format!("[{section}]");
    let mut in_section = false;
    for raw_line in content.lines() {
        let line = raw_line.split('#').next().unwrap_or("").trim();
        if line.is_empty() {
            continue;
        }
        if line.starts_with('[') && line.ends_with(']') {
            in_section = line == header;
            continue;
        }
        if !in_section {
            continue;
        }
        if let Some((key, val)) = line.split_once('=') {
            let key = key.trim().trim_matches('"');
            let base_key = key.split('.').next().unwrap_or(key).trim();
            if !base_key.is_empty() {
                out.insert(base_key.to_owned(), format!("{key} = {}", val.trim()));
            }
        }
    }
    out
}

#[test]
fn crate_boundaries_and_workspace_dependencies_hold() {
    let Some(root) = repo_root() else {
        return;
    };

    let root_toml = fs::read_to_string(root.join("Cargo.toml")).expect("read root Cargo.toml");
    let ws_deps = parse_toml_section_keys(&root_toml, "workspace.dependencies");

    let crate_names = ["board-proto", "board-server", "board"];
    let mut crate_deps: BTreeMap<&str, BTreeMap<String, String>> = BTreeMap::new();
    for name in crate_names {
        let raw = fs::read_to_string(root.join("crates").join(name).join("Cargo.toml"))
            .unwrap_or_else(|e| panic!("read crates/{name}/Cargo.toml: {e}"));
        let mut deps = parse_toml_section_keys(&raw, "dependencies");
        for (k, v) in parse_toml_section_keys(&raw, "dev-dependencies") {
            deps.entry(k).or_insert(v);
        }
        crate_deps.insert(name, deps);
    }

    // 1. Crate boundary invariants.
    let proto_deps = &crate_deps["board-proto"];
    for forbidden in [
        "board-server",
        "board",
        "axum",
        "rusqlite",
        "tokio",
        "reqwest",
        "clap",
        "rmcp",
        "rust-embed",
    ] {
        assert!(
            !proto_deps.contains_key(forbidden),
            "board-proto must stay pure wire types/validation; forbidden dependency `{forbidden}`"
        );
    }
    assert!(
        !crate_deps["board-server"].contains_key("board"),
        "board-server must not depend on the `board` binary/client crate"
    );

    // 2. External workspace dependencies must actually be shared (>=2 crates).
    let internal_crates: BTreeSet<&str> = crate_names.into_iter().collect();
    for dep in ws_deps.keys() {
        if internal_crates.contains(dep.as_str()) {
            continue;
        }
        let users: Vec<&str> = crate_deps
            .iter()
            .filter_map(|(c, deps)| deps.contains_key(dep).then_some(*c))
            .collect();
        assert!(
            users.len() >= 2,
            "workspace dependency `{dep}` is only used by {users:?}; move single-crate dependencies into that crate's Cargo.toml"
        );
    }

    // 3. Any crate using a workspace dependency must reference `.workspace = true`.
    for (crate_name, deps) in &crate_deps {
        for (dep, line) in deps {
            if ws_deps.contains_key(dep) {
                assert!(
                    line.contains("workspace = true"),
                    "crates/{crate_name}/Cargo.toml declares `{line}` instead of inheriting `{dep}` from [workspace.dependencies]"
                );
            }
        }
    }
}

fn collect_repo_files(dir: &Path, out: &mut Vec<PathBuf>) {
    let Ok(entries) = fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        let name = entry.file_name();
        let name = name.to_string_lossy();
        if matches!(
            name.as_ref(),
            ".git" | "target" | "node_modules" | "dist" | ".turbo" | ".cache"
        ) {
            continue;
        }
        if path.is_dir() {
            collect_repo_files(&path, out);
        } else if path.is_file() {
            out.push(path);
        }
    }
}

fn is_placeholder_ts_net(host: &str) -> bool {
    let h = host.to_ascii_lowercase();
    h.ends_with(".example.ts.net")
        || h.ends_with(".your-tailnet.ts.net")
        || h == "example.ts.net"
        || h == "your-tailnet.ts.net"
        || h == "laptop-b.ts.net"
        || h.contains("example")
        || h.contains("placeholder")
}

fn scan_for_secrets(rel: &str, content: &str, findings: &mut Vec<String>) {
    if rel == "crates/board-proto/tests/repo_contracts.rs" {
        return;
    }
    // Allow synthetic redaction test fixtures in host_report.rs (unit tests of secret redaction).
    let allow_synthetic_token_fixture = rel == "crates/board/src/host_report.rs";

    for (idx, line) in content.lines().enumerate() {
        let lineno = idx + 1;

        // 1. Private key headers anywhere in the repository.
        if line.contains("-----BEGIN ") && line.contains("PRIVATE KEY-----") {
            findings.push(format!("{rel}:{lineno}: private key material detected"));
        }

        // 2. High-signal API token prefixes (skip redaction unit tests).
        if !allow_synthetic_token_fixture {
            for (prefix, min_tail) in [
                ("sk-ant-", 12),
                ("ghp_", 16),
                ("gho_", 16),
                ("github_pat_", 16),
                ("AKIA", 16),
            ] {
                if let Some(pos) = line.find(prefix) {
                    let tail = &line[pos + prefix.len()..];
                    let token_len = tail
                        .chars()
                        .take_while(|c| c.is_ascii_alphanumeric() || *c == '_' || *c == '-')
                        .count();
                    if token_len >= min_tail {
                        findings.push(format!(
                            "{rel}:{lineno}: possible credential starting with `{prefix}`"
                        ));
                    }
                }
            }
        }

        // 3. Real Tailscale tailnet hostnames (`*.ts.net` outside explicit placeholders).
        let mut search_from = 0;
        while let Some(rel_pos) = line[search_from..].find(".ts.net") {
            let end = search_from + rel_pos + ".ts.net".len();
            let prefix = &line[..end];
            let start = prefix
                .rfind(|c: char| !(c.is_ascii_alphanumeric() || c == '-' || c == '.'))
                .map_or(0, |i| i + 1);
            let host = &line[start..end];
            if !host.is_empty() && !is_placeholder_ts_net(host) {
                findings.push(format!(
                    "{rel}:{lineno}: non-placeholder tailnet hostname `{host}` (use *.example.ts.net or *.your-tailnet.ts.net)"
                ));
            }
            search_from = end;
        }

        // 4. Personal launchd / reverse-DNS job identifiers (`com.syz51.*`).
        if line.contains("com.syz51.") {
            findings.push(format!(
                "{rel}:{lineno}: personal `com.syz51.*` identifier detected (use `com.example.*`)"
            ));
        }

        // 5. Private `syz51/*` GitHub repositories (only `agent-board` is public here).
        for marker in ["github.com/syz51/", "github.com:syz51/"] {
            let mut from = 0;
            while let Some(pos) = line[from..].find(marker) {
                let repo_start = from + pos + marker.len();
                let tail = &line[repo_start..];
                let repo_name: String = tail
                    .chars()
                    .take_while(|c| {
                        c.is_ascii_alphanumeric() || *c == '-' || *c == '_' || *c == '.'
                    })
                    .collect();
                let normalized = repo_name.strip_suffix(".git").unwrap_or(&repo_name);
                if !normalized.is_empty() && normalized != "agent-board" {
                    findings.push(format!(
                        "{rel}:{lineno}: private repo reference `{marker}{repo_name}` (use `github.com/acme/...` or `github.com/example/...`)"
                    ));
                }
                from = repo_start;
            }
        }

        // 6. Personal home directory paths and personal device hostnames.
        let lower = line.to_ascii_lowercase();
        for marker in [
            "users/roy",
            "users\\roy",
            "users\\\\roy",
            "users/sunyizhe",
            "users\\sunyizhe",
            "users\\\\sunyizhe",
        ] {
            if lower.contains(marker) {
                findings.push(format!(
                    "{rel}:{lineno}: personal home path `{marker}` detected (use `/Users/alice/project`)"
                ));
                break;
            }
        }
        for device in ["sunmacbook-", "yizhemacbook-", "roy-macbook-"] {
            if lower.contains(device) {
                findings.push(format!(
                    "{rel}:{lineno}: personal device name `{device}*` detected (use `laptop-a`/`laptop-b` or `laptop-pro`/`laptop-air`)"
                ));
            }
        }

        // 7. Personal fleet hostnames and private repo/project names (bounded on ASCII
        //    alphanumeric runs split by `-` and `_`, so words like "said" or "sailing" do not
        //    false-positive while snake_case/kebab-case identifiers like `_sai_` or `kb_rag`
        //    are caught).
        for tok in lower
            .split(|c: char| !(c.is_ascii_alphanumeric() || c == '-' || c == '_'))
            .filter(|t| !t.is_empty())
        {
            let parts: Vec<&str> = tok.split(['-', '_']).filter(|p| !p.is_empty()).collect();
            let has_personal_host = parts.iter().any(|p| matches!(*p, "sai" | "svps"))
                || parts.windows(2).any(|w| w == ["intel", "mbp"]);
            if has_personal_host {
                findings.push(format!(
                    "{rel}:{lineno}: personal fleet hostname `{tok}` detected (use `board-server`, `worker-host`, or `worker-linux`)"
                ));
            }

            let has_private_repo = parts
                .iter()
                .any(|p| matches!(*p, "guwen" | "haishitown" | "hilbertpolya" | "riemann"))
                || parts.windows(2).any(|w| {
                    matches!(w, ["kb", "rag"] | ["email", "agent"] | ["hilbert", "polya"])
                });
            if has_private_repo {
                findings.push(format!(
                    "{rel}:{lineno}: private project/repo name `{tok}` detected (use `acme/docs` or another neutral placeholder)"
                ));
            }
        }

        // 8. Private local tooling and personal script references.
        for marker in [
            "storagectl",
            "agents/factory",
            "factory init",
            "factory evolve",
            "factory climb",
            "factory ui",
        ] {
            if lower.contains(marker) {
                findings.push(format!(
                    "{rel}:{lineno}: private local tooling reference `{marker}` detected (use a configurable command or generic placeholder)"
                ));
            }
        }
    }
}

#[test]
fn secret_scanner_catches_real_leaks_and_allows_placeholders() {
    let mut findings = Vec::new();
    let sample = [
        "https://board-host.your-tailnet.ts.net/healthz",
        "https://my-prod.tail12345.ts.net/healthz",
        concat!("-----BEGIN ", "OPENSSH PRIVATE KEY-----"),
        concat!("token = \"", "ghp_", "0123456789abcdef012345\""),
        "https://github.com/syz51/agent-board",
        "git@github.com:syz51/agent-board.git",
        "https://github.com/acme/docs",
        "https://github.com/syz51/private-repo",
        "git@github.com:syz51/private-repo.git",
        "com.example.disk-space-alert",
        "com.syz51.disk-space-alert",
        "/Users/alice/project",
        "/Users/roy/masters",
        "C:\\Users\\roy\\masters",
        "\"local://C:\\\\Users\\\\roy\\\\masters\"",
        "laptop-a laptop-b laptop-pro laptop-air",
        "sunmacbook-air",
        "yizhemacbook-pro",
        "roy-macbook-pro",
        "The user said sailing is fine on board-server and worker-host",
        "Safe snake_case identifiers: list_said, HOSTILE_SAID, agent_said_ok",
        "Deploy to sai and svps from intel-mbp",
        "Identifiers: pr_watch_sai_webhooks test_svps_relay test_intel_mbp_host",
        "Repos: guwen, haishitown, kb-rag, email-agent, HilbertPolya, riemann",
        "Tasks: guwen-33, kb-rag-42",
        "Private snake_case: guwen_33 kb_rag_42 test_email_agent_board hilbert_polya_task",
        "Run storagectl get and bun ~/.config/agents/factory/cli.js climb",
        "Bootstrap with factory init and factory evolve",
    ]
    .join("\n");
    scan_for_secrets("docs/sample.md", &sample, &mut findings);
    assert_eq!(findings.len(), 34, "expected 34 findings, got {findings:?}");
}

#[test]
fn public_repo_has_no_secrets_or_real_tailnet_hostnames() {
    let Some(root) = repo_root() else {
        return;
    };

    let mut files = Vec::new();
    collect_repo_files(&root, &mut files);

    let mut findings = Vec::new();
    for path in files {
        let Ok(rel_path) = path.strip_prefix(&root) else {
            continue;
        };
        let rel = rel_path.to_string_lossy().replace('\\', "/");
        // Skip binary/lock files.
        if rel.ends_with(".lock")
            || rel.ends_with(".png")
            || rel.ends_with(".ico")
            || rel.ends_with(".woff2")
        {
            continue;
        }
        let Ok(content) = fs::read_to_string(&path) else {
            continue;
        };
        scan_for_secrets(&rel, &content, &mut findings);
    }

    assert!(
        findings.is_empty(),
        "public-repo hygiene violations:\n{}",
        findings.join("\n")
    );
}

/// Guard against stale references to retired design docs (e.g. `docs/SCHEDULER_DESIGN.md`,
/// which was pruned in favor of `docs/DESIGN.md`, `docs/API.md`, and `docs/DEPLOY.md`).
#[test]
fn repo_has_no_stale_scheduler_design_doc_references() {
    let Some(root) = repo_root() else {
        return;
    };

    let mut files = Vec::new();
    collect_repo_files(&root, &mut files);

    let mut stale = Vec::new();
    for path in files {
        let Ok(rel_path) = path.strip_prefix(&root) else {
            continue;
        };
        let rel = rel_path.to_string_lossy().replace('\\', "/");
        if rel == "crates/board-proto/tests/repo_contracts.rs"
            || rel.ends_with(".lock")
            || rel.ends_with(".png")
            || rel.ends_with(".ico")
            || rel.ends_with(".woff2")
        {
            continue;
        }
        let Ok(content) = fs::read_to_string(&path) else {
            continue;
        };
        for (idx, line) in content.lines().enumerate() {
            if line.contains("SCHEDULER_DESIGN.md") {
                stale.push(format!(
                    "{rel}:{}: stale reference to deleted docs/SCHEDULER_DESIGN.md",
                    idx + 1
                ));
            }
        }
    }

    assert!(
        stale.is_empty(),
        "stale docs/SCHEDULER_DESIGN.md references found:\n{}",
        stale.join("\n")
    );
}

/// Mechanized from recurring ablation defect (5/9 replicates across A and C forgot
/// `CLIENT_ERROR_ROUTES` when adding a new `/v1` route): run the static `api.rs` parity check
/// directly in `board-proto` so it fails in <0.2s even before `board-server` compiles.
#[test]
fn client_error_routes_stays_in_sync_with_server_api_router() {
    let Some(root) = repo_root() else {
        return;
    };
    let api_rs_path = root.join("crates/board-server/src/api.rs");
    let Ok(src) = fs::read_to_string(&api_rs_path) else {
        return;
    };
    let start = src
        .find("pub(crate) fn router(")
        .expect("router() in api.rs");
    let end = src[start..]
        .find(".fallback(unknown_api)")
        .expect(".fallback(unknown_api) in router()");
    let body = &src[start..start + end];

    let mut mounted = BTreeSet::new();
    let mut rest = body;
    while let Some(idx) = rest.find(".route(") {
        rest = &rest[idx + ".route(".len()..];
        let mut depth = 1usize;
        let mut in_str = false;
        let mut escaped = false;
        let mut end_idx = None;
        for (i, ch) in rest.char_indices() {
            if in_str {
                if escaped {
                    escaped = false;
                } else if ch == '\\' {
                    escaped = true;
                } else if ch == '"' {
                    in_str = false;
                }
                continue;
            }
            match ch {
                '"' => in_str = true,
                '(' => depth += 1,
                ')' => {
                    depth -= 1;
                    if depth == 0 {
                        end_idx = Some(i);
                        break;
                    }
                }
                _ => {}
            }
        }
        let call = &rest[..end_idx.expect("balanced .route(...)")];
        let q1 = call.find('"').expect("route path opening quote");
        let q2 = call[q1 + 1..].find('"').expect("route path closing quote") + q1 + 1;
        let path = &call[q1 + 1..q2];
        let handlers = &call[q2 + 1..];
        for (method, pat) in [
            ("GET", "get("),
            ("POST", "post("),
            ("PUT", "put("),
            ("PATCH", "patch("),
            ("DELETE", "delete("),
        ] {
            if handlers.contains(pat) {
                let full = format!("{method} /v1{path}");
                if full != "POST /v1/errors" {
                    mounted.insert(full);
                }
            }
        }
    }

    let listed: BTreeSet<String> = board_proto::CLIENT_ERROR_ROUTES
        .iter()
        .map(|s| (*s).to_owned())
        .collect();
    let missing: Vec<_> = mounted.difference(&listed).cloned().collect();
    let extra: Vec<_> = listed.difference(&mounted).cloned().collect();
    assert!(
        missing.is_empty() && extra.is_empty(),
        "board_proto::CLIENT_ERROR_ROUTES is out of sync with crates/board-server/src/api.rs:\n  missing: {missing:?}\n  extra: {extra:?}"
    );
}
