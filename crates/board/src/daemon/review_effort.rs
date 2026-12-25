//! Adaptive review reasoning-effort and security-sensitivity classification.

use super::*;

/// Classifies the reasoning-effort tier for an LLM `RunKind::Review` judge run (Tiers 1-3
/// of the 4-tier review ladder; Tier 0 deterministic auto-pass runs beforehand in
/// [`judges::evaluate_tier0_review_fast_path`]).
///
/// Conservative policy:
/// - Tier 2 (`ReviewEffort::Medium`): `after_merge` verification reviews, OR a retry on an
///   `xs` / docs-only PR that already has a prior `review: fail` or open finding note.
/// - Tier 1 (`ReviewEffort::Low`): non-truncated docs/prompt-only diffs or non-security
///   `TaskSize::Xs` PRs (without truncated file lists) that missed a Tier 0 gate and have
///   no prior `review: fail` or open finding note.
/// - Tier 3 (`ReviewEffort::High`): all `s`/`m`/`l`/`unknown`/unestimated code PRs,
///   truncated file lists, and EVERY security/hook/scheduler/migration/deploy PR regardless
///   of size.
pub(crate) fn classify_review_effort(
    task: &Task,
    after_merge: bool,
    changed_files: &[String],
    files_truncated: bool,
    has_prior_fail_or_finding: bool,
) -> crate::config::ReviewEffort {
    use crate::config::ReviewEffort;
    use board_proto::TaskSize;

    if after_merge {
        return ReviewEffort::Medium;
    }
    if files_truncated {
        return ReviewEffort::High;
    }
    let docs_or_prompts_only =
        !changed_files.is_empty() && changed_files.iter().all(|p| is_doc_or_prompt_path(p));
    if docs_or_prompts_only {
        return if has_prior_fail_or_finding {
            ReviewEffort::Medium
        } else {
            ReviewEffort::Low
        };
    }
    if is_security_sensitive_review(task, changed_files) {
        return ReviewEffort::High;
    }
    match task.size {
        Some(TaskSize::Xs) => {
            if has_prior_fail_or_finding {
                ReviewEffort::Medium
            } else {
                ReviewEffort::Low
            }
        }
        Some(TaskSize::S | TaskSize::M | TaskSize::L | TaskSize::Unknown) | None => {
            ReviewEffort::High
        }
    }
}

/// Returns `true` when `path` is a prompt or agent-instruction file that steers agent
/// behavior (excluded from Tier 0 deterministic auto-pass; falls back to Tier 1 `Low`).
pub(crate) fn is_prompt_path(raw: &str) -> bool {
    let norm = raw.replace('\\', "/");
    let norm = norm.trim_start_matches("./").trim();
    if norm.is_empty() {
        return false;
    }
    let lower = norm.to_ascii_lowercase();
    let basename = lower.rsplit('/').next().unwrap_or(&lower);
    lower.starts_with("prompts/")
        || lower.starts_with("prompt/")
        || lower.contains("/prompts/")
        || lower.contains("/prompt/")
        || basename.ends_with(".prompt")
        || basename.ends_with(".prompt.md")
        || matches!(
            basename,
            "agents.md" | "claude.md" | "gemini.md" | "copilot-instructions.md"
        )
}

/// Returns `true` when `path` is a strict non-prompt documentation file eligible for Tier 0
/// docs-only deterministic auto-pass (`*.md` / non-manifest `*.txt`, explicitly excluding
/// `prompts/`, `prompt/`, and agent instruction files).
pub(crate) fn is_tier0_doc_path(raw: &str) -> bool {
    !is_prompt_path(raw) && !is_tier0_excluded_path(raw) && is_doc_or_prompt_path(raw)
}

/// Returns `true` when `path` is a package/build manifest or lockfile excluded from Tier 0
/// deterministic auto-pass.
pub(super) fn is_manifest_or_lockfile_path(raw: &str) -> bool {
    let norm = raw.replace('\\', "/");
    let norm = norm.trim_start_matches("./").trim();
    if norm.is_empty() {
        return false;
    }
    let lower = norm.to_ascii_lowercase();
    let basename = lower.rsplit('/').next().unwrap_or(&lower);
    matches!(
        basename,
        "cargo.toml"
            | "cargo.lock"
            | "package.json"
            | "bun.lock"
            | "bun.lockb"
            | "package-lock.json"
            | "yarn.lock"
            | "pnpm-lock.yaml"
            | "pyproject.toml"
            | "uv.lock"
            | "poetry.lock"
            | "pipfile"
            | "pipfile.lock"
            | "setup.py"
            | "setup.cfg"
            | "go.mod"
            | "go.sum"
            | "gemfile"
            | "gemfile.lock"
            | "flake.nix"
            | "flake.lock"
            | "rust-toolchain.toml"
            | "rust-toolchain"
            | "cmakelists.txt"
            | "makefile"
            | "justfile"
    ) || ((basename.starts_with("requirements") || basename.starts_with("constraints"))
        && basename.ends_with(".txt"))
}

/// Returns `true` when `path` is excluded from Tier 0 deterministic auto-pass (prompts,
/// manifests/lockfiles, `.github/`, or any security/hook/scheduler/migration/deploy path).
pub(crate) fn is_tier0_excluded_path(raw: &str) -> bool {
    let norm = raw.replace('\\', "/");
    let norm = norm.trim_start_matches("./").trim();
    if norm.is_empty() {
        return true;
    }
    let lower = norm.to_ascii_lowercase();
    is_prompt_path(norm)
        || is_manifest_or_lockfile_path(norm)
        || lower.starts_with(".github/")
        || lower.contains("/.github/")
        || is_security_sensitive_path(norm)
}

/// Returns `true` when `path` is a non-executable documentation or prompt file.
pub(super) fn is_doc_or_prompt_path(raw: &str) -> bool {
    let norm = raw.replace('\\', "/");
    let norm = norm.trim_start_matches("./").trim();
    if norm.is_empty() {
        return false;
    }
    let lower = norm.to_ascii_lowercase();
    let basename = lower.rsplit('/').next().unwrap_or(&lower);
    let in_doc_or_prompt_dir = lower.starts_with("docs/")
        || lower.starts_with("doc/")
        || lower.starts_with("prompts/")
        || lower.starts_with("prompt/")
        || lower.contains("/docs/")
        || lower.contains("/prompts/");

    if let Some((_, ext)) = basename.rsplit_once('.') {
        match ext {
            "md" | "mdx" | "markdown" | "rst" | "adoc" | "asciidoc" | "prompt" => true,
            "txt" => {
                // Exclude build/dependency manifests such as `requirements.txt` or `CMakeLists.txt`.
                let is_manifest = basename == "cmakelists.txt"
                    || basename.starts_with("requirements")
                    || basename.starts_with("constraints");
                !is_manifest
                    && (in_doc_or_prompt_dir
                        || matches!(
                            basename,
                            "readme.txt"
                                | "license.txt"
                                | "licence.txt"
                                | "changelog.txt"
                                | "notice.txt"
                                | "authors.txt"
                                | "copying.txt"
                                | "notes.txt"
                        ))
            }
            _ => false,
        }
    } else {
        matches!(
            basename,
            "readme"
                | "license"
                | "licence"
                | "changelog"
                | "changes"
                | "history"
                | "notice"
                | "authors"
                | "contributors"
                | "copying"
        )
    }
}

pub(crate) fn is_security_sensitive_review(task: &Task, changed_files: &[String]) -> bool {
    if changed_files
        .iter()
        .any(|p| !is_doc_or_prompt_path(p) && is_security_sensitive_path(p))
    {
        return true;
    }
    is_security_sensitive_task(task)
}

pub(super) fn is_security_sensitive_path(raw: &str) -> bool {
    let norm = raw.replace('\\', "/");
    let norm = norm.trim_start_matches("./").trim();
    if norm.is_empty() {
        return false;
    }
    let lower = norm.to_ascii_lowercase();
    let basename = lower.rsplit('/').next().unwrap_or(&lower);

    if lower.starts_with(".github/workflows/")
        || lower.contains("/.github/workflows/")
        || lower.starts_with("deploy/")
        || lower.contains("/deploy/")
        || lower.starts_with("hooks/")
        || lower.contains("/hooks/")
        || lower.starts_with("hook/")
        || lower.contains("/hook/")
        || lower.starts_with(".githooks/")
        || lower.contains("/.githooks/")
        || lower.starts_with("migrations/")
        || lower.contains("/migrations/")
        || basename == "hook.rs"
        || basename == "dispatch.rs"
        || basename == ".gitlab-ci.yml"
        || basename == ".env"
        || basename.starts_with(".env.")
        || basename == "dockerfile"
        || basename.starts_with("dockerfile.")
        || basename.starts_with("docker-compose")
        || matches!(
            basename,
            "compose.yml"
                | "compose.yaml"
                | "codeowners"
                | "sudoers"
                | "sshd_config"
                | "ssh_config"
                | "caddyfile"
                | "nginx.conf"
        )
    {
        return true;
    }

    lower.split(['/', '_', '-', '.']).any(|tok| {
        matches!(
            tok,
            "auth"
                | "authn"
                | "authz"
                | "oauth"
                | "oidc"
                | "jwt"
                | "token"
                | "tokens"
                | "secret"
                | "secrets"
                | "cred"
                | "creds"
                | "credential"
                | "credentials"
                | "crypto"
                | "cipher"
                | "hmac"
                | "tls"
                | "ssl"
                | "cert"
                | "certs"
                | "keychain"
                | "vault"
                | "ssh"
                | "sudo"
                | "pam"
                | "rbac"
                | "acl"
                | "perm"
                | "perms"
                | "permission"
                | "permissions"
                | "privilege"
                | "privileges"
                | "guard"
                | "guards"
                | "sandbox"
                | "security"
                | "firewall"
                | "iptables"
                | "nftables"
                | "csrf"
                | "cors"
                | "csp"
                | "xss"
                | "ssrf"
                | "sanitize"
                | "sanitizer"
                | "encrypt"
                | "encryption"
                | "decrypt"
                | "decryption"
                | "password"
                | "passwd"
                | "keystore"
                | "signing"
                | "migration"
                | "migrations"
                | "scheduler"
        )
    })
}

pub(super) fn is_security_sensitive_task(task: &Task) -> bool {
    let title_tokens: Vec<String> = task
        .title
        .split(|c: char| !c.is_ascii_alphanumeric())
        .filter(|s| !s.is_empty())
        .map(str::to_ascii_lowercase)
        .collect();

    let has_llm_token_context = title_tokens.iter().any(|t| {
        matches!(
            t.as_str(),
            "llm"
                | "cached"
                | "uncached"
                | "reasoning"
                | "usage"
                | "budget"
                | "prompt"
                | "context"
                | "input"
                | "output"
                | "burn"
                | "count"
                | "counts"
        )
    });

    if title_tokens.iter().any(|tok| match tok.as_str() {
        "security" | "auth" | "authn" | "authz" | "oauth" | "oidc" | "bearer" | "jwt" | "csrf"
        | "xss" | "ssrf" | "rce" | "cve" | "crypto" | "tls" | "ssl" | "ssh" | "sudo" | "secret"
        | "secrets" | "credential" | "credentials" | "keychain" | "vault" | "permission"
        | "permissions" | "privilege" | "privileges" | "sandbox" | "firewall" | "injection"
        | "traversal" | "bypass" | "vulnerability" | "vuln" | "harden" | "hardening" | "redact"
        | "redaction" | "encrypt" | "encryption" | "decrypt" | "decryption" | "hmac" | "acl"
        | "rbac" | "guard" | "guards" | "cors" | "csp" | "sanitize" | "password" | "passwd" => true,
        "token" | "tokens" => !has_llm_token_context,
        _ => false,
    }) {
        return true;
    }

    let body_lower = task.body.to_ascii_lowercase();
    [
        "cve-",
        "auth bypass",
        "privilege escalation",
        "command injection",
        "sql injection",
        "path traversal",
        "secret leak",
        "security-sensitive",
    ]
    .iter()
    .any(|needle| body_lower.contains(needle))
}
