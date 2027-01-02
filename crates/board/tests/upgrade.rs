//! Tests for `deploy/upgrade.sh` against stub `ssh`, `gh`, `docker`, `curl`, `cargo` and
//! service managers. Git is real: an origin repository the hosts install from, the
//! operator's clone the script runs from, and the server's clone it moves.
#![cfg(unix)]

mod common;

use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};

const IMAGE: &str = "ghcr.io/syz51/agent-board";

/// The digest the stub `gh` verifies for a commit: its first 12 characters, padded. The
/// stub registry's image at a digest runs the commit in the digest's first 12 characters.
fn digest(sha: &str) -> String {
    format!("{}{}", &sha[..12], "0".repeat(52))
}

const STUBS: &[(&str, &str)] = &[
    // Answers `attestation verify` with the digest for the commit in the image tag,
    // STUB_DIGEST instead when set, or a failure.
    (
        "gh",
        r#"#!/bin/sh
case "$1 $2" in
"auth status")
    echo "gh auth status" >> "$STATE/log"
    [ -z "${STUB_GH_LOGGED_OUT:-}" ] || { echo "You are not logged into any GitHub hosts." >&2; exit 1; }
    [ -z "${STUB_GH_OFFLINE:-}" ] || { echo "error connecting to api.github.com" >&2; exit 1; }
    ;;
"attestation verify")
    echo "gh attestation verify $3" >> "$STATE/log"
    echo "$*" >> "$STATE/gh-args"
    if [ -n "${STUB_GH_VERIFY_ONLY_AFTER_CI:-}" ] && [ ! -f "$STATE/ci-dispatched" ]; then
        echo "no attestations found" >&2
        exit 1
    fi
    [ -z "${STUB_GH_VERIFY_FAIL:-}" ] || { echo "no attestations found" >&2; exit 1; }
    if [ -n "${STUB_DIGEST+set}" ]; then
        printf '%s\n' "$STUB_DIGEST"
    else
        printf '%.12s%052d\n' "${3##*:sha-}" 0
    fi
    ;;
"workflow run")
    echo "gh workflow run $*" >> "$STATE/log"
    [ -z "${STUB_CI_DISPATCH_FAIL:-}" ] || { echo "dispatch failed" >&2; exit 1; }
    echo "1" > "$STATE/ci-dispatched"
    ;;
"api repos/"*)
    endpoint="$2"
    case "$endpoint" in
    *"/actions/workflows/ci.yml/runs"*)
        if [ ! -f "$STATE/ci-dispatched" ]; then
            printf '%s\n' "${STUB_CI_PREV_MAX:-100}"
        else
            disc_polls=0
            [ -f "$STATE/ci-discovery-polls" ] && disc_polls=$(cat "$STATE/ci-discovery-polls")
            disc_polls=$((disc_polls + 1))
            echo "$disc_polls" > "$STATE/ci-discovery-polls"
            case " ${STUB_CI_DISCOVERY_FAIL_POLLS:-} " in
            *" all "*|*" $disc_polls "*)
                echo "Get \"https://api.github.com/$endpoint\": net/http: TLS handshake timeout" >&2
                exit 1
                ;;
            esac
            if [ -n "${STUB_CI_NO_RUN:-}" ]; then
                printf ''
            else
                printf '%s %s\n' "${STUB_CI_RUN_ID:-101}" "${STUB_CI_RUN_SHA}"
            fi
        fi
        ;;
    *"/actions/runs/"*)
        polls=0
        [ -f "$STATE/ci-polls" ] && polls=$(cat "$STATE/ci-polls")
        polls=$((polls + 1))
        echo "$polls" > "$STATE/ci-polls"
        case " ${STUB_CI_STATUS_FAIL_POLLS:-} " in
        *" all "*|*" $polls "*)
            echo "Get \"https://api.github.com/$endpoint\": net/http: TLS handshake timeout" >&2
            exit 1
            ;;
        esac
        want_polls="${STUB_CI_POLLS:-1}"
        if [ "$polls" -lt "$want_polls" ]; then
            printf 'in_progress none %s\n' "${STUB_CI_RUN_SHA}"
        else
            printf 'completed %s %s\n' "${STUB_CI_CONCLUSION:-success}" "${STUB_CI_RUN_SHA}"
        fi
        ;;
    *) echo "unexpected gh api $*" >&2; exit 9 ;;
    esac
    ;;
*) echo "unexpected gh $*" >&2; exit 9 ;;
esac
"#,
    ),
    // Logs the host and step, then runs the command locally, as the host would. The host
    // STUB_UNREACHABLE names fails as ssh does when it cannot connect.
    (
        "ssh",
        r#"#!/bin/sh
echo "ssh-args $*" >> "$STATE/ssh-args"
while [ "$1" != "--" ]; do shift; done
shift
host=$1
shift
if [ "$host" = "${STUB_UNREACHABLE:-}" ]; then
    echo "ssh: connect to host $host port 22: Operation timed out" >&2
    exit 255
fi
if [ $# -ge 4 ] && [ "$1" = "sh" ] && [ "$2" = "-s" ] && [ "$3" = "--" ]; then
    echo "$host $4" >> "$STATE/log"
    if [ "$host" = "${STUB_SILENT_SSH_DROP_HOST:-}" ] && [ "$4" = "${STUB_SILENT_SSH_DROP_STEP:-}" ]; then
        exit 255
    fi
else
    echo "$host raw" >> "$STATE/log"
fi
# Real OpenSSH joins remote arguments with spaces and runs them through the remote shell.
if [ -z "${CARGO_HOME:-}" ] && [ -z "${CARGO_INSTALL_ROOT:-}" ]; then
    CARGO_HOME="$STATE/cargo-home-$host"
    export CARGO_HOME
fi
if [ "$host" = "${STUB_NO_REMOTE_GZIP_HOST:-}" ]; then
    case "$*" in
    *"command -v gzip"*)
        exit 75
        ;;
    esac
fi
if [ -n "${STUB_UPLOAD_DROPS:-}" ] && [ -s "$STUB_UPLOAD_DROPS" ]; then
    case "$*" in
    *"cat >>"*)
        action=$(head -n 1 "$STUB_UPLOAD_DROPS")
        tail -n +2 "$STUB_UPLOAD_DROPS" > "$STUB_UPLOAD_DROPS.tmp"
        mv -f "$STUB_UPLOAD_DROPS.tmp" "$STUB_UPLOAD_DROPS"
        echo "$host upload-action $action" >> "$STATE/log"
        case "$action" in
        drop:0)
            echo "Connection to $host closed by remote host" >&2
            exit 255
            ;;
        drop:*)
            n=${action#drop:}
            head -c "$n" | STUB_HOST=$host sh -c "$*" >/dev/null 2>&1 || true
            echo "Connection to $host closed by remote host" >&2
            exit 255
            ;;
        drop-after)
            STUB_HOST=$host sh -c "$*" || true
            echo "Connection to $host closed by remote host" >&2
            exit 255
            ;;
        corrupt-part)
            STUB_HOST=$host sh -c "$*" || true
            part_path=$(printf '%s\n' "$*" | sed -n "s/.*cat >> '\([^']*\.part\)'.*/\1/p")
            if [ -n "$part_path" ] && [ -f "$part_path" ]; then
                first=$(head -c 1 "$part_path" 2>/dev/null || true)
                rep='!'
                [ "$first" != '!' ] || rep='?'
                printf '%s' "$rep" > "$part_path.bad"
                tail -c +2 "$part_path" >> "$part_path.bad"
                mv -f "$part_path.bad" "$part_path"
            fi
            exit 0
            ;;
        ok|"")
            ;;
        esac
        ;;
    esac
fi
STUB_HOST=$host exec sh -c "$*"
"#,
    ),
    // $STATE/image holds the id agent-board:local names: built-<commit> after a build, or
    // the pulled reference after a tag. A container runs that image's commit.
    // On non-server hosts, docker is reachable only when STUB_DOCKER_HOSTS lists the host.
    (
        "docker",
        r#"#!/bin/sh
host="${STUB_HOST:-local}"
prefix="server"
is_server=yes
if [ "$host" != "board-host" ]; then
    prefix="$host"
    is_server=no
fi
docker_available() {
    [ "$is_server" = yes ] && return 0
    case " ${STUB_DOCKER_HOSTS:-} " in
    *" $host "*) return 0 ;;
    *) return 1 ;;
    esac
}
if [ "${1:-}" = "compose" ]; then
    echo "$*" >> "$STATE/docker-compose-args"
fi
case "$*" in
info)
    docker_available || { echo "Cannot connect to the Docker daemon" >&2; exit 1; }
    exit 0
    ;;
*"admin backup"*)
    [ -z "${STUB_FAIL_BACKUP:-}" ] || { echo "backup failed" >&2; exit 1; }
    while [ "$1" != "--out" ]; do shift; done
    echo db > "$2"
    echo "server backup" >> "$STATE/log"
    ;;
*" build board")
    [ -z "${STUB_FAIL_BUILD:-}" ] || { echo "build failed" >&2; exit 1; }
    echo "built-$BOARD_COMMIT" > "$STATE/image"
    echo "server build $BOARD_COMMIT" >> "$STATE/log"
    ;;
*" up -d --no-build board")
    [ -z "${STUB_FAIL_UP:-}" ] || { echo "start failed" >&2; exit 1; }
    id=$(cat "$STATE/image")
    case "$id" in
    built-*) echo "${id#built-}" > "$STATE/running" ;;
    *@sha256:*) printf '%.12s\n' "${id#*@sha256:}" > "$STATE/running" ;;
    esac
    echo "server up $(cat "$STATE/running")" >> "$STATE/log"
    ;;
*"--profile mcp-http ps -q board-mcp")
    [ -s "$STATE/mcp-running" ] && echo "mcp-cid-1" || true
    ;;
"inspect -f {{.State.Running}} mcp-cid-1")
    [ -s "$STATE/mcp-running" ] && echo "true" || echo "false"
    ;;
*"--profile mcp-http up -d --no-build board-mcp")
    [ -z "${STUB_FAIL_MCP_UP:-}" ] || { echo "mcp start failed" >&2; exit 1; }
    id=$(cat "$STATE/image")
    case "$id" in
    built-*) echo "${id#built-}" > "$STATE/mcp-running" ;;
    *@sha256:*) printf '%.12s\n' "${id#*@sha256:}" > "$STATE/mcp-running" ;;
    esac
    echo "server up-mcp $(cat "$STATE/mcp-running")" >> "$STATE/log"
    ;;
"pull --quiet "*)
    docker_available || { echo "Cannot connect to the Docker daemon" >&2; exit 1; }
    [ -z "${STUB_FAIL_PULL:-}" ] || { echo "pull failed" >&2; exit 1; }
    case " ${STUB_FAIL_PULL_HOSTS:-} " in
    *" $host "*) echo "pull failed on $host" >&2; exit 1 ;;
    esac
    if [ -n "${STUB_FAIL_PULL_PREFIX:-}" ]; then
        for prefix_fail in $STUB_FAIL_PULL_PREFIX; do
            case "$3" in
            "$prefix_fail"*)
                echo "$prefix pull-fail $3" >> "$STATE/log"
                echo "pull failed for $3" >&2
                exit 1
                ;;
            esac
        done
    fi
    if [ "$is_server" = yes ]; then
        echo "$3" >> "$STATE/pulled"
    else
        echo "$3" >> "$STATE/pulled-$host"
    fi
    echo "$prefix pull $3" >> "$STATE/log"
    ;;
"tag "*" agent-board:local")
    case "$2" in *@sha256:*)
        [ -z "${STUB_FAIL_TAG:-}" ] || { echo "tag failed" >&2; exit 1; }
        grep -qxF "$2" "$STATE/pulled" || { echo "no such image $2" >&2; exit 1; }
        ;;
    esac
    echo "$2" > "$STATE/image"
    echo "server tag $2" >> "$STATE/log"
    ;;
"image inspect -f {{.Id}} agent-board:local")
    [ -s "$STATE/image" ] || { echo "Error: No such image: agent-board:local" >&2; exit 1; }
    cat "$STATE/image"
    ;;
"image inspect "*)
    docker_available || exit 1
    if [ "$is_server" = yes ]; then
        grep -qxF "$3" "$STATE/pulled" 2>/dev/null
    else
        grep -qxF "$3" "$STATE/pulled-$host" 2>/dev/null
    fi
    ;;
"image rm "*)
    echo "$prefix rm $3" >> "$STATE/log"
    if [ "$is_server" != yes ] && [ -f "$STATE/pulled-$host" ]; then
        grep -vxF "$3" "$STATE/pulled-$host" > "$STATE/pulled-$host.tmp" 2>/dev/null || true
        mv -f "$STATE/pulled-$host.tmp" "$STATE/pulled-$host"
    fi
    [ -z "${STUB_FAIL_RM:-}" ] || { echo "image is being used by a container" >&2; exit 1; }
    ;;
"create agent-board:local")
    echo "server create-extract" >> "$STATE/log"
    echo "extract-cid-1"
    ;;
"create "*)
    docker_available || { echo "Cannot connect to the Docker daemon" >&2; exit 1; }
    grep -qxF "$2" "$STATE/pulled-$host" 2>/dev/null || { echo "no such image $2" >&2; exit 1; }
    echo "$2" > "$STATE/extract-img-$host"
    echo "$prefix create-extract $2" >> "$STATE/log"
    echo "extract-cid-$host"
    ;;
"cp extract-cid-1:/usr/local/bin/board "*)
    id=$(cat "$STATE/image")
    case "$id" in
    built-*) commit="${id#built-}" ;;
    *@sha256:*) commit=$(printf '%.12s' "${id#*@sha256:}") ;;
    *) commit="unknown" ;;
    esac
    printf '#!/bin/sh\necho "board 0.1.0 (%s)"\n' "$commit" > "$3"
    if [ -n "${STUB_BIN_PAD_LINES:-}" ]; then
        n=0
        while [ "$n" -lt "$STUB_BIN_PAD_LINES" ]; do
            printf '# pad-line-%04d-abcdefghijklmnopqrstuvwxyz-0123456789-%d\n' "$n" "$((n * 31337))" >> "$3"
            n=$((n + 1))
        done
    fi
    chmod 0755 "$3"
    echo "server cp-bin $commit" >> "$STATE/log"
    ;;
"cp extract-cid-"*":/usr/local/bin/board "*)
    id=$(cat "$STATE/extract-img-$host")
    case "$id" in
    *@sha256:*) commit=$(printf '%.12s' "${id#*@sha256:}") ;;
    *) commit="unknown" ;;
    esac
    printf '#!/bin/sh\necho "board 0.1.0 (%s)"\n' "$commit" > "$3"
    if [ -n "${STUB_BIN_PAD_LINES:-}" ]; then
        n=0
        while [ "$n" -lt "$STUB_BIN_PAD_LINES" ]; do
            printf '# pad-line-%04d-abcdefghijklmnopqrstuvwxyz-0123456789-%d\n' "$n" "$((n * 31337))" >> "$3"
            n=$((n + 1))
        done
    fi
    chmod 0755 "$3"
    echo "$prefix cp-bin $commit" >> "$STATE/log"
    ;;
"rm -f extract-cid-1")
    echo "server rm-extract" >> "$STATE/log"
    ;;
"rm -f extract-cid-"*)
    echo "$prefix rm-extract" >> "$STATE/log"
    ;;
*) echo "unexpected docker $*" >&2; exit 9 ;;
esac
"#,
    ),
    (
        "curl",
        r#"#!/bin/sh
case "$*" in
*:7378/healthz*)
    printf '{"ok":true,"service":"agent-board-mcp-http","version":"0.1.0","commit":"%s"}' "$(cat "$STATE/mcp-running")"
    ;;
*--unix-socket*/relay/drain*)
    host="${STUB_HOST:-local}"
    echo "$host drain $*" >> "$STATE/drain-args"
    if [ -f "$STATE/drain-fail-$host" ]; then
        exit 22
    fi
    if [ -f "$STATE/drain-polls-$host" ]; then
        rem=$(cat "$STATE/drain-polls-$host")
        case "$*" in
        *"-X POST"*)
            echo "$host drain-post" >> "$STATE/log"
            if [ "$rem" -gt 0 ]; then
                printf '{"draining":true,"acknowledged":true,"ready_to_restart":false,"drained":false,"timed_out":false,"active_acp_runs":["run-acp-1"],"active_acp_count":1,"waited_secs":0,"timeout_secs":300}'
            else
                printf '{"draining":true,"acknowledged":true,"ready_to_restart":true,"drained":true,"timed_out":false,"active_acp_runs":[],"active_acp_count":0,"waited_secs":0,"timeout_secs":300}'
            fi
            ;;
        *)
            echo "$host drain-poll rem=$rem" >> "$STATE/log"
            next=$((rem - 1))
            if [ "$next" -le 0 ]; then
                echo 0 > "$STATE/drain-polls-$host"
                if [ -f "$STATE/drain-self-restart-$host" ]; then
                    cat "$STATE/drain-self-restart-$host" > "$STATE/watch-running-$host"
                fi
                if [ -f "$STATE/drain-timeout-$host" ]; then
                    printf '{"draining":true,"acknowledged":true,"ready_to_restart":true,"drained":false,"timed_out":true,"active_acp_runs":["run-acp-stuck"],"active_acp_count":1,"waited_secs":300,"timeout_secs":300}'
                else
                    printf '{"draining":true,"acknowledged":true,"ready_to_restart":true,"drained":true,"timed_out":false,"active_acp_runs":[],"active_acp_count":0,"waited_secs":42,"timeout_secs":300}'
                fi
            else
                echo "$next" > "$STATE/drain-polls-$host"
                printf '{"draining":true,"acknowledged":true,"ready_to_restart":false,"drained":false,"timed_out":false,"active_acp_runs":["run-acp-1"],"active_acp_count":1,"waited_secs":10,"timeout_secs":300}'
            fi
            ;;
        esac
    else
        printf '{"draining":true,"acknowledged":true,"ready_to_restart":true,"drained":true,"timed_out":false,"active_acp_runs":[],"active_acp_count":0,"waited_secs":0,"timeout_secs":300}'
    fi
    ;;
*--unix-socket*/relay*)
    f="$STATE/watch-running-${STUB_HOST:-local}"
    [ -s "$f" ] || exit 1
    printf '{"version":"0.1.0","commit":"%s","server":"https://board.example.test"}' "$(cat "$f")"
    ;;
*)
    printf '{"ok":true,"version":"0.1.0","commit":"%s","schema_version":11}' "$(cat "$STATE/running")"
    ;;
esac
"#,
    ),
    (
        "cargo",
        r#"#!/bin/sh
f="$STATE/cargo-${STUB_HOST:-local}"
case "$*" in
"install --list")
    [ -z "${STUB_FAIL_LIST:-}" ] || { echo "error: cannot read the install list" >&2; exit 101; }
    [ -s "$f" ] || exit 0
    sha=$(cat "$f")
    printf 'board v0.1.0 (https://github.com/syz51/agent-board?rev=%s#%.8s):\n    board\n' "$sha" "$sha"
    ;;
install*)
    root=""
    rev=""
    while [ $# -gt 0 ]; do
        case "$1" in
        --root) root=$2; shift 2 ;;
        --rev) rev=$2; shift 2 ;;
        *) shift ;;
        esac
    done
    if [ -n "$root" ]; then
        mkdir -p "$root/bin"
        printf '#!/bin/sh\n# sig=adhoc\necho "board 0.1.0 (%s)"\n' "$BOARD_COMMIT" > "$root/bin/board"
        chmod 0755 "$root/bin/board"
        live="${CARGO_INSTALL_ROOT:-${CARGO_HOME:-$HOME/.cargo}}/bin/board"
        if [ -f "$live" ]; then
            live_ver=$("$live" --version 2>/dev/null || echo missing)
            echo "${STUB_HOST:-local} live-during-install $live_ver" >> "$STATE/log"
        fi
    fi
    echo "$rev" > "$f"
    echo "${STUB_HOST:-local} install $rev commit=$BOARD_COMMIT" >> "$STATE/log"
    ;;
*) echo "unexpected cargo $*" >&2; exit 9 ;;
esac
"#,
    ),
    (
        "launchctl",
        r#"#!/bin/sh
host="${STUB_HOST:-local}"
loaded="$STATE/launchd-loaded-$host"
plist_file="$STATE/launchd-plist-$host"
case "$1" in
print)
    [ -f "$loaded" ] || exit 113
    if [ -s "$plist_file" ]; then
        printf '\tpath = %s\n' "$(cat "$plist_file")"
    fi
    ;;
bootout)
    rm -f "$loaded"
    echo "$host bootout $2" >> "$STATE/log"
    ;;
bootstrap)
    if [ -f "$STATE/bootstrap-race-$host" ]; then
        echo "$host bootstrap-contention $2 $3" >> "$STATE/log"
        cat "$STATE/bootstrap-race-$host" > "$STATE/watch-running-$host"
        echo "Bootstrap failed: 5: Input/output error" >&2
        exit 5
    fi
    if [ -f "$STATE/bootstrap-delayed-race-$host" ]; then
        attempts=0
        [ -f "$STATE/bootstrap-attempts-$host" ] && attempts=$(cat "$STATE/bootstrap-attempts-$host")
        attempts=$((attempts + 1))
        echo "$attempts" > "$STATE/bootstrap-attempts-$host"
        echo "$host bootstrap-contention-$attempts $2 $3" >> "$STATE/log"
        if [ "$attempts" -ge 2 ]; then
            cat "$STATE/bootstrap-delayed-race-$host" > "$STATE/watch-running-$host"
        else
            rm -f "$STATE/watch-running-$host"
        fi
        echo "Bootstrap failed: 5: Input/output error" >&2
        exit 5
    fi
    [ -z "${STUB_FAIL_RESTART:-}" ] || exit 1
    : > "$loaded"
    echo "$host bootstrap $2 $3" >> "$STATE/log"
    ;;
kickstart)
    [ -z "${STUB_FAIL_RESTART:-}" ] || exit 1
    echo "$host restart" >> "$STATE/log"
    ;;
*) echo "unexpected launchctl $*" >&2; exit 9 ;;
esac
"#,
    ),
    (
        "systemctl",
        r#"#!/bin/sh
host="${STUB_HOST:-local}"
if [ -f "$STATE/systemctl-race-$host" ]; then
    echo "$host restart-contention" >> "$STATE/log"
    cat "$STATE/systemctl-race-$host" > "$STATE/watch-running-$host"
    exit 1
fi
[ -z "${STUB_FAIL_RESTART:-}" ] || exit 1
echo "$host restart" >> "$STATE/log"
"#,
    ),
    // Linux x86_64, unless STUB_OS / STUB_ARCH name another system, so a run on a Mac stays off its keychain.
    (
        "uname",
        r#"#!/bin/sh
case "${1:-}" in
-m) echo "${STUB_ARCH:-x86_64}" ;;
*) echo "${STUB_OS:-Linux}" ;;
esac
"#,
    ),
    // A keychain is a file, empty until the identity is imported; one that holds only
    // `certificate` has a certificate but no identity. Unlocking, locking and deleting are
    // logged, and so is the name of the keychain whose partition list is set.
    (
        "security",
        r#"#!/bin/sh
case "$1" in
create-keychain) : > "$4" ;;
import) echo identity > "$4" ;;
set-key-partition-list)
    [ -z "${STUB_FAIL_PARTITION:-}" ] || { echo "security: SecItemCopyMatching: failed" >&2; exit 1; }
    for last; do :; done
    echo "${STUB_HOST:-local} partition-list ${last##*/}" >> "$STATE/log"
    ;;
unlock-keychain)
    [ -z "${STUB_FAIL_UNLOCK:-}" ] || { echo "security: The user name or passphrase you entered is not correct." >&2; exit 51; }
    for last; do :; done
    echo "${STUB_HOST:-local} unlock ${last##*/}" >> "$STATE/log"
    ;;
lock-keychain) echo "${STUB_HOST:-local} lock" >> "$STATE/log" ;;
delete-keychain)
    rm -f "$2"
    echo "${STUB_HOST:-local} delete-keychain" >> "$STATE/log"
    ;;
find-certificate)
    [ -z "${STUB_FAIL_FIND:-}" ] || { echo "security: SecKeychainSearchCopyNext: Internal error" >&2; exit 1; }
    [ -s "$4" ] || { echo "security: SecKeychainSearchCopyNext: The specified item could not be found in the keychain." >&2; exit 44; }
    ;;
find-identity)
    grep -qx identity "$4" || { echo '     0 valid identities found'; exit 0; }
    printf '  1) 0123ABCD "agent-board code signing"\n     1 valid identities found\n'
    ;;
esac
"#,
    ),
    // Logs `<host> sign <identity> <identifier> <path>`; `-d` shows the requirement of a
    // signed binary and `--verify` checks whether the staged/installed file carries a leaf sig.
    (
        "codesign",
        r#"#!/bin/sh
case "$1" in
-d)
    target=$3
    if grep -q '^# sig=leaf$' "$target" 2>/dev/null; then
        echo 'designated => identifier "dev.agent-board.board" and certificate leaf = H"00"'
    else
        echo 'designated => cdhash H"deadbeef"'
    fi
    ;;
--verify)
    [ -z "${STUB_FAIL_VERIFY:-}" ] || { echo "codesign: invalid signature" >&2; exit 1; }
    for last; do :; done
    grep -q '^# sig=leaf$' "$last" 2>/dev/null
    ;;
*)
    [ -z "${STUB_FAIL_SIGN:-}" ] || { echo "codesign: no identity found" >&2; exit 1; }
    target=$8
    [ -f "$target" ] || { echo "codesign: $target: No such file or directory" >&2; exit 1; }
    printf '\n# sig=leaf\n' >> "$target"
    echo "${STUB_HOST:-local} sign $5 $7 $target" >> "$STATE/log"
    ;;
esac
"#,
    ),
];

struct Env {
    _dir: tempfile::TempDir,
    root: PathBuf,
    /// Commits on origin's main, oldest first.
    main: Vec<String>,
    /// A commit pushed to a side branch only.
    side: String,
}

fn git(dir: &Path, args: &[&str]) -> String {
    let out = Command::new("git")
        .current_dir(dir)
        .args(args)
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .env("GIT_AUTHOR_NAME", "t")
        .env("GIT_AUTHOR_EMAIL", "t@example.com")
        .env("GIT_COMMITTER_NAME", "t")
        .env("GIT_COMMITTER_EMAIL", "t@example.com")
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "git {args:?}: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8(out.stdout).unwrap().trim().to_string()
}

impl Env {
    fn new() -> Env {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().canonicalize().unwrap();
        for sub in ["bin", "state", "data", "home"] {
            fs::create_dir(root.join(sub)).unwrap();
        }
        git(&root, &["init", "-q", "--bare", "-b", "main", "origin.git"]);
        git(&root, &["clone", "-q", "origin.git", "work"]);
        let work = root.join("work");
        let mut main = Vec::new();
        for n in 0..2 {
            fs::write(work.join("file"), format!("{n}")).unwrap();
            git(&work, &["add", "file"]);
            git(&work, &["commit", "-q", "-m", &format!("c{n}")]);
            main.push(git(&work, &["rev-parse", "HEAD"]));
        }
        git(&work, &["push", "-q", "origin", "main"]);
        git(&work, &["switch", "-q", "-c", "side"]);
        fs::write(work.join("file"), "side").unwrap();
        git(&work, &["commit", "-q", "-am", "side"]);
        let side = git(&work, &["rev-parse", "HEAD"]);
        git(&work, &["push", "-q", "origin", "side"]);
        git(&work, &["switch", "-q", "main"]);

        // The scripts under test, beside the operator's clone as in the repository.
        let deploy = work.join("deploy");
        fs::create_dir(&deploy).unwrap();
        let src = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../deploy");
        for name in ["upgrade.sh", "upgrade-steps.sh"] {
            fs::copy(src.join(name), deploy.join(name)).unwrap();
        }
        git(&root, &["clone", "-q", "origin.git", "server"]);
        for (name, text) in STUBS {
            common::script::write_script(&root.join("bin").join(name), text);
        }
        fs::write(
            root.join("hosts.conf"),
            format!(
                "# hosts\nserver board-host clone={} db={} port=7377\n\ndevice local\ndevice laptop identity=~/.ssh/key\n",
                root.join("server").display(),
                root.join("data/board.db").display()
            ),
        )
        .unwrap();
        let env = Env {
            _dir: dir,
            root,
            main,
            side,
        };
        env.at(&env.main[0].clone());
        env
    }

    /// Puts the server and both devices at `sha`.
    fn at(&self, sha: &str) {
        git(
            &self.root.join("server"),
            &["checkout", "-q", "--detach", sha],
        );
        fs::write(self.state("running"), &sha[..12]).unwrap();
        fs::write(self.state("image"), format!("built-{}", &sha[..12])).unwrap();
        for host in ["local", "laptop"] {
            fs::write(self.state(&format!("cargo-{host}")), sha).unwrap();
        }
    }

    fn state(&self, name: &str) -> PathBuf {
        self.root.join("state").join(name)
    }

    fn read(&self, name: &str) -> String {
        fs::read_to_string(self.state(name)).unwrap_or_default()
    }

    fn clear_log(&self) {
        fs::write(self.state("log"), "").unwrap();
    }

    fn server_head(&self) -> String {
        git(&self.root.join("server"), &["rev-parse", "HEAD"])
    }

    fn lock(&self) -> PathBuf {
        self.root.join("server/.git/agent-board-upgrade.lock")
    }

    fn backups(&self) -> Vec<String> {
        let mut names: Vec<String> = fs::read_dir(self.root.join("data"))
            .unwrap()
            .map(|e| e.unwrap().file_name().into_string().unwrap())
            .filter(|name| name.starts_with("pre-upgrade-"))
            .collect();
        names.sort();
        names
    }

    fn run(&self, args: &[&str], extra: &[(&str, &str)]) -> Output {
        let path = format!(
            "{}:{}",
            self.root.join("bin").display(),
            std::env::var("PATH").unwrap()
        );
        let mut cmd = Command::new("bash");
        cmd.arg(self.root.join("work/deploy/upgrade.sh"))
            .arg("--config")
            .arg(self.root.join("hosts.conf"))
            .args(args)
            .env("PATH", path)
            .env("HOME", self.root.join("home"))
            .env("STATE", self.root.join("state"))
            .env("BOARD_GIT_URL", self.root.join("origin.git"))
            .env("BOARD_COMPOSE_OVERRIDE_DIR", self.root.join("etc"))
            .env("GIT_CONFIG_GLOBAL", "/dev/null")
            .env("GIT_CONFIG_NOSYSTEM", "1");
        for var in [
            "BOARD_HOME",
            "BOARD_IMAGE",
            "BOARD_CI_POLL_SECS",
            "BOARD_CI_DISCOVERY_TIMEOUT_SECS",
            "BOARD_CI_TIMEOUT_SECS",
            "BOARD_CI_POLL_MAX_ERRORS",
            "BOARD_WATCH_DRAIN_SECS",
            "BOARD_WATCH_DRAIN_POLL_SECS",
            "BOARD_WATCH_DRAIN_GRACE_SECS",
            "BOARD_DOCKER_PULL_TIMEOUT_SECS",
            "BOARD_UPLOAD_CHUNK_BYTES",
            "BOARD_UPLOAD_RETRIES",
            "BOARD_UPLOAD_RETRY_DELAY_SECS",
            "STUB_DIGEST",
            "STUB_GH_LOGGED_OUT",
            "STUB_GH_OFFLINE",
            "STUB_GH_VERIFY_FAIL",
            "STUB_CI_DISCOVERY_FAIL_POLLS",
            "STUB_CI_STATUS_FAIL_POLLS",
            "STUB_FAIL_PULL",
            "STUB_FAIL_PULL_PREFIX",
            "STUB_FAIL_TAG",
            "STUB_FAIL_BUILD",
            "STUB_FAIL_BACKUP",
            "STUB_FAIL_UP",
            "STUB_FAIL_RM",
            "STUB_FAIL_LIST",
            "STUB_FAIL_RESTART",
            "STUB_UNREACHABLE",
            "STUB_OS",
            "STUB_ARCH",
            "STUB_DOCKER_HOSTS",
            "STUB_FAIL_PULL_HOSTS",
            "STUB_UPLOAD_DROPS",
            "STUB_BIN_PAD_LINES",
            "STUB_NO_REMOTE_GZIP_HOST",
            "STUB_FAIL_SIGN",
            "STUB_FAIL_VERIFY",
            "STUB_FAIL_UNLOCK",
            "STUB_FAIL_FIND",
            "CARGO_HOME",
            "CARGO_INSTALL_ROOT",
        ] {
            cmd.env_remove(var);
        }
        for (k, v) in extra {
            cmd.env(k, v);
        }
        cmd.output().unwrap()
    }
}

fn text(out: &Output) -> (String, String) {
    (
        String::from_utf8_lossy(&out.stdout).into_owned(),
        String::from_utf8_lossy(&out.stderr).into_owned(),
    )
}

/// Runs and expects failure; returns stderr.
fn fails(out: Output) -> String {
    let (stdout, err) = text(&out);
    assert!(!out.status.success(), "succeeded: {stdout}");
    err
}

/// Runs and expects success; returns stdout.
fn succeeds(out: Output) -> String {
    let (stdout, err) = text(&out);
    assert!(out.status.success(), "{stdout}\n{err}");
    stdout
}

#[test]
fn a_rev_that_is_not_a_full_sha_or_release_tag_is_refused_before_any_remote_command() {
    let env = Env::new();
    let upper = env.main[1].to_uppercase();
    let short = &env.main[1][..12];
    for rev in [
        "origin/main",
        "develop",
        "HEAD",
        short,
        upper.as_str(),
        "v1",
        "v1.2",
        "1.2.3",
        "v1.2.3;id",
        "$(id)",
        "x v1.2.3",
    ] {
        let err = fails(env.run(&["--yes", rev], &[]));
        assert!(
            err.contains("not 'main', a full 40-character commit SHA"),
            "{rev}: {err}"
        );
    }
    assert_eq!(env.read("log"), "", "a refused rev reached a host");
}

#[test]
fn a_commit_off_main_a_missing_commit_and_an_unpushed_tag_are_refused() {
    let env = Env::new();
    let err = fails(env.run(&["--yes", &env.side], &[]));
    assert!(err.contains("is not on main of"), "{err}");

    let err = fails(env.run(&["--yes", &"a".repeat(40)], &[]));
    assert!(err.contains("is not a commit on main of"), "{err}");

    let err = fails(env.run(&["--yes", "v9.9.9"], &[]));
    assert!(err.contains("tag v9.9.9 does not exist"), "{err}");

    // A tag in the operator's clone that the hosts' repository does not have.
    git(&env.root.join("work"), &["tag", "v0.3.0", &env.main[1]]);
    let err = fails(env.run(&["--yes", "v0.3.0"], &[]));
    assert!(err.contains("tag v0.3.0 does not exist"), "{err}");
    assert_eq!(env.read("log"), "");
}

#[test]
fn a_release_tag_resolves_to_its_commit() {
    let env = Env::new();
    let work = env.root.join("work");
    git(
        &work,
        &["tag", "-a", "-m", "release", "v0.2.0", &env.main[1]],
    );
    git(&work, &["push", "-q", "origin", "v0.2.0"]);
    git(&work, &["tag", "-d", "v0.2.0"]);
    let stdout = succeeds(env.run(&["v0.2.0"], &[]));
    let new = &env.main[1];
    assert!(
        stdout.contains(&format!("upgrade to {} (v0.2.0, {new})", &new[..12])),
        "{stdout}"
    );
}

#[test]
fn without_yes_it_prints_the_plan_and_changes_nothing() {
    let env = Env::new();
    let (old, new) = (&env.main[0], &env.main[1]);
    let stdout = succeeds(env.run(&[new], &[]));
    let (o, n) = (&old[..12], &new[..12]);
    assert!(
        stdout.contains(&format!("server board-host: {o} (running {o}) -> {n}")),
        "{stdout}"
    );
    assert!(
        stdout.contains(&format!("device local: {o} -> {n}")),
        "{stdout}"
    );
    assert!(
        stdout.contains(&format!("device laptop: {o} -> {n}")),
        "{stdout}"
    );
    assert!(
        stdout.contains(&format!(
            "  image: {IMAGE}:sha-{new} (provenance checked when applied)"
        )),
        "{stdout}"
    );
    assert!(stdout.contains("plan only: nothing changed"), "{stdout}");

    // Only the read-only status steps ran, without the lock or gh.
    assert_eq!(
        env.read("log"),
        "board-host server-status\nlaptop device-status\n"
    );
    assert_eq!(&env.server_head(), old);
    assert_eq!(env.read("running"), o);
    assert_eq!(env.read("cargo-local").trim(), old);
    assert_eq!(env.read("cargo-laptop").trim(), old);
    assert!(env.backups().is_empty());

    env.clear_log();
    let stdout = succeeds(env.run(&["--build", new], &[]));
    assert!(
        stdout.contains("  image: built on the server (--build)"),
        "{stdout}"
    );
    assert!(!env.read("log").contains("gh "), "{}", env.read("log"));
}

#[test]
fn with_yes_it_verifies_pulls_backs_up_and_upgrades_the_server_then_every_device() {
    let env = Env::new();
    let (old, new) = (&env.main[0], &env.main[1]);
    let (o, pulled) = (&old[..12], format!("{IMAGE}@sha256:{}", digest(new)));
    // Six older copies: the run adds one and keeps the newest five.
    for day in 1..=6 {
        fs::write(
            env.root
                .join(format!("data/pre-upgrade-2026010{day}T000000Z.db")),
            "old",
        )
        .unwrap();
    }
    let stdout = succeeds(env.run(&["--yes", new], &[]));

    let n = &new[..12];
    let log = env.read("log");
    let steps: Vec<&str> = log.lines().collect();
    assert_eq!(
        steps,
        [
            "board-host server-lock".to_string(),
            "board-host server-status".to_string(),
            "laptop device-status".to_string(),
            "gh auth status".to_string(),
            format!("gh attestation verify oci://{IMAGE}:sha-{new}"),
            "board-host server-upgrade".to_string(),
            format!("server pull {pulled}"),
            format!("server tag {pulled}"),
            "server backup".to_string(),
            format!("server up {n}"),
            format!("server rm built-{o}"),
            "board-host server-lock-touch".to_string(),
            format!("local install {new} commit={n}"),
            "local restart".to_string(),
            "board-host server-lock-touch".to_string(),
            "laptop device-upgrade".to_string(),
            format!("laptop install {new} commit={n}"),
            "laptop restart".to_string(),
            "board-host server-unlock".to_string(),
        ]
    );
    assert_eq!(&env.server_head(), new);
    assert_eq!(env.read("image").trim(), pulled);
    assert!(!env.lock().exists(), "the lock was not released");
    let gh = env.read("gh-args");
    assert!(
        gh.contains(&format!(
            "--repo syz51/agent-board --signer-workflow syz51/agent-board/.github/workflows/ci.yml \
             --source-ref refs/heads/main --source-digest {new} --deny-self-hosted-runners"
        )),
        "{gh}"
    );
    assert!(
        stdout.contains(&format!("image: provenance verified for {pulled}")),
        "{stdout}"
    );
    assert!(
        stdout.contains(&format!("removed the previous image built-{o}")),
        "{stdout}"
    );
    assert!(stdout.contains(&format!("\"commit\":\"{n}\"")), "{stdout}");
    assert!(
        stdout.contains(&format!("  local: {new} (was {o})")),
        "{stdout}"
    );
    assert!(
        stdout.contains(&format!("  laptop: {new} (was ")),
        "{stdout}"
    );
    // The rollback builds, since an older commit may have no image to pull.
    let config = env.root.join("hosts.conf");
    assert!(
        stdout.contains(&format!(
            "--config {} --rollback --build --yes {old}",
            config.display()
        )),
        "{stdout}"
    );

    let backups = env.backups();
    assert_eq!(backups.len(), 5, "{backups:?}");
    assert!(
        backups[0].starts_with("pre-upgrade-20260103"),
        "{backups:?}"
    );
    assert!(
        !backups[4].starts_with("pre-upgrade-202601"),
        "the fresh backup was pruned: {backups:?}"
    );

    let ssh = env.read("ssh-args");
    for opt in [
        "BatchMode=yes",
        "StrictHostKeyChecking=yes",
        "ForwardAgent=no",
        "ClearAllForwardings=yes",
        "ControlMaster=no",
        "ControlPath=none",
        "ServerAliveInterval=30",
    ] {
        assert!(ssh.lines().all(|l| l.contains(opt)), "{opt} missing: {ssh}");
    }
    let key = env.root.join("home/.ssh/key");
    assert!(
        ssh.contains(&format!(
            "-i {} -o IdentitiesOnly=yes -- laptop",
            key.display()
        )),
        "{ssh}"
    );

    // A second run finds every host at the rev: it installs nothing but restarts the
    // daemons, needs no gh, and still names the revision before the first run for a
    // rollback.
    env.clear_log();
    let stdout = succeeds(env.run(&["--yes", new], &[("STUB_GH_LOGGED_OUT", "1")]));
    let log = env.read("log");
    assert!(
        !log.contains("install") && !log.contains("server-upgrade") && !log.contains("gh "),
        "{log}"
    );
    assert!(
        log.contains("local restart") && log.contains("laptop restart"),
        "{log}"
    );
    assert!(!stdout.contains("image:"), "{stdout}");
    assert!(
        stdout.contains(&format!("--rollback --build --yes {old}")),
        "{stdout}"
    );
}

#[test]
fn with_build_it_builds_on_the_server_without_gh() {
    let env = Env::new();
    let (o, new) = (&env.main[0][..12], &env.main[1]);
    let n = &new[..12];
    let stdout = succeeds(env.run(&["--yes", "--build", new], &[("STUB_GH_LOGGED_OUT", "1")]));
    let log = env.read("log");
    assert!(!log.contains("gh ") && !log.contains("pull"), "{log}");
    assert!(
        log.contains(&format!(
            "server build {n}\nserver backup\nserver up {n}\nserver rm built-{o}\n"
        )),
        "{log}"
    );
    assert_eq!(env.read("image").trim(), format!("built-{n}"));
    assert_eq!(env.read("running").trim(), n);
    assert!(
        stdout.contains("  image: built on the server (--build)"),
        "{stdout}"
    );
}

#[test]
fn a_failed_provenance_check_stops_before_any_change() {
    let env = Env::new();
    let (old, new) = (&env.main[0], &env.main[1]);
    let two = format!("{}\n{}", digest(old), digest(new));
    for (var, value, want) in [
        (
            "STUB_GH_LOGGED_OUT",
            "1",
            "You are not logged into any GitHub hosts.",
        ),
        ("STUB_GH_OFFLINE", "1", "error connecting to api.github.com"),
        (
            "STUB_GH_VERIFY_FAIL",
            "1",
            "no image with verified provenance",
        ),
        (
            "STUB_DIGEST",
            "not-a-digest",
            "names 'not-a-digest', not one sha256 digest",
        ),
        ("STUB_DIGEST", two.as_str(), "not one sha256 digest"),
        ("STUB_DIGEST", "", "not one sha256 digest"),
    ] {
        env.clear_log();
        let err = fails(env.run(&["--yes", new], &[(var, value)]));
        assert!(err.contains(want), "{var}={value}: {err}");
        assert!(err.contains("--build"), "{var}={value}: {err}");
        let log = env.read("log");
        assert!(!log.contains("server-upgrade"), "{var}={value}: {log}");
        assert!(log.contains("server-unlock"), "{var}={value}: {log}");
        assert_eq!(&env.server_head(), old);
        assert_eq!(env.read("image").trim(), format!("built-{}", &old[..12]));
        assert_eq!(env.read("cargo-local").trim(), old);
        assert_eq!(env.read("cargo-laptop").trim(), old);
        assert!(env.backups().is_empty());
        assert!(!env.lock().exists(), "the lock was not released");
    }
    // A failed `gh auth status` names both causes and their fixes, whichever it was.
    for var in ["STUB_GH_LOGGED_OUT", "STUB_GH_OFFLINE"] {
        let err = fails(env.run(&["--yes", new], &[(var, "1")]));
        for want in [
            "gh auth status failed",
            "gh is not logged in: run gh auth login",
            "gh cannot reach GitHub",
            "pass --build",
            "nothing was changed",
        ] {
            assert!(err.contains(want), "{var}: {want}: {err}");
        }
    }
    // A verification failure names its other causes too.
    let err = fails(env.run(&["--yes", new], &[("STUB_GH_VERIFY_FAIL", "1")]));
    assert!(err.contains("no attestations found"), "{err}");
    assert!(err.contains("gh too old"), "{err}");
    assert!(err.contains("nothing was changed"), "{err}");
}

#[test]
fn board_image_must_name_a_ghcr_repository() {
    let env = Env::new();
    let new = &env.main[1];
    for bad in [
        "docker.io/syz51/agent-board",
        "ghcr.io/syz51",
        "ghcr.io/syz51/agent-board:latest",
        "ghcr.io/Syz51/agent-board",
        "ghcr.io/syz51/agent-board;id",
        "ghcr.io/a/b/c",
    ] {
        let err = fails(env.run(&[new], &[("BOARD_IMAGE", bad)]));
        assert!(err.contains("BOARD_IMAGE must be ghcr.io/"), "{bad}: {err}");
    }
    assert_eq!(env.read("log"), "", "a refused image reached a host");

    // A fork's image is verified against the fork's workflow.
    let fork = "ghcr.io/fork/agent-board";
    succeeds(env.run(&["--yes", new], &[("BOARD_IMAGE", fork)]));
    let gh = env.read("gh-args");
    assert!(
        gh.contains(&format!(
            "oci://{fork}:sha-{new} --repo fork/agent-board --signer-workflow fork/agent-board/.github/workflows/ci.yml"
        )),
        "{gh}"
    );
    let pulled = format!("{fork}@sha256:{}", digest(new));
    assert!(env.read("log").contains(&format!("server pull {pulled}")));
    assert_eq!(env.read("image").trim(), pulled);
}

#[test]
fn a_failed_pull_or_tag_puts_the_clone_and_the_tag_back() {
    for var in ["STUB_FAIL_PULL", "STUB_FAIL_TAG"] {
        let env = Env::new();
        let (old, new) = (&env.main[0], &env.main[1]);
        let o = &old[..12];
        let err = fails(env.run(&["--yes", new], &[(var, "1")]));
        assert!(
            err.contains("pulling ghcr.io/syz51/agent-board@sha256:"),
            "{var}: {err}"
        );
        assert!(err.contains("reach ghcr.io"), "{var}: {err}");
        assert!(err.contains("linux/amd64"), "{var}: {err}");
        assert!(err.contains("pass --build"), "{var}: {err}");
        assert!(err.contains("no device was changed"), "{var}: {err}");
        assert_eq!(&env.server_head(), old, "{var}");
        assert!(
            env.read("log").contains(&format!("server tag built-{o}")),
            "{var}: {}",
            env.read("log")
        );
        assert_eq!(env.read("image").trim(), format!("built-{o}"), "{var}");
        assert_eq!(env.read("running").trim(), o, "{var}");
        assert!(env.backups().is_empty(), "{var}");
        assert_eq!(env.read("cargo-local").trim(), old, "{var}");
        assert!(!env.lock().exists(), "{var}: the lock was not released");
    }
}

#[test]
fn a_failed_backup_puts_the_clone_and_the_tag_back() {
    for args in [&["--yes"][..], &["--yes", "--build"][..]] {
        let env = Env::new();
        let (old, new) = (&env.main[0], &env.main[1]);
        let o = &old[..12];
        let mut args = args.to_vec();
        args.push(new);
        let err = fails(env.run(&args, &[("STUB_FAIL_BACKUP", "1")]));
        assert!(err.contains("the backup to"), "{args:?}: {err}");
        assert!(err.contains("no device was changed"), "{args:?}: {err}");
        assert_eq!(&env.server_head(), old, "{args:?}");
        // The pull or build moved agent-board:local; the failure moved it back.
        let log = env.read("log");
        assert!(
            log.contains("server build") || log.contains("server pull"),
            "{args:?}: {log}"
        );
        assert!(
            log.ends_with(&format!("server tag built-{o}\nboard-host server-unlock\n")),
            "{args:?}: {log}"
        );
        assert_eq!(env.read("image").trim(), format!("built-{o}"), "{args:?}");
        assert_eq!(env.read("running").trim(), o, "{args:?}");
        assert_eq!(env.read("cargo-local").trim(), old, "{args:?}");
    }
}

#[test]
fn server_upgrade_serializes_backup_with_flock_and_undoes_on_timeout() {
    let flock_stub = r#"#!/bin/sh
echo "$*" >> "$STATE/flock-calls"
[ -z "${STUB_FLOCK_BUSY:-}" ] || exit 1
exit 0
"#;

    // 1. Timeout waiting on the host backup lock rolls back clone and image tag cleanly.
    let env = Env::new();
    common::script::write_script(&env.root.join("bin/flock"), flock_stub);
    let (old, new) = (&env.main[0], &env.main[1]);
    let o = &old[..12];
    let err = fails(env.run(
        &["--yes", new],
        &[("STUB_FLOCK_BUSY", "1"), ("BOARD_BACKUP_LOCK_WAIT", "1")],
    ));
    assert!(
        err.contains("timed out after 1s waiting for the backup lock"),
        "{err}"
    );
    assert!(err.contains("board.db.host-backup.lock"), "{err}");
    assert!(err.contains("no device was changed"), "{err}");
    assert_eq!(&env.server_head(), old);
    assert_eq!(env.read("image").trim(), format!("built-{o}"));
    assert_eq!(env.read("running").trim(), o);
    assert!(env.backups().is_empty());
    assert!(!env.lock().exists(), "the upgrade lock was not released");
    assert_eq!(env.read("flock-calls").trim(), "-w 1 9");

    // 2. When flock succeeds, the backup runs under the lock and the upgrade completes.
    let env = Env::new();
    common::script::write_script(&env.root.join("bin/flock"), flock_stub);
    let new = &env.main[1];
    succeeds(env.run(&["--yes", new], &[]));
    assert_eq!(env.read("flock-calls").trim(), "-w 300 9");
    assert_eq!(env.backups().len(), 1);
    assert!(env.root.join("data/board.db.host-backup.lock").exists());

    // 3. A backup command failure under flock still reports the backup error (not timeout).
    let env = Env::new();
    common::script::write_script(&env.root.join("bin/flock"), flock_stub);
    let (old, new) = (&env.main[0], &env.main[1]);
    let err = fails(env.run(&["--yes", new], &[("STUB_FAIL_BACKUP", "1")]));
    assert!(err.contains("the backup to"), "{err}");
    assert!(!err.contains("timed out"), "{err}");
    assert_eq!(&env.server_head(), old);
}

#[test]
fn a_previous_image_that_cannot_be_removed_does_not_fail_the_upgrade() {
    let env = Env::new();
    let new = &env.main[1];
    let stdout = succeeds(env.run(&["--yes", new], &[("STUB_FAIL_RM", "1")]));
    assert!(
        env.read("log").contains("server rm built-"),
        "{}",
        env.read("log")
    );
    assert!(!stdout.contains("removed the previous image"), "{stdout}");
    assert_eq!(env.read("running").trim(), &new[..12]);
    assert_eq!(env.read("cargo-laptop").trim(), new);
}

#[test]
fn an_older_rev_is_refused_unless_rolling_back() {
    let env = Env::new();
    let (old, new) = (&env.main[0], &env.main[1]);
    env.at(new);
    let err = fails(env.run(&["--yes", old], &[]));
    assert!(
        err.contains("older than the revision on: server local laptop"),
        "{err}"
    );
    assert!(err.contains("--rollback"), "{err}");
    assert_eq!(&env.server_head(), new);
    assert!(!env.lock().exists(), "a refused run kept the lock");

    succeeds(env.run(&["--rollback", "--yes", old], &[]));
    assert_eq!(&env.server_head(), old);
    assert_eq!(env.read("cargo-laptop").trim(), old);
}

#[test]
fn a_failed_build_puts_the_clone_back_and_changes_no_device() {
    let env = Env::new();
    let (old, new) = (&env.main[0], &env.main[1]);
    let err = fails(env.run(&["--yes", "--build", new], &[("STUB_FAIL_BUILD", "1")]));
    assert!(err.contains("the image build failed"), "{err}");
    assert!(err.contains("no device was changed"), "{err}");
    assert!(
        err.contains(&format!("--rollback --build --yes {old}")),
        "{err}"
    );
    assert_eq!(&env.server_head(), old, "the clone was left at the new rev");
    assert_eq!(env.read("image").trim(), format!("built-{}", &old[..12]));
    assert!(env.backups().is_empty(), "a failed build took a backup");
    assert_eq!(env.read("cargo-local").trim(), old);
    assert_eq!(env.read("cargo-laptop").trim(), old);
    assert!(!env.lock().exists(), "the lock was not released");
}

#[test]
fn after_a_failed_start_the_rerun_still_rolls_back_to_the_old_rev() {
    let env = Env::new();
    let (old, new) = (&env.main[0], &env.main[1]);
    let err = fails(env.run(&["--yes", new], &[("STUB_FAIL_UP", "1")]));
    assert!(err.contains("the new container did not start"), "{err}");
    assert!(
        err.contains(&format!("--rollback --build --yes {old}")),
        "{err}"
    );
    assert_eq!(&env.server_head(), new);
    // The old image stays until a new container is healthy.
    assert!(
        !env.read("log").contains("server rm"),
        "{}",
        env.read("log")
    );

    // The clone is at the new rev now; the rollback target comes from the server's record.
    // agent-board:local already names the new image, so nothing is removed.
    env.clear_log();
    let stdout = succeeds(env.run(&["--yes", new], &[]));
    assert_eq!(env.read("running").trim(), &new[..12]);
    assert!(
        !env.read("log").contains("server rm"),
        "{}",
        env.read("log")
    );
    assert!(
        stdout.contains(&format!("--rollback --build --yes {old}")),
        "{stdout}"
    );
}

#[test]
fn a_device_whose_daemon_did_not_restart_is_restarted_on_the_rerun() {
    let env = Env::new();
    let new = &env.main[1];
    let err = fails(env.run(&["--yes", new], &[("STUB_FAIL_RESTART", "1")]));
    assert!(err.contains("board watch did not restart"), "{err}");
    assert!(err.contains("local stopped"), "{err}");
    assert_eq!(env.read("cargo-local").trim(), new);

    env.clear_log();
    succeeds(env.run(&["--yes", new], &[]));
    let log = env.read("log");
    assert!(log.contains("local restart"), "{log}");
    assert!(!log.contains("local install"), "{log}");
}

#[test]
fn on_macos_each_device_signs_board_with_one_lasting_identity_before_the_restart() {
    use std::os::unix::fs::MetadataExt as _;

    let env = Env::new();
    let old = &env.main[0];
    let new = &env.main[1];
    let bin = env.root.join("home/.cargo/bin/board");
    let bin_dir = bin.parent().unwrap();
    fs::create_dir_all(bin_dir).unwrap();
    common::script::write_script(
        &bin,
        &format!(
            "#!/bin/sh\n# sig=leaf\necho \"board 0.1.0 ({})\"\n",
            &old[..12]
        ),
    );
    let old_ino = fs::metadata(&bin).unwrap().ino();

    let stdout = succeeds(env.run(&["--yes", new], &[("STUB_OS", "Darwin")]));

    let log = env.read("log");
    let device: Vec<&str> = log
        .lines()
        .skip_while(|l| !l.starts_with("local live-during-install"))
        .take_while(|l| !l.contains("server-unlock"))
        .collect();
    // Live $bin kept the previous signed revision during `cargo install` (no ad-hoc race window).
    assert!(
        device
            .contains(&format!("local live-during-install board 0.1.0 ({})", &old[..12]).as_str()),
        "live $bin must remain at old revision during staged cargo install:\n{device:#?}"
    );
    // Codesign ran on a fresh sibling temp path in ~/.cargo/bin/, never in place on live $bin.
    let expected_prefix = format!(
        "local sign 0123ABCD dev.agent-board.board {}/.board.new.",
        bin_dir.display()
    );
    let local_signs: Vec<&&str> = device
        .iter()
        .filter(|l| l.starts_with("local sign "))
        .collect();
    assert_eq!(local_signs.len(), 1, "{device:#?}");
    assert!(
        local_signs[0].starts_with(&expected_prefix),
        "expected staged sibling temp path, got: {}",
        local_signs[0]
    );
    assert!(
        !log.lines()
            .any(|l| l.ends_with(&format!(" {}", bin.display()))),
        "codesign must never run in place on live $bin:\n{log}"
    );
    // Ordering on local: install -> make keychain -> unlock -> sign temp -> lock -> restart.
    let idx = |needle: &str| {
        device
            .iter()
            .position(|l| l.contains(needle))
            .unwrap_or_else(|| panic!("missing `{needle}` in:\n{device:#?}"))
    };
    assert!(idx("local install") < idx("local delete-keychain"));
    assert!(idx("local delete-keychain") < idx("local partition-list making.keychain-db"));
    assert!(
        idx("local partition-list making.keychain-db") < idx("local unlock signing.keychain-db")
    );
    assert!(idx("local unlock signing.keychain-db") < idx("local sign 0123ABCD"));
    assert!(idx("local sign 0123ABCD") < idx("local lock"));
    assert!(idx("local lock") < idx("local restart"));

    // Live $bin was atomically replaced with a new inode carrying the new revision + leaf sig.
    let new_ino = fs::metadata(&bin).unwrap().ino();
    assert_ne!(old_ino, new_ino, "atomic mv -f must produce a fresh inode");
    let contents = fs::read_to_string(&bin).unwrap();
    assert!(contents.contains(&new[..12]), "{contents}");
    assert!(contents.contains("# sig=leaf"), "{contents}");

    // No stray temp files remain in ~/.cargo/bin/.
    let leftover: Vec<String> = fs::read_dir(bin_dir)
        .unwrap()
        .map(|e| e.unwrap().file_name().into_string().unwrap())
        .filter(|n| n.starts_with(".board.new."))
        .collect();
    assert!(leftover.is_empty(), "leftover temp files: {leftover:?}");

    // The first device made the identity; its message stays out of the revision summary.
    let dir = env
        .root
        .join("home/Library/Application Support/agent-board/signing");
    let mode = fs::metadata(dir.join("password")).unwrap().permissions();
    assert_eq!(
        std::os::unix::fs::PermissionsExt::mode(&mode) & 0o777,
        0o600
    );
    assert!(dir.join("signing.keychain-db").exists());
    assert!(
        stdout.contains(&format!("  local: {new} (was ")),
        "{stdout}"
    );

    // A rerun when $bin is already at `new` and validly leaf-signed skips redundant
    // re-signing so its inode and cdhash remain unchanged.
    env.clear_log();
    succeeds(env.run(&["--yes", new], &[("STUB_OS", "Darwin")]));
    let log = env.read("log");
    assert!(!log.contains("local install"), "{log}");
    assert!(!log.contains("local sign "), "{log}");
    assert!(!log.contains("delete-keychain"), "{log}");
    assert_eq!(fs::metadata(&bin).unwrap().ino(), new_ino);

    // When $bin is already at `new` but has an ad-hoc signature (e.g. manual `cargo install`),
    // a rerun stages it onto a fresh temp inode, signs the temp inode, and atomically replaces $bin.
    common::script::write_script(
        &bin,
        &format!(
            "#!/bin/sh\n# sig=adhoc\necho \"board 0.1.0 ({})\"\n",
            &new[..12]
        ),
    );
    let adhoc_ino = fs::metadata(&bin).unwrap().ino();
    env.clear_log();
    succeeds(env.run(&["--yes", new], &[("STUB_OS", "Darwin")]));
    let log = env.read("log");
    assert!(!log.contains("local install"), "{log}");
    assert!(!log.contains("delete-keychain"), "{log}");
    assert!(log.contains(&expected_prefix), "{log}");
    assert!(
        !log.lines()
            .any(|l| l.ends_with(&format!(" {}", bin.display()))),
        "re-signing ad-hoc binary must not sign live $bin in place:\n{log}"
    );
    assert_ne!(
        fs::metadata(&bin).unwrap().ino(),
        adhoc_ino,
        "re-signing ad-hoc binary must replace $bin on a fresh inode"
    );
    assert!(fs::read_to_string(&bin).unwrap().contains("# sig=leaf"));
}

#[test]
fn on_macos_launchd_restart_reloads_plist_with_bootout_and_bootstrap_to_clear_stale_lwcr() {
    let env = Env::new();
    let new = &env.main[1];

    // Create ~/Library/LaunchAgents/dev.agent-board.watch.plist and mark the service loaded.
    let launch_agents = env.root.join("home/Library/LaunchAgents");
    fs::create_dir_all(&launch_agents).unwrap();
    let plist = launch_agents.join("dev.agent-board.watch.plist");
    fs::write(&plist, "<plist/>").unwrap();
    fs::write(env.state("launchd-loaded-local"), "").unwrap();
    fs::write(env.state("launchd-loaded-laptop"), "").unwrap();

    succeeds(env.run(&["--yes", new], &[("STUB_OS", "Darwin")]));
    let log = env.read("log");
    assert!(
        log.contains("local bootout gui/"),
        "expected bootout to clear stale BTM LWCR:\n{log}"
    );
    assert!(
        log.contains("local bootstrap gui/") && log.contains(&plist.display().to_string()),
        "expected bootstrap of LaunchAgent plist:\n{log}"
    );
    assert!(
        !log.contains("local restart"),
        "must not use plain kickstart -k when LaunchAgent plist exists:\n{log}"
    );
    // Bootout happens before bootstrap, and both happen after signing.
    let sign_pos = log.find("local sign 0123ABCD").unwrap();
    let bootout_pos = log.find("local bootout ").unwrap();
    let bootstrap_pos = log.find("local bootstrap ").unwrap();
    assert!(
        sign_pos < bootout_pos && bootout_pos < bootstrap_pos,
        "{log}"
    );
}

#[test]
fn on_macos_failed_resign_of_adhoc_binary_leaves_live_bin_untouched_and_cleans_temp() {
    use std::os::unix::fs::MetadataExt as _;

    let env = Env::new();
    let new = &env.main[1];
    env.at(new);
    let bin = env.root.join("home/.cargo/bin/board");
    let bin_dir = bin.parent().unwrap();
    fs::create_dir_all(bin_dir).unwrap();
    common::script::write_script(
        &bin,
        &format!(
            "#!/bin/sh\n# sig=adhoc\necho \"board 0.1.0 ({})\"\n",
            &new[..12]
        ),
    );
    let old_ino = fs::metadata(&bin).unwrap().ino();

    let out = env.run(
        &["--yes", new],
        &[("STUB_OS", "Darwin"), ("STUB_FAIL_VERIFY", "1")],
    );
    let (_, err) = text(&out);
    assert!(out.status.success(), "{err}");
    assert!(err.contains("verifying"), "{err}");
    assert!(err.contains("could not sign board"), "{err}");
    // Live $bin was not replaced when re-signing failed, and no temp file leaked.
    assert_eq!(fs::metadata(&bin).unwrap().ino(), old_ino);
    let leftover: Vec<String> = fs::read_dir(bin_dir)
        .unwrap()
        .map(|e| e.unwrap().file_name().into_string().unwrap())
        .filter(|n| n.starts_with(".board.new."))
        .collect();
    assert!(leftover.is_empty(), "leftover temp files: {leftover:?}");
}

/// Writes a signing folder as an earlier run left it: this password and keychain content.
fn signing_folder(env: &Env, keychain: &str) -> PathBuf {
    let dir = env
        .root
        .join("home/Library/Application Support/agent-board/signing");
    fs::create_dir_all(&dir).unwrap();
    fs::write(dir.join("password"), "old\n").unwrap();
    fs::write(dir.join("signing.keychain-db"), keychain).unwrap();
    dir
}

#[test]
fn a_failed_signing_warns_and_still_restarts_the_device() {
    let env = Env::new();
    let new = &env.main[1];
    let out = env.run(
        &["--yes", new],
        &[("STUB_OS", "Darwin"), ("STUB_FAIL_SIGN", "1")],
    );
    let (_, err) = text(&out);
    assert!(out.status.success(), "{err}");
    assert!(err.contains("codesign could not sign"), "{err}");
    assert!(err.contains("could not sign board"), "{err}");
    let log = env.read("log");
    assert!(log.contains("local restart"), "{log}");
    assert!(!log.contains(" sign "), "{log}");
    assert!(
        log.contains("local lock"),
        "the keychain stays unlocked: {log}"
    );
}

#[test]
fn a_signing_identity_left_half_made_is_made_again() {
    let env = Env::new();
    let new = &env.main[1];
    // As a run cut short after `security create-keychain` leaves it: no certificate inside.
    let dir = signing_folder(&env, "");

    let out = env.run(&["--yes", new], &[("STUB_OS", "Darwin")]);
    let (_, err) = text(&out);
    assert!(out.status.success(), "{err}");
    assert!(err.contains("making the code-signing identity"), "{err}");
    assert!(!err.contains("could not sign"), "{err}");
    assert_ne!(fs::read_to_string(dir.join("password")).unwrap(), "old\n");
    let log = env.read("log");
    assert!(log.contains("local delete-keychain"), "{log}");
    assert!(
        log.contains("local sign 0123ABCD dev.agent-board.board"),
        "{log}"
    );
}

fn signing_files(dir: &Path) -> Vec<String> {
    let mut names: Vec<String> = fs::read_dir(dir)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect();
    names.sort();
    names
}

#[test]
fn a_run_that_fails_while_making_the_identity_leaves_no_keychain_and_the_next_run_signs() {
    let env = Env::new();
    let new = &env.main[1];
    let out = env.run(
        &["--yes", new],
        &[("STUB_OS", "Darwin"), ("STUB_FAIL_PARTITION", "1")],
    );
    let (_, err) = text(&out);
    assert!(out.status.success(), "{err}");
    assert!(
        err.contains("could not store the signing identity"),
        "{err}"
    );
    assert!(!env.read("log").contains(" sign "));
    let dir = env
        .root
        .join("home/Library/Application Support/agent-board/signing");
    assert_eq!(signing_files(&dir), [] as [&str; 0]);

    env.clear_log();
    let out = env.run(&["--yes", new], &[("STUB_OS", "Darwin")]);
    let (_, err) = text(&out);
    assert!(out.status.success(), "{err}");
    assert!(!err.contains("could not sign"), "{err}");
    let log = env.read("log");
    assert!(
        log.contains("local sign 0123ABCD dev.agent-board.board"),
        "{log}"
    );
    assert_eq!(signing_files(&dir), ["password", "signing.keychain-db"]);
}

#[test]
fn a_keychain_a_killed_run_left_unfinished_is_removed_and_the_identity_made_again() {
    let env = Env::new();
    let new = &env.main[1];
    // As a run killed after `security import` leaves it: the certificate is inside, but the
    // keychain and its password are not yet in place.
    let dir = env
        .root
        .join("home/Library/Application Support/agent-board/signing");
    fs::create_dir_all(&dir).unwrap();
    fs::write(dir.join("making.password"), "old\n").unwrap();
    fs::write(dir.join("making.keychain-db"), "certificate\n").unwrap();

    let out = env.run(&["--yes", new], &[("STUB_OS", "Darwin")]);
    let (_, err) = text(&out);
    assert!(out.status.success(), "{err}");
    assert!(err.contains("making the code-signing identity"), "{err}");
    assert!(!err.contains("could not sign"), "{err}");
    let log = env.read("log");
    assert!(
        log.contains("local sign 0123ABCD dev.agent-board.board"),
        "{log}"
    );
    assert_eq!(signing_files(&dir), ["password", "signing.keychain-db"]);
    assert_ne!(fs::read_to_string(dir.join("password")).unwrap(), "old\n");
}

#[test]
fn a_keychain_that_does_not_unlock_is_kept_and_reported() {
    let env = Env::new();
    let new = &env.main[1];
    let dir = signing_folder(&env, "identity\n");

    let out = env.run(
        &["--yes", new],
        &[("STUB_OS", "Darwin"), ("STUB_FAIL_UNLOCK", "1")],
    );
    let (_, err) = text(&out);
    assert!(out.status.success(), "{err}");
    assert!(
        err.contains("passphrase you entered is not correct"),
        "{err}"
    );
    assert!(err.contains("could not unlock"), "{err}");
    assert!(err.contains("could not sign board"), "{err}");
    // A new key would lose the privacy grants made for this one.
    assert_eq!(fs::read_to_string(dir.join("password")).unwrap(), "old\n");
    assert_eq!(
        fs::read_to_string(dir.join("signing.keychain-db")).unwrap(),
        "identity\n"
    );
    let log = env.read("log");
    assert!(!log.contains(" sign "), "{log}");
    assert!(!log.contains("delete-keychain"), "{log}");
    assert!(log.contains("local restart"), "{log}");
}

#[test]
fn a_certificate_without_a_usable_identity_is_kept_and_reported() {
    let env = Env::new();
    let new = &env.main[1];
    let dir = signing_folder(&env, "certificate\n");

    let out = env.run(&["--yes", new], &[("STUB_OS", "Darwin")]);
    let (_, err) = text(&out);
    assert!(out.status.success(), "{err}");
    assert!(err.contains("no identity codesign can use"), "{err}");
    assert!(!err.contains("making the code-signing identity"), "{err}");
    assert_eq!(fs::read_to_string(dir.join("password")).unwrap(), "old\n");
    assert_eq!(
        fs::read_to_string(dir.join("signing.keychain-db")).unwrap(),
        "certificate\n"
    );
    let log = env.read("log");
    assert!(!log.contains(" sign "), "{log}");
    assert!(log.contains("local lock"), "{log}");
}

#[test]
fn a_keychain_security_cannot_search_is_kept_and_reported() {
    let env = Env::new();
    let new = &env.main[1];
    let dir = signing_folder(&env, "identity\n");

    let out = env.run(
        &["--yes", new],
        &[("STUB_OS", "Darwin"), ("STUB_FAIL_FIND", "1")],
    );
    let (_, err) = text(&out);
    assert!(out.status.success(), "{err}");
    assert!(err.contains("Internal error"), "{err}");
    assert!(err.contains("could not search"), "{err}");
    assert!(err.contains("could not sign board"), "{err}");
    assert!(!err.contains("making the code-signing identity"), "{err}");
    assert_eq!(fs::read_to_string(dir.join("password")).unwrap(), "old\n");
    assert_eq!(
        fs::read_to_string(dir.join("signing.keychain-db")).unwrap(),
        "identity\n"
    );
    let log = env.read("log");
    assert!(!log.contains(" sign "), "{log}");
    assert!(!log.contains("delete-keychain"), "{log}");
    // The trap locks the keychain the failed run unlocked.
    assert!(log.contains("local lock"), "{log}");
    assert!(log.contains("local restart"), "{log}");
}

#[test]
fn a_keychain_with_the_certificate_but_no_password_is_kept_and_reported() {
    let env = Env::new();
    let new = &env.main[1];
    let dir = signing_folder(&env, "identity\n");
    fs::remove_file(dir.join("password")).unwrap();

    let out = env.run(&["--yes", new], &[("STUB_OS", "Darwin")]);
    let (_, err) = text(&out);
    assert!(out.status.success(), "{err}");
    assert!(err.contains("password file"), "{err}");
    assert!(err.contains("Restore that file"), "{err}");
    assert!(err.contains("could not sign board"), "{err}");
    assert!(!err.contains("making the code-signing identity"), "{err}");
    assert!(!dir.join("password").exists());
    assert_eq!(
        fs::read_to_string(dir.join("signing.keychain-db")).unwrap(),
        "identity\n"
    );
    let log = env.read("log");
    assert!(!log.contains("local unlock"), "{log}");
    assert!(!log.contains(" sign "), "{log}");
    assert!(!log.contains("delete-keychain"), "{log}");
    assert!(log.contains("local restart"), "{log}");
}

#[test]
fn board_is_signed_where_cargo_install_root_puts_it() {
    let env = Env::new();
    let new = &env.main[1];
    let root = env.root.join("tools");
    let root_text = root.display().to_string();
    let out = env.run(
        &["--yes", new],
        &[("STUB_OS", "Darwin"), ("CARGO_INSTALL_ROOT", &root_text)],
    );
    let (_, err) = text(&out);
    assert!(out.status.success(), "{err}");
    assert!(!err.contains("could not sign"), "{err}");
    let log = env.read("log");
    assert!(
        log.contains(&format!(
            "local sign 0123ABCD dev.agent-board.board {}/.board.new.",
            root.join("bin").display()
        )),
        "{log}"
    );
    assert!(root.join("bin/board").exists());
    assert!(
        fs::read_to_string(root.join("bin/board"))
            .unwrap()
            .contains("# sig=leaf")
    );
}

#[test]
fn a_device_whose_cargo_fails_stops_the_plan_before_any_change() {
    let env = Env::new();
    let err = fails(env.run(&["--yes", &env.main[1]], &[("STUB_FAIL_LIST", "1")]));
    assert!(err.contains("cannot read the install list"), "{err}");
    assert!(
        err.contains("could not read board's revision on local"),
        "{err}"
    );
    assert_eq!(env.server_head(), env.main[0]);
    assert!(!env.read("log").contains("server-upgrade"));
    assert!(!env.lock().exists(), "the lock was not released");

    // A device that answers but fails its step is not left out.
    let err = fails(env.run(
        &["--yes", "--skip-unreachable", &env.main[1]],
        &[("STUB_FAIL_LIST", "1")],
    ));
    assert!(
        err.contains("could not read board's revision on local"),
        "{err}"
    );
    assert_eq!(env.server_head(), env.main[0]);
}

#[test]
fn an_unreachable_device_stops_the_run_unless_it_is_left_out() {
    let env = Env::new();
    let (old, new) = (&env.main[0], &env.main[1]);
    let off = [("STUB_UNREACHABLE", "laptop")];
    let err = fails(env.run(&["--yes", new], &off));
    assert!(err.contains("ssh could not connect to laptop"), "{err}");
    assert!(err.contains("--skip-unreachable"), "{err}");
    assert_eq!(&env.server_head(), old);
    assert_eq!(env.read("cargo-local").trim(), old);
    assert!(!env.lock().exists(), "the lock was not released");

    // The plan names the device it leaves out and exits 3.
    let out = env.run(&["--skip-unreachable", new], &off);
    let (stdout, err) = text(&out);
    assert_eq!(out.status.code(), Some(3), "{stdout}\n{err}");
    assert!(
        stdout.contains("device laptop: left out (ssh could not connect)"),
        "{stdout}"
    );
    assert_eq!(&env.server_head(), old);

    // Applied, it upgrades the other hosts and prints the command for the one left out.
    let out = env.run(&["--yes", "--skip-unreachable", new], &off);
    let (stdout, err) = text(&out);
    assert_eq!(out.status.code(), Some(3), "{stdout}\n{err}");
    assert_eq!(&env.server_head(), new);
    assert_eq!(env.read("cargo-local").trim(), new);
    assert_eq!(env.read("cargo-laptop").trim(), old);
    assert!(
        stdout.contains("  laptop: left out (ssh could not connect)"),
        "{stdout}"
    );
    let again = format!(
        "--config {} --yes {new}",
        env.root.join("hosts.conf").display()
    );
    assert!(
        stdout.contains("left out because ssh could not connect: laptop. Once they answer, run: ")
            && stdout.contains(&again),
        "{stdout}"
    );
    assert!(!env.lock().exists(), "the lock was not released");

    // Once the device answers, that command finishes it.
    succeeds(env.run(&["--yes", new], &[]));
    assert_eq!(env.read("cargo-laptop").trim(), new);
}

#[test]
fn a_device_with_watch_no_gets_board_but_no_restart() {
    let env = Env::new();
    let new = &env.main[1];
    let conf = env.root.join("hosts.conf");
    let hosts = fs::read_to_string(&conf).unwrap();
    fs::write(
        &conf,
        hosts.replace("~/.ssh/key\n", "~/.ssh/key watch=no\n"),
    )
    .unwrap();
    let stdout = succeeds(env.run(&[new], &[]));
    assert!(
        stdout.contains(&format!(
            "device laptop: {} -> {} (no board watch)",
            &env.main[0][..12],
            &new[..12]
        )),
        "{stdout}"
    );

    let stdout = succeeds(env.run(&["--yes", new], &[]));
    let log = env.read("log");
    assert!(
        log.contains("laptop install") && !log.contains("laptop restart"),
        "{log}"
    );
    assert!(log.contains("local restart"), "{log}");
    assert!(stdout.contains(&format!("  laptop: {new}")), "{stdout}");

    let stdout = succeeds(env.run(&["--yes", new], &[]));
    assert!(
        stdout.contains(&format!("device laptop: already at {}", &new[..12])),
        "{stdout}"
    );

    fs::write(
        &conf,
        hosts.replace("~/.ssh/key\n", "~/.ssh/key watch=maybe\n"),
    )
    .unwrap();
    let err = fails(env.run(&[new], &[]));
    assert!(err.contains("watch must be yes or no"), "{err}");
}

#[test]
fn a_held_lock_stops_the_run_and_a_stale_one_is_replaced() {
    let env = Env::new();
    fs::create_dir(env.lock()).unwrap();
    fs::write(env.lock().join("owner"), "20260101T000000Z-1").unwrap();
    let err = fails(env.run(&["--yes", &env.main[1]], &[]));
    assert!(err.contains("upgrade 20260101T000000Z-1 holds"), "{err}");
    assert!(!env.read("log").contains("backup"));
    assert_eq!(env.server_head(), env.main[0]);
    assert!(env.lock().exists(), "another run's lock was removed");

    // A lock idle for over 30 minutes is from a run that died and is replaced.
    let touched = Command::new("touch")
        .args(["-t", "202001010000"])
        .arg(env.lock())
        .status()
        .unwrap();
    assert!(touched.success());
    let out = env.run(&["--yes", &env.main[1]], &[]);
    let (_, err) = text(&out);
    assert!(out.status.success(), "{err}");
    assert!(err.contains("replacing the lock"), "{err}");
    assert!(err.contains("30 minutes"), "{err}");
    assert_eq!(env.server_head(), env.main[1]);
    assert!(!env.lock().exists());
}

#[test]
fn active_board_mcp_sidecar_is_upgraded_and_verified_alongside_board() {
    let env = Env::new();
    let new = &env.main[1];
    // Mark board-mcp as running at the old commit before upgrading.
    fs::write(env.root.join("state/mcp-running"), &env.main[0][..12]).unwrap();

    let stdout = succeeds(env.run(&["--yes", new], &[]));
    let log = env.read("log");
    assert!(
        log.contains(&format!("server up-mcp {}", &new[..12])),
        "expected board-mcp recreate in log:\n{log}"
    );
    assert!(
        stdout.contains("board-mcp healthz:")
            && stdout.contains(&format!("\"commit\":\"{}\"", &new[..12])),
        "expected board-mcp healthz output:\n{stdout}"
    );
    assert_eq!(
        fs::read_to_string(env.root.join("state/mcp-running"))
            .unwrap()
            .trim(),
        &new[..12]
    );

    // When board-mcp is not running, upgrade leaves mcp-http untouched.
    let env2 = Env::new();
    let _ = succeeds(env2.run(&["--yes", &env2.main[1]], &[]));
    let log2 = env2.read("log");
    assert!(
        !log2.contains("server up-mcp"),
        "inactive board-mcp must not be started:\n{log2}"
    );
}

#[test]
fn install_image_upgrades_linux_telemetry_hosts_without_cargo() {
    let env = Env::new();
    let old = &env.main[0];
    let new = &env.main[1];

    // Seed two prebuilt host binaries at the old commit (simulating Linux hosts without cargo).
    let bin_a = env.root.join("state/board-host-a");
    let bin_b = env.root.join("state/board-host-b");
    for bin in [&bin_a, &bin_b] {
        common::script::write_script(
            bin,
            &format!("#!/bin/sh\necho \"board 0.1.0 ({})\"\n", &old[..12]),
        );
    }

    let conf = env.root.join("hosts.conf");
    fs::write(
        &conf,
        format!(
            "server board-host clone={} db={} port=7377\n\
             device local\n\
             device telemetry-a watch=no install=image bin={}\n\
             device telemetry-b watch=no install=image bin={}\n",
            env.root.join("server").display(),
            env.root.join("data/board.db").display(),
            bin_a.display(),
            bin_b.display(),
        ),
    )
    .unwrap();

    // Plan shows both image-installed hosts moving from old -> new.
    let plan = succeeds(env.run(&[new], &[]));
    assert!(
        plan.contains(&format!(
            "device telemetry-a: {} -> {} (no board watch)",
            &old[..12],
            &new[..12]
        )),
        "{plan}"
    );
    assert!(
        plan.contains(&format!(
            "device telemetry-b: {} -> {} (no board watch)",
            &old[..12],
            &new[..12]
        )),
        "{plan}"
    );

    // Applying extracts once from server image and updates both binaries atomically.
    let stdout = succeeds(env.run(&["--yes", new], &[]));
    let log = env.read("log");
    assert_eq!(
        log.matches("server create-extract").count(),
        1,
        "binary should be extracted once from server image:\n{log}"
    );
    assert!(
        !log.contains("telemetry-a install") && !log.contains("telemetry-a restart"),
        "image hosts must not run cargo install or restart when watch=no:\n{log}"
    );
    assert!(
        stdout.contains(&format!("  telemetry-a: {}", &new[..12])),
        "{stdout}"
    );
    assert!(
        stdout.contains(&format!("  telemetry-b: {}", &new[..12])),
        "{stdout}"
    );
    for bin in [&bin_a, &bin_b] {
        let ver = Command::new(bin).arg("--version").output().unwrap();
        assert!(ver.status.success());
        assert_eq!(
            String::from_utf8_lossy(&ver.stdout).trim(),
            format!("board 0.1.0 ({})", &new[..12])
        );
    }

    // Rerunning at the same revision skips extraction and reports already at target.
    env.clear_log();
    let rerun = succeeds(env.run(&["--yes", new], &[]));
    assert!(
        rerun.contains(&format!("device telemetry-a: already at {}", &new[..12])),
        "{rerun}"
    );
    assert!(
        !env.read("log").contains("server create-extract"),
        "already-current hosts must not extract from server:\n{}",
        env.read("log")
    );

    // Refuses downgrading an install=image host without --rollback.
    let err = fails(env.run(&[old], &[]));
    assert!(err.contains("telemetry-a"), "{err}");

    // Rejects bin= when install is not image.
    fs::write(
        &conf,
        format!(
            "server board-host clone={} db={} port=7377\n\
             device laptop bin={}\n",
            env.root.join("server").display(),
            env.root.join("data/board.db").display(),
            bin_a.display(),
        ),
    )
    .unwrap();
    let err = fails(env.run(&[new], &[]));
    assert!(
        err.contains("bin= is only valid with install=image"),
        "{err}"
    );
}

#[test]
fn no_restart_local_installs_local_and_restarts_remote_without_restarting_local() {
    let env = Env::new();
    let (old, new) = (&env.main[0], &env.main[1]);
    let (o, n) = (&old[..12], &new[..12]);

    // Plan notes that local board watch restart is skipped while remote restarts normally.
    let plan = succeeds(env.run(&["--no-restart-local", new], &[]));
    assert!(
        plan.contains(&format!(
            "device local: {o} -> {n} (local board watch restart skipped)"
        )),
        "{plan}"
    );
    assert!(
        plan.contains(&format!("device laptop: {o} -> {n}")),
        "{plan}"
    );

    // Apply with --no-restart-local installs and signs local, restarts laptop, never restarts local.
    let stdout = succeeds(env.run(
        &["--yes", "--no-restart-local", new],
        &[("STUB_OS", "Darwin")],
    ));
    let log = env.read("log");
    assert!(
        log.contains(&format!("local install {new} commit={n}")),
        "{log}"
    );
    assert!(
        log.contains("local sign 0123ABCD dev.agent-board.board"),
        "{log}"
    );
    assert!(
        !log.contains("local restart"),
        "--no-restart-local must not restart local board watch:\n{log}"
    );
    assert!(
        log.contains(&format!("laptop install {new} commit={n}")),
        "{log}"
    );
    assert!(
        log.contains("laptop restart"),
        "remote devices must still restart under --no-restart-local:\n{log}"
    );
    assert!(!env.lock().exists(), "server lock was not released");
    assert!(
        stdout.contains(&format!("  local: {new} (was {o})")),
        "{stdout}"
    );

    // Rerunning at the same revision with --no-restart-local still skips restarting local.
    env.clear_log();
    let rerun = succeeds(env.run(&["--yes", "--no-restart-local", new], &[]));
    let log = env.read("log");
    assert!(
        rerun.contains(&format!(
            "device local: already at {n} (local board watch restart skipped)"
        )),
        "{rerun}"
    );
    assert!(
        !log.contains("local restart"),
        "rerun with --no-restart-local must not restart local:\n{log}"
    );
    assert!(log.contains("laptop restart"), "{log}");
}

#[test]
fn devices_already_running_target_commit_skip_watch_restart() {
    use std::os::unix::net::UnixListener;

    let env = Env::new();
    let (old, new) = (&env.main[0], &env.main[1]);
    let (o, n) = (&old[..12], &new[..12]);
    // Both devices already have `new` installed on disk.
    env.at(new);

    // Bind a real hook.sock under a short BOARD_HOME so `[ -S "$sock" ]` holds on macOS/Linux.
    let board_home = env.root.join("bh");
    let run_dir = board_home.join("run");
    fs::create_dir_all(&run_dir).unwrap();
    let sock_path = run_dir.join("hook.sock");
    let _listener = UnixListener::bind(&sock_path).unwrap();
    let bh_str = board_home.display().to_string();

    // `local` is already running `new`, while `laptop` is still running `old`.
    fs::write(env.state("watch-running-local"), n).unwrap();
    fs::write(env.state("watch-running-laptop"), o).unwrap();

    // Plan distinguishes already-running target from a device needing restart.
    let plan = succeeds(env.run(&[new], &[("BOARD_HOME", &bh_str)]));
    assert!(
        plan.contains(&format!(
            "device local: {n} (already there; board watch already running {n})"
        )),
        "{plan}"
    );
    assert!(
        plan.contains(&format!(
            "device laptop: {n} (already there; board watch restarts)"
        )),
        "{plan}"
    );

    // Apply skips restarting `local` (already running `new`) and restarts `laptop` (running `old`).
    env.clear_log();
    let stdout = succeeds(env.run(&["--yes", new], &[("BOARD_HOME", &bh_str)]));
    let log = env.read("log");
    assert!(
        stdout.contains(&format!(
            "device local: already at {n} (board watch already running {n})"
        )),
        "{stdout}"
    );
    assert!(
        !log.contains("local restart"),
        "must skip no-op restart when board watch already runs target commit:\n{log}"
    );
    assert!(
        log.contains("laptop restart"),
        "must still restart device running an older commit:\n{log}"
    );

    // Same check for `install=image` with `watch=yes`.
    let bin = env.root.join("state/board-img");
    common::script::write_script(&bin, &format!("#!/bin/sh\necho \"board 0.1.0 ({n})\"\n"));
    fs::write(
        env.root.join("hosts.conf"),
        format!(
            "server board-host clone={} db={} port=7377\n\
             device local install=image bin={}\n\
             device laptop install=image bin={}\n",
            env.root.join("server").display(),
            env.root.join("data/board.db").display(),
            bin.display(),
            bin.display(),
        ),
    )
    .unwrap();
    env.clear_log();
    let stdout = succeeds(env.run(&["--yes", new], &[("BOARD_HOME", &bh_str)]));
    let log = env.read("log");
    assert!(
        stdout.contains(&format!(
            "device local: already at {n} (board watch already running {n})"
        )),
        "{stdout}"
    );
    assert!(
        !log.contains("local restart"),
        "install=image must skip no-op restart when already running target commit:\n{log}"
    );
    assert!(
        log.contains("laptop restart"),
        "install=image must still restart device running older commit:\n{log}"
    );
}

#[test]
fn at_least_succeeds_when_all_hosts_already_run_newer_main_descendant_and_rejects_partial_or_diverged()
 {
    use std::os::unix::net::UnixListener;

    let env = Env::new();
    let work = env.root.join("work");
    let c0 = env.main[0].clone();
    let c1 = env.main[1].clone();
    // Push a third commit `c2` on main so c0 < c1 < c2 on main, while `env.side` diverges from c1.
    fs::write(work.join("file"), "2").unwrap();
    git(&work, &["commit", "-q", "-am", "c2"]);
    let c2 = git(&work, &["rev-parse", "HEAD"]);
    git(&work, &["push", "-q", "origin", "main"]);
    git(&env.root.join("server"), &["fetch", "-q", "origin", "main"]);

    // 1. `--at-least` and `--rollback` cannot be combined.
    let err = fails(env.run(&["--at-least", "--rollback", &c1], &[]));
    assert!(
        err.contains("--at-least and --rollback cannot be used together"),
        "{err}"
    );
    assert_eq!(env.read("log"), "");

    // 2. All hosts behind `c1` (at `c0`): `--yes --at-least c1` runs the normal upgrade to `c1`.
    env.at(&c0);
    env.clear_log();
    let stdout = succeeds(env.run(&["--yes", "--no-restart-local", "--at-least", &c1], &[]));
    assert!(
        !stdout.contains("already satisfied (--at-least)"),
        "{stdout}"
    );
    assert_eq!(env.server_head(), c1);
    assert_eq!(env.read("cargo-local").trim(), c1);
    assert_eq!(env.read("cargo-laptop").trim(), c1);

    // 3. All hosts already run `c2` (newer main descendant of `c1`):
    //    plan-only and `--yes --no-restart-local --at-least c1` both succeed without touching
    //    any host, calling `gh`, or leaving the server lock behind.
    env.at(&c2);
    env.clear_log();
    let plan = succeeds(env.run(&["--at-least", &c1], &[("STUB_GH_LOGGED_OUT", "1")]));
    assert!(
        plan.contains(&format!(
            "already satisfied (--at-least): every host runs {c2} on main (descendant of {} via git merge-base --is-ancestor)",
            &c1[..12]
        )),
        "{plan}"
    );
    assert!(!plan.contains("  image:"), "{plan}");
    assert_eq!(
        env.read("log"),
        "board-host server-status\nlaptop device-status\n"
    );

    env.clear_log();
    let applied = succeeds(env.run(
        &["--yes", "--no-restart-local", "--at-least", &c1],
        &[("STUB_GH_LOGGED_OUT", "1")],
    ));
    assert!(
        applied.contains(&format!(
            "already satisfied (--at-least): every host runs {c2} on main (descendant of {} via git merge-base --is-ancestor)",
            &c1[..12]
        )),
        "{applied}"
    );
    let log = env.read("log");
    assert_eq!(
        log,
        "board-host server-lock\nboard-host server-status\nlaptop device-status\nboard-host server-unlock\n"
    );
    assert_eq!(env.server_head(), c2, "server must not be downgraded");
    assert_eq!(env.read("cargo-local").trim(), c2);
    assert_eq!(env.read("cargo-laptop").trim(), c2);
    assert!(!env.lock().exists(), "server lock must be released");

    // 4. Mixed at-or-ahead hosts on main (`server` + `local` at `c2`, `laptop` at `c1`):
    //    succeeds with per-host summary without downgrading `server` or `local`.
    fs::write(env.state("cargo-laptop"), &c1).unwrap();
    env.clear_log();
    let mixed = succeeds(env.run(
        &["--yes", "--no-restart-local", "--at-least", &c1],
        &[("STUB_GH_LOGGED_OUT", "1")],
    ));
    assert!(
        mixed.contains(&format!(
            "already satisfied (--at-least): every host runs a main commit at or ahead of {} (git merge-base --is-ancestor; server={} local={} laptop={})",
            &c1[..12],
            &c2[..12],
            &c2[..12],
            &c1[..12]
        )),
        "{mixed}"
    );
    assert_eq!(env.server_head(), c2);
    assert!(!env.lock().exists());

    // 5. One host behind `c1` (`laptop` at `c0`) while `server` and `local` are at `c2`:
    //    must fail cleanly without downgrading or false-passing.
    fs::write(env.state("cargo-laptop"), &c0).unwrap();
    let err = fails(env.run(&["--yes", "--no-restart-local", "--at-least", &c1], &[]));
    assert!(
        err.contains("not every host is at or ahead of")
            && err.contains(&format!("laptop({})", &c0[..12])),
        "{err}"
    );
    assert_eq!(env.server_head(), c2);
    assert!(!env.lock().exists());

    // 6. Unreachable device (`laptop`) while `server` and `local` are at `c2`:
    //    fails cleanly both with and without `--skip-unreachable` (no false pass).
    env.at(&c2);
    let err = fails(env.run(
        &["--yes", "--no-restart-local", "--at-least", &c1],
        &[("STUB_UNREACHABLE", "laptop")],
    ));
    assert!(err.contains("ssh could not connect to laptop"), "{err}");
    let err_skip = fails(env.run(
        &[
            "--yes",
            "--no-restart-local",
            "--skip-unreachable",
            "--at-least",
            &c1,
        ],
        &[("STUB_UNREACHABLE", "laptop")],
    ));
    assert!(err_skip.contains("laptop(unreachable)"), "{err_skip}");
    assert!(!env.lock().exists());

    // 7. Diverged descendant commit off `main` (`env.side`, whose parent is `c1`):
    //    must fail cleanly without false-passing or downgrading.
    env.at(&c2);
    fs::write(env.state("cargo-laptop"), &env.side).unwrap();
    let err_div = fails(env.run(&["--yes", "--no-restart-local", "--at-least", &c1], &[]));
    assert!(
        err_div.contains("not every host is at or ahead of")
            && err_div.contains(&format!("laptop({})", &env.side[..12])),
        "{err_div}"
    );
    assert_eq!(env.server_head(), c2);

    // 8. Server clone at `c2` while running container reports older `c0`:
    //    must fail cleanly (no false pass).
    env.at(&c2);
    fs::write(env.state("running"), &c0[..12]).unwrap();
    let err_srv = fails(env.run(&["--yes", "--no-restart-local", "--at-least", &c1], &[]));
    assert!(
        err_srv.contains(&format!(
            "server(running={},clone={})",
            &c0[..12],
            &c2[..12]
        )),
        "{err_srv}"
    );

    // 9. Device binary installed at `c2`, but running `board watch` on `hook.sock` is still `c0`:
    //    must fail cleanly; once running `c2`, succeeds.
    env.at(&c2);
    let board_home = env.root.join("bh-at-least");
    let run_dir = board_home.join("run");
    fs::create_dir_all(&run_dir).unwrap();
    let _listener = UnixListener::bind(run_dir.join("hook.sock")).unwrap();
    let bh_str = board_home.display().to_string();
    fs::write(env.state("watch-running-local"), &c2[..12]).unwrap();
    fs::write(env.state("watch-running-laptop"), &c0[..12]).unwrap();
    let err_watch = fails(env.run(
        &["--yes", "--no-restart-local", "--at-least", &c1],
        &[("BOARD_HOME", &bh_str)],
    ));
    assert!(
        err_watch.contains(&format!(
            "laptop(running={},installed={})",
            &c0[..12],
            &c2[..12]
        )),
        "{err_watch}"
    );
    fs::write(env.state("watch-running-laptop"), &c2[..12]).unwrap();
    succeeds(env.run(
        &["--yes", "--no-restart-local", "--at-least", &c1],
        &[("BOARD_HOME", &bh_str)],
    ));

    // 10. `install=image` host running newer main descendant `c2` (12-char `--version`) succeeds.
    let bin = env.root.join("state/board-at-least-img");
    common::script::write_script(
        &bin,
        &format!("#!/bin/sh\necho \"board 0.1.0 ({})\"\n", &c2[..12]),
    );
    fs::write(
        env.root.join("hosts.conf"),
        format!(
            "server board-host clone={} db={} port=7377\n\
             device local\n\
             device telemetry watch=no install=image bin={}\n",
            env.root.join("server").display(),
            env.root.join("data/board.db").display(),
            bin.display(),
        ),
    )
    .unwrap();
    let img_ok = succeeds(env.run(
        &["--yes", "--no-restart-local", "--at-least", &c1],
        &[("BOARD_HOME", &bh_str), ("STUB_GH_LOGGED_OUT", "1")],
    ));
    assert!(
        img_ok.contains(&format!("every host runs {c2} on main")),
        "{img_ok}"
    );
}

#[test]
fn install_image_on_server_host_copies_locally_without_downloading_to_operator() {
    let env = Env::new();
    let old = &env.main[0];
    let new = &env.main[1];

    let server_bin = env.root.join("state/board-on-server");
    common::script::write_script(
        &server_bin,
        &format!("#!/bin/sh\necho \"board 0.1.0 ({})\"\n", &old[..12]),
    );

    fs::write(
        env.root.join("hosts.conf"),
        format!(
            "server board-host clone={} db={} port=7377\n\
             device local\n\
             device board-host watch=no install=image bin={}\n",
            env.root.join("server").display(),
            env.root.join("data/board.db").display(),
            server_bin.display(),
        ),
    )
    .unwrap();

    // Upgrading both server and the install=image device on the server host extracts locally
    // from agent-board:local without streaming the binary through the operator host.
    let stdout = succeeds(env.run(&["--yes", new], &[]));
    let log = env.read("log");
    assert!(
        stdout.contains("device board-host: installing locally from server image"),
        "{stdout}"
    );
    assert!(
        log.contains("board-host device-install-local-image"),
        "expected local server-image install step:\n{log}"
    );
    assert!(
        !log.contains("server-extract-bin")
            && !log.contains("board-host raw")
            && !log.contains("device-mktemp")
            && !log.contains("device-install-bin"),
        "server host install=image must not download to operator or upload back:\n{log}"
    );
    let ver = Command::new(&server_bin).arg("--version").output().unwrap();
    assert!(ver.status.success());
    assert_eq!(
        String::from_utf8_lossy(&ver.stdout).trim(),
        format!("board 0.1.0 ({})", &new[..12])
    );

    // Works with --build and when the server itself is already at `new` (server_skip=1).
    common::script::write_script(
        &server_bin,
        &format!("#!/bin/sh\necho \"board 0.1.0 ({})\"\n", &old[..12]),
    );
    env.clear_log();
    let rerun = succeeds(env.run(&["--yes", new], &[("STUB_GH_LOGGED_OUT", "1")]));
    let log = env.read("log");
    assert!(
        rerun.contains("device board-host: installing locally from server image"),
        "{rerun}"
    );
    assert!(
        log.contains("board-host device-install-local-image")
            && !log.contains("server-extract-bin")
            && !log.contains("gh "),
        "server-host catch-up must stay local without gh or download:\n{log}"
    );
    let ver = Command::new(&server_bin).arg("--version").output().unwrap();
    assert_eq!(
        String::from_utf8_lossy(&ver.stdout).trim(),
        format!("board 0.1.0 ({})", &new[..12])
    );
}

#[test]
fn install_image_pulls_verified_digest_on_docker_hosts_and_falls_back_to_compressed_transfer() {
    let env = Env::new();
    let old = &env.main[0];
    let new = &env.main[1];
    let pulled = format!("{IMAGE}@sha256:{}", digest(new));

    let vps_bin = env.root.join("state/board-worker-host");
    let plain_bin = env.root.join("state/board-plain");
    let reset_bins = |rev: &str| {
        for bin in [&vps_bin, &plain_bin] {
            common::script::write_script(
                bin,
                &format!("#!/bin/sh\necho \"board 0.1.0 ({})\"\n", &rev[..12]),
            );
        }
    };
    reset_bins(old);

    let conf = env.root.join("hosts.conf");
    fs::write(
        &conf,
        format!(
            "server board-host clone={} db={} port=7377\n\
             device local\n\
             device worker-host watch=no install=image bin={}\n",
            env.root.join("server").display(),
            env.root.join("data/board.db").display(),
            vps_bin.display(),
        ),
    )
    .unwrap();

    // 1. Docker-enabled remote Linux amd64 host pulls the verified digest directly on host,
    //    installs, and cleans up the temporary image without extracting through the operator.
    let stdout = succeeds(env.run(&["--yes", new], &[("STUB_DOCKER_HOSTS", "worker-host")]));
    let log = env.read("log");
    assert!(
        stdout.contains("device worker-host: installing from verified image"),
        "{stdout}"
    );
    assert!(
        log.contains(&format!("worker-host pull {pulled}"))
            && log.contains(&format!("worker-host create-extract {pulled}"))
            && log.contains(&format!("worker-host cp-bin {}", &new[..12]))
            && log.contains("worker-host rm-extract")
            && log.contains(&format!("worker-host rm {pulled}")),
        "expected direct verified pull and cleanup on worker-host:\n{log}"
    );
    assert!(
        !log.contains("server-extract-bin")
            && !log.contains("worker-host raw")
            && !log.contains("device-install-bin"),
        "direct pull must avoid server extract and SSH upload:\n{log}"
    );
    let ver = Command::new(&vps_bin).arg("--version").output().unwrap();
    assert_eq!(
        String::from_utf8_lossy(&ver.stdout).trim(),
        format!("board 0.1.0 ({})", &new[..12])
    );

    // 2. Catch-up rerun when server is already at `new` (server_skip=1): still verifies
    //    provenance and pulls directly on worker-host without routing through the operator.
    reset_bins(old);
    env.clear_log();
    let catchup = succeeds(env.run(&["--yes", new], &[("STUB_DOCKER_HOSTS", "worker-host")]));
    let log = env.read("log");
    assert!(
        catchup.contains(&format!("image: provenance verified for {pulled}")),
        "{catchup}"
    );
    assert!(
        log.contains(&format!("worker-host pull {pulled}")) && !log.contains("server-extract-bin"),
        "catch-up run should pull verified digest on worker-host:\n{log}"
    );

    // 3. Catch-up rerun when gh is unavailable under pull=auto: falls back cleanly to
    //    gzip-compressed extraction from the server and compressed SSH upload.
    reset_bins(old);
    env.clear_log();
    fs::write(env.state("ssh-args"), "").unwrap();
    let fallback_gh = succeeds(env.run(
        &["--yes", new],
        &[
            ("STUB_DOCKER_HOSTS", "worker-host"),
            ("STUB_GH_LOGGED_OUT", "1"),
        ],
    ));
    let log = env.read("log");
    let ssh_args = env.read("ssh-args");
    assert!(
        fallback_gh.contains("device worker-host: installing from server image"),
        "{fallback_gh}"
    );
    assert!(
        log.contains("board-host server-extract-bin-gz") && !log.contains("worker-host pull"),
        "expected gzip-compressed server fallback when gh is unavailable:\n{log}"
    );
    assert!(
        ssh_args.contains("gzip -dc >"),
        "expected compressed SSH upload stream:\n{ssh_args}"
    );
    for opt in ["ControlMaster=no", "ControlPath=none"] {
        assert!(
            ssh_args.lines().all(|l| l.contains(opt)),
            "{opt} missing from upload/step ssh args:\n{ssh_args}"
        );
    }

    // 4. When docker pull fails on worker-host under default pull=auto, falls back cleanly to
    //    gzip-compressed transfer from the server.
    reset_bins(old);
    env.clear_log();
    fs::write(env.state("ssh-args"), "").unwrap();
    let fallback_pull = succeeds(env.run(
        &["--yes", new],
        &[
            ("STUB_DOCKER_HOSTS", "worker-host"),
            ("STUB_FAIL_PULL_HOSTS", "worker-host"),
        ],
    ));
    let log = env.read("log");
    assert!(
        fallback_pull.contains(
            "device worker-host: direct image pull unavailable; falling back to compressed transfer from board-host"
        ),
        "{fallback_pull}"
    );
    assert!(
        log.contains("board-host server-extract-bin-gz")
            && log.contains("worker-host device-install-bin"),
        "expected compressed server transfer fallback after pull failure:\n{log}"
    );
    let ver = Command::new(&vps_bin).arg("--version").output().unwrap();
    assert_eq!(
        String::from_utf8_lossy(&ver.stdout).trim(),
        format!("board 0.1.0 ({})", &new[..12])
    );

    // 5. Non-amd64 host under pull=auto skips remote pull cleanly and uses compressed transfer.
    reset_bins(old);
    env.clear_log();
    let arch_fallback = succeeds(env.run(
        &["--yes", new],
        &[
            ("STUB_DOCKER_HOSTS", "worker-host"),
            ("STUB_ARCH", "aarch64"),
        ],
    ));
    let log = env.read("log");
    assert!(
        arch_fallback.contains("falling back to compressed transfer"),
        "{arch_fallback}"
    );
    assert!(
        !log.contains("worker-host pull") && log.contains("board-host server-extract-bin-gz"),
        "non-amd64 host must not pull linux/amd64 image:\n{log}"
    );

    // 6. With --build, remote pull is skipped and compressed server transfer is used.
    env.at(old);
    reset_bins(old);
    env.clear_log();
    succeeds(env.run(
        &["--yes", "--build", new],
        &[
            ("STUB_DOCKER_HOSTS", "worker-host"),
            ("STUB_GH_LOGGED_OUT", "1"),
        ],
    ));
    let log = env.read("log");
    assert!(
        !log.contains("worker-host pull") && log.contains("board-host server-extract-bin-gz"),
        "--build must skip remote pull and transfer compressed from server:\n{log}"
    );

    // 7. With pull=no, Docker-enabled host skips pull and uses compressed transfer directly.
    //    With pull=yes, a pull failure stops loudly instead of falling back to slow SSH upload.
    fs::write(
        &conf,
        format!(
            "server board-host clone={} db={} port=7377\n\
             device local\n\
             device worker-host watch=no install=image pull=no bin={}\n\
             device plain watch=no install=image bin={}\n",
            env.root.join("server").display(),
            env.root.join("data/board.db").display(),
            vps_bin.display(),
            plain_bin.display(),
        ),
    )
    .unwrap();
    reset_bins(old);
    env.clear_log();
    succeeds(env.run(&["--yes", new], &[("STUB_DOCKER_HOSTS", "worker-host")]));
    let log = env.read("log");
    assert!(
        !log.contains("worker-host device-install-pull-image")
            && log.matches("board-host server-extract-bin-gz").count() == 1,
        "pull=no must skip pull and reuse one compressed server extract across hosts:\n{log}"
    );

    fs::write(
        &conf,
        format!(
            "server board-host clone={} db={} port=7377\n\
             device local\n\
             device worker-host watch=no install=image pull=yes bin={}\n",
            env.root.join("server").display(),
            env.root.join("data/board.db").display(),
            vps_bin.display(),
        ),
    )
    .unwrap();
    reset_bins(old);
    env.clear_log();
    let err = fails(env.run(
        &["--yes", new],
        &[
            ("STUB_DOCKER_HOSTS", "worker-host"),
            ("STUB_FAIL_PULL_HOSTS", "worker-host"),
        ],
    ));
    assert!(
        err.contains("worker-host stopped (device-install-pull-image exited 75; see above)"),
        "{err}"
    );
    assert!(
        !env.read("log").contains("server-extract-bin"),
        "pull=yes must not silently fall back to server upload:\n{}",
        env.read("log")
    );

    // 7b. A silent SSH transport drop (exit 255 with empty stderr) during remote image pull
    //     surfaces the step name and exit code rather than failing with a blank message.
    reset_bins(old);
    env.clear_log();
    let err = fails(env.run(
        &["--yes", new],
        &[
            ("STUB_DOCKER_HOSTS", "worker-host"),
            ("STUB_SILENT_SSH_DROP_HOST", "worker-host"),
            ("STUB_SILENT_SSH_DROP_STEP", "device-install-pull-image"),
        ],
    ));
    assert!(
        err.contains("worker-host stopped (device-install-pull-image exited 255; see above)"),
        "{err}"
    );

    // 8. Install-phase failure (watch restart failure) after a successful remote pull must
    //    fail loudly without falling back to SSH upload, and still clean up the pulled image.
    fs::write(
        &conf,
        format!(
            "server board-host clone={} db={} port=7377\n\
             device worker-host watch=yes install=image bin={}\n",
            env.root.join("server").display(),
            env.root.join("data/board.db").display(),
            vps_bin.display(),
        ),
    )
    .unwrap();
    reset_bins(old);
    env.clear_log();
    let err = fails(env.run(
        &["--yes", new],
        &[
            ("STUB_DOCKER_HOSTS", "worker-host"),
            ("STUB_FAIL_RESTART", "1"),
        ],
    ));
    let log = env.read("log");
    assert!(err.contains("board watch did not restart"), "{err}");
    assert!(
        log.contains(&format!("worker-host pull {pulled}"))
            && log.contains(&format!("worker-host rm {pulled}"))
            && !log.contains("server-extract-bin"),
        "install failure after pull must fail without SSH fallback and still remove pulled image:\n{log}"
    );

    // 9. Config validation for pull=.
    fs::write(
        &conf,
        format!(
            "server board-host clone={} db={} port=7377\n\
             device worker-host install=image pull=maybe bin={}\n",
            env.root.join("server").display(),
            env.root.join("data/board.db").display(),
            vps_bin.display(),
        ),
    )
    .unwrap();
    let err = fails(env.run(&[new], &[]));
    assert!(err.contains("pull must be auto, yes, or no"), "{err}");

    fs::write(
        &conf,
        format!(
            "server board-host clone={} db={} port=7377\n\
             device laptop pull=no\n",
            env.root.join("server").display(),
            env.root.join("data/board.db").display(),
        ),
    )
    .unwrap();
    let err = fails(env.run(&[new], &[]));
    assert!(
        err.contains("pull= is only valid with install=image"),
        "{err}"
    );
}

#[test]
fn install_image_mirror_pulls_verified_digest_and_falls_back_cleanly() {
    let env = Env::new();
    let old = &env.main[0];
    let new = &env.main[1];
    let digest_hex = digest(new);
    let canonical = format!("{IMAGE}@sha256:{digest_hex}");
    let mirrored = format!("mirror.example.test/syz51/agent-board@sha256:{digest_hex}");

    let vps_bin = env.root.join("state/board-worker-host");
    let reset_bin = |rev: &str| {
        common::script::write_script(
            &vps_bin,
            &format!("#!/bin/sh\necho \"board 0.1.0 ({})\"\n", &rev[..12]),
        );
    };
    reset_bin(old);

    let conf = env.root.join("hosts.conf");
    fs::write(
        &conf,
        format!(
            "server board-host clone={} db={} port=7377\n\
             device local\n\
             device worker-host watch=no install=image mirror=mirror.example.test bin={}\n",
            env.root.join("server").display(),
            env.root.join("data/board.db").display(),
            vps_bin.display(),
        ),
    )
    .unwrap();

    // 1. Happy path: mirror pulls exact provenance-verified digest and cleans it up.
    let stdout = succeeds(env.run(&["--yes", new], &[("STUB_DOCKER_HOSTS", "worker-host")]));
    let log = env.read("log");
    assert!(
        stdout.contains("via mirror mirror.example.test"),
        "{stdout}"
    );
    assert!(
        log.contains(&format!("worker-host pull {mirrored}"))
            && log.contains(&format!("worker-host create-extract {mirrored}"))
            && log.contains(&format!("worker-host rm {mirrored}"))
            && !log.contains(&format!("worker-host pull {canonical}")),
        "expected mirror digest pull without canonical pull:\n{log}"
    );

    // 2. When mirror pull fails, falls back to canonical GHCR digest before SSH transfer.
    reset_bin(old);
    env.clear_log();
    succeeds(env.run(
        &["--yes", new],
        &[
            ("STUB_DOCKER_HOSTS", "worker-host"),
            ("STUB_FAIL_PULL_PREFIX", "mirror.example.test/"),
        ],
    ));
    let log = env.read("log");
    assert!(
        log.contains(&format!("worker-host pull {canonical}"))
            && log.contains(&format!("worker-host rm {canonical}"))
            && !log.contains("server-extract-bin"),
        "mirror failure should fall back to canonical digest pull:\n{log}"
    );

    // 3. Config validation for mirror= and BOARD_DOCKER_PULL_TIMEOUT_SECS.
    let err = fails(env.run(&[new], &[("BOARD_DOCKER_PULL_TIMEOUT_SECS", "0")]));
    assert!(
        err.contains("BOARD_DOCKER_PULL_TIMEOUT_SECS must be a positive integer"),
        "{err}"
    );

    fs::write(
        &conf,
        format!(
            "server board-host clone={} db={} port=7377\n\
             device worker-host install=image pull=no mirror=mirror.example.test bin={}\n",
            env.root.join("server").display(),
            env.root.join("data/board.db").display(),
            vps_bin.display(),
        ),
    )
    .unwrap();
    let err = fails(env.run(&[new], &[]));
    assert!(
        err.contains("mirror= cannot be combined with pull=no"),
        "{err}"
    );

    fs::write(
        &conf,
        format!(
            "server board-host clone={} db={} port=7377\n\
             device worker-host install=image mirror=https://bad.example bin={}\n",
            env.root.join("server").display(),
            env.root.join("data/board.db").display(),
            vps_bin.display(),
        ),
    )
    .unwrap();
    let err = fails(env.run(&[new], &[]));
    assert!(
        err.contains("mirror must be a registry host or host:port"),
        "{err}"
    );

    fs::write(
        &conf,
        format!(
            "server board-host clone={} db={} port=7377\n\
             device laptop mirror=mirror.example.test\n",
            env.root.join("server").display(),
            env.root.join("data/board.db").display(),
        ),
    )
    .unwrap();
    let err = fails(env.run(&[new], &[]));
    assert!(
        err.contains("mirror= is only valid with install=image"),
        "{err}"
    );
}

#[test]
fn install_image_mirror_list_tries_mirrors_in_order_before_canonical_and_upload() {
    let env = Env::new();
    let old = &env.main[0];
    let new = &env.main[1];
    let digest_hex = digest(new);
    let canonical = format!("{IMAGE}@sha256:{digest_hex}");
    let mirror1 = format!("m1.example.test/syz51/agent-board@sha256:{digest_hex}");
    let mirror2 = format!("m2.example.test:5000/syz51/agent-board@sha256:{digest_hex}");

    let vps_bin = env.root.join("state/board-worker-host");
    let reset_bin = |rev: &str| {
        common::script::write_script(
            &vps_bin,
            &format!("#!/bin/sh\necho \"board 0.1.0 ({})\"\n", &rev[..12]),
        );
    };
    reset_bin(old);

    let conf = env.root.join("hosts.conf");
    fs::write(
        &conf,
        format!(
            "server board-host clone={} db={} port=7377\n\
             device local\n\
             device worker-host watch=no install=image mirror=m1.example.test,m2.example.test:5000 bin={}\n",
            env.root.join("server").display(),
            env.root.join("data/board.db").display(),
            vps_bin.display(),
        ),
    )
    .unwrap();

    // 1. Primary mirror succeeds: skips secondary mirror and canonical ghcr.io.
    let stdout = succeeds(env.run(&["--yes", new], &[("STUB_DOCKER_HOSTS", "worker-host")]));
    let log = env.read("log");
    assert!(
        stdout.contains("via mirror m1.example.test,m2.example.test:5000"),
        "{stdout}"
    );
    assert!(
        log.contains(&format!("worker-host pull {mirror1}"))
            && log.contains(&format!("worker-host rm {mirror1}"))
            && !log.contains(&format!("worker-host pull {mirror2}"))
            && !log.contains(&format!("worker-host pull {canonical}")),
        "primary mirror should succeed without touching secondary or canonical:\n{log}"
    );

    // 2. Primary mirror fails -> tries secondary digest-pinned mirror before canonical ghcr.io.
    reset_bin(old);
    env.clear_log();
    let out = env.run(
        &["--yes", new],
        &[
            ("STUB_DOCKER_HOSTS", "worker-host"),
            ("STUB_FAIL_PULL_PREFIX", "m1.example.test/"),
        ],
    );
    let (stdout, stderr) = text(&out);
    assert!(out.status.success(), "{stdout}\n{stderr}");
    let log = env.read("log");
    let fail1 = log
        .find(&format!("worker-host pull-fail {mirror1}"))
        .unwrap_or_else(|| panic!("expected m1 pull failure in log:\n{log}"));
    let ok2 = log
        .find(&format!("worker-host pull {mirror2}"))
        .unwrap_or_else(|| panic!("expected m2 pull success in log:\n{log}"));
    assert!(fail1 < ok2, "expected m1 before m2:\n{log}");
    assert!(
        log.contains(&format!("worker-host create-extract {mirror2}"))
            && log.contains(&format!("worker-host rm {mirror2}"))
            && !log.contains(&format!("worker-host pull {canonical}"))
            && !log.contains("server-extract-bin"),
        "secondary mirror should succeed without falling back to canonical or upload:\n{log}"
    );
    assert!(
        stderr.contains(&format!("trying {mirror2}")),
        "expected stderr fallback note to m2:\n{stderr}"
    );

    // 3. Both mirrors fail -> falls back to canonical ghcr.io digest before SSH upload.
    reset_bin(old);
    env.clear_log();
    succeeds(env.run(
        &["--yes", new],
        &[
            ("STUB_DOCKER_HOSTS", "worker-host"),
            (
                "STUB_FAIL_PULL_PREFIX",
                "m1.example.test/ m2.example.test:5000/",
            ),
        ],
    ));
    let log = env.read("log");
    let fail1 = log
        .find(&format!("worker-host pull-fail {mirror1}"))
        .unwrap_or_else(|| panic!("expected m1 pull failure:\n{log}"));
    let fail2 = log
        .find(&format!("worker-host pull-fail {mirror2}"))
        .unwrap_or_else(|| panic!("expected m2 pull failure:\n{log}"));
    let ok_canon = log
        .find(&format!("worker-host pull {canonical}"))
        .unwrap_or_else(|| panic!("expected canonical pull success:\n{log}"));
    assert!(
        fail1 < fail2 && fail2 < ok_canon,
        "expected m1 -> m2 -> canonical order:\n{log}"
    );
    assert!(
        !log.contains("server-extract-bin"),
        "canonical pull should avoid SSH upload:\n{log}"
    );

    // 4. Both mirrors AND canonical ghcr.io fail -> falls back cleanly to upload_to under pull=auto.
    reset_bin(old);
    env.clear_log();
    let stdout = succeeds(env.run(
        &["--yes", new],
        &[
            ("STUB_DOCKER_HOSTS", "worker-host"),
            (
                "STUB_FAIL_PULL_PREFIX",
                "m1.example.test/ m2.example.test:5000/ ghcr.io/",
            ),
        ],
    ));
    let log = env.read("log");
    assert!(
        stdout.contains("falling back to compressed transfer from board-host"),
        "{stdout}"
    );
    assert!(
        log.contains(&format!("worker-host pull-fail {mirror1}"))
            && log.contains(&format!("worker-host pull-fail {mirror2}"))
            && log.contains(&format!("worker-host pull-fail {canonical}"))
            && log.contains("board-host server-extract-bin-gz")
            && log.contains("worker-host device-install-bin"),
        "expected full mirror1 -> mirror2 -> ghcr.io -> upload_to fallback:\n{log}"
    );
    let ver = Command::new(&vps_bin).arg("--version").output().unwrap();
    assert_eq!(
        String::from_utf8_lossy(&ver.stdout).trim(),
        format!("board 0.1.0 ({})", &new[..12])
    );

    // 5. Duplicate entries in mirror= are deduplicated while preserving order.
    fs::write(
        &conf,
        format!(
            "server board-host clone={} db={} port=7377\n\
             device worker-host watch=no install=image mirror=m1.example.test,m1.example.test,ghcr.io bin={}\n",
            env.root.join("server").display(),
            env.root.join("data/board.db").display(),
            vps_bin.display(),
        ),
    )
    .unwrap();
    reset_bin(old);
    env.clear_log();
    succeeds(env.run(
        &["--yes", new],
        &[
            ("STUB_DOCKER_HOSTS", "worker-host"),
            ("STUB_FAIL_PULL_PREFIX", "m1.example.test/"),
        ],
    ));
    let log = env.read("log");
    assert_eq!(
        log.matches(&format!("worker-host pull-fail {mirror1}"))
            .count(),
        1,
        "duplicate mirror should only be attempted once:\n{log}"
    );
    assert_eq!(
        log.matches(&format!("worker-host pull {canonical}"))
            .count(),
        1,
        "canonical ghcr.io should only be pulled once:\n{log}"
    );

    // 6. Malformed comma-separated mirror lists are rejected before touching any host.
    for bad in [
        "",
        ",m1.example.test",
        "m1.example.test,",
        "m1.example.test,,m2.example.test",
        "m1.example.test,https://bad.example",
        "m1.example.test,bad/path",
    ] {
        fs::write(
            &conf,
            format!(
                "server board-host clone={} db={} port=7377\n\
                 device worker-host install=image mirror={bad} bin={}\n",
                env.root.join("server").display(),
                env.root.join("data/board.db").display(),
                vps_bin.display(),
            ),
        )
        .unwrap();
        let err = fails(env.run(&[new], &[]));
        assert!(
            err.contains("mirror must be a registry host or host:port"),
            "bad mirror '{bad}': {err}"
        );
    }
}

#[test]
fn upload_to_resumes_interrupted_transfers_and_recovers_from_corruption() {
    let env = Env::new();
    let old = &env.main[0];
    let new = &env.main[1];

    let vps_bin = env.root.join("state/board-worker-host");
    let reset_bin = |rev: &str| {
        common::script::write_script(
            &vps_bin,
            &format!("#!/bin/sh\necho \"board 0.1.0 ({})\"\n", &rev[..12]),
        );
    };
    reset_bin(old);

    let conf = env.root.join("hosts.conf");
    fs::write(
        &conf,
        format!(
            "server board-host clone={} db={} port=7377\n\
             device worker-host watch=no install=image pull=no bin={}\n",
            env.root.join("server").display(),
            env.root.join("data/board.db").display(),
            vps_bin.display(),
        ),
    )
    .unwrap();

    // 1. Multi-chunk compressed upload survives mid-chunk partial drop, zero-byte drop,
    //    and post-chunk drop (after bytes already landed on remote).
    let tmp_dir = env.root.join("upload-tmp");
    fs::create_dir_all(&tmp_dir).unwrap();
    let drops_file = env.state("upload-drops");
    fs::write(&drops_file, "drop:10\ndrop:0\nok\ndrop-after\nok\n").unwrap();

    let out = env.run(
        &["--yes", new],
        &[
            ("TMPDIR", tmp_dir.to_str().unwrap()),
            ("BOARD_UPLOAD_CHUNK_BYTES", "64"),
            ("BOARD_UPLOAD_RETRIES", "3"),
            ("BOARD_UPLOAD_RETRY_DELAY_SECS", "0"),
            ("STUB_BIN_PAD_LINES", "40"),
            ("STUB_UPLOAD_DROPS", drops_file.to_str().unwrap()),
        ],
    );
    let (stdout, stderr) = text(&out);
    assert!(out.status.success(), "{stdout}\n{stderr}");
    let log = env.read("log");
    assert!(
        log.contains("worker-host upload-action drop:10")
            && log.contains("worker-host upload-action drop:0")
            && log.contains("worker-host upload-action drop-after"),
        "expected all scripted drop events to fire:\n{log}"
    );
    assert!(
        stderr.contains("resuming") && stderr.contains("retrying"),
        "expected resume and retry diagnostics on stderr:\n{stderr}"
    );
    let ver = Command::new(&vps_bin).arg("--version").output().unwrap();
    assert_eq!(
        String::from_utf8_lossy(&ver.stdout).trim(),
        format!("board 0.1.0 ({})", &new[..12])
    );
    let installed_text = fs::read_to_string(&vps_bin).unwrap();
    assert!(
        installed_text.contains("# pad-line-0000-") && installed_text.contains("# pad-line-0039-"),
        "installed binary must match full padded payload after chunked resume"
    );
    let leftovers: Vec<_> = fs::read_dir(&tmp_dir)
        .unwrap()
        .map(|e| e.unwrap().file_name().into_string().unwrap())
        .collect();
    assert!(
        leftovers.is_empty(),
        "staging directory should have no leftover temp or .part files: {leftovers:?}"
    );

    // 2. Corrupted staged .part file is caught by SHA-256 verification (exit 78),
    //    reset cleanly, and re-uploaded.
    reset_bin(old);
    env.clear_log();
    fs::write(&drops_file, "corrupt-part\n").unwrap();
    let out = env.run(
        &["--yes", new],
        &[
            ("TMPDIR", tmp_dir.to_str().unwrap()),
            ("BOARD_UPLOAD_CHUNK_BYTES", "64"),
            ("BOARD_UPLOAD_RETRIES", "2"),
            ("BOARD_UPLOAD_RETRY_DELAY_SECS", "0"),
            ("STUB_BIN_PAD_LINES", "40"),
            ("STUB_UPLOAD_DROPS", drops_file.to_str().unwrap()),
        ],
    );
    let (stdout, stderr) = text(&out);
    assert!(out.status.success(), "{stdout}\n{stderr}");
    assert!(
        stderr.contains("checksum mismatch on staged file; resetting and retrying"),
        "expected SHA-256 mismatch recovery diagnostic:\n{stderr}"
    );
    let ver = Command::new(&vps_bin).arg("--version").output().unwrap();
    assert_eq!(
        String::from_utf8_lossy(&ver.stdout).trim(),
        format!("board 0.1.0 ({})", &new[..12])
    );

    // 3. When remote lacks gzip, falls back to local decompression + ssh -C resumable chunks.
    reset_bin(old);
    env.clear_log();
    fs::write(env.state("ssh-args"), "").unwrap();
    fs::write(&drops_file, "drop:20\nok\n").unwrap();
    let out = env.run(
        &["--yes", new],
        &[
            ("TMPDIR", tmp_dir.to_str().unwrap()),
            ("BOARD_UPLOAD_CHUNK_BYTES", "256"),
            ("BOARD_UPLOAD_RETRIES", "2"),
            ("BOARD_UPLOAD_RETRY_DELAY_SECS", "0"),
            ("STUB_BIN_PAD_LINES", "20"),
            ("STUB_NO_REMOTE_GZIP_HOST", "worker-host"),
            ("STUB_UPLOAD_DROPS", drops_file.to_str().unwrap()),
        ],
    );
    let (stdout, stderr) = text(&out);
    assert!(out.status.success(), "{stdout}\n{stderr}");
    assert!(
        env.read("ssh-args").contains("ssh-args -C "),
        "fallback without remote gzip should use ssh -C:\n{}",
        env.read("ssh-args")
    );
    assert!(
        stderr.contains("resuming"),
        "expected resume diagnostic during uncompressed ssh -C fallback:\n{stderr}"
    );
    let ver = Command::new(&vps_bin).arg("--version").output().unwrap();
    assert_eq!(
        String::from_utf8_lossy(&ver.stdout).trim(),
        format!("board 0.1.0 ({})", &new[..12])
    );

    // 4. Persistent failure beyond BOARD_UPLOAD_RETRIES fails loudly, removes staging and .part
    //    files, and leaves the old binary intact.
    reset_bin(old);
    env.clear_log();
    fs::write(&drops_file, "drop:10\ndrop:0\ndrop:0\ndrop:0\n").unwrap();
    let err = fails(env.run(
        &["--yes", new],
        &[
            ("TMPDIR", tmp_dir.to_str().unwrap()),
            ("BOARD_UPLOAD_CHUNK_BYTES", "64"),
            ("BOARD_UPLOAD_RETRIES", "2"),
            ("BOARD_UPLOAD_RETRY_DELAY_SECS", "0"),
            ("STUB_BIN_PAD_LINES", "40"),
            ("STUB_UPLOAD_DROPS", drops_file.to_str().unwrap()),
        ],
    ));
    assert!(
        err.contains("without progress")
            && err.contains("copying board binary to worker-host stopped"),
        "{err}"
    );
    let ver = Command::new(&vps_bin).arg("--version").output().unwrap();
    assert_eq!(
        String::from_utf8_lossy(&ver.stdout).trim(),
        format!("board 0.1.0 ({})", &old[..12]),
        "old binary must remain untouched when upload fails"
    );
    let leftovers: Vec<_> = fs::read_dir(&tmp_dir)
        .unwrap()
        .map(|e| e.unwrap().file_name().into_string().unwrap())
        .collect();
    assert!(
        leftovers.is_empty(),
        "failed upload must clean up remote staging and .part files: {leftovers:?}"
    );

    // 5. Env var validation for upload tuning knobs.
    let err = fails(env.run(&[new], &[("BOARD_UPLOAD_CHUNK_BYTES", "0")]));
    assert!(
        err.contains("BOARD_UPLOAD_CHUNK_BYTES must be a positive integer"),
        "{err}"
    );
    let err = fails(env.run(&[new], &[("BOARD_UPLOAD_RETRIES", "nope")]));
    assert!(
        err.contains("BOARD_UPLOAD_RETRIES must be a non-negative integer"),
        "{err}"
    );
    let err = fails(env.run(&[new], &[("BOARD_UPLOAD_RETRY_DELAY_SECS", "-1")]));
    assert!(
        err.contains("BOARD_UPLOAD_RETRY_DELAY_SECS must be a non-negative integer"),
        "{err}"
    );
}

#[test]
fn server_upgrade_includes_host_compose_overrides_when_present() {
    let env = Env::new();
    let (old, new) = (&env.main[0], &env.main[1]);
    let etc = env.root.join("etc");

    // 1. When the override directory does not exist, docker compose uses only deploy/compose.yaml.
    fs::write(env.state("mcp-running"), &old[..12]).unwrap();
    succeeds(env.run(&["--yes", new], &[]));
    let args = env.read("docker-compose-args");
    assert!(
        !args.is_empty()
            && args
                .lines()
                .all(|l| l.starts_with("compose -f deploy/compose.yaml ") && !l.contains("etc/")),
        "expected only deploy/compose.yaml when override dir is missing:\n{args}"
    );
    assert!(
        args.lines()
            .any(|l| l == "compose -f deploy/compose.yaml up -d --no-build board")
            && args.lines().any(|l| {
                l == "compose -f deploy/compose.yaml --profile mcp-http up -d --no-build board-mcp"
            }),
        "expected board and board-mcp up calls:\n{args}"
    );

    // 2. Non-matching files and directories in the override dir are ignored.
    fs::create_dir_all(&etc).unwrap();
    fs::write(etc.join("compose.yaml"), "services: {}\n").unwrap();
    fs::write(etc.join("compose.host.yaml.bak"), "services: {}\n").unwrap();
    fs::create_dir_all(etc.join("compose.dir.yaml")).unwrap();
    env.at(old);
    fs::write(env.state("mcp-running"), &old[..12]).unwrap();
    fs::write(env.state("docker-compose-args"), "").unwrap();
    succeeds(env.run(&["--yes", new], &[]));
    let args = env.read("docker-compose-args");
    assert!(
        !args.is_empty()
            && args
                .lines()
                .all(|l| l.starts_with("compose -f deploy/compose.yaml ") && !l.contains("etc/")),
        "expected non-matching files and dirs to be ignored:\n{args}"
    );

    // 3. With a single host override (compose.host.yaml) present, every compose call (including
    //    --build, backup, board, and board-mcp) passes -f <etc>/compose.host.yaml.
    let host_override = etc.join("compose.host.yaml");
    fs::write(
        &host_override,
        "services:\n  board:\n    cgroup_parent: board.slice\n",
    )
    .unwrap();
    env.at(old);
    fs::write(env.state("mcp-running"), &old[..12]).unwrap();
    fs::write(env.state("docker-compose-args"), "").unwrap();
    succeeds(env.run(&["--build", "--yes", new], &[]));
    let args = env.read("docker-compose-args");
    let expected_prefix = format!(
        "compose -f deploy/compose.yaml -f {} ",
        host_override.display()
    );
    assert!(
        !args.is_empty() && args.lines().all(|l| l.starts_with(&expected_prefix)),
        "expected compose.host.yaml on every compose call:\n{args}"
    );
    assert!(
        args.lines()
            .any(|l| l == format!("{expected_prefix}build board"))
            && args
                .lines()
                .any(|l| l == format!("{expected_prefix}up -d --no-build board"))
            && args.lines().any(|l| {
                l == format!("{expected_prefix}--profile mcp-http up -d --no-build board-mcp")
            }),
        "expected build, board up, and board-mcp up with compose.host.yaml:\n{args}"
    );

    // 4. With compose.override.yaml and multiple compose.*.yaml files present,
    //    compose.override.yaml comes first (before lexicographically earlier names like
    //    compose.alpha.yaml), followed by remaining compose.*.yaml files in sorted order
    //    without duplicating compose.override.yaml. A trailing slash on
    //    BOARD_COMPOSE_OVERRIDE_DIR is also normalized cleanly.
    let generic_override = etc.join("compose.override.yaml");
    let alpha_override = etc.join("compose.alpha.yaml");
    let zeta_override = etc.join("compose.zeta.yaml");
    fs::write(
        &generic_override,
        "services:\n  board:\n    mem_limit: 512m\n",
    )
    .unwrap();
    fs::write(
        &alpha_override,
        "services:\n  board:\n    pids_limit: 256\n",
    )
    .unwrap();
    fs::write(&zeta_override, "services:\n  board:\n    mem_limit: 384m\n").unwrap();
    env.at(old);
    fs::write(env.state("mcp-running"), &old[..12]).unwrap();
    fs::write(env.state("docker-compose-args"), "").unwrap();
    let etc_with_slash = format!("{}/", etc.display());
    succeeds(env.run(
        &["--yes", new],
        &[("BOARD_COMPOSE_OVERRIDE_DIR", etc_with_slash.as_str())],
    ));
    let args = env.read("docker-compose-args");
    let ordered_prefix = format!(
        "compose -f deploy/compose.yaml -f {} -f {} -f {} -f {} ",
        generic_override.display(),
        alpha_override.display(),
        host_override.display(),
        zeta_override.display(),
    );
    assert!(
        !args.is_empty()
            && args.lines().all(|l| l.starts_with(&ordered_prefix)
                && l.matches("compose.override.yaml").count() == 1),
        "expected compose.override.yaml then sorted compose.*.yaml without duplicates:\n{args}"
    );

    // 5. With only compose.override.yaml present, only that override is passed.
    fs::remove_file(&alpha_override).unwrap();
    fs::remove_file(&host_override).unwrap();
    fs::remove_file(&zeta_override).unwrap();
    env.at(old);
    fs::write(env.state("mcp-running"), &old[..12]).unwrap();
    fs::write(env.state("docker-compose-args"), "").unwrap();
    succeeds(env.run(&["--yes", new], &[]));
    let args = env.read("docker-compose-args");
    let generic_prefix = format!(
        "compose -f deploy/compose.yaml -f {} ",
        generic_override.display()
    );
    assert!(
        !args.is_empty()
            && args
                .lines()
                .all(|l| l.starts_with(&generic_prefix) && !l.contains("compose.host.yaml")),
        "expected only compose.override.yaml:\n{args}"
    );
}

#[test]
fn upgrade_drains_remote_board_watch_before_bootout_and_restart() {
    use std::os::unix::net::UnixListener;

    let env = Env::new();
    let (old, new) = (&env.main[0], &env.main[1]);
    let (o, n) = (&old[..12], &new[..12]);
    // Both devices already have `new` installed on disk, but `laptop` is still running `old`
    // with an active ACP run that finishes after 2 drain polls.
    env.at(new);

    let board_home = env.root.join("bh");
    let run_dir = board_home.join("run");
    fs::create_dir_all(&run_dir).unwrap();
    let _listener = UnixListener::bind(run_dir.join("hook.sock")).unwrap();
    let bh_str = board_home.display().to_string();

    // Create LaunchAgent plist so Darwin path executes `launchctl bootout` + `bootstrap`.
    let plist_dir = env.root.join("home/Library/LaunchAgents");
    fs::create_dir_all(&plist_dir).unwrap();
    fs::write(plist_dir.join("dev.agent-board.watch.plist"), "<plist/>").unwrap();
    fs::write(env.state("launchd-loaded-laptop"), "").unwrap();

    // Seed signed binary at `new` for macOS `device-status` / `device-upgrade`.
    for host in ["local", "laptop"] {
        let cargo_bin = env.root.join(format!("state/cargo-home-{host}/bin"));
        fs::create_dir_all(&cargo_bin).unwrap();
        common::script::write_script(
            &cargo_bin.join("board"),
            &format!("#!/bin/sh\n# sig=leaf\necho \"board 0.1.0 ({n})\"\n"),
        );
    }
    let local_cargo_bin = env.root.join("home/.cargo/bin");
    fs::create_dir_all(&local_cargo_bin).unwrap();
    common::script::write_script(
        &local_cargo_bin.join("board"),
        &format!("#!/bin/sh\n# sig=leaf\necho \"board 0.1.0 ({n})\"\n"),
    );

    // 1. macOS remote drain: `laptop` polls `/relay/drain` until `ready_to_restart: true`
    //    BEFORE `launchctl bootout` + `bootstrap`. `local` is already running `new` (skipped).
    fs::write(env.state("watch-running-local"), n).unwrap();
    fs::write(env.state("watch-running-laptop"), o).unwrap();
    fs::write(env.state("drain-polls-laptop"), "2").unwrap();
    env.clear_log();
    let out = env.run(
        &["--yes", new],
        &[
            ("STUB_OS", "Darwin"),
            ("BOARD_HOME", &bh_str),
            ("BOARD_WATCH_DRAIN_SECS", "240"),
            ("BOARD_WATCH_DRAIN_POLL_SECS", "0.02"),
        ],
    );
    let (_stdout, stderr) = text(&out);
    assert!(out.status.success(), "{stderr}");
    let log = env.read("log");
    let post_pos = log
        .find("laptop drain-post")
        .unwrap_or_else(|| panic!("expected laptop drain-post:\n{log}"));
    let poll2_pos = log
        .find("laptop drain-poll rem=2")
        .unwrap_or_else(|| panic!("expected first poll:\n{log}"));
    let poll1_pos = log
        .find("laptop drain-poll rem=1")
        .unwrap_or_else(|| panic!("expected second poll:\n{log}"));
    let bootout_pos = log
        .find("laptop bootout")
        .unwrap_or_else(|| panic!("expected laptop bootout after drain:\n{log}"));
    let bootstrap_pos = log
        .find("laptop bootstrap")
        .unwrap_or_else(|| panic!("expected laptop bootstrap after bootout:\n{log}"));
    assert!(
        post_pos < poll2_pos
            && poll2_pos < poll1_pos
            && poll1_pos < bootout_pos
            && bootout_pos < bootstrap_pos,
        "drain must complete before launchctl bootout + bootstrap:\n{log}"
    );
    assert!(
        stderr.contains("draining 1 active ACP run(s) on board watch before restart (limit 240s)")
            && stderr.contains("drained active ACP runs in 42s; restarting"),
        "{stderr}"
    );
    let drain_args = env.read("drain-args");
    assert!(
        drain_args.contains(&format!(
            "\"timeout_secs\":240,\"target_commit\":\"{n}\",\"reason\":\"upgrade\""
        )),
        "{drain_args}"
    );

    // 2. Bounded timeout: drain hits `timed_out: true`, logs warning, and still restarts.
    fs::write(env.state("launchd-loaded-laptop"), "").unwrap();
    fs::write(env.state("drain-polls-laptop"), "1").unwrap();
    fs::write(env.state("drain-timeout-laptop"), "1").unwrap();
    env.clear_log();
    let out = env.run(
        &["--yes", new],
        &[
            ("STUB_OS", "Darwin"),
            ("BOARD_HOME", &bh_str),
            ("BOARD_WATCH_DRAIN_POLL_SECS", "0.02"),
        ],
    );
    let (_stdout, stderr) = text(&out);
    assert!(out.status.success(), "{stderr}");
    let log = env.read("log");
    assert!(
        log.contains("laptop drain-post") && log.contains("laptop bootout"),
        "{log}"
    );
    assert!(
        stderr.contains("drain timed out after 300s (1 active ACP run(s) remaining); restarting"),
        "{stderr}"
    );
    fs::remove_file(env.state("drain-timeout-laptop")).unwrap();

    // 3. If remote `board watch` self-restarts to target commit while draining, skip bootout.
    fs::write(env.state("launchd-loaded-laptop"), "").unwrap();
    fs::write(env.state("watch-running-laptop"), o).unwrap();
    fs::write(env.state("drain-polls-laptop"), "1").unwrap();
    fs::write(env.state("drain-self-restart-laptop"), n).unwrap();
    env.clear_log();
    let out = env.run(
        &["--yes", new],
        &[
            ("STUB_OS", "Darwin"),
            ("BOARD_HOME", &bh_str),
            ("BOARD_WATCH_DRAIN_POLL_SECS", "0.02"),
        ],
    );
    let (_stdout, stderr) = text(&out);
    assert!(out.status.success(), "{stderr}");
    let log = env.read("log");
    assert!(
        log.contains("laptop drain-post") && !log.contains("laptop bootout"),
        "must skip bootout once board watch already self-restarted to target commit:\n{log}"
    );
    fs::remove_file(env.state("drain-self-restart-laptop")).unwrap();

    // 4. Older daemon rejecting `/relay/drain` (HTTP 400 / curl exit 22) falls back cleanly.
    fs::write(env.state("launchd-loaded-laptop"), "").unwrap();
    fs::write(env.state("watch-running-laptop"), o).unwrap();
    fs::write(env.state("drain-fail-laptop"), "1").unwrap();
    env.clear_log();
    let out = env.run(
        &["--yes", new],
        &[("STUB_OS", "Darwin"), ("BOARD_HOME", &bh_str)],
    );
    let (_stdout, stderr) = text(&out);
    assert!(out.status.success(), "{stderr}");
    assert!(
        env.read("log").contains("laptop bootout"),
        "{}",
        env.read("log")
    );
    fs::remove_file(env.state("drain-fail-laptop")).unwrap();

    // 5. `BOARD_WATCH_DRAIN_SECS=0` skips `/relay/drain` completely; Linux `device-restart-watch`
    //    with drain enabled drains before `systemctl --user restart`.
    let bin = env.root.join("state/board-img");
    common::script::write_script(&bin, &format!("#!/bin/sh\necho \"board 0.1.0 ({n})\"\n"));
    fs::write(
        env.root.join("hosts.conf"),
        format!(
            "server board-host clone={} db={} port=7377\n\
             device laptop install=image bin={}\n",
            env.root.join("server").display(),
            env.root.join("data/board.db").display(),
            bin.display(),
        ),
    )
    .unwrap();
    fs::write(env.state("watch-running-laptop"), o).unwrap();
    fs::write(env.state("drain-polls-laptop"), "1").unwrap();
    fs::write(env.state("drain-args"), "").unwrap();
    env.clear_log();
    succeeds(env.run(
        &["--yes", new],
        &[("BOARD_HOME", &bh_str), ("BOARD_WATCH_DRAIN_SECS", "0")],
    ));
    assert_eq!(
        env.read("drain-args"),
        "",
        "BOARD_WATCH_DRAIN_SECS=0 must skip /relay/drain"
    );
    assert!(
        env.read("log").contains("laptop restart"),
        "{}",
        env.read("log")
    );

    // Linux `device-restart-watch` drains before `systemctl --user restart`.
    fs::write(env.state("drain-polls-laptop"), "1").unwrap();
    env.clear_log();
    succeeds(env.run(
        &["--yes", new],
        &[
            ("BOARD_HOME", &bh_str),
            ("BOARD_WATCH_DRAIN_POLL_SECS", "0.02"),
        ],
    ));
    let log = env.read("log");
    let post_pos = log
        .find("laptop drain-post")
        .unwrap_or_else(|| panic!("expected drain-post on Linux:\n{log}"));
    let restart_pos = log
        .find("laptop restart")
        .unwrap_or_else(|| panic!("expected systemctl restart after drain:\n{log}"));
    assert!(post_pos < restart_pos, "{log}");

    // 6. Invalid `BOARD_WATCH_DRAIN_SECS` fails fast before any remote command.
    for bad in ["-1", "abc", "601"] {
        env.clear_log();
        let err = fails(env.run(&[new], &[("BOARD_WATCH_DRAIN_SECS", bad)]));
        assert!(
            err.contains("BOARD_WATCH_DRAIN_SECS must be an integer between 0 and 600 seconds"),
            "bad={bad}: {err}"
        );
        assert_eq!(env.read("log"), "", "invalid drain secs reached a host");
    }
}

#[test]
fn restart_watch_succeeds_after_bootstrap_contention_when_target_commit_is_live() {
    use std::os::unix::net::UnixListener;

    let env = Env::new();
    let (old, new) = (&env.main[0], &env.main[1]);
    let (o, n) = (&old[..12], &new[..12]);
    env.at(new);

    let board_home = env.root.join("bh");
    let run_dir = board_home.join("run");
    fs::create_dir_all(&run_dir).unwrap();
    let _listener = UnixListener::bind(run_dir.join("hook.sock")).unwrap();
    let bh_str = board_home.display().to_string();

    let plist_dir = env.root.join("home/Library/LaunchAgents");
    fs::create_dir_all(&plist_dir).unwrap();
    fs::write(plist_dir.join("dev.agent-board.watch.plist"), "<plist/>").unwrap();

    for host in ["local", "laptop"] {
        let cargo_bin = env.root.join(format!("state/cargo-home-{host}/bin"));
        fs::create_dir_all(&cargo_bin).unwrap();
        common::script::write_script(
            &cargo_bin.join("board"),
            &format!("#!/bin/sh\n# sig=leaf\necho \"board 0.1.0 ({n})\"\n"),
        );
    }
    let local_cargo_bin = env.root.join("home/.cargo/bin");
    fs::create_dir_all(&local_cargo_bin).unwrap();
    common::script::write_script(
        &local_cargo_bin.join("board"),
        &format!("#!/bin/sh\n# sig=leaf\necho \"board 0.1.0 ({n})\"\n"),
    );

    // 1. Immediate macOS bootstrap contention: detached self-restart wins `launchctl bootstrap`
    //    so `upgrade-steps.sh`'s bootstrap exits 5, while `watch_running_commit` already reports `n`.
    //    `restart_watch` succeeds on the first check without redundant retries.
    fs::write(env.state("launchd-loaded-laptop"), "").unwrap();
    fs::write(env.state("watch-running-local"), n).unwrap();
    fs::write(env.state("watch-running-laptop"), o).unwrap();
    fs::write(env.state("bootstrap-race-laptop"), n).unwrap();
    env.clear_log();
    let out = env.run(
        &["--yes", new],
        &[
            ("STUB_OS", "Darwin"),
            ("BOARD_HOME", &bh_str),
            ("BOARD_WATCH_DRAIN_SECS", "0"),
        ],
    );
    let (_stdout, stderr) = text(&out);
    assert!(out.status.success(), "{stderr}");
    assert!(
        stderr.contains(&format!(
            "already running {n} after launchctl bootstrap contention; continuing"
        )),
        "{stderr}"
    );
    let log = env.read("log");
    assert_eq!(
        log.matches("laptop bootstrap-contention").count(),
        1,
        "must stop retrying once watch_running_commit reports target commit:\n{log}"
    );
    fs::remove_file(env.state("bootstrap-race-laptop")).unwrap();

    // 2. Delayed startup after contention: attempt 1 fails while the new daemon has not yet bound
    //    `hook.sock`; on retry attempt 2, `watch_running_commit` reports `n` and succeeds.
    fs::write(env.state("launchd-loaded-laptop"), "").unwrap();
    fs::write(env.state("watch-running-laptop"), o).unwrap();
    fs::write(env.state("bootstrap-delayed-race-laptop"), n).unwrap();
    let _ = fs::remove_file(env.state("bootstrap-attempts-laptop"));
    env.clear_log();
    let out = env.run(
        &["--yes", new],
        &[
            ("STUB_OS", "Darwin"),
            ("BOARD_HOME", &bh_str),
            ("BOARD_WATCH_DRAIN_SECS", "0"),
        ],
    );
    let (_stdout, stderr) = text(&out);
    assert!(out.status.success(), "{stderr}");
    assert!(
        stderr.contains(&format!(
            "already running {n} after launchctl bootstrap contention; continuing"
        )),
        "{stderr}"
    );
    let log = env.read("log");
    assert_eq!(
        log.matches("laptop bootstrap-contention-").count(),
        2,
        "expected recovery on retry attempt 2:\n{log}"
    );
    fs::remove_file(env.state("bootstrap-delayed-race-laptop")).unwrap();

    // 3. Genuine bootstrap failure (daemon still on `old`, NOT `n`) must still fail the rollout.
    fs::write(env.state("launchd-loaded-laptop"), "").unwrap();
    fs::write(env.state("watch-running-laptop"), o).unwrap();
    env.clear_log();
    let err = fails(env.run(
        &["--yes", new],
        &[
            ("STUB_OS", "Darwin"),
            ("BOARD_HOME", &bh_str),
            ("BOARD_WATCH_DRAIN_SECS", "0"),
            ("STUB_FAIL_RESTART", "1"),
        ],
    ));
    assert!(err.contains("board watch did not restart"), "{err}");

    // 4. Linux `systemctl --user restart` contention: if target commit is live on `hook.sock`,
    //    succeeds; if still on `old`, fails.
    let bin = env.root.join("state/board-img-race");
    common::script::write_script(&bin, &format!("#!/bin/sh\necho \"board 0.1.0 ({n})\"\n"));
    fs::write(
        env.root.join("hosts.conf"),
        format!(
            "server board-host clone={} db={} port=7377\n\
             device laptop install=image bin={}\n",
            env.root.join("server").display(),
            env.root.join("data/board.db").display(),
            bin.display(),
        ),
    )
    .unwrap();
    fs::write(env.state("watch-running-laptop"), o).unwrap();
    fs::write(env.state("systemctl-race-laptop"), n).unwrap();
    env.clear_log();
    let out = env.run(
        &["--yes", new],
        &[("BOARD_HOME", &bh_str), ("BOARD_WATCH_DRAIN_SECS", "0")],
    );
    let (_stdout, stderr) = text(&out);
    assert!(out.status.success(), "{stderr}");
    assert!(
        stderr.contains(&format!(
            "already running {n} after restart contention; continuing"
        )),
        "{stderr}"
    );
    fs::remove_file(env.state("systemctl-race-laptop")).unwrap();

    fs::write(env.state("watch-running-laptop"), o).unwrap();
    let err = fails(env.run(
        &["--yes", new],
        &[
            ("BOARD_HOME", &bh_str),
            ("BOARD_WATCH_DRAIN_SECS", "0"),
            ("STUB_FAIL_RESTART", "1"),
        ],
    ));
    assert!(err.contains("board watch did not restart"), "{err}");
}

#[test]
fn main_rev_shows_pending_commits_and_ci_dispatches_before_locking() {
    let env = Env::new();
    let work = env.root.join("work");
    fs::write(work.join("file"), "2").unwrap();
    git(&work, &["add", "file"]);
    git(&work, &["commit", "-q", "-m", "c2"]);
    let tip = git(&work, &["rev-parse", "HEAD"]);
    git(&work, &["push", "-q", "origin", "main"]);
    let (old, mid, tip) = (&env.main[0], &env.main[1], &tip);
    env.at(old);

    // 1. Dry-run `main` resolves origin/main tip and prints pending commits without changing anything.
    let plan = succeeds(env.run(&["main"], &[]));
    assert!(
        plan.contains(&format!("upgrade to {} (main, {tip})", &tip[..12]))
            && plan.contains("pending commits (2):")
            && plan.contains("plan only: nothing changed"),
        "expected main tip and pending commits in plan:\n{plan}"
    );
    assert_eq!(env.server_head(), *old);

    // 2. Flag validation: --ci rejects --build and --rollback.
    let err = fails(env.run(&["--ci", "--build", "--yes", "main"], &[]));
    assert!(
        err.contains("--ci and --build cannot be used together"),
        "{err}"
    );
    let err = fails(env.run(&["--ci", "--rollback", "--yes", "main"], &[]));
    assert!(
        err.contains("--ci and --rollback cannot be used together"),
        "{err}"
    );

    // 3. With --ci when no attested image exists yet, upgrade.sh dispatches ci.yml on main,
    //    waits across polling ticks, verifies provenance, and upgrades to tip AFTER CI passes.
    env.clear_log();
    let out = succeeds(env.run(
        &["--yes", "--ci", "main"],
        &[
            ("BOARD_CI_POLL_SECS", "0"),
            ("STUB_GH_VERIFY_ONLY_AFTER_CI", "1"),
            ("STUB_CI_RUN_SHA", tip),
            ("STUB_CI_POLLS", "2"),
        ],
    ));
    assert!(
        out.contains("ci: dispatching ci.yml on main")
            && out.contains("ci: workflow run 101 succeeded")
            && out.contains(&format!("done: the server runs {}", &tip[..12])),
        "unexpected --ci output:\n{out}"
    );
    let log = env.read("log");
    let dispatch_pos = log
        .find("gh workflow run")
        .expect("expected gh workflow run in log");
    let lock_pos = log
        .find("board-host server-lock")
        .expect("expected server-lock in log");
    assert!(
        dispatch_pos < lock_pos,
        "CI dispatch must run before taking server lock:\n{log}"
    );
    assert_eq!(env.server_head(), *tip);

    // 4. When an attested image already exists for target commit, --ci skips dispatch
    //    and reuses the cached provenance digest without calling attestation verify twice.
    env.at(old);
    let _ = fs::remove_file(env.state("ci-dispatched"));
    let _ = fs::remove_file(env.state("ci-polls"));
    env.clear_log();
    let out = succeeds(env.run(
        &["--yes", "--ci", "main"],
        &[("BOARD_CI_POLL_SECS", "0"), ("STUB_CI_RUN_SHA", tip)],
    ));
    let log = env.read("log");
    assert!(
        out.contains("attested image already exists")
            && !log.contains("workflow run")
            && log.matches("gh attestation verify").count() == 1,
        "expected --ci to skip dispatch and verify provenance once:\n{out}\n{log}"
    );

    // 5. When CI fails, --ci aborts before locking or touching any host.
    env.at(old);
    let _ = fs::remove_file(env.state("ci-dispatched"));
    let _ = fs::remove_file(env.state("ci-polls"));
    env.clear_log();
    let err = fails(env.run(
        &["--yes", "--ci", "main"],
        &[
            ("BOARD_CI_POLL_SECS", "0"),
            ("STUB_GH_VERIFY_ONLY_AFTER_CI", "1"),
            ("STUB_CI_RUN_SHA", tip),
            ("STUB_CI_CONCLUSION", "failure"),
        ],
    ));
    assert!(err.contains("finished with conclusion 'failure'"), "{err}");
    assert!(
        !env.read("log").contains("server-lock"),
        "failed CI must not take server lock:\n{}",
        env.read("log")
    );
    assert_eq!(env.server_head(), *old);

    // 6. Pinned older SHA without --at-least refuses when no image exists and main moved ahead;
    //    with --at-least, --ci dispatches on main and upgrades to the newer built tip.
    env.at(old);
    let _ = fs::remove_file(env.state("ci-dispatched"));
    let _ = fs::remove_file(env.state("ci-polls"));
    let err = fails(env.run(
        &["--yes", "--ci", mid],
        &[
            ("BOARD_CI_POLL_SECS", "0"),
            ("STUB_GH_VERIFY_ONLY_AFTER_CI", "1"),
            ("STUB_CI_RUN_SHA", tip),
        ],
    ));
    assert!(
        err.contains("runs ci.yml on main HEAD") && err.contains("--at-least"),
        "{err}"
    );

    let _ = fs::remove_file(env.state("ci-dispatched"));
    let _ = fs::remove_file(env.state("ci-polls"));
    let out = succeeds(env.run(
        &["--yes", "--ci", "--at-least", mid],
        &[
            ("BOARD_CI_POLL_SECS", "0"),
            ("STUB_GH_VERIFY_ONLY_AFTER_CI", "1"),
            ("STUB_CI_RUN_SHA", tip),
        ],
    ));
    assert!(
        out.contains(&format!("built newer main commit {}", &tip[..12]))
            && out.contains(&format!("done: the server runs {}", &tip[..12])),
        "expected --at-least --ci to advance to built main tip:\n{out}"
    );
    assert_eq!(env.server_head(), *tip);

    // 7. --help prints the full header comment (including the final line).
    let help = fails(env.run(&["--help"], &[]));
    assert!(
        help.contains("--ci") && help.contains("instead of cargo install."),
        "truncated --help output:\n{help}"
    );

    // 8. --ci --at-least must NOT skip CI when server clone is ahead on main but its running
    //    container is still on an older commit.
    env.at(old);
    git(
        &env.root.join("server"),
        &["checkout", "-q", "--detach", tip],
    );
    let _ = fs::remove_file(env.state("ci-dispatched"));
    let _ = fs::remove_file(env.state("ci-polls"));
    env.clear_log();
    let out = succeeds(env.run(
        &["--yes", "--ci", "--at-least", mid],
        &[
            ("BOARD_CI_POLL_SECS", "0"),
            ("STUB_GH_VERIFY_ONLY_AFTER_CI", "1"),
            ("STUB_CI_RUN_SHA", tip),
        ],
    ));
    assert!(
        env.read("log").contains("gh workflow run")
            && out.contains(&format!("done: the server runs {}", &tip[..12])),
        "stale running container on ahead clone must still dispatch CI:\n{out}\n{}",
        env.read("log")
    );

    // 9. --ci must NOT skip CI when server already runs target sha if a remote install=image
    //    pull=yes device still needs the attested GHCR image.
    let vps_bin = env.root.join("state/board-worker-host-ci");
    common::script::write_script(
        &vps_bin,
        &format!("#!/bin/sh\necho \"board 0.1.0 ({})\"\n", &old[..12]),
    );
    let conf = env.root.join("hosts.conf");
    fs::write(
        &conf,
        format!(
            "server board-host clone={} db={} port=7377\n\
             device local\n\
             device worker-host watch=no install=image pull=yes bin={}\n",
            env.root.join("server").display(),
            env.root.join("data/board.db").display(),
            vps_bin.display(),
        ),
    )
    .unwrap();
    env.at(tip);
    let _ = fs::remove_file(env.state("ci-dispatched"));
    let _ = fs::remove_file(env.state("ci-polls"));
    env.clear_log();
    let out = succeeds(env.run(
        &["--yes", "--ci", tip],
        &[
            ("BOARD_CI_POLL_SECS", "0"),
            ("STUB_GH_VERIFY_ONLY_AFTER_CI", "1"),
            ("STUB_CI_RUN_SHA", tip),
            ("STUB_DOCKER_HOSTS", "worker-host"),
        ],
    ));
    assert!(
        env.read("log").contains("gh workflow run")
            && env.read("log").contains("worker-host pull "),
        "remote install=image pull=yes must trigger --ci even when server already runs tip:\n{out}\n{}",
        env.read("log")
    );
}

#[test]
fn ci_polling_tolerates_transient_gh_api_errors_and_respects_caps() {
    let env = Env::new();
    let (old, tip) = (&env.main[0], &env.main[1]);
    env.at(old);

    let reset_ci_state = || {
        let _ = fs::remove_file(env.state("ci-dispatched"));
        let _ = fs::remove_file(env.state("ci-discovery-polls"));
        let _ = fs::remove_file(env.state("ci-polls"));
        env.clear_log();
    };

    // 1. Transient gh api failures during both run-discovery and run-status polling log warnings
    //    and recover; a successful status poll resets the consecutive-error counter so subsequent
    //    short failures still recover.
    reset_ci_state();
    let out = env.run(
        &["--yes", "--ci", "main"],
        &[
            ("BOARD_CI_POLL_SECS", "0"),
            ("BOARD_CI_POLL_MAX_ERRORS", "3"),
            ("STUB_GH_VERIFY_ONLY_AFTER_CI", "1"),
            ("STUB_CI_RUN_SHA", tip),
            ("STUB_CI_DISCOVERY_FAIL_POLLS", "1 2"),
            ("STUB_CI_STATUS_FAIL_POLLS", "1 2 4 5"),
            ("STUB_CI_POLLS", "6"),
        ],
    );
    let (stdout, stderr) = text(&out);
    assert!(out.status.success(), "{stdout}\n{stderr}");
    assert!(
        stdout.contains("ci: workflow run 101 succeeded")
            && stdout.contains(&format!("done: the server runs {}", &tip[..12])),
        "expected CI recovery and upgrade:\n{stdout}\n{stderr}"
    );
    assert!(
        stderr.contains("TLS handshake timeout")
            && stderr.contains(
                "ci: warning: transient gh api error polling ci.yml workflow runs on syz51/agent-board (1/3); retrying"
            )
            && stderr.contains(
                "ci: warning: transient gh api error polling ci.yml workflow runs on syz51/agent-board (2/3); retrying"
            )
            && stderr
                .matches(
                    "ci: warning: transient gh api error reading status of workflow run 101 (1/3); retrying",
                )
                .count()
                == 2
            && stderr
                .matches(
                    "ci: warning: transient gh api error reading status of workflow run 101 (2/3); retrying",
                )
                .count()
                == 2,
        "expected transient warning logs with consecutive-error reset:\n{stderr}"
    );
    assert_eq!(env.read("ci-discovery-polls").trim(), "3");
    assert_eq!(env.read("ci-polls").trim(), "6");
    assert_eq!(env.server_head(), *tip);

    // 2. Persistent gh api failure during run-discovery aborts at the consecutive-error cap
    //    before locking or modifying any host.
    env.at(old);
    reset_ci_state();
    let err = fails(env.run(
        &["--yes", "--ci", "main"],
        &[
            ("BOARD_CI_POLL_SECS", "0"),
            ("BOARD_CI_POLL_MAX_ERRORS", "3"),
            ("STUB_GH_VERIFY_ONLY_AFTER_CI", "1"),
            ("STUB_CI_RUN_SHA", tip),
            ("STUB_CI_DISCOVERY_FAIL_POLLS", "all"),
        ],
    ));
    assert!(
        err.contains(
            "could not poll ci.yml workflow runs on syz51/agent-board after 3 consecutive errors; nothing was changed"
        ) && err.contains("(1/3); retrying")
            && err.contains("(2/3); retrying")
            && !err.contains("(3/3); retrying"),
        "unexpected discovery error-cap stderr:\n{err}"
    );
    assert_eq!(env.read("ci-discovery-polls").trim(), "3");
    assert!(!env.read("log").contains("server-lock"));
    assert_eq!(env.server_head(), *old);

    // 3. Persistent gh api failure during run-status polling aborts at the consecutive-error cap
    //    before locking or modifying any host.
    reset_ci_state();
    let err = fails(env.run(
        &["--yes", "--ci", "main"],
        &[
            ("BOARD_CI_POLL_SECS", "0"),
            ("BOARD_CI_POLL_MAX_ERRORS", "3"),
            ("STUB_GH_VERIFY_ONLY_AFTER_CI", "1"),
            ("STUB_CI_RUN_SHA", tip),
            ("STUB_CI_STATUS_FAIL_POLLS", "all"),
        ],
    ));
    assert!(
        err.contains(
            "could not read status of workflow run 101 after 3 consecutive errors; nothing was changed"
        ) && err.contains("(1/3); retrying")
            && err.contains("(2/3); retrying")
            && !err.contains("(3/3); retrying"),
        "unexpected status error-cap stderr:\n{err}"
    );
    assert_eq!(env.read("ci-polls").trim(), "3");
    assert!(!env.read("log").contains("server-lock"));
    assert_eq!(env.server_head(), *old);

    // 4. Discovery and status polling abort on deadline even below the consecutive-error cap,
    //    without printing a misleading retry warning.
    reset_ci_state();
    let err = fails(env.run(
        &["--yes", "--ci", "main"],
        &[
            ("BOARD_CI_POLL_SECS", "0"),
            ("BOARD_CI_DISCOVERY_TIMEOUT_SECS", "0"),
            ("BOARD_CI_POLL_MAX_ERRORS", "5"),
            ("STUB_GH_VERIFY_ONLY_AFTER_CI", "1"),
            ("STUB_CI_RUN_SHA", tip),
            ("STUB_CI_DISCOVERY_FAIL_POLLS", "all"),
        ],
    ));
    assert!(
        err.contains(
            "timed out waiting for dispatched ci.yml run on main to appear (last poll failed); nothing was changed"
        ) && !err.contains("; retrying"),
        "unexpected discovery deadline stderr:\n{err}"
    );
    assert_eq!(env.read("ci-discovery-polls").trim(), "1");

    reset_ci_state();
    let err = fails(env.run(
        &["--yes", "--ci", "main"],
        &[
            ("BOARD_CI_POLL_SECS", "0"),
            ("BOARD_CI_TIMEOUT_SECS", "0"),
            ("BOARD_CI_POLL_MAX_ERRORS", "5"),
            ("STUB_GH_VERIFY_ONLY_AFTER_CI", "1"),
            ("STUB_CI_RUN_SHA", tip),
            ("STUB_CI_STATUS_FAIL_POLLS", "all"),
        ],
    ));
    assert!(
        err.contains(
            "timed out waiting for CI workflow run 101 (last status: unknown; last poll failed); nothing was changed"
        ) && !err.contains("; retrying"),
        "unexpected status deadline stderr:\n{err}"
    );
    assert_eq!(env.read("ci-polls").trim(), "1");

    // 5. BOARD_CI_POLL_MAX_ERRORS rejects zero and non-integers.
    for bad in ["0", "-1", "abc"] {
        let err = fails(env.run(&["main"], &[("BOARD_CI_POLL_MAX_ERRORS", bad)]));
        assert!(
            err.contains("BOARD_CI_POLL_MAX_ERRORS must be a positive integer"),
            "{bad}: {err}"
        );
    }
}

#[test]
fn install_staged_bin_sudo_path_uses_wheel_and_signs_writable_copy_on_darwin() {
    use std::os::unix::fs::PermissionsExt;

    let env = Env::new();
    let short = &env.main[1][..12];
    let steps = env.root.join("work/deploy/upgrade-steps.sh");

    // Stub `sudo` that records invocations, inspects whether the install source is already
    // leaf-signed, and temporarily makes the target directory writable to simulate root.
    common::script::write_script(
        &env.root.join("bin/sudo"),
        r#"#!/bin/sh
set -eu
echo "sudo $*" >> "$STATE/log"
[ "${1:-}" = "-n" ] && shift
case "${1:-}" in
install)
    [ -z "${STUB_FAIL_SUDO_INSTALL:-}" ] || { echo "sudo: install failed" >&2; exit 1; }
    shift
    while [ $# -gt 2 ]; do
        shift
    done
    src=$1
    dst=$2
    if grep -q '^# sig=leaf$' "$src" 2>/dev/null; then
        echo "sudo-install-src-signed=yes $src" >> "$STATE/log"
    else
        echo "sudo-install-src-signed=no $src" >> "$STATE/log"
    fi
    d=$(dirname "$dst")
    mkdir -p "$d"
    chmod 0755 "$d"
    cp "$src" "$dst"
    chmod 0755 "$dst"
    chmod 0555 "$d"
    ;;
mv)
    shift
    [ "${1:-}" = "-f" ] && shift
    src=$1
    dst=$2
    d=$(dirname "$dst")
    chmod 0755 "$d"
    mv -f "$src" "$dst"
    chmod 0555 "$d"
    ;;
rm)
    shift
    [ "${1:-}" = "-f" ] && shift
    target=$1
    d=$(dirname "$target")
    if [ -d "$d" ]; then
        chmod 0755 "$d"
        rm -f "$target"
        chmod 0555 "$d"
    fi
    ;;
*)
    echo "unexpected sudo $*" >&2
    exit 9
    ;;
esac
"#,
    );

    let run_step =
        |os: &str, staged: &Path, bin: &Path, tmp_dir: &Path, extra: &[(&str, &str)]| -> Output {
            let path = format!(
                "{}:{}",
                env.root.join("bin").display(),
                std::env::var("PATH").unwrap()
            );
            let mut cmd = Command::new("sh");
            cmd.arg(&steps)
                .args([
                    "device-install-bin",
                    staged.to_str().unwrap(),
                    bin.to_str().unwrap(),
                    short,
                    "no",
                ])
                .env("PATH", path)
                .env("HOME", env.root.join("home"))
                .env("STATE", env.root.join("state"))
                .env("TMPDIR", tmp_dir)
                .env("STUB_OS", os)
                .env_remove("STUB_FAIL_SIGN")
                .env_remove("STUB_FAIL_SUDO_INSTALL");
            for (k, v) in extra {
                cmd.env(k, v);
            }
            cmd.output().unwrap()
        };

    let make_ro_dir = |name: &str| -> PathBuf {
        let dir = env.root.join(name);
        fs::create_dir_all(&dir).unwrap();
        fs::set_permissions(&dir, fs::Permissions::from_mode(0o555)).unwrap();
        // If tests run as root, `[ -w dir ]` is still true on 0555; removing the dir forces the
        // non-writable `else` branch so sudo execution is still exercised.
        let is_writable = Command::new("sh")
            .args(["-c", "[ -w \"$1\" ]", "_", dir.to_str().unwrap()])
            .status()
            .unwrap()
            .success();
        if is_writable {
            fs::set_permissions(&dir, fs::Permissions::from_mode(0o755)).unwrap();
            fs::remove_dir(&dir).unwrap();
        }
        dir
    };

    let make_ro_staged = |name: &str| -> PathBuf {
        let path = env.root.join(name);
        fs::write(
            &path,
            format!("#!/bin/sh\necho \"board 0.1.0 ({short})\"\n"),
        )
        .unwrap();
        fs::set_permissions(&path, fs::Permissions::from_mode(0o444)).unwrap();
        path
    };

    let sign_leftovers = |dir: &Path| -> Vec<String> {
        fs::read_dir(dir)
            .unwrap()
            .map(|e| e.unwrap().file_name().into_string().unwrap())
            .filter(|n| n.starts_with("agent-board-sign."))
            .collect()
    };

    // 1. Darwin non-writable directory: copies read-only $staged to a writable temp file,
    //    signs it with sign_binary before `sudo -n install -g wheel`, installs signed binary,
    //    and cleans up the temp copy.
    let tmp_darwin = env.root.join("tmp-darwin");
    fs::create_dir_all(&tmp_darwin).unwrap();
    let ro_darwin = make_ro_dir("ro-darwin");
    let dst_darwin = ro_darwin.join("board");
    let staged_darwin = make_ro_staged("staged-darwin");
    env.clear_log();
    let out = run_step("Darwin", &staged_darwin, &dst_darwin, &tmp_darwin, &[]);
    let (stdout, stderr) = text(&out);
    assert!(out.status.success(), "{stdout}\n{stderr}");
    assert_eq!(stdout.trim(), short);

    let log = env.read("log");
    let sign_pos = log
        .find("local sign 0123ABCD dev.agent-board.board ")
        .unwrap_or_else(|| panic!("expected codesign in log:\n{log}"));
    let install_pos = log
        .find("sudo -n install -m 0755 -o root -g wheel ")
        .unwrap_or_else(|| panic!("expected sudo install -g wheel in log:\n{log}"));
    assert!(
        sign_pos < install_pos,
        "codesign must run before sudo install:\n{log}"
    );
    assert!(
        !log.contains("-g root"),
        "Darwin sudo install must not pass -g root:\n{log}"
    );
    assert!(
        log.contains("sudo-install-src-signed=yes "),
        "file passed to sudo install must already carry leaf signature:\n{log}"
    );
    assert!(
        !log.contains(&format!(
            "sign 0123ABCD dev.agent-board.board {}",
            staged_darwin.display()
        )),
        "sign_binary must sign a writable copy, not $staged directly:\n{log}"
    );
    let installed_body = fs::read_to_string(&dst_darwin).unwrap();
    assert!(
        installed_body.contains("# sig=leaf"),
        "installed binary must be leaf-signed:\n{installed_body}"
    );
    assert!(
        env.root
            .join("home/Library/Application Support/agent-board/signing/password")
            .is_file(),
        "signing password must be stored in signing dir, not target dir"
    );
    assert!(
        !ro_darwin.join("password").exists(),
        "install_staged_bin must not clobber signing dir with target dir"
    );
    assert!(
        sign_leftovers(&tmp_darwin).is_empty(),
        "temporary signed copy must be cleaned up: {:?}",
        sign_leftovers(&tmp_darwin)
    );

    // 2. Darwin sudo path when sign_binary fails: warns and still installs with -g wheel,
    //    cleaning up the temporary copy.
    let ro_warn = make_ro_dir("ro-darwin-warn");
    let dst_warn = ro_warn.join("board");
    let staged_warn = make_ro_staged("staged-darwin-warn");
    env.clear_log();
    let out = run_step(
        "Darwin",
        &staged_warn,
        &dst_warn,
        &tmp_darwin,
        &[("STUB_FAIL_SIGN", "1")],
    );
    let (stdout, stderr) = text(&out);
    assert!(out.status.success(), "{stdout}\n{stderr}");
    assert!(
        stderr.contains("could not sign board with a lasting identity"),
        "{stderr}"
    );
    assert!(
        env.read("log")
            .contains("sudo -n install -m 0755 -o root -g wheel "),
        "{}",
        env.read("log")
    );
    assert!(
        sign_leftovers(&tmp_darwin).is_empty(),
        "temporary copy must be cleaned up after signing warning: {:?}",
        sign_leftovers(&tmp_darwin)
    );

    // 3. Darwin sudo path when `sudo -n install` fails: reports failure and cleans up temp copy.
    let ro_fail = make_ro_dir("ro-darwin-fail");
    let dst_fail = ro_fail.join("board");
    let staged_fail = make_ro_staged("staged-darwin-fail");
    env.clear_log();
    let err = fails(run_step(
        "Darwin",
        &staged_fail,
        &dst_fail,
        &tmp_darwin,
        &[("STUB_FAIL_SUDO_INSTALL", "1")],
    ));
    assert!(err.contains("could not stage"), "{err}");
    assert!(
        sign_leftovers(&tmp_darwin).is_empty(),
        "temporary signed copy must be cleaned up on sudo install failure: {:?}",
        sign_leftovers(&tmp_darwin)
    );

    // 4. Linux non-writable directory: keeps `-g root` and skips macOS signing.
    let tmp_linux = env.root.join("tmp-linux");
    fs::create_dir_all(&tmp_linux).unwrap();
    let ro_linux = make_ro_dir("ro-linux");
    let dst_linux = ro_linux.join("board");
    let staged_linux = make_ro_staged("staged-linux");
    env.clear_log();
    let out = run_step("Linux", &staged_linux, &dst_linux, &tmp_linux, &[]);
    let (stdout, stderr) = text(&out);
    assert!(out.status.success(), "{stdout}\n{stderr}");
    assert_eq!(stdout.trim(), short);
    let log = env.read("log");
    assert!(
        log.contains("sudo -n install -m 0755 -o root -g root ")
            && !log.contains("-g wheel")
            && !log.contains(" sign "),
        "Linux sudo install must use -g root and skip codesign:\n{log}"
    );

    // 5. Darwin writable directory: signs in target dir without clobbering signing `$dir`.
    let rw_darwin = env.root.join("rw-darwin");
    fs::create_dir_all(&rw_darwin).unwrap();
    let dst_rw = rw_darwin.join("board");
    let staged_rw = make_ro_staged("staged-rw-darwin");
    env.clear_log();
    let out = run_step("Darwin", &staged_rw, &dst_rw, &tmp_darwin, &[]);
    let (stdout, stderr) = text(&out);
    assert!(out.status.success(), "{stdout}\n{stderr}");
    assert_eq!(stdout.trim(), short);
    assert!(
        fs::read_to_string(&dst_rw).unwrap().contains("# sig=leaf"),
        "writable Darwin install must produce leaf-signed binary"
    );
    assert!(
        !rw_darwin.join("password").exists(),
        "writable Darwin install must not write signing password into target dir"
    );

    // Restore write permissions so TempDir cleanup always succeeds.
    for dir in [&ro_darwin, &ro_warn, &ro_fail, &ro_linux] {
        if dir.exists() {
            let _ = fs::set_permissions(dir, fs::Permissions::from_mode(0o755));
        }
    }
}
