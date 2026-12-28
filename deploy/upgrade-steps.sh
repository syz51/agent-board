#!/bin/sh
# The steps deploy/upgrade.sh runs on each host, piped to `sh -s -- STEP ARGS...` locally
# or over ssh. upgrade.sh validates every argument before it sends them.
set -eu
PATH="$HOME/.cargo/bin:$PATH"
export PATH
fail() {
    printf 'upgrade: %s\n' "$*" >&2
    exit 1
}
# The commit board was installed from with `cargo install --git`, or nothing.
installed() {
    command -v cargo >/dev/null ||
        fail "cargo is not on PATH or in ~/.cargo/bin: install Rust with rustup first"
    list=$(cargo install --list) || fail "cargo install --list failed: see above"
    printf '%s\n' "$list" |
        sed -n 's/^board v[^ ]* (.*[?&]rev=\([0-9a-f]\{40\}\)#.*$/\1/p' | head -n 1
}
# The commit reported by a prebuilt board binary (`board 0.1.0 (<commit>)`), or nothing.
installed_bin() {
    [ -x "$1" ] || return 0
    "$1" --version 2>/dev/null | sed -n 's/^board [^ ]* (\([0-9a-f]\{7,40\}\)).*$/\1/p' | head -n 1
}
# Where `cargo install` puts board, unless cargo's own install.root setting moves it.
cargo_bin() {
    printf '%s/bin/board\n' "${CARGO_INSTALL_ROOT:-${CARGO_HOME:-$HOME/.cargo}}"
}
# The installed commit for a cargo-managed device: on macOS, prefer the binary's own
# `--version` commit (since macOS stages `cargo install --root` in a temp dir so live
# `$bin` is never replaced with an ad-hoc-signed binary), falling back to `cargo install --list`.
installed_device() {
    if [ "$(uname -s)" = Darwin ]; then
        command -v cargo >/dev/null ||
            fail "cargo is not on PATH or in ~/.cargo/bin: install Rust with rustup first"
        rev=$(installed_bin "$(cargo_bin)")
        if [ -n "$rev" ]; then
            printf '%s\n' "$rev"
            return 0
        fi
    fi
    installed
}
# The 12-char commit the running `board watch` daemon reports on its hook relay socket,
# or nothing when the daemon is not running or does not answer.
watch_running_commit() {
    sock="${BOARD_HOME:-$HOME/.local/share/agent-board}/run/hook.sock"
    [ -S "$sock" ] || return 0
    command -v curl >/dev/null || return 0
    curl --unix-socket "$sock" -fsS --max-time 2 http://localhost/relay 2>/dev/null |
        sed -n 's/.*"commit":"\([0-9a-f]\{12\}\)".*/\1/p' | head -n 1 || true
}
# The /healthz body, or nothing while the server does not answer.
health() {
    curl -fsS --max-time 3 "http://127.0.0.1:$1/healthz" 2>/dev/null || true
}
compose() (
    # Include host-specific Compose override(s) under /etc/agent-board without
    # dirtying the server clone (for example cgroup_parent, mem_limit, and pids_limit).
    override_dir=${BOARD_COMPOSE_OVERRIDE_DIR:-/etc/agent-board}
    override_dir=${override_dir%/}
    argc=$#
    set -- "$@" -f deploy/compose.yaml
    if [ -f "$override_dir/compose.override.yaml" ]; then
        set -- "$@" -f "$override_dir/compose.override.yaml"
    fi
    for f in "$override_dir"/compose.*.yaml; do
        [ -f "$f" ] || continue
        case "$f" in
        */compose.override.yaml) continue ;;
        esac
        set -- "$@" -f "$f"
    done
    while [ "$argc" -gt 0 ]; do
        set -- "$@" "$1"
        shift
        argc=$((argc - 1))
    done
    exec docker compose "$@"
)
# Signs a staged board binary on a fresh temp inode with this Mac's own code-signing
# identity, made on first use, so macOS privacy grants survive upgrades and live `$bin`
# is never modified in place (modifying a signed Mach-O in place on Apple Silicon
# invalidates the kernel AMFI/CS vnode cache, and signing after installing leaves an
# ad-hoc race window). The key is in its own keychain, unlocked with a random password in
# a 0600 file beside it, and locked again however signing ends: a subshell, so its trap
# does that. Each failure says what failed. A new keychain and its password are made under
# the `making` names and moved into place only when complete, so a run cut short leaves no
# keychain that cannot sign.
dir="$HOME/Library/Application Support/agent-board/signing"
keychain="$dir/signing.keychain-db"
making="$dir/making.keychain-db"
name="agent-board code signing"
# True when $1 is already validly signed with this Mac's lasting leaf identity
# (not an ad-hoc signature). Avoids unnecessary re-signing on no-op reruns, which
# would change Signed Time and cdhash.
board_has_leaf_signature() {
    [ -x "$1" ] || return 1
    req=$(codesign -d -r- "$1" 2>&1) || return 1
    case "$req" in
    *'identifier "dev.agent-board.board"'*'certificate leaf'*)
        codesign --verify --strict "$1" >/dev/null 2>&1
        ;;
    *) return 1 ;;
    esac
}
sign_binary() (
    target=$1
    [ -f "$target" ] || {
        echo "upgrade: staged binary $target is missing"
        return 1
    }
    (umask 077 && mkdir -p "$dir") || return 1
    trap '[ ! -f "$keychain" ] || security lock-keychain "$keychain" ||
        echo "upgrade: could not lock $keychain again"' EXIT
    trap 'exit 1' HUP INT TERM
    # What a run killed while it made the identity left.
    forget_making
    # Made again only when a run cut short left it without its keychain or certificate. A
    # keychain that holds the certificate is never replaced, even without its password: a
    # new key would lose every privacy grant made for the old one. The search needs no
    # unlocking, so it comes before the password is needed.
    remake=yes
    if [ -f "$keychain" ]; then
        # 44 is errSecItemNotFound; any other failure says nothing of the certificate.
        found=0
        err=$(security find-certificate -c "$name" "$keychain" 2>&1 >/dev/null) || found=$?
        case $found in
        0) remake=no ;;
        44) ;;
        *)
            echo "$err"
            echo "upgrade: security could not search $keychain for the certificate"
            return 1
            ;;
        esac
    fi
    if [ "$remake" = no ]; then
        [ -s "$dir/password" ] || {
            echo "upgrade: $keychain holds the certificate, but its password file $dir/password is gone." \
                "Restore that file, or remove the keychain to make a new identity, for which macOS asks for folder access again"
            return 1
        }
    else
        echo "upgrade: making the code-signing identity in $dir"
        forget_signing_identity
        make_signing_identity || {
            forget_signing_identity
            return 1
        }
    fi
    # Also after it was made: macOS holds a keychain unlocked by its path, and the new one
    # was unlocked where it was made, so codesign fails with errSecInternalComponent.
    security unlock-keychain -p "$(cat "$dir/password")" "$keychain" || {
        echo "upgrade: could not unlock $keychain with the password beside it"
        return 1
    }
    signed=no
    if ! id=$(signing_id); then
        echo "upgrade: $keychain holds the certificate \"$name\" but no identity codesign can use"
    elif ! codesign --force --keychain "$keychain" -s "$id" --identifier dev.agent-board.board "$target"; then
        echo "upgrade: codesign could not sign $target"
    elif ! codesign -d -r- "$target" 2>&1 | grep -q 'certificate leaf'; then
        echo "upgrade: codesign ran, but the signature of $target names no certificate"
    elif ! codesign --verify --strict "$target" >/dev/null 2>&1; then
        echo "upgrade: codesign ran, but verifying $target failed"
    else
        signed=yes
    fi
    [ "$signed" = yes ]
)
# Stages $1 onto a fresh sibling temp inode beside $2, signs and verifies it on macOS
# before anything can execute it, and atomically replaces $2 via `mv -f`. When $4 is
# `no` (re-signing an already-installed binary), a signing failure leaves $2 untouched.
stage_and_install_darwin() (
    src=$1 dst=$2 expected_short=$3 must_replace=$4
    dst_dir=$(dirname "$dst")
    dst_base=$(basename "$dst")
    mkdir -p "$dst_dir" || fail "could not create $dst_dir"
    tmp_dst=""
    trap '[ -z "$tmp_dst" ] || rm -f "$tmp_dst"' EXIT
    trap 'exit 1' HUP INT TERM
    tmp_dst=$(mktemp "$dst_dir/.${dst_base}.new.XXXXXX") ||
        fail "could not create temp file in $dst_dir for $dst"
    if ! cp "$src" "$tmp_dst" || ! chmod 0755 "$tmp_dst"; then
        fail "could not stage $dst in $dst_dir"
    fi
    if ! sign_binary "$tmp_dst" >&2; then
        echo "upgrade: could not sign board with a lasting identity (see above), so macOS may ask again for folder access" >&2
        if [ "$must_replace" != yes ]; then
            return 0
        fi
    fi
    got=$(installed_bin "$tmp_dst")
    if [ "$got" != "$expected_short" ]; then
        fail "staged binary reported '${got:-nothing}', not '$expected_short'"
    fi
    mv -f "$tmp_dst" "$dst" || fail "could not replace $dst"
    tmp_dst=""
)
# Reloads the LaunchAgent on macOS so launchd drops any BTM-managed LWCR pinning the
# previous binary's cdhash (plain `launchctl kickstart -k` reuses the stale LWCR and
# causes AMFI to SIGKILL the newly signed board with CODESIGNING code=4,
# "Launch Constraint Violation"). Falls back to `kickstart -k` if no plist is found.
restart_watch_darwin() {
    rwd_short=${1:-}
    uid=$(id -u)
    domain="gui/$uid"
    service="$domain/dev.agent-board.watch"
    plist="$HOME/Library/LaunchAgents/dev.agent-board.watch.plist"
    if [ ! -f "$plist" ]; then
        printed_plist=$(launchctl print "$service" 2>/dev/null |
            sed -n 's/^[[:space:]]*path = \(.*\.plist\)$/\1/p' | head -n 1 || true)
        [ -z "$printed_plist" ] || plist="$printed_plist"
    fi
    if [ -f "$plist" ]; then
        launchctl bootout "$service" >/dev/null 2>&1 || true
        w=0
        while [ $w -lt 25 ]; do
            if ! launchctl print "$service" >/dev/null 2>&1; then
                break
            fi
            sleep 0.2
            w=$((w + 1))
        done
        b=0
        while [ $b -lt 5 ]; do
            if [ $b -gt 0 ] && [ -n "$rwd_short" ] && [ "$(watch_running_commit)" = "$rwd_short" ]; then
                echo "upgrade: board watch is already running $rwd_short after launchctl bootstrap contention; continuing" >&2
                return 0
            fi
            if launchctl bootstrap "$domain" "$plist"; then
                return 0
            fi
            if [ -n "$rwd_short" ] && [ "$(watch_running_commit)" = "$rwd_short" ]; then
                echo "upgrade: board watch is already running $rwd_short after launchctl bootstrap contention; continuing" >&2
                return 0
            fi
            b=$((b + 1))
            [ $b -lt 5 ] && sleep 0.5
        done
        return 1
    fi
    if launchctl kickstart -k "$service"; then
        return 0
    fi
    if [ -n "$rwd_short" ] && [ "$(watch_running_commit)" = "$rwd_short" ]; then
        echo "upgrade: board watch is already running $rwd_short after launchctl kickstart contention; continuing" >&2
        return 0
    fi
    return 1
}
# Requests bounded graceful ACP drain from a running `board watch` daemon via its
# same-user hook relay socket (`$BOARD_HOME/run/hook.sock`), then polls until all
# in-flight ACP runs complete or the bounded timeout elapses. Older daemons without
# `/relay/drain` answer 400 and return immediately without failing the upgrade.
drain_watch() (
    target_short=$1
    timeout_secs=${2:-300}
    poll_secs=${BOARD_WATCH_DRAIN_POLL_SECS:-2}
    grace_secs=${BOARD_WATCH_DRAIN_GRACE_SECS:-15}
    case "$timeout_secs" in
    '' | 0) return 0 ;;
    *[!0-9]*) timeout_secs=300 ;;
    esac
    case "$grace_secs" in
    '' | *[!0-9]*) grace_secs=15 ;;
    esac
    sock="${BOARD_HOME:-$HOME/.local/share/agent-board}/run/hook.sock"
    [ -S "$sock" ] || return 0
    command -v curl >/dev/null 2>&1 || return 0

    payload=$(printf '{"timeout_secs":%s,"target_commit":"%s","reason":"upgrade"}' \
        "$timeout_secs" "$target_short")
    resp=$(curl --unix-socket "$sock" -fsS --max-time 5 \
        -X POST -H 'content-type: application/json' \
        --data "$payload" http://localhost/relay/drain 2>/dev/null) || return 0

    case "$resp" in
    *'"ready_to_restart":true'*)
        case "$resp" in
        *'"timed_out":true'*)
            echo "upgrade: board watch drain timed out immediately; restarting" >&2
            ;;
        esac
        return 0
        ;;
    *'"ready_to_restart":false'*) ;;
    *) return 0 ;;
    esac

    active_cnt=$(printf '%s\n' "$resp" | sed -n 's/.*"active_acp_count":\([0-9]*\).*/\1/p' | head -n 1)
    echo "upgrade: draining ${active_cnt:-in-flight} active ACP run(s) on board watch before restart (limit ${timeout_secs}s)" >&2

    start_ts=$(date +%s 2>/dev/null || echo 0)
    deadline_secs=$((timeout_secs + grace_secs))
    last_log_ts=$start_ts
    while :; do
        sleep "$poll_secs"
        if [ "$(watch_running_commit)" = "$target_short" ]; then
            echo "upgrade: board watch is already running $target_short; skipping restart" >&2
            return 0
        fi
        if ! resp=$(curl --unix-socket "$sock" -fsS --max-time 5 http://localhost/relay/drain 2>/dev/null); then
            echo "upgrade: board watch stopped answering /relay/drain; proceeding with restart" >&2
            return 0
        fi
        case "$resp" in
        *'"ready_to_restart":true'*)
            waited=$(printf '%s\n' "$resp" | sed -n 's/.*"waited_secs":\([0-9]*\).*/\1/p' | head -n 1)
            case "$resp" in
            *'"timed_out":true'*)
                rem=$(printf '%s\n' "$resp" | sed -n 's/.*"active_acp_count":\([0-9]*\).*/\1/p' | head -n 1)
                echo "upgrade: board watch drain timed out after ${waited:-$timeout_secs}s (${rem:-?} active ACP run(s) remaining); restarting" >&2
                ;;
            *)
                echo "upgrade: board watch drained active ACP runs in ${waited:-0}s; restarting" >&2
                ;;
            esac
            return 0
            ;;
        *'"draining":false'*)
            echo "upgrade: board watch is no longer draining; proceeding with restart" >&2
            return 0
            ;;
        esac
        now_ts=$(date +%s 2>/dev/null || echo 0)
        if [ "$start_ts" -gt 0 ] && [ "$now_ts" -gt 0 ]; then
            elapsed=$((now_ts - start_ts))
            if [ "$elapsed" -ge "$deadline_secs" ]; then
                echo "upgrade: board watch drain exceeded local ${deadline_secs}s safety deadline; restarting" >&2
                return 0
            fi
            if [ $((now_ts - last_log_ts)) -ge 30 ]; then
                rem=$(printf '%s\n' "$resp" | sed -n 's/.*"active_acp_count":\([0-9]*\).*/\1/p' | head -n 1)
                echo "upgrade: still draining ${rem:-?} active ACP run(s) (${elapsed}s/${timeout_secs}s)" >&2
                last_log_ts=$now_ts
            fi
        fi
    done
)
# Drains in-flight ACP runs (bounded by $2 seconds) and restarts `board watch` unless it
# is already running $1.
restart_watch() {
    rw_short=$1
    rw_drain_secs=${2:-300}
    [ "$(watch_running_commit)" != "$rw_short" ] || return 0
    drain_watch "$rw_short" "$rw_drain_secs"
    [ "$(watch_running_commit)" != "$rw_short" ] || return 0
    case "$(uname -s)" in
    Darwin) restart_watch_darwin "$rw_short" ;;
    *)
        if systemctl --user restart agent-board-watch.service; then
            return 0
        fi
        if [ "$(watch_running_commit)" = "$rw_short" ]; then
            echo "upgrade: board watch is already running $rw_short after restart contention; continuing" >&2
            return 0
        fi
        return 1
        ;;
    esac
}
# Prints the hash of the unlocked keychain's identity; fails without one.
signing_id() {
    # Listed as untrusted, which codesign accepts: macOS needs only the same key each time.
    security find-identity -p codesigning "$keychain" |
        grep -F "\"$name\"" | awk '{ print $2; found = 1; exit } END { exit !found }'
}
# Removes the keychain file and its password. The keychain was never in the user's keychain
# search list, which stays as it is.
forget_signing_identity() {
    security delete-keychain "$keychain" 2>/dev/null || true
    rm -f "$keychain" "$dir/password"
}
# Removes a keychain and password that are not yet in place.
forget_making() {
    [ ! -e "$making" ] || security delete-keychain "$making" 2>/dev/null || true
    rm -f "$making" "$dir/making.password"
}
# Makes the password and a keychain that holds the identity, then moves both into place:
# the password first, so a run cut short between the two leaves no keychain, and the next
# run makes the identity again. A subshell, so its trap removes the unencrypted key, and a
# keychain not yet in place, however it ends.
make_signing_identity() (
    tmp=$(mktemp -d) || exit 1
    trap 'rm -rf "$tmp"; forget_making' EXIT
    (umask 077 && /usr/bin/openssl rand -hex 24 >"$dir/making.password") || {
        echo "upgrade: openssl could not make the keychain password"
        exit 1
    }
    password=$(cat "$dir/making.password")
    trap 'exit 1' HUP INT TERM
    cat >"$tmp/cert.cnf" <<EOF
[req]
distinguished_name = dn
x509_extensions = ext
prompt = no
[dn]
CN = $name
[ext]
basicConstraints = critical,CA:false
keyUsage = critical,digitalSignature
extendedKeyUsage = critical,codeSigning
EOF
    # /usr/bin/openssl is LibreSSL, whose PKCS#12 files `security import` reads. Its
    # progress dots are shown only when it fails.
    /usr/bin/openssl req -x509 -newkey rsa:2048 -nodes -days 36500 -config "$tmp/cert.cnf" \
        -keyout "$tmp/key.pem" -out "$tmp/cert.pem" 2>"$tmp/err" || {
        cat "$tmp/err"
        echo "upgrade: openssl could not make the signing certificate"
        exit 1
    }
    /usr/bin/openssl pkcs12 -export -inkey "$tmp/key.pem" -in "$tmp/cert.pem" -name "$name" \
        -out "$tmp/id.p12" -passout "file:$dir/making.password" || {
        echo "upgrade: openssl could not bundle the signing key"
        exit 1
    }
    # A new keychain is unlocked; set-keychain-settings with no options keeps it so.
    { security create-keychain -p "$password" "$making" &&
        security set-keychain-settings "$making" &&
        security import "$tmp/id.p12" -k "$making" -P "$password" \
            -T /usr/bin/codesign >/dev/null &&
        security set-key-partition-list -S apple-tool:,apple:,codesign: -s -k "$password" \
            "$making" >/dev/null; } || {
        echo "upgrade: security could not store the signing identity in $making"
        exit 1
    }
    { mv -f "$dir/making.password" "$dir/password" && mv -f "$making" "$keychain"; } || {
        echo "upgrade: could not move the signing keychain and its password into place in $dir"
        exit 1
    }
)
run_docker() {
    if [ "${use_sudo_docker:-no}" = yes ]; then
        sudo -n docker "$@"
    else
        docker "$@"
    fi
}
run_docker_pull() {
    pull_secs=$1 pull_target=$2
    if [ "${use_sudo_docker:-no}" = yes ]; then
        if [ -n "$pull_secs" ] && [ "$pull_secs" -gt 0 ] 2>/dev/null && command -v timeout >/dev/null 2>&1; then
            sudo -n timeout "$pull_secs" docker pull --quiet "$pull_target" >/dev/null
        else
            sudo -n docker pull --quiet "$pull_target" >/dev/null
        fi
    elif [ -n "$pull_secs" ] && [ "$pull_secs" -gt 0 ] 2>/dev/null && command -v timeout >/dev/null 2>&1; then
        timeout "$pull_secs" docker pull --quiet "$pull_target" >/dev/null
    else
        docker pull --quiet "$pull_target" >/dev/null
    fi
}
# Atomically installs a staged board binary at $2, verifies its --version matches $3, and
# drains + restarts board watch when $4 is `yes` and the running daemon is not already at $3.
install_staged_bin() (
    staged=$1 bin=$2 short=$3 watch=$4 drain_secs=${5:-300}
    [ -s "$staged" ] || fail "staged board binary $staged is missing or empty"
    dst_dir=$(dirname "$bin")
    base=$(basename "$bin")
    tmp_dst_local=""
    signed_tmp=""
    trap '[ -z "$signed_tmp" ] || rm -f "$signed_tmp"; [ -z "$tmp_dst_local" ] || rm -f "$tmp_dst_local"' EXIT
    trap 'exit 1' HUP INT TERM
    # Stage into the target directory, sign on macOS, and verify --version there before
    # moving into place, so hosts with a `noexec` /tmp mount still verify and replace
    # atomically on a fresh signed inode.
    if [ -d "$dst_dir" ] && [ -w "$dst_dir" ]; then
        tmp_dst=$(mktemp "$dst_dir/.${base}.new.XXXXXX") ||
            fail "could not create temp file in $dst_dir for $bin"
        tmp_dst_local=$tmp_dst
        if ! cp "$staged" "$tmp_dst" || ! chmod 0755 "$tmp_dst"; then
            fail "could not stage $bin in $dst_dir"
        fi
        if [ "$(uname -s)" = Darwin ] && ! sign_binary "$tmp_dst" >&2; then
            echo "upgrade: could not sign board with a lasting identity (see above), so macOS may ask again for folder access" >&2
        fi
        got=$(installed_bin "$tmp_dst")
        if [ "$got" != "$short" ]; then
            fail "staged binary reported '${got:-nothing}', not '$short' (check target OS/arch matches the server image)"
        fi
        if ! mv -f "$tmp_dst" "$bin"; then
            fail "could not replace $bin"
        fi
        tmp_dst_local=""
    else
        install_src=$staged
        root_group=root
        if [ "$(uname -s)" = Darwin ]; then
            root_group=wheel
            signed_tmp=$(mktemp "${TMPDIR:-/tmp}/agent-board-sign.XXXXXX") ||
                fail "could not create temp file to sign $bin"
            if ! cp "$staged" "$signed_tmp" || ! chmod 0700 "$signed_tmp"; then
                fail "could not stage writable copy to sign $bin"
            fi
            if ! sign_binary "$signed_tmp" >&2; then
                echo "upgrade: could not sign board with a lasting identity (see above), so macOS may ask again for folder access" >&2
            fi
            install_src=$signed_tmp
        fi
        tmp_dst="$dst_dir/.${base}.new.$$"
        if ! sudo -n install -m 0755 -o root -g "$root_group" "$install_src" "$tmp_dst"; then
            sudo -n rm -f "$tmp_dst" 2>/dev/null || true
            fail "could not stage $bin in $dst_dir (needs write access to $dst_dir or passwordless sudo)"
        fi
        if [ -n "$signed_tmp" ]; then
            rm -f "$signed_tmp"
            signed_tmp=""
        fi
        got=$(installed_bin "$tmp_dst")
        if [ "$got" != "$short" ]; then
            sudo -n rm -f "$tmp_dst" 2>/dev/null || true
            fail "staged binary reported '${got:-nothing}', not '$short' (check target OS/arch matches the server image)"
        fi
        if ! sudo -n mv -f "$tmp_dst" "$bin"; then
            sudo -n rm -f "$tmp_dst" 2>/dev/null || true
            fail "could not replace $bin (needs write access to $dst_dir or passwordless sudo)"
        fi
    fi
    if [ "$watch" = yes ] && [ "$(watch_running_commit)" != "$short" ]; then
        restart_watch "$short" "$drain_secs" ||
            fail "board $short is installed at $bin but board watch did not restart: set watch=no for a host that runs no board watch"
    fi
    rev=$(installed_bin "$bin")
    [ "$rev" = "$short" ] || fail "$bin reports ${rev:-nothing}, not $short"
    echo "$rev"
)
action=$1
shift
case "$action" in
server-status)
    cd "$1"
    git_dir=$(git rev-parse --git-dir)
    commit=$(health "$2" | sed -n 's/.*"commit":"\([0-9a-f]*\)".*/\1/p')
    previous=none
    if [ -f "$git_dir/agent-board-previous" ]; then
        previous=$(cat "$git_dir/agent-board-previous")
    fi
    echo "$(git rev-parse HEAD) ${commit:-none} $previous"
    ;;
server-lock)
    cd "$1"
    lock="$(git rev-parse --git-dir)/agent-board-upgrade.lock"
    if ! mkdir "$lock" 2>/dev/null; then
        owner=$(cat "$lock/owner" 2>/dev/null || echo unknown)
        if [ -n "$(find "$lock" -maxdepth 0 -mmin +30)" ]; then
            echo "upgrade: replacing the lock of upgrade $owner, which has been idle for over 30 minutes" >&2
            rm -rf "$lock"
            mkdir "$lock"
        else
            fail "upgrade $owner holds $1/$lock: wait for it, or remove that directory if it is not running"
        fi
    fi
    echo "$2" >"$lock/owner"
    ;;
server-lock-touch)
    cd "$1"
    lock="$(git rev-parse --git-dir)/agent-board-upgrade.lock"
    if [ "$(cat "$lock/owner" 2>/dev/null)" = "$2" ]; then
        touch "$lock"
    fi
    ;;
server-unlock)
    cd "$1"
    lock="$(git rev-parse --git-dir)/agent-board-upgrade.lock"
    if [ "$(cat "$lock/owner" 2>/dev/null)" = "$2" ]; then
        rm -rf "$lock"
    fi
    ;;
server-upgrade)
    clone=$1 port=$2 db=$3 url=$4 sha=$5 token=$6 image=$7
    cd "$clone"
    git_dir=$(git rev-parse --git-dir)
    lock="$git_dir/agent-board-upgrade.lock"
    [ "$(cat "$lock/owner" 2>/dev/null)" = "$token" ] ||
        fail "this run no longer holds the upgrade lock in $clone: run again"
    # Keep the lock mtime fresh during long --build or image pull steps so the 30-minute
    # idle-lock reaper never replaces a legitimately running server upgrade. Redirect stdio
    # and kill the child sleep on TERM so ssh/test pipes close immediately on exit.
    (
        sleep_pid=""
        trap 'if [ -n "$sleep_pid" ]; then kill "$sleep_pid" >/dev/null 2>&1 || true; fi; exit 0' TERM INT HUP
        while [ "$(cat "$lock/owner" 2>/dev/null)" = "$token" ]; do
            touch "$lock" 2>/dev/null || true
            sleep 60 &
            sleep_pid=$!
            wait "$sleep_pid" 2>/dev/null || break
            sleep_pid=""
        done
    ) </dev/null >/dev/null 2>&1 &
    lock_hb_pid=$!
    trap 'kill "$lock_hb_pid" >/dev/null 2>&1 || true; wait "$lock_hb_pid" >/dev/null 2>&1 || true' EXIT
    data=$(dirname "$db")
    if [ ! -r "$data" ] || [ ! -w "$data" ]; then
        fail "$(id -un) cannot read and write $data, where the backup goes: run the server steps as root"
    fi
    git diff --quiet HEAD -- ||
        fail "$clone has local changes: commit or discard them, then run again (nothing was changed)"
    prev=$(git rev-parse HEAD)
    short=$(printf '%.12s' "$sha")
    git fetch --quiet "$url" main || fail "git fetch of $url in $clone failed: the server is unchanged"
    git checkout --quiet --detach "$sha" ||
        fail "git checkout $sha in $clone failed: the server is unchanged"
    # The image agent-board:local names now, if any: a failure below names it again, and
    # a healthy start removes it.
    prev_image=$(docker image inspect -f '{{.Id}}' agent-board:local 2>/dev/null) || prev_image=""
    # undo: puts the clone and agent-board:local back where they were.
    undo() {
        git checkout --quiet --detach "$prev"
        if [ -n "$prev_image" ] && ! docker tag "$prev_image" agent-board:local; then
            echo "upgrade: could not name $prev_image agent-board:local again: run 'docker tag $prev_image agent-board:local' on the server" >&2
        fi
    }
    # Get the image before the backup, so the copy misses only the seconds of the restart.
    # The running container keeps its image when agent-board:local moves.
    if [ "$image" = build ]; then
        if ! BOARD_COMMIT=$short BOARD_BUILT=$(git log -1 --format=%ct HEAD) compose build board; then
            undo
            fail "the image build failed at $short: the server still runs the old image and the clone is back at $prev. Read the output above, fix it, and run again"
        fi
    elif ! docker pull --quiet "$image" >/dev/null || ! docker tag "$image" agent-board:local; then
        undo
        fail "pulling $image failed: the server still runs the old image and the clone is back at $prev. The server may not reach ghcr.io, or may not be linux/amd64, the only platform CI publishes: fix the first and run again, or pass --build to build on the server"
    fi
    ts=$(date -u +%Y%m%dT%H%M%SZ)
    backup="$data/pre-upgrade-$ts.db"
    backup_lock="$db.host-backup.lock"
    backup_lock_wait=${BOARD_BACKUP_LOCK_WAIT:-300}
    case "$backup_lock_wait" in
    '' | *[!0-9]*)
        undo
        fail "BOARD_BACKUP_LOCK_WAIT must be a non-negative integer number of seconds (got '$backup_lock_wait')"
        ;;
    esac
    # Serialize with deploy/backup.sh so pre-upgrade and scheduled VACUUM INTO scans never
    # overlap, including while the running container still executes an older board image.
    backup_rc=0
    if command -v flock >/dev/null 2>&1; then
        (
            if [ "$backup_lock_wait" = 0 ]; then
                flock -n 9 || exit 75
            else
                flock -w "$backup_lock_wait" 9 || exit 75
            fi
            compose exec -T board board admin backup --db "$db" --out "$backup" >/dev/null
        ) 9>>"$backup_lock" || backup_rc=$?
    else
        compose exec -T board board admin backup --db "$db" --out "$backup" >/dev/null || backup_rc=$?
    fi
    if [ "$backup_rc" -eq 75 ]; then
        undo
        fail "timed out after ${backup_lock_wait}s waiting for the backup lock $backup_lock, so the old server keeps running and the clone is back at $prev: wait for the running backup to finish and run again"
    fi
    if [ "$backup_rc" -ne 0 ] || [ ! -s "$backup" ]; then
        undo
        fail "the backup to $backup failed, so the old server keeps running and the clone is back at $prev: check 'docker compose -f $clone/deploy/compose.yaml ps' and the container's logs. A server that is not running needs the manual steps in docs/DEPLOY.md"
    fi
    echo "backup: $backup"
    # Keep the five newest pre-upgrade copies; the backup timer keeps the history. The
    # names hold a UTC timestamp, so the glob lists them oldest first.
    set -- "$data"/pre-upgrade-*.db
    while [ $# -gt 5 ]; do
        rm -f "$1"
        shift
    done
    if [ "$prev" != "$sha" ]; then
        echo "$prev" >"$git_dir/agent-board-previous"
    fi
    mcp_running=no
    mcp_cid=$(compose --profile mcp-http ps -q board-mcp 2>/dev/null || true)
    if [ -n "$mcp_cid" ] &&
        [ "$(docker inspect -f '{{.State.Running}}' "$mcp_cid" 2>/dev/null || true)" = true ]; then
        mcp_running=yes
    fi
    BOARD_COMMIT=$short compose up -d --no-build board ||
        fail "the new container did not start at $short: read 'docker compose -f $clone/deploy/compose.yaml logs board', fix it and run again, or roll back"
    i=0
    board_ok=no
    while [ $i -lt 60 ]; do
        body=$(health "$port")
        case "$body" in *"\"commit\":\"$short\""*)
            echo "healthz: $(printf '%s' "$body" | grep -o '"\(ok\|version\|commit\|schema_version\)":[^,}]*' | tr '\n' ' ')"
            board_ok=yes
            break
            ;;
        esac
        i=$((i + 1))
        sleep 2
    done
    [ "$board_ok" = yes ] ||
        fail "/healthz did not report commit $short within 2 minutes: read 'docker compose -f $clone/deploy/compose.yaml logs board'"
    if [ "$mcp_running" = yes ]; then
        BOARD_COMMIT=$short compose --profile mcp-http up -d --no-build board-mcp ||
            fail "board-mcp did not start at $short: read 'docker compose -f $clone/deploy/compose.yaml --profile mcp-http logs board-mcp'"
        j=0
        mcp_ok=no
        while [ $j -lt 30 ]; do
            mcp_body=$(health 7378)
            case "$mcp_body" in *"\"commit\":\"$short\""*)
                echo "board-mcp healthz: $(printf '%s' "$mcp_body" | grep -o '"\(ok\|service\|version\|commit\)":[^,}]*' | tr '\n' ' ')"
                mcp_ok=yes
                break
                ;;
            esac
            j=$((j + 1))
            sleep 2
        done
        [ "$mcp_ok" = yes ] ||
            fail "board-mcp /healthz on 127.0.0.1:7378 did not report commit $short within 1 minute: read 'docker compose -f $clone/deploy/compose.yaml --profile mcp-http logs board-mcp'"
    fi
    # Remove the image the old container ran, so images do not pile up. Docker
    # refuses while another container or tag still uses it; that is fine.
    new_image=$(docker image inspect -f '{{.Id}}' agent-board:local 2>/dev/null) || new_image=""
    if [ -n "$prev_image" ] && [ -n "$new_image" ] && [ "$prev_image" != "$new_image" ] &&
        docker image rm "$prev_image" >/dev/null 2>&1; then
        echo "removed the previous image $prev_image"
    fi
    exit 0
    ;;
server-extract-bin)
    # Extracts /usr/local/bin/board from the server's agent-board:local image onto stdout.
    # Diagnostics go to stderr so stdout carries only the binary.
    tmp_dir=$(mktemp -d "${TMPDIR:-/tmp}/agent-board-extract.XXXXXX") ||
        fail "mktemp failed on server while extracting board binary"
    cid=""
    trap 'rm -rf "$tmp_dir"; [ -z "$cid" ] || docker rm -f "$cid" >/dev/null 2>&1 || true' EXIT
    cid=$(docker create agent-board:local 2>/dev/null) ||
        fail "docker create agent-board:local failed on server: cannot extract board binary"
    docker cp "$cid:/usr/local/bin/board" "$tmp_dir/board" >&2 ||
        fail "docker cp /usr/local/bin/board from agent-board:local failed"
    docker rm -f "$cid" >/dev/null 2>&1 || true
    cid=""
    [ -s "$tmp_dir/board" ] || fail "extracted /usr/local/bin/board from agent-board:local is empty"
    cat "$tmp_dir/board"
    ;;
server-extract-bin-gz)
    # Extracts /usr/local/bin/board from agent-board:local, gzip-compressed on stdout.
    # Exits 75 if gzip is unavailable so upgrade.sh can fall back to uncompressed transfer.
    command -v gzip >/dev/null 2>&1 || exit 75
    tmp_dir=$(mktemp -d "${TMPDIR:-/tmp}/agent-board-extract.XXXXXX") ||
        fail "mktemp failed on server while extracting board binary"
    cid=""
    trap 'rm -rf "$tmp_dir"; [ -z "$cid" ] || docker rm -f "$cid" >/dev/null 2>&1 || true' EXIT
    cid=$(docker create agent-board:local 2>/dev/null) ||
        fail "docker create agent-board:local failed on server: cannot extract board binary"
    docker cp "$cid:/usr/local/bin/board" "$tmp_dir/board" >&2 ||
        fail "docker cp /usr/local/bin/board from agent-board:local failed"
    docker rm -f "$cid" >/dev/null 2>&1 || true
    cid=""
    [ -s "$tmp_dir/board" ] || fail "extracted /usr/local/bin/board from agent-board:local is empty"
    gzip -c "$tmp_dir/board"
    ;;
device-install-local-image)
    # Installs /usr/local/bin/board directly from agent-board:local on the server host
    # without copying the binary through the operator machine.
    bin=$1 short=$2 watch=$3 drain_secs=${4:-300}
    tmp_dir=$(mktemp -d "${TMPDIR:-/tmp}/agent-board-upgrade.XXXXXX") ||
        fail "mktemp failed while staging board binary"
    cid=""
    trap 'rm -rf "$tmp_dir"; [ -z "$cid" ] || docker rm -f "$cid" >/dev/null 2>&1 || true' EXIT
    cid=$(docker create agent-board:local 2>/dev/null) ||
        fail "docker create agent-board:local failed on server: cannot extract board binary"
    docker cp "$cid:/usr/local/bin/board" "$tmp_dir/board" >&2 ||
        fail "docker cp /usr/local/bin/board from agent-board:local failed"
    docker rm -f "$cid" >/dev/null 2>&1 || true
    cid=""
    [ -s "$tmp_dir/board" ] || fail "extracted /usr/local/bin/board from agent-board:local is empty"
    install_staged_bin "$tmp_dir/board" "$bin" "$short" "$watch" "$drain_secs"
    ;;
device-install-pull-image)
    # Pulls a provenance-verified digest image directly on a Docker-enabled Linux amd64
    # host, extracts /usr/local/bin/board, installs it, and removes the temporary image.
    # Exits 75 if OS/arch/Docker/pull/extract is unavailable so upgrade.sh can fall back.
    img=$1 bin=$2 short=$3 watch=$4 pull_timeout=${5:-180} drain_secs=${6:-300} fallback_img=${7:-}
    case "$img" in
    *@sha256:*) ;;
    *) fail "refusing to pull unpinned image '$img'" ;;
    esac
    if [ -n "$fallback_img" ]; then
        case "$fallback_img" in
        *@sha256:*) ;;
        *) fail "refusing to pull unpinned fallback image '$fallback_img'" ;;
        esac
    fi
    if [ "$(uname -s)" != Linux ]; then
        echo "upgrade: direct image pull requires Linux (host is $(uname -s))" >&2
        exit 75
    fi
    case "$(uname -m)" in
    x86_64 | amd64) ;;
    *)
        echo "upgrade: direct image pull requires linux/amd64 (host is $(uname -m))" >&2
        exit 75
        ;;
    esac
    if ! command -v docker >/dev/null 2>&1; then
        echo "upgrade: docker is not installed on host" >&2
        exit 75
    fi
    use_sudo_docker=no
    if docker info >/dev/null 2>&1; then
        use_sudo_docker=no
    elif command -v sudo >/dev/null 2>&1 && sudo -n docker info >/dev/null 2>&1; then
        use_sudo_docker=yes
    else
        echo "upgrade: docker daemon is not reachable on host" >&2
        exit 75
    fi
    tmp_dir=""
    cid=""
    pulled_img=""
    active_img=$img
    cleanup_pull() {
        [ -z "$tmp_dir" ] || rm -rf "$tmp_dir"
        if [ -n "$cid" ]; then
            run_docker rm -f "$cid" >/dev/null 2>&1 || true
        fi
        if [ -n "$pulled_img" ]; then
            run_docker image rm "$pulled_img" >/dev/null 2>&1 || true
        fi
    }
    trap cleanup_pull EXIT
    if ! run_docker image inspect "$active_img" >/dev/null 2>&1; then
        if run_docker_pull "$pull_timeout" "$active_img"; then
            pulled_img=$active_img
        elif [ -n "$fallback_img" ]; then
            echo "upgrade: docker pull $active_img failed or timed out (${pull_timeout}s); trying $fallback_img" >&2
            active_img=$fallback_img
            if ! run_docker image inspect "$active_img" >/dev/null 2>&1; then
                if ! run_docker_pull "$pull_timeout" "$active_img"; then
                    echo "upgrade: docker pull $active_img failed or timed out (${pull_timeout}s) on host" >&2
                    exit 75
                fi
                pulled_img=$active_img
            fi
        else
            echo "upgrade: docker pull $active_img failed or timed out (${pull_timeout}s) on host" >&2
            exit 75
        fi
    fi
    tmp_dir=$(mktemp -d "${TMPDIR:-/tmp}/agent-board-upgrade.XXXXXX") ||
        fail "mktemp failed while staging board binary"
    cid=$(run_docker create "$active_img" 2>/dev/null) || {
        echo "upgrade: docker create $active_img failed on host" >&2
        exit 75
    }
    if ! run_docker cp "$cid:/usr/local/bin/board" "$tmp_dir/board" >&2; then
        echo "upgrade: docker cp /usr/local/bin/board from $active_img failed on host" >&2
        exit 75
    fi
    run_docker rm -f "$cid" >/dev/null 2>&1 || true
    cid=""
    [ -s "$tmp_dir/board" ] || {
        echo "upgrade: extracted /usr/local/bin/board from $active_img is empty" >&2
        exit 75
    }
    install_staged_bin "$tmp_dir/board" "$bin" "$short" "$watch" "$drain_secs"
    ;;
device-status)
    rev=$(installed_device)
    running=$(watch_running_commit)
    echo "${rev:-unknown} ${running:-none}"
    ;;
device-status-bin)
    rev=$(installed_bin "$1")
    running=$(watch_running_commit)
    echo "${rev:-unknown} ${running:-none}"
    ;;
device-mktemp)
    tmp=$(mktemp "${TMPDIR:-/tmp}/agent-board-upgrade.XXXXXX") ||
        fail "mktemp failed while staging board binary"
    chmod 0600 "$tmp"
    echo "$tmp"
    ;;
device-rm-tmp)
    rm -f "$1"
    ;;
device-install-bin)
    staged=$1 bin=$2 short=$3 watch=$4 drain_secs=${5:-300}
    trap 'rm -f "$staged"' EXIT
    install_staged_bin "$staged" "$bin" "$short" "$watch" "$drain_secs"
    ;;
device-restart-watch)
    bin=$1 short=$2 drain_secs=${3:-300}
    restart_watch "$short" "$drain_secs" ||
        fail "board $short is at $bin but board watch did not restart: set watch=no for a host that runs no board watch"
    rev=$(installed_bin "$bin")
    [ "$rev" = "$short" ] || fail "$bin reports ${rev:-nothing}, not $short"
    echo "$rev"
    ;;
device-upgrade)
    url=$1 sha=$2 watch=$3 drain_secs=${4:-300}
    short=$(printf '%.12s' "$sha")
    if [ "$(uname -s)" = Darwin ]; then
        bin=$(cargo_bin)
        cur_bin=$(installed_bin "$bin")
        if [ "$cur_bin" != "$short" ]; then
            stage_root=$(mktemp -d "${TMPDIR:-/tmp}/agent-board-cargo-stage.XXXXXX") ||
                fail "mktemp failed while staging cargo install of $sha"
            trap 'rm -rf "$stage_root"' EXIT
            BOARD_COMMIT=$short cargo install --quiet --root "$stage_root" --git "$url" --rev "$sha" --locked board ||
                fail "cargo install of $sha failed: read the output above; the previous board stays installed"
            [ -f "$stage_root/bin/board" ] ||
                fail "cargo install of $sha produced no bin/board in $stage_root"
            stage_and_install_darwin "$stage_root/bin/board" "$bin" "$short" yes
            rm -rf "$stage_root"
            trap - EXIT
        elif ! board_has_leaf_signature "$bin"; then
            # Installed already at $short (e.g. manual `cargo install` or earlier signing
            # failure): stage onto a fresh temp inode, sign, and atomically replace $bin.
            stage_and_install_darwin "$bin" "$bin" "$short" no
        fi
    else
        if [ "$(installed)" != "$sha" ]; then
            BOARD_COMMIT=$short cargo install --quiet --git "$url" --rev "$sha" --locked --force board ||
                fail "cargo install of $sha failed: read the output above; the previous board stays installed"
        fi
    fi
    # Drain active ACP runs and restart when watch=yes unless board watch is already
    # running $short (avoiding no-op restarts). watch=no in upgrade.conf (or
    # --no-restart-local on local): skip the restart.
    if [ "$watch" = yes ] && [ "$(watch_running_commit)" != "$short" ]; then
        restart_watch "$short" "$drain_secs" ||
            fail "board $sha is installed but board watch did not restart: run 'board install launchd' (or systemd) and load it, then run again, or set watch=no for a device that runs no board watch"
    fi
    if [ "$(uname -s)" = Darwin ]; then
        got=$(installed_bin "$(cargo_bin)")
        [ "$got" = "$short" ] || fail "$(cargo_bin) reports ${got:-nothing}, not $short"
        echo "$sha"
    else
        rev=$(installed)
        [ "$rev" = "$sha" ] || fail "cargo install --list shows ${rev:-no board from git}, not $sha"
        echo "$rev"
    fi
    ;;
*) fail "unknown step $action" ;;
esac
