#!/usr/bin/env bash
# Upgrades the board server and every home device to one pinned revision.
#
#   deploy/upgrade.sh [--yes] [--ci] [--rollback] [--at-least] [--build] [--skip-unreachable] [--no-restart-local] [--config FILE] REV
#
# REV is `main` (current tip of main), a full commit SHA on main, or a v* release tag whose
# commit is on main. The server runs the image CI published for that commit
# (ghcr.io/syz51/agent-board:sha-<commit>): before it upgrades the server, this script
# checks the image's build provenance with `gh attestation verify` and the server pulls it by
# digest. --ci checks whether an attested image already exists and, if not, triggers
# ci.yml via workflow_dispatch on main, waits for that run to succeed, and deploys its
# built commit (advancing to the run's newer main HEAD when REV is `main` or --at-least is
# given). --build builds the image on the server instead. Without --yes the script prints
# the plan (each host: current revision -> new revision, plus pending commits on main) and
# changes nothing. With --yes it locks the server, pulls or builds the new image, backs up
# the database, restarts the server and waits for /healthz, then installs the board CLI at
# REV on each device and restarts its `board watch` daemon unless that device already runs
# REV. It stops at the first failure and says what to do next. It refuses a REV older than
# a host's current one unless --rollback is given.
# --at-least succeeds without changing any host when at least one host already runs a
# newer commit on main than REV and every configured host already runs REV or a main
# descendant of REV (verified with `git merge-base --is-ancestor`).
# --skip-unreachable leaves out each device that ssh cannot connect to, upgrades the other
# hosts, names the devices it left out with the command to run later, and exits 3.
# --no-restart-local installs and signs the local device's binary without restarting local
# `board watch` (for daemons invoking this script to defer their own restart until done).
#
# Hosts come from a config file outside the repository (docs/DEPLOY.md, "Upgrade"):
#   server <ssh-target> [clone=/opt/agent-board] [db=/var/lib/agent-board/board.db] [port=7377] [identity=FILE]
#   device local [watch=no]
#   device <ssh-target> [identity=FILE] [watch=no] [install=cargo|image] [bin=/usr/local/bin/board] [pull=auto|yes|no] [mirror=HOST[,HOST...]]
# watch=no marks a device that runs no `board watch` service: it gets board, but no restart.
# install=image installs /usr/local/bin/board from the server's agent-board:local image (locally on the
# server host, via verified-digest docker pull on remote Docker-enabled linux/amd64 hosts when pull!=no
# and --build is not set, optionally through one or more digest-verified registry mirrors
# mirror=HOST1,HOST2,... tried in order before ghcr.io, or via resumable gzip-compressed SSH transfer
# from the server) instead of cargo install.
set -euo pipefail

usage() {
    sed -n '2,37p' "$0" | sed 's/^# \{0,1\}//' >&2
    exit 2
}

die() {
    printf 'upgrade: %s\n' "$*" >&2
    exit 1
}

yes=0
ci=0
rollback=0
at_least=0
build=0
skip_unreachable=0
no_restart_local=0
config="${XDG_CONFIG_HOME:-$HOME/.config}/agent-board/upgrade.conf"
rev=""
while [ $# -gt 0 ]; do
    case "$1" in
    --yes) yes=1 ;;
    --ci) ci=1 ;;
    --rollback) rollback=1 ;;
    --at-least) at_least=1 ;;
    --build) build=1 ;;
    --skip-unreachable) skip_unreachable=1 ;;
    --no-restart-local) no_restart_local=1 ;;
    --config)
        [ $# -ge 2 ] || usage
        config=$2
        shift
        ;;
    -h | --help) usage ;;
    -*) die "unknown option $1: see --help" ;;
    *)
        [ -z "$rev" ] || die "give one revision, not '$rev' and '$1'"
        rev=$1
        ;;
    esac
    shift
done
[ -n "$rev" ] || usage
[ $at_least = 0 ] || [ $rollback = 0 ] ||
    die "--at-least and --rollback cannot be used together"
[ $ci = 0 ] || [ $build = 0 ] ||
    die "--ci and --build cannot be used together"
[ $ci = 0 ] || [ $rollback = 0 ] ||
    die "--ci and --rollback cannot be used together"

# The revision is checked against a strict pattern before anything else runs, since it
# ends up in commands on other hosts.
sha_re='^[0-9a-f]{40}$'
tag_re='^v[0-9]+\.[0-9]+\.[0-9]+(-[0-9A-Za-z.]+)?$'
if [ "$rev" = main ]; then
    kind=main
elif [[ $rev =~ $sha_re ]]; then
    kind=sha
elif [[ $rev =~ $tag_re ]]; then
    kind=tag
else
    die "'$rev' is not 'main', a full 40-character commit SHA, or a v* release tag (such as v0.2.0): pass one of those"
fi

# Devices install from this repository, and the server fetches from it, so the revision
# is checked against it rather than against this clone's own remotes.
git_url=${BOARD_GIT_URL:-https://github.com/syz51/agent-board}
[[ $git_url =~ ^(https://|/)[A-Za-z0-9./_-]+$ ]] ||
    die "BOARD_GIT_URL must be a plain https URL or an absolute path"

repo=$(cd "$(dirname "$0")/.." && pwd)
git -C "$repo" fetch --quiet "$git_url" main ||
    die "git fetch of main from $git_url failed: check the network and run again"
main_tip=$(git -C "$repo" rev-parse FETCH_HEAD)
if [ "$kind" = main ]; then
    sha=$main_tip
elif [ "$kind" = sha ]; then
    sha=$(git -C "$repo" rev-parse --verify --quiet "$rev^{commit}") ||
        die "$rev is not a commit on main of $git_url: pass one that is"
else
    refs=$(git -C "$repo" ls-remote "$git_url" "refs/tags/$rev" "refs/tags/$rev^{}") ||
        die "git ls-remote $git_url failed: check the network and run again"
    # An annotated tag lists its commit on the ^{} line.
    sha=$(printf '%s\n' "$refs" | awk '$2 ~ /\^\{\}$/ { print $1; exit }')
    [ -n "$sha" ] || sha=$(printf '%s\n' "$refs" | awk 'NR == 1 { print $1 }')
    [ -n "$sha" ] || die "tag $rev does not exist in $git_url: pass an existing v* tag"
    git -C "$repo" cat-file -e "$sha^{commit}" 2>/dev/null ||
        die "tag $rev points at $sha, which is not on main of $git_url"
fi
git -C "$repo" merge-base --is-ancestor "$sha" "$main_tip" ||
    die "$rev is not on main of $git_url: merge it first, or pass a commit that is"
short=${sha:0:12}

# --- Image -----------------------------------------------------------------------------

# The server pulls the image by digest, and only a digest whose provenance says it was
# built by this repository's CI from this commit on main, on a GitHub-hosted runner. The
# provenance is checked only by a run that applies a server upgrade (see "Apply").
image=${BOARD_IMAGE:-ghcr.io/syz51/agent-board}
[[ $image =~ ^ghcr\.io/[a-z0-9_.-]+/[a-z0-9_.-]+$ ]] ||
    die "BOARD_IMAGE must be ghcr.io/<owner>/<repository>, the image CI publishes"
image_repo=${image#ghcr.io/}

ci_poll_secs=${BOARD_CI_POLL_SECS:-10}
ci_discovery_timeout_secs=${BOARD_CI_DISCOVERY_TIMEOUT_SECS:-60}
ci_timeout_secs=${BOARD_CI_TIMEOUT_SECS:-2700}
ci_poll_max_errors=${BOARD_CI_POLL_MAX_ERRORS:-5}
[[ $ci_poll_secs =~ ^[0-9]+$ ]] ||
    die "BOARD_CI_POLL_SECS must be a non-negative integer number of seconds"
[[ $ci_discovery_timeout_secs =~ ^[0-9]+$ ]] ||
    die "BOARD_CI_DISCOVERY_TIMEOUT_SECS must be a non-negative integer number of seconds"
[[ $ci_timeout_secs =~ ^[0-9]+$ ]] ||
    die "BOARD_CI_TIMEOUT_SECS must be a non-negative integer number of seconds"
[[ $ci_poll_max_errors =~ ^[1-9][0-9]*$ ]] ||
    die "BOARD_CI_POLL_MAX_ERRORS must be a positive integer"

require_gh_auth() {
    command -v gh >/dev/null ||
        die "gh checks the image's provenance and is not installed: install it, or pass --build to build on the server"
    local status
    if ! status=$(gh auth status 2>&1); then
        printf '%s\n' "$status" >&2
        die "gh auth status failed (its output is above); nothing was changed. Either gh is not logged in: run gh auth login. Or gh cannot reach GitHub: fix the network and run again. Or pass --build to build on the server"
    fi
}

# verify_image: prints the one digest of $image:sha-$sha whose provenance checks out.
verify_image() {
    require_gh_auth
    local digest
    digest=$(gh attestation verify "oci://$image:sha-$sha" --repo "$image_repo" \
        --signer-workflow "$image_repo/.github/workflows/ci.yml" --source-ref refs/heads/main \
        --source-digest "$sha" --deny-self-hosted-runners --format json \
        --jq '[.[].verificationResult.statement.subject[].digest.sha256] | unique | .[]') ||
        die "gh found no image with verified provenance at $image:sha-$sha; nothing was changed. Read gh's output above. CI publishes an image only on manual workflow_dispatch runs on main (its 'image' job), so a commit on main has none until built: pass --ci to trigger ci.yml on main and wait for its image, upgrade to a commit on main that already published an image, or pass --build to build on the server. The verification itself can fail too (gh too old for these flags, or no network): fix that and run again"
    [[ $digest =~ ^[0-9a-f]{64}$ ]] ||
        die "the provenance of $image:sha-$sha names '$digest', not one sha256 digest; nothing was changed: pass --build to build on the server"
    printf '%s\n' "$digest"
}

verified_ci_sha=""
verified_ci_digest=""

# ensure_ci_image: with --ci, reuse an existing attested image for $sha or dispatch
# ci.yml on main and wait for that run to publish an attested image (before locking the
# server). Advances $sha/$short/$main_tip when workflow_dispatch builds a newer main HEAD
# and $kind=main or --at-least is set.
ensure_ci_image() {
    require_gh_auth
    local existing_digest
    if existing_digest=$(gh attestation verify "oci://$image:sha-$sha" --repo "$image_repo" \
        --signer-workflow "$image_repo/.github/workflows/ci.yml" --source-ref refs/heads/main \
        --source-digest "$sha" --deny-self-hosted-runners --format json \
        --jq '[.[].verificationResult.statement.subject[].digest.sha256] | unique | .[]' 2>/dev/null) &&
        [[ $existing_digest =~ ^[0-9a-f]{64}$ ]]; then
        verified_ci_sha=$sha
        verified_ci_digest=$existing_digest
        echo "ci: attested image already exists for $short; skipping workflow dispatch"
        return 0
    fi
    if [ "$sha" != "$main_tip" ] && [ "$kind" != main ] && [ $at_least = 0 ]; then
        die "no attested image exists for $short, and --ci runs ci.yml on main HEAD (${main_tip:0:12}) rather than an earlier commit; pass 'main' or --at-least to deploy main HEAD, or --build to build $short on the server"
    fi
    local prev_max run_info run_id run_sha status conclusion discovery_deadline deadline polls consec_errors poll_ok discovery_poll_cap status_poll_cap
    prev_max=$(gh api "repos/$image_repo/actions/workflows/ci.yml/runs?branch=main&event=workflow_dispatch&per_page=10" \
        --jq '[.workflow_runs[].id] | max // 0') ||
        die "could not list ci.yml workflow runs on $image_repo; nothing was changed"
    [[ $prev_max =~ ^[0-9]+$ ]] ||
        die "unexpected workflow run id '$prev_max' from GitHub API; nothing was changed"
    echo "ci: dispatching ci.yml on main of $image_repo"
    gh workflow run ci.yml --repo "$image_repo" --ref main ||
        die "gh workflow run ci.yml failed; nothing was changed"

    run_id=""
    run_sha=""
    discovery_deadline=$((SECONDS + ci_discovery_timeout_secs))
    polls=0
    consec_errors=0
    discovery_poll_cap=$((ci_poll_max_errors + 5))
    while true; do
        poll_ok=0
        if run_info=$(gh api "repos/$image_repo/actions/workflows/ci.yml/runs?branch=main&event=workflow_dispatch&per_page=10" \
            --jq "[.workflow_runs[] | select(.id > ${prev_max})] | sort_by(.id) | last | if . == null then \"\" else \"\(.id) \(.head_sha)\" end"); then
            poll_ok=1
            consec_errors=0
            if [ -n "$run_info" ]; then
                read -r run_id run_sha <<<"$run_info"
                break
            fi
        else
            consec_errors=$((consec_errors + 1))
            if [ "$consec_errors" -ge "$ci_poll_max_errors" ]; then
                die "could not poll ci.yml workflow runs on $image_repo after $consec_errors consecutive errors; nothing was changed"
            fi
        fi
        polls=$((polls + 1))
        if [ "$SECONDS" -ge "$discovery_deadline" ] || { [ "$ci_poll_secs" = 0 ] && [ "$polls" -ge "$discovery_poll_cap" ]; }; then
            if [ "$poll_ok" = 0 ]; then
                die "timed out waiting for dispatched ci.yml run on main to appear (last poll failed); nothing was changed"
            fi
            die "timed out waiting for dispatched ci.yml run on main to appear; nothing was changed"
        fi
        if [ "$poll_ok" = 0 ]; then
            echo "ci: warning: transient gh api error polling ci.yml workflow runs on $image_repo ($consec_errors/$ci_poll_max_errors); retrying" >&2
        fi
        [ "$ci_poll_secs" = 0 ] || sleep "$ci_poll_secs"
    done
    [[ $run_id =~ ^[0-9]+$ ]] || die "unexpected workflow run id '$run_id'; nothing was changed"
    [[ $run_sha =~ $sha_re ]] || die "unexpected head_sha '$run_sha' for workflow run $run_id; nothing was changed"
    echo "ci: waiting for run $run_id (${run_sha:0:12}, https://github.com/$image_repo/actions/runs/$run_id)"

    status="unknown"
    conclusion=""
    deadline=$((SECONDS + ci_timeout_secs))
    polls=0
    consec_errors=0
    status_poll_cap=$((ci_poll_max_errors + 15))
    while true; do
        poll_ok=0
        if run_info=$(gh api "repos/$image_repo/actions/runs/$run_id" \
            --jq '"\(.status) \(.conclusion // "none") \(.head_sha)"'); then
            poll_ok=1
            consec_errors=0
            read -r status conclusion run_sha <<<"$run_info"
            if [ "$status" = completed ]; then
                break
            fi
        else
            consec_errors=$((consec_errors + 1))
            if [ "$consec_errors" -ge "$ci_poll_max_errors" ]; then
                die "could not read status of workflow run $run_id after $consec_errors consecutive errors; nothing was changed"
            fi
        fi
        polls=$((polls + 1))
        if [ "$SECONDS" -ge "$deadline" ] || { [ "$ci_poll_secs" = 0 ] && [ "$polls" -ge "$status_poll_cap" ]; }; then
            if [ "$poll_ok" = 0 ]; then
                die "timed out waiting for CI workflow run $run_id (last status: ${status:-unknown}; last poll failed); nothing was changed"
            fi
            die "timed out waiting for CI workflow run $run_id (last status: ${status:-unknown}); nothing was changed"
        fi
        if [ "$poll_ok" = 0 ]; then
            echo "ci: warning: transient gh api error reading status of workflow run $run_id ($consec_errors/$ci_poll_max_errors); retrying" >&2
        fi
        [ "$ci_poll_secs" = 0 ] || sleep "$ci_poll_secs"
    done
    if [ "$conclusion" != success ]; then
        die "CI workflow run $run_id on main finished with conclusion '${conclusion:-unknown}' (https://github.com/$image_repo/actions/runs/$run_id); nothing was changed"
    fi
    [[ $run_sha =~ $sha_re ]] || die "unexpected head_sha '$run_sha' for completed run $run_id; nothing was changed"
    git -C "$repo" fetch --quiet "$git_url" main ||
        die "git fetch of main from $git_url failed after CI completed; nothing was changed"
    main_tip=$(git -C "$repo" rev-parse FETCH_HEAD)
    if ! git -C "$repo" cat-file -e "$run_sha^{commit}" 2>/dev/null ||
        ! git -C "$repo" merge-base --is-ancestor "$run_sha" "$main_tip"; then
        die "CI workflow run $run_id built $run_sha, which is not on main of $git_url; nothing was changed"
    fi
    git -C "$repo" merge-base --is-ancestor "$sha" "$run_sha" ||
        die "CI workflow run $run_id built ${run_sha:0:12}, which does not include requested $short; nothing was changed"
    if [ "$run_sha" != "$sha" ]; then
        if [ "$kind" = main ] || [ $at_least = 1 ]; then
            sha=$run_sha
            short=${sha:0:12}
            echo "ci: workflow run $run_id built newer main commit $short ($sha); upgrading to it"
        else
            die "CI workflow run $run_id built newer main commit ${run_sha:0:12} instead of pinned $short; pass 'main' or --at-least to deploy it, or --build to build $short on the server"
        fi
    else
        echo "ci: workflow run $run_id succeeded for $short"
    fi
}

# --- Hosts ---------------------------------------------------------------------------

[ -f "$config" ] || die "no host list at $config: write one (docs/DEPLOY.md, \"Upgrade\") or pass --config"

target_re='^[A-Za-z0-9_][A-Za-z0-9._@-]*$'
path_re='^/[A-Za-z0-9._/-]+$'
mirror_re='^[A-Za-z0-9][A-Za-z0-9._-]*(:[0-9]{1,5})?(,[A-Za-z0-9][A-Za-z0-9._-]*(:[0-9]{1,5})?)*$'
pull_timeout=${BOARD_DOCKER_PULL_TIMEOUT_SECS:-180}
[[ $pull_timeout =~ ^[1-9][0-9]*$ ]] ||
    die "BOARD_DOCKER_PULL_TIMEOUT_SECS must be a positive integer number of seconds"
upload_chunk_bytes=${BOARD_UPLOAD_CHUNK_BYTES:-1048576}
upload_retries=${BOARD_UPLOAD_RETRIES:-5}
upload_retry_delay_secs=${BOARD_UPLOAD_RETRY_DELAY_SECS:-2}
[[ $upload_chunk_bytes =~ ^[1-9][0-9]*$ ]] ||
    die "BOARD_UPLOAD_CHUNK_BYTES must be a positive integer number of bytes"
[[ $upload_retries =~ ^[0-9]+$ ]] ||
    die "BOARD_UPLOAD_RETRIES must be a non-negative integer"
[[ $upload_retry_delay_secs =~ ^[0-9]+$ ]] ||
    die "BOARD_UPLOAD_RETRY_DELAY_SECS must be a non-negative integer number of seconds"
drain_secs=${BOARD_WATCH_DRAIN_SECS:-300}
if ! [[ $drain_secs =~ ^[0-9]+$ ]] || [ "$drain_secs" -gt 600 ]; then
    die "BOARD_WATCH_DRAIN_SECS must be an integer between 0 and 600 seconds"
fi
server=""
clone=/opt/agent-board
db=/var/lib/agent-board/board.db
port=7377
server_id=""
devices=()
device_ids=()
device_watch=()
device_install=()
device_bin=()
device_pull=()
device_mirror=()
n=0
while read -r role target opts || [ -n "${role:-}" ]; do
    n=$((n + 1))
    case "${role:-}" in '' | '#'*) continue ;; esac
    [ -n "${target:-}" ] || die "$config line $n: '$role' needs a host"
    [[ $target =~ $target_re ]] || die "$config line $n: '$target' is not an ssh host name"
    identity=""
    watch=yes
    install_mode=cargo
    bin_path=""
    pull_mode=""
    mirror_host=""
    for opt in ${opts:-}; do
        key=${opt%%=*}
        value=${opt#*=}
        [ "$key" != "$opt" ] || die "$config line $n: '$opt' is not key=value"
        case "$role:$key" in
        server:clone)
            [[ $value =~ $path_re ]] || die "$config line $n: clone must be an absolute path"
            clone=$value
            ;;
        server:db)
            [[ $value =~ $path_re ]] || die "$config line $n: db must be an absolute path"
            db=$value
            ;;
        server:port)
            [[ $value =~ ^[0-9]{1,5}$ ]] || die "$config line $n: port must be a number"
            port=$value
            ;;
        *:identity) identity=${value/#\~/$HOME} ;;
        device:watch)
            [[ $value =~ ^(yes|no)$ ]] || die "$config line $n: watch must be yes or no"
            watch=$value
            ;;
        device:install)
            [[ $value =~ ^(cargo|image)$ ]] || die "$config line $n: install must be cargo or image"
            install_mode=$value
            ;;
        device:bin)
            [[ $value =~ $path_re ]] || die "$config line $n: bin must be an absolute path"
            bin_path=$value
            ;;
        device:pull)
            [[ $value =~ ^(auto|yes|no)$ ]] || die "$config line $n: pull must be auto, yes, or no"
            pull_mode=$value
            ;;
        device:mirror)
            [[ $value =~ $mirror_re ]] || die "$config line $n: mirror must be a registry host or host:port (or comma-separated list)"
            mirror_host=$value
            ;;
        *) die "$config line $n: unknown option '$key' for $role" ;;
        esac
    done
    case "$role" in
    server)
        [ -z "$server" ] || die "$config line $n: only one server line is allowed"
        [ "$target" != local ] || die "$config line $n: the server is reached over ssh, not 'local'"
        server=$target
        server_id=$identity
        ;;
    device)
        if [ "$install_mode" = image ]; then
            : "${bin_path:=/usr/local/bin/board}"
            : "${pull_mode:=auto}"
            if [ -n "$mirror_host" ] && [ "$pull_mode" = no ]; then
                die "$config line $n: mirror= cannot be combined with pull=no"
            fi
        else
            [ -z "$bin_path" ] || die "$config line $n: bin= is only valid with install=image"
            [ -z "$pull_mode" ] || die "$config line $n: pull= is only valid with install=image"
            [ -z "$mirror_host" ] || die "$config line $n: mirror= is only valid with install=image"
        fi
        devices+=("$target")
        device_ids+=("$identity")
        device_watch+=("$watch")
        device_install+=("$install_mode")
        device_bin+=("$bin_path")
        device_pull+=("$pull_mode")
        device_mirror+=("$mirror_host")
        ;;
    *) die "$config line $n: '$role' is not 'server' or 'device'" ;;
    esac
done <"$config"
[ -n "$server" ] || die "$config has no server line"

# --- Remote steps ----------------------------------------------------------------------

# The steps run on each host; the arguments were validated above.
remote=$(cat "$repo/deploy/upgrade-steps.sh")

# run_on HOST IDENTITY STEP ARGS...: runs a remote step locally or over ssh.
run_on() {
    local host=$1 identity=$2
    shift 2
    if [ "$host" = local ]; then
        printf '%s\n' "$remote" | sh -s -- "$@"
        return
    fi
    # Keepalives hold the connection through a long, quiet cargo build or image pull.
    # Disable ControlMaster/ControlPath so ssh does not multiplex onto a pre-existing
    # ControlPersist socket (which ignores ServerAlive* overrides and exits 255 with
    # empty stderr if the backgrounded master drops).
    local opts=(-o BatchMode=yes -o StrictHostKeyChecking=yes -o ForwardAgent=no
        -o ForwardX11=no -o ClearAllForwardings=yes -o ControlMaster=no
        -o ControlPath=none -o ConnectTimeout=15
        -o ServerAliveInterval=30 -o ServerAliveCountMax=10)
    if [ -n "$identity" ]; then
        opts+=(-i "$identity" -o IdentitiesOnly=yes)
    fi
    printf '%s\n' "$remote" | ssh "${opts[@]}" -- "$host" sh -s -- "$@"
}

file_sha256() {
    if command -v sha256sum >/dev/null 2>&1; then
        sha256sum "$1" | awk '{ print $1 }'
    elif command -v shasum >/dev/null 2>&1; then
        shasum -a 256 "$1" | awk '{ print $1 }'
    fi
}

# upload_remote_resumable HOST IDENTITY SRC DEST COMPRESSED: transfers SRC to HOST at DEST
# in bounded chunks ($upload_chunk_bytes), resuming from the remote staged byte offset on
# transient SSH drops, verifying byte length and SHA-256 (when available), and finalizing
# DEST (decompressing gzip on HOST when COMPRESSED=1, or returning 75 if HOST lacks gzip).
upload_remote_resumable() {
    local host=$1 identity=$2 src=$3 dest=$4 compressed=$5
    local part="${dest}.part"
    local ssh_opts=(-o BatchMode=yes -o StrictHostKeyChecking=yes -o ForwardAgent=no
        -o ForwardX11=no -o ClearAllForwardings=yes -o ControlMaster=no
        -o ControlPath=none -o ConnectTimeout=15
        -o ServerAliveInterval=30 -o ServerAliveCountMax=10)
    if [ -n "$identity" ]; then
        ssh_opts+=(-i "$identity" -o IdentitiesOnly=yes)
    fi
    if [ "$compressed" != 1 ]; then
        ssh_opts=(-C "${ssh_opts[@]}")
    fi

    local total_bytes
    total_bytes=$(wc -c <"$src" | tr -d '[:space:]')
    [[ $total_bytes =~ ^[0-9]+$ ]] || {
        echo "upgrade: could not determine size of '$src'" >&2
        return 1
    }
    local expected_sha=""
    expected_sha=$(file_sha256 "$src" 2>/dev/null || true)
    [[ $expected_sha =~ ^[0-9a-f]{64}$ ]] || expected_sha=""

    local finalize_cmd=""
    if [ -n "$expected_sha" ]; then
        finalize_cmd="got_sha=''; if command -v sha256sum >/dev/null 2>&1; then got_sha=\$(sha256sum '$part' | awk '{ print \$1 }'); elif command -v shasum >/dev/null 2>&1; then got_sha=\$(shasum -a 256 '$part' | awk '{ print \$1 }'); fi; if [ -n \"\$got_sha\" ] && [ \"\$got_sha\" != '$expected_sha' ]; then exit 78; fi; "
    fi
    if [ "$compressed" = 1 ]; then
        finalize_cmd="${finalize_cmd}command -v gzip >/dev/null 2>&1 || exit 75; gzip -dc > '$dest' < '$part' || exit 78; rm -f '$part'"
    else
        finalize_cmd="${finalize_cmd}mv -f '$part' '$dest'"
    fi

    local offset=0
    local stalls=0
    local attempts=0
    local max_chunks=$((total_bytes / upload_chunk_bytes + 1))
    local max_attempts=$((max_chunks * (upload_retries + 2) + upload_retries + 4))
    local rc=0

    while true; do
        attempts=$((attempts + 1))
        if [ "$attempts" -gt "$max_attempts" ]; then
            if [ -n "$upload_chunk_tmp" ]; then
                rm -f "$upload_chunk_tmp"
                upload_chunk_tmp=""
            fi
            echo "upgrade: upload to $host exceeded attempt limit ($max_attempts) at $offset/$total_bytes bytes" >&2
            return 1
        fi

        if [ "$offset" -ge "$total_bytes" ] && [ "$total_bytes" -gt 0 ]; then
            local fin_cmd="cur=0; [ ! -f '$part' ] || cur=\$(wc -c < '$part' | tr -d '[:space:]'); [ \"\$cur\" -eq $total_bytes ] || exit 76; ${finalize_cmd}"
            rc=0
            # shellcheck disable=SC2029
            ssh "${ssh_opts[@]}" -- "$host" "$fin_cmd" </dev/null || rc=$?
            if [ "$rc" = 0 ]; then
                if [ -n "$upload_chunk_tmp" ]; then
                    rm -f "$upload_chunk_tmp"
                    upload_chunk_tmp=""
                fi
                return 0
            elif [ "$rc" = 75 ]; then
                if [ -n "$upload_chunk_tmp" ]; then
                    rm -f "$upload_chunk_tmp"
                    upload_chunk_tmp=""
                fi
                # shellcheck disable=SC2029
                ssh "${ssh_opts[@]}" -- "$host" "rm -f '$part'" </dev/null >/dev/null 2>&1 || true
                return 75
            fi
        else
            local want=$((total_bytes - offset))
            if [ "$want" -gt "$upload_chunk_bytes" ]; then
                want=$upload_chunk_bytes
            fi
            local expected_end=$((offset + want))
            local input_file="$src"
            if [ "$offset" -ne 0 ] || [ "$want" -ne "$total_bytes" ]; then
                if [ -z "$upload_chunk_tmp" ]; then
                    upload_chunk_tmp=$(mktemp) || return 1
                fi
                # Slice without pipefail so SIGPIPE on tail after head hits $want does not
                # abort the pipeline; verify the exact byte count immediately afterward.
                (
                    set +o pipefail
                    tail -c "+$((offset + 1))" "$src" | head -c "$want" >"$upload_chunk_tmp"
                ) || true
                local sliced_bytes
                sliced_bytes=$(wc -c <"$upload_chunk_tmp" | tr -d '[:space:]')
                if [ "$sliced_bytes" != "$want" ]; then
                    rm -f "$upload_chunk_tmp"
                    upload_chunk_tmp=""
                    echo "upgrade: failed to slice upload chunk ($offset+$want/$total_bytes, got ${sliced_bytes:-0} bytes)" >&2
                    return 1
                fi
                input_file="$upload_chunk_tmp"
            fi

            local cmd="umask 077; "
            if [ "$compressed" = 1 ] && [ "$offset" -eq 0 ]; then
                cmd="${cmd}command -v gzip >/dev/null 2>&1 || exit 75; "
            fi
            cmd="${cmd}cur=0; [ ! -f '$part' ] || cur=\$(wc -c < '$part' | tr -d '[:space:]'); [ \"\$cur\" -eq $offset ] || exit 76; cat >> '$part'; after=\$(wc -c < '$part' | tr -d '[:space:]'); [ \"\$after\" -eq $expected_end ] || exit 77"
            if [ "$expected_end" -eq "$total_bytes" ]; then
                cmd="${cmd}; ${finalize_cmd}"
            fi

            rc=0
            # shellcheck disable=SC2029
            ssh "${ssh_opts[@]}" -- "$host" "$cmd" <"$input_file" || rc=$?
            if [ "$rc" = 0 ]; then
                offset=$expected_end
                stalls=0
                if [ "$offset" -eq "$total_bytes" ]; then
                    if [ -n "$upload_chunk_tmp" ]; then
                        rm -f "$upload_chunk_tmp"
                        upload_chunk_tmp=""
                    fi
                    return 0
                fi
                continue
            elif [ "$rc" = 75 ]; then
                if [ -n "$upload_chunk_tmp" ]; then
                    rm -f "$upload_chunk_tmp"
                    upload_chunk_tmp=""
                fi
                # shellcheck disable=SC2029
                ssh "${ssh_opts[@]}" -- "$host" "rm -f '$part'" </dev/null >/dev/null 2>&1 || true
                return 75
            fi
        fi

        if [ "$rc" = 78 ]; then
            stalls=$((stalls + 1))
            if [ "$stalls" -gt "$upload_retries" ]; then
                if [ -n "$upload_chunk_tmp" ]; then
                    rm -f "$upload_chunk_tmp"
                    upload_chunk_tmp=""
                fi
                echo "upgrade: upload to $host failed checksum verification after $upload_retries retry attempt(s)" >&2
                return "$rc"
            fi
            echo "upgrade: upload to $host checksum mismatch on staged file; resetting and retrying ($stalls/$upload_retries)" >&2
            # shellcheck disable=SC2029
            ssh "${ssh_opts[@]}" -- "$host" "rm -f '$part'" </dev/null >/dev/null 2>&1 || true
            offset=0
            [ "$upload_retry_delay_secs" = 0 ] || sleep "$upload_retry_delay_secs"
            continue
        fi

        local remote_size=""
        local qrc=0
        # shellcheck disable=SC2029
        remote_size=$(ssh "${ssh_opts[@]}" -- "$host" "if [ -f '$part' ]; then wc -c < '$part' | tr -d '[:space:]'; else echo 0; fi" </dev/null) || qrc=$?
        if [ "$qrc" = 0 ] && [[ $remote_size =~ ^[0-9]+$ ]]; then
            if [ "$remote_size" -gt "$total_bytes" ]; then
                stalls=$((stalls + 1))
                if [ "$stalls" -gt "$upload_retries" ]; then
                    if [ -n "$upload_chunk_tmp" ]; then
                        rm -f "$upload_chunk_tmp"
                        upload_chunk_tmp=""
                    fi
                    echo "upgrade: upload to $host failed (remote staged file size $remote_size exceeded $total_bytes)" >&2
                    return 1
                fi
                echo "upgrade: remote staged file on $host exceeded expected size ($remote_size > $total_bytes); resetting and retrying ($stalls/$upload_retries)" >&2
                # shellcheck disable=SC2029
                ssh "${ssh_opts[@]}" -- "$host" "rm -f '$part'" </dev/null >/dev/null 2>&1 || true
                offset=0
            elif [ "$remote_size" -gt "$offset" ]; then
                echo "upgrade: upload to $host interrupted (exit $rc) after reaching $remote_size/$total_bytes bytes; resuming" >&2
                offset=$remote_size
                stalls=0
            elif [ "$remote_size" -lt "$offset" ]; then
                stalls=$((stalls + 1))
                if [ "$stalls" -gt "$upload_retries" ]; then
                    if [ -n "$upload_chunk_tmp" ]; then
                        rm -f "$upload_chunk_tmp"
                        upload_chunk_tmp=""
                    fi
                    echo "upgrade: upload to $host failed at $remote_size/$total_bytes bytes after $upload_retries retry attempt(s) (exit $rc)" >&2
                    return "$rc"
                fi
                echo "upgrade: upload to $host interrupted (exit $rc); remote staged file at $remote_size/$total_bytes bytes; resuming ($stalls/$upload_retries)" >&2
                offset=$remote_size
            else
                stalls=$((stalls + 1))
                if [ "$stalls" -gt "$upload_retries" ]; then
                    if [ -n "$upload_chunk_tmp" ]; then
                        rm -f "$upload_chunk_tmp"
                        upload_chunk_tmp=""
                    fi
                    echo "upgrade: upload to $host failed at $offset/$total_bytes bytes after $upload_retries retry attempt(s) without progress (exit $rc)" >&2
                    return "$rc"
                fi
                echo "upgrade: upload to $host interrupted (exit $rc) at $offset/$total_bytes bytes; retrying ($stalls/$upload_retries)" >&2
            fi
        else
            stalls=$((stalls + 1))
            if [ "$stalls" -gt "$upload_retries" ]; then
                if [ -n "$upload_chunk_tmp" ]; then
                    rm -f "$upload_chunk_tmp"
                    upload_chunk_tmp=""
                fi
                echo "upgrade: upload to $host failed at $offset/$total_bytes bytes after $upload_retries retry attempt(s) (exit $rc)" >&2
                return "$rc"
            fi
            echo "upgrade: upload to $host interrupted (exit $rc) at $offset/$total_bytes bytes; retrying ($stalls/$upload_retries)" >&2
        fi
        [ "$upload_retry_delay_secs" = 0 ] || sleep "$upload_retry_delay_secs"
    done
}

# upload_to HOST IDENTITY SRC DEST COMPRESSED: copies a local file onto HOST at DEST.
# When COMPRESSED=1, SRC is gzip-compressed and decompressed on HOST (falling back to
# local decompression + ssh -C if HOST lacks gzip). Remote transfers run in resumable
# chunks so transient SSH drops resume from the remote byte offset.
# DEST must already be validated against $path_re (no spaces or shell metacharacters).
upload_to() {
    local host=$1 identity=$2 src=$3 dest=$4 compressed=${5:-0}
    [[ $dest =~ $path_re ]] || die "internal error: invalid remote staging path '$dest'"
    if [ "$host" = local ]; then
        if [ "$compressed" = 1 ]; then
            gzip -dc "$src" >"$dest"
        else
            cp "$src" "$dest"
        fi
        return
    fi
    local rc=0
    if [ "$compressed" = 1 ]; then
        upload_remote_resumable "$host" "$identity" "$src" "$dest" 1 || rc=$?
        if [ "$rc" = 0 ]; then
            return 0
        elif [ "$rc" != 75 ]; then
            return "$rc"
        fi
        upload_plain_tmp=$(mktemp) || return 1
        if ! gzip -dc "$src" >"$upload_plain_tmp"; then
            rm -f "$upload_plain_tmp"
            upload_plain_tmp=""
            return 1
        fi
        rc=0
        upload_remote_resumable "$host" "$identity" "$upload_plain_tmp" "$dest" 0 || rc=$?
        rm -f "$upload_plain_tmp"
        upload_plain_tmp=""
        return "$rc"
    fi
    upload_remote_resumable "$host" "$identity" "$src" "$dest" 0
}

# older_than OLD: true when $sha is strictly older than OLD (an ancestor of it).
older_than() {
    [ "$1" != "$sha" ] &&
        git -C "$repo" cat-file -e "$1^{commit}" 2>/dev/null &&
        git -C "$repo" merge-base --is-ancestor "$sha" "$1"
}

# on_main_at_least REV: true when REV is a known 40-char commit on main at or ahead of $sha.
on_main_at_least() {
    [[ $1 =~ $sha_re ]] &&
        git -C "$repo" cat-file -e "$1^{commit}" 2>/dev/null &&
        git -C "$repo" merge-base --is-ancestor "$sha" "$1" &&
        git -C "$repo" merge-base --is-ancestor "$1" "$main_tip"
}

# running_at_least COMMIT: true when a running daemon commit resolves on main at or ahead of $sha.
running_at_least() {
    local resolved
    [[ $1 =~ ^[0-9a-f]{7,40}$ ]] || return 1
    resolved=$(git -C "$repo" rev-parse --verify --quiet "$1^{commit}" 2>/dev/null || true)
    [ -n "$resolved" ] && on_main_at_least "$resolved"
}

# With --ci during an applying run, build/verify the attested GHCR image BEFORE taking
# the server upgrade lock so a multi-minute CI build or CI failure never locks or touches
# any host.
if [ $yes = 1 ] && [ $ci = 1 ]; then
    pre_status=$(run_on "$server" "$server_id" server-status "$clone" "$port") ||
        die "could not read the server's revision: check that 'ssh $server' works without a prompt"
    read -r pre_server_prev pre_server_running _ <<<"$pre_status"
    [[ $pre_server_prev =~ $sha_re ]] || die "the server reported '$pre_status', not a revision"
    if older_than "$pre_server_prev" && [ $at_least = 0 ]; then
        die "$short is older than the revision on: server. A newer build would be lost; pass --rollback to go back on purpose"
    fi
    has_remote_pull_required=0
    i=0
    while [ $i -lt ${#devices[@]} ]; do
        if [ "${device_install[$i]}" = image ] &&
            [ "${devices[$i]}" != "$server" ] &&
            [ "${device_pull[$i]}" = yes ]; then
            has_remote_pull_required=1
            break
        fi
        i=$((i + 1))
    done
    if [ "$pre_server_prev" = "$sha" ] && [ "$pre_server_running" = "$short" ] && [ $has_remote_pull_required = 0 ]; then
        echo "ci: server already runs $short; skipping workflow dispatch"
    elif [ $at_least = 1 ] && [ $has_remote_pull_required = 0 ] &&
        on_main_at_least "$pre_server_prev" &&
        [ "$pre_server_prev" != "$sha" ] &&
        [ "$pre_server_running" = "${pre_server_prev:0:12}" ]; then
        echo "ci: server already ahead of $short on main (${pre_server_prev:0:12}); skipping workflow dispatch"
    else
        ensure_ci_image
    fi
fi

# --- Lock ------------------------------------------------------------------------------

# An applying run holds the server's lock from before it reads the hosts' revisions until
# its last device, so a second run waits instead of racing it to an older build.
lock_host=$(hostname -s 2>/dev/null || hostname 2>/dev/null || echo unknown)
lock_host=$(printf '%s' "$lock_host" | tr -cd 'A-Za-z0-9._-')
: "${lock_host:=unknown}"
token="$(date -u +%Y%m%dT%H%M%SZ)-$$@${lock_host}"
locked=0
bin_tmp=""
upload_chunk_tmp=""
upload_plain_tmp=""
touch_lock() {
    if [ $locked = 1 ]; then
        run_on "$server" "$server_id" server-lock-touch "$clone" "$token" >/dev/null 2>&1 || true
    fi
}
release() {
    if [ -n "$upload_chunk_tmp" ]; then
        rm -f "$upload_chunk_tmp"
    fi
    if [ -n "$upload_plain_tmp" ]; then
        rm -f "$upload_plain_tmp"
    fi
    if [ -n "$bin_tmp" ]; then
        rm -f "$bin_tmp"
    fi
    if [ $locked = 1 ]; then
        run_on "$server" "$server_id" server-unlock "$clone" "$token" ||
            echo "upgrade: could not release the lock: remove $clone/.git/agent-board-upgrade.lock on $server" >&2
    fi
}
if [ $yes = 1 ]; then
    trap release EXIT
    trap 'exit 130' INT TERM HUP
    run_on "$server" "$server_id" server-lock "$clone" "$token" ||
        die "could not take the upgrade lock on $server (see above): nothing was changed"
    locked=1
fi

# --- Plan ------------------------------------------------------------------------------

status=$(run_on "$server" "$server_id" server-status "$clone" "$port") ||
    die "could not read the server's revision: check that 'ssh $server' works without a prompt"
read -r server_prev server_running server_recorded <<<"$status"
[[ $server_prev =~ $sha_re ]] || die "the server reported '$status', not a revision"

# device_prev holds "skipped" for a device left out by --skip-unreachable.
device_prev=()
device_running=()
skipped=""
i=0
while [ $i -lt ${#devices[@]} ]; do
    host=${devices[$i]}
    rc=0
    if [ "${device_install[$i]}" = image ]; then
        dev_status=$(run_on "$host" "${device_ids[$i]}" device-status-bin "${device_bin[$i]}") || rc=$?
    else
        dev_status=$(run_on "$host" "${device_ids[$i]}" device-status) || rc=$?
    fi
    prev=unknown
    running=none
    # ssh exits 255 when it cannot connect or log in; a step that fails exits 1.
    if [ $rc = 255 ] && [ "$host" != local ] && [ $skip_unreachable = 1 ]; then
        echo "upgrade: ssh could not connect to $host (see above): leaving it out (--skip-unreachable)" >&2
        prev=skipped
        skipped="$skipped $host"
    elif [ $rc = 255 ] && [ "$host" != local ]; then
        die "ssh could not connect to $host (see above): nothing was changed. Pass --skip-unreachable to upgrade the other hosts without it"
    elif [ $rc != 0 ]; then
        die "could not read board's revision on $host (see above): nothing was changed"
    else
        read -r prev running <<<"$dev_status"
        : "${prev:=unknown}"
        : "${running:=none}"
        if [ "$prev" != unknown ]; then
            # Expand a 12-char commit from `board --version` (image installs and macOS
            # staged cargo installs) to a full SHA when known in git so equality and
            # ancestor checks behave identically to `cargo install --list`.
            resolved=$(git -C "$repo" rev-parse --verify --quiet "$prev^{commit}" 2>/dev/null || true)
            [ -z "$resolved" ] || prev=$resolved
        fi
    fi
    device_prev+=("$prev")
    device_running+=("$running")
    i=$((i + 1))
done

refuse=""
not_at_least=""
ahead_main=0
host_revs=()
check_order() {
    if older_than "$2" && [ $rollback = 0 ]; then
        refuse="$refuse $1"
    fi
}

if [ "$kind" = tag ] || [ "$kind" = main ]; then
    echo "upgrade to $short ($rev, $sha)"
else
    echo "upgrade to $short ($sha)"
fi
if [ "$server_prev" != "$sha" ] &&
    git -C "$repo" cat-file -e "$server_prev^{commit}" 2>/dev/null &&
    git -C "$repo" merge-base --is-ancestor "$server_prev" "$sha"; then
    pending_count=$(git -C "$repo" rev-list --count --first-parent "$server_prev..$sha")
    if [ "${pending_count:-0}" -gt 0 ]; then
        echo "  pending commits ($pending_count):"
        git -C "$repo" log --oneline --first-parent -n 20 "$server_prev..$sha" | sed 's/^/    /'
        if [ "$pending_count" -gt 20 ]; then
            echo "    ... and $((pending_count - 20)) more"
        fi
    fi
fi
server_skip=0
server_ahead_main=0
if on_main_at_least "$server_prev" && [ "$server_running" = "${server_prev:0:12}" ]; then
    host_revs+=("server=$server_prev")
    if [ "$server_prev" != "$sha" ]; then
        server_ahead_main=1
        ahead_main=1
    fi
elif on_main_at_least "$server_prev"; then
    not_at_least="$not_at_least server(running=${server_running},clone=${server_prev:0:12})"
else
    not_at_least="$not_at_least server(${server_prev:0:12})"
fi
if [ $at_least = 1 ] && [ $server_ahead_main = 1 ]; then
    echo "  server $server: ${server_prev:0:12} (running ${server_running}; already ahead of $short on main)"
elif [ "$server_prev" = "$sha" ] && [ "$server_running" = "$short" ]; then
    server_skip=1
    echo "  server $server: $short (already there)"
else
    echo "  server $server: ${server_prev:0:12} (running ${server_running}) -> $short"
fi
check_order "server" "$server_prev"
if [ $server_skip = 1 ] || { [ $at_least = 1 ] && [ $server_ahead_main = 1 ]; }; then
    : # The server keeps its image.
elif [ $build = 1 ]; then
    echo "  image: built on the server (--build)"
elif [ $ci = 1 ]; then
    echo "  image: $image:sha-$sha (provenance verified, or built via ci.yml --ci when applied)"
else
    echo "  image: $image:sha-$sha (provenance checked when applied)"
fi
i=0
while [ $i -lt ${#devices[@]} ]; do
    host=${devices[$i]}
    prev=${device_prev[$i]}
    running=${device_running[$i]}
    dev_ahead_main=0
    if [ "$prev" = skipped ]; then
        not_at_least="$not_at_least $host(unreachable)"
    elif on_main_at_least "$prev"; then
        if [ "${device_watch[$i]}" = yes ] && [ "$running" != none ] && ! running_at_least "$running"; then
            not_at_least="$not_at_least $host(running=${running},installed=${prev:0:12})"
        else
            host_revs+=("$host=$prev")
            if [ "$prev" != "$sha" ]; then
                dev_ahead_main=1
                ahead_main=1
            fi
        fi
    else
        not_at_least="$not_at_least $host(${prev:0:12})"
    fi
    if [ "$prev" = skipped ]; then
        echo "  device $host: left out (ssh could not connect)"
    elif [ $at_least = 1 ] && [ $dev_ahead_main = 1 ] && [ "${device_watch[$i]}" = no ]; then
        echo "  device $host: ${prev:0:12} (already ahead of $short on main; no board watch)"
    elif [ $at_least = 1 ] && [ $dev_ahead_main = 1 ] && [ "$running" != none ]; then
        echo "  device $host: ${prev:0:12} (already ahead of $short on main; board watch running $running)"
    elif [ $at_least = 1 ] && [ $dev_ahead_main = 1 ]; then
        echo "  device $host: ${prev:0:12} (already ahead of $short on main)"
    elif [ "$prev" = "$sha" ] && [ "${device_watch[$i]}" = no ]; then
        echo "  device $host: $short (already there; no board watch)"
    elif [ "$prev" = "$sha" ] && [ "$running" = "$short" ]; then
        echo "  device $host: $short (already there; board watch already running $short)"
    elif [ "$prev" = "$sha" ] && [ "$host" = local ] && [ $no_restart_local = 1 ]; then
        echo "  device $host: $short (already there; local board watch restart skipped)"
    elif [ "$prev" = "$sha" ]; then
        echo "  device $host: $short (already there; board watch restarts)"
    elif [ "${device_watch[$i]}" = no ]; then
        echo "  device $host: ${prev:0:12} -> $short (no board watch)"
    elif [ "$host" = local ] && [ $no_restart_local = 1 ]; then
        echo "  device $host: ${prev:0:12} -> $short (local board watch restart skipped)"
    else
        echo "  device $host: ${prev:0:12} -> $short"
    fi
    [ "$prev" = skipped ] || check_order "$host" "$prev"
    i=$((i + 1))
done

if [ -n "$refuse" ]; then
    if [ $at_least = 1 ] && [ -z "$not_at_least" ] && [ $ahead_main = 1 ]; then
        common_sha="$server_prev"
        all_same=1
        summary=""
        for entry in "${host_revs[@]}"; do
            h=${entry%%=*}
            r=${entry#*=}
            [ "$r" = "$common_sha" ] || all_same=0
            summary="${summary:+$summary }${h}=${r:0:12}"
        done
        if [ $all_same = 1 ]; then
            echo "already satisfied (--at-least): every host runs $common_sha on main (descendant of $short via git merge-base --is-ancestor)"
        else
            if [ ${#summary} -gt 220 ]; then
                summary="${summary:0:217}..."
            fi
            echo "already satisfied (--at-least): every host runs a main commit at or ahead of $short (git merge-base --is-ancestor; $summary)"
        fi
        exit 0
    elif [ $at_least = 1 ]; then
        die "$short is older than the revision on:$refuse, but not every host is at or ahead of $short on main:$not_at_least. Upgrade to a newer commit on main or pass --rollback to go back on purpose"
    else
        die "$short is older than the revision on:$refuse. A newer build would be lost; pass --rollback to go back on purpose"
    fi
fi

if [ $yes = 0 ]; then
    echo "plan only: nothing changed. Run again with --yes to apply."
    if [ -n "$skipped" ]; then
        echo "left out because ssh could not connect:$skipped"
        exit 3
    fi
    exit 0
fi

need_pull_required=0
need_pull_auto=0
i=0
while [ $i -lt ${#devices[@]} ]; do
    if [ "${device_install[$i]}" = image ] &&
        [ "${devices[$i]}" != "$server" ] &&
        [ "${device_prev[$i]}" != skipped ] &&
        [ "${device_prev[$i]}" != "$sha" ]; then
        case "${device_pull[$i]}" in
        yes) need_pull_required=1 ;;
        auto) need_pull_auto=1 ;;
        esac
    fi
    i=$((i + 1))
done

# Verify image provenance when upgrading the server, or when a remote install=image
# device can pull directly by digest (unless --build is set). Reuse the digest already
# verified in ensure_ci_image() when $sha matches.
image_ref=build
if [ $build = 0 ]; then
    if [ $server_skip = 0 ] || [ $need_pull_required = 1 ]; then
        if [ "$verified_ci_sha" = "$sha" ] && [ -n "$verified_ci_digest" ]; then
            digest=$verified_ci_digest
        else
            digest=$(verify_image) || exit 1
        fi
        image_ref="$image@sha256:$digest"
        echo "image: provenance verified for $image_ref"
    elif [ $need_pull_auto = 1 ]; then
        if [ "$verified_ci_sha" = "$sha" ] && [ -n "$verified_ci_digest" ]; then
            digest=$verified_ci_digest
            image_ref="$image@sha256:$digest"
            echo "image: provenance verified for $image_ref"
        elif digest=$(verify_image 2>/dev/null); then
            image_ref="$image@sha256:$digest"
            echo "image: provenance verified for $image_ref"
        else
            echo "upgrade: gh provenance verification unavailable; remote install=image hosts will transfer from $server" >&2
        fi
    fi
fi

# The revision to roll back to: the server's before this run, or, when an earlier run
# already moved it, the one that run recorded.
back=$server_prev
if [ "$back" = "$sha" ]; then
    back=$server_recorded
fi
if [[ $back =~ $sha_re ]]; then
    # --build, since a commit from before CI published images has none to pull.
    rollback_hint="to roll back the code: $(printf '%q' "$0") --config $(printf '%q' "$config") --rollback --build --yes $back (pre-upgrade backups are in $(dirname "$db") on the server; migrations do not run backwards)"
else
    rollback_hint="the server records no earlier revision to roll back to"
fi

# --- Apply -----------------------------------------------------------------------------

if [ $server_skip = 0 ]; then
    echo "server $server: upgrading"
    rc=0
    run_on "$server" "$server_id" server-upgrade "$clone" "$port" "$db" "$git_url" "$sha" "$token" "$image_ref" || rc=$?
    [ "$rc" = 0 ] ||
        die "the server upgrade stopped (server-upgrade exited $rc; see above); no device was changed. $rollback_hint"
fi

bin_compressed=0
ensure_server_bin() {
    [ -z "$bin_tmp" ] || return 0
    bin_tmp=$(mktemp)
    echo "server $server: extracting board binary from agent-board:local"
    if command -v gzip >/dev/null 2>&1; then
        local rc=0
        run_on "$server" "$server_id" server-extract-bin-gz >"$bin_tmp" || rc=$?
        if [ $rc = 0 ] && [ -s "$bin_tmp" ]; then
            bin_compressed=1
            return 0
        elif [ $rc != 75 ]; then
            die "could not extract /usr/local/bin/board from $server (see above); the server runs $short. Fix it and run again. $rollback_hint"
        fi
    fi
    run_on "$server" "$server_id" server-extract-bin >"$bin_tmp" ||
        die "could not extract /usr/local/bin/board from $server (see above); the server runs $short. Fix it and run again. $rollback_hint"
    [ -s "$bin_tmp" ] ||
        die "extracted /usr/local/bin/board from $server is empty; the server runs $short. $rollback_hint"
    bin_compressed=0
}

device_now=()
i=0
while [ $i -lt ${#devices[@]} ]; do
    host=${devices[$i]}
    touch_lock
    effective_watch=${device_watch[$i]}
    if [ "$host" = local ] && [ $no_restart_local = 1 ]; then
        effective_watch=no
    elif [ "${device_running[$i]}" = "$short" ]; then
        effective_watch=no
    fi
    if [ "${device_prev[$i]}" = skipped ]; then
        device_now+=(skipped)
        i=$((i + 1))
        continue
    elif [ "${device_install[$i]}" = image ]; then
        if [ "${device_prev[$i]}" = "$sha" ] && [ "$effective_watch" = no ]; then
            if [ "${device_watch[$i]}" = no ]; then
                echo "device $host: already at $short"
            elif [ "${device_running[$i]}" = "$short" ]; then
                echo "device $host: already at $short (board watch already running $short)"
            else
                echo "device $host: already at $short (local board watch restart skipped)"
            fi
            device_now+=("$short")
            i=$((i + 1))
            continue
        elif [ "${device_prev[$i]}" = "$sha" ]; then
            echo "device $host: restarting board watch"
            rc=0
            now=$(run_on "$host" "${device_ids[$i]}" device-restart-watch "${device_bin[$i]}" "$short" "$drain_secs") || rc=$?
            [ "$rc" = 0 ] ||
                die "$host stopped (device-restart-watch exited $rc; see above); the server and the devices before it run $short. Fix it and run the same command again: finished hosts are skipped. $rollback_hint"
            device_now+=("$now")
            i=$((i + 1))
            continue
        fi
        if [ "$host" = "$server" ]; then
            echo "device $host: installing locally from server image (${device_bin[$i]})"
            rc=0
            now=$(run_on "$host" "${device_ids[$i]}" device-install-local-image "${device_bin[$i]}" "$short" "$effective_watch" "$drain_secs") || rc=$?
            [ "$rc" = 0 ] ||
                die "$host stopped (device-install-local-image exited $rc; see above); the server and the devices before it run $short. Fix it and run the same command again: finished hosts are skipped. $rollback_hint"
            device_now+=("$now")
            i=$((i + 1))
            continue
        fi
        if [ "${device_pull[$i]}" != no ] && [ "$image_ref" != build ]; then
            pull_candidates=()
            if [ -n "${device_mirror[$i]}" ]; then
                IFS=',' read -r -a mirror_hosts <<<"${device_mirror[$i]}"
                for mirror_h in "${mirror_hosts[@]}"; do
                    cand="${mirror_h}/${image_repo}@sha256:${digest}"
                    seen=0
                    for prev_cand in ${pull_candidates[@]+"${pull_candidates[@]}"}; do
                        if [ "$prev_cand" = "$cand" ]; then
                            seen=1
                            break
                        fi
                    done
                    [ "$seen" = 1 ] || pull_candidates+=("$cand")
                done
                seen=0
                for prev_cand in ${pull_candidates[@]+"${pull_candidates[@]}"}; do
                    if [ "$prev_cand" = "$image_ref" ]; then
                        seen=1
                        break
                    fi
                done
                [ "$seen" = 1 ] || pull_candidates+=("$image_ref")
                echo "device $host: installing from verified image via mirror ${device_mirror[$i]} (${device_bin[$i]})"
            else
                pull_candidates=("$image_ref")
                echo "device $host: installing from verified image (${device_bin[$i]})"
            fi
            pull_img="${pull_candidates[0]}"
            fallback_imgs=("${pull_candidates[@]:1}")
            rc=0
            now=$(run_on "$host" "${device_ids[$i]}" device-install-pull-image "$pull_img" "${device_bin[$i]}" "$short" "$effective_watch" "$pull_timeout" "$drain_secs" ${fallback_imgs[@]+"${fallback_imgs[@]}"}) || rc=$?
            if [ $rc = 0 ]; then
                device_now+=("$now")
                i=$((i + 1))
                continue
            elif [ $rc = 75 ] && [ "${device_pull[$i]}" = auto ]; then
                echo "device $host: direct image pull unavailable; falling back to compressed transfer from $server"
            else
                die "$host stopped (device-install-pull-image exited $rc; see above); the server and the devices before it run $short. Fix it and run the same command again: finished hosts are skipped. $rollback_hint"
            fi
        fi
        ensure_server_bin
        echo "device $host: installing from server image (${device_bin[$i]})"
        rc=0
        remote_tmp=$(run_on "$host" "${device_ids[$i]}" device-mktemp) || rc=$?
        [ "$rc" = 0 ] ||
            die "$host stopped (device-mktemp exited $rc; see above); the server and the devices before it run $short. Fix it and run the same command again: finished hosts are skipped. $rollback_hint"
        [[ $remote_tmp =~ $path_re ]] ||
            die "$host returned invalid staging path '$remote_tmp'; nothing was replaced on $host. $rollback_hint"
        rc=0
        upload_to "$host" "${device_ids[$i]}" "$bin_tmp" "$remote_tmp" "$bin_compressed" || rc=$?
        if [ "$rc" != 0 ]; then
            run_on "$host" "${device_ids[$i]}" device-rm-tmp "$remote_tmp" >/dev/null 2>&1 || true
            die "copying board binary to $host stopped (upload exited $rc; see above); the server and the devices before it run $short. Fix it and run the same command again: finished hosts are skipped. $rollback_hint"
        fi
        rc=0
        now=$(run_on "$host" "${device_ids[$i]}" device-install-bin "$remote_tmp" "${device_bin[$i]}" "$short" "$effective_watch" "$drain_secs") || rc=$?
        [ "$rc" = 0 ] ||
            die "$host stopped (device-install-bin exited $rc; see above); the server and the devices before it run $short. Fix it and run the same command again: finished hosts are skipped. $rollback_hint"
        device_now+=("$now")
        i=$((i + 1))
        continue
    elif [ "${device_prev[$i]}" = "$sha" ] && [ "$effective_watch" = no ]; then
        if [ "${device_watch[$i]}" = no ]; then
            echo "device $host: already at $short"
        elif [ "${device_running[$i]}" = "$short" ]; then
            echo "device $host: already at $short (board watch already running $short)"
        else
            echo "device $host: already at $short (local board watch restart skipped)"
        fi
    elif [ "${device_prev[$i]}" = "$sha" ]; then
        echo "device $host: restarting board watch"
    else
        echo "device $host: installing"
    fi
    rc=0
    now=$(run_on "$host" "${device_ids[$i]}" device-upgrade "$git_url" "$sha" "$effective_watch" "$drain_secs") || rc=$?
    [ "$rc" = 0 ] ||
        die "$host stopped (device-upgrade exited $rc; see above); the server and the devices before it run $short. Fix it and run the same command again: finished hosts are skipped. $rollback_hint"
    device_now+=("$now")
    i=$((i + 1))
done

echo "done: the server runs $short; device revisions:"
i=0
while [ $i -lt ${#devices[@]} ]; do
    if [ "${device_now[$i]}" = skipped ]; then
        echo "  ${devices[$i]}: left out (ssh could not connect)"
    else
        echo "  ${devices[$i]}: ${device_now[$i]} (was ${device_prev[$i]:0:12})"
    fi
    i=$((i + 1))
done
echo "$rollback_hint"
if [ -n "$skipped" ]; then
    again=$(printf '%q' "$0")
    again="$again --config $(printf '%q' "$config")"
    [ $rollback = 0 ] || again="$again --rollback"
    echo "left out because ssh could not connect:$skipped. Once they answer, run: $again --yes $sha"
    exit 3
fi
