#!/usr/bin/env bash
# Deterministic batched fleet deploy train for agent-board.
#
#   deploy/deploy-train.sh [OPTIONS] [REV]
#
# Rolls all merged commits since the server's last deployed SHA in a single deterministic
# `deploy/upgrade.sh --yes --ci` run, records durable Trail Rule evidence in
# `$BOARD_HOME/state/deploy-train.jsonl`, and wakes an LLM ONLY when deploy or health
# verification fails (filing or updating one deduplicated task on `--board`).
#
# Options:
#   --dry-run              Check plan and pending commits without applying or filing tasks
#   --config FILE          Path to upgrade.conf (default: ${XDG_CONFIG_HOME:-$HOME/.config}/agent-board/upgrade.conf)
#   --state-file FILE      Trail Rule JSONL output path (default: ${BOARD_HOME:-$HOME/.local/share/agent-board}/state/deploy-train.jsonl)
#   --board SLUG           Board slug for failure escalation (default: agent-board)
#   --no-file-on-failure   Record failure in state file without filing/updating a board task
#   --health-url URL       Optional external /healthz URL to verify after deploy (checks ok=true and commit)
#   --min-commits N        Minimum pending commits on server before applying (default: 1; 0 forces device catch-up even with 0 server commits)
#   --no-ci                Do not pass --ci to deploy/upgrade.sh (requires pre-attested image)
#   --build                Pass --build to deploy/upgrade.sh instead of --ci
#   --no-skip-unreachable  Fail instead of passing --skip-unreachable to deploy/upgrade.sh
#   --no-restart-local     Pass --no-restart-local to deploy/upgrade.sh
#   --record-noop          Also append a Trail Rule JSONL record when fleet is already current
#   -h, --help             Show this help
#
# Exit codes:
#   0   Deployed cleanly, dry-run succeeded, fleet already current, or deferred on --min-commits
#   2   Invalid CLI arguments
#   3   Server and reachable devices deployed; unreachable SSH device(s) skipped (--skip-unreachable)
#   75  Transient server upgrade lock contention (deferred without filing a failure task)
#   1+  Plan, deploy, or health verification failed (Trail Rule recorded; failure task filed unless disabled)
set -euo pipefail

usage() {
    sed -n '2,31p' "$0" | sed 's/^# \{0,1\}//' >&2
    exit 2
}

die() {
    printf 'deploy-train: %s\n' "$*" >&2
    exit 1
}

dry_run=0
config="${XDG_CONFIG_HOME:-$HOME/.config}/agent-board/upgrade.conf"
board_home="${BOARD_HOME:-$HOME/.local/share/agent-board}"
state_file="${board_home}/state/deploy-train.jsonl"
board_slug="agent-board"
file_on_failure=1
health_url=""
min_commits=1
use_ci=1
ci_explicit=0
use_build=0
skip_unreachable=1
no_restart_local=0
record_noop=0
rev=""

while [ $# -gt 0 ]; do
    case "$1" in
    --dry-run) dry_run=1 ;;
    --config)
        [ $# -ge 2 ] || usage
        config=$2
        shift
        ;;
    --state-file)
        [ $# -ge 2 ] || usage
        state_file=$2
        shift
        ;;
    --board)
        [ $# -ge 2 ] || usage
        board_slug=$2
        shift
        ;;
    --no-file-on-failure) file_on_failure=0 ;;
    --health-url)
        [ $# -ge 2 ] || usage
        health_url=$2
        shift
        ;;
    --min-commits)
        [ $# -ge 2 ] || usage
        min_commits=$2
        shift
        ;;
    --ci)
        use_ci=1
        ci_explicit=1
        ;;
    --no-ci) use_ci=0 ;;
    --build)
        use_build=1
        use_ci=0
        ;;
    --no-skip-unreachable) skip_unreachable=0 ;;
    --no-restart-local) no_restart_local=1 ;;
    --record-noop) record_noop=1 ;;
    -h | --help) usage ;;
    -*)
        printf 'deploy-train: unknown option %s: see --help\n' "$1" >&2
        exit 2
        ;;
    *)
        [ -z "$rev" ] || die "give at most one revision, not '$rev' and '$1'"
        rev=$1
        ;;
    esac
    shift
done

: "${rev:=main}"

if [ $ci_explicit = 1 ] && [ $use_build = 1 ]; then
    die "--ci and --build cannot be used together"
fi

sha_re='^[0-9a-f]{40}$'
tag_re='^v[0-9]+\.[0-9]+\.[0-9]+(-[0-9A-Za-z.]+)?$'
if [ "$rev" != main ] && ! [[ $rev =~ $sha_re ]] && ! [[ $rev =~ $tag_re ]]; then
    die "'$rev' is not 'main', a full 40-character commit SHA, or a v* release tag"
fi

[[ $min_commits =~ ^[0-9]+$ ]] ||
    die "--min-commits must be a non-negative integer (got '$min_commits')"

if [ -n "$board_slug" ] && ! [[ $board_slug =~ ^[a-z0-9][a-z0-9_-]*$ ]]; then
    die "--board must be a valid board slug (got '$board_slug')"
fi

if [ -n "$health_url" ] && ! [[ $health_url =~ ^https?://[A-Za-z0-9._:/-]+$ ]]; then
    die "--health-url must be a plain http(s) URL (got '$health_url')"
fi

repo=$(cd "$(dirname "$0")/.." && pwd)
upgrade_script=${BOARD_UPGRADE_SCRIPT:-$repo/deploy/upgrade.sh}
board_bin=${BOARD_BIN:-board}

[ -x "$upgrade_script" ] || die "upgrade script not executable: $upgrade_script"

host_name=$(hostname -s 2>/dev/null || hostname 2>/dev/null || echo host)
host_name=$(printf '%s' "$host_name" | tr -cd 'A-Za-z0-9._-')
: "${host_name:=host}"
actor=${BOARD_AGENT:-script:deploy-train-${host_name}}

started_at=$(date -u +%Y-%m-%dT%H:%M:%SZ)

tmp_dir=$(mktemp -d)
# shellcheck disable=SC2329
cleanup() {
    rm -rf "$tmp_dir"
}
trap cleanup EXIT

plan_log="$tmp_dir/plan.log"
apply_log="$tmp_dir/apply.log"

# Encode one string as a RFC 8259 JSON string literal (portable bash 3.2 + POSIX awk).
json_quote() {
    awk '
    function replace_lit(s, needle, rep,    pos, out, nlen) {
        out = ""
        nlen = length(needle)
        while ((pos = index(s, needle)) > 0) {
            out = out substr(s, 1, pos - 1) rep
            s = substr(s, pos + nlen)
        }
        return out s
    }
    BEGIN { ORS = ""; printf "\"" }
    {
        s = $0
        s = replace_lit(s, "\\", "\\\\")
        s = replace_lit(s, "\"", "\\\"")
        s = replace_lit(s, "\t", "\\t")
        s = replace_lit(s, "\r", "\\r")
        gsub(/[\001-\010\013\014\016-\037]/, " ", s)
        if (NR > 1) printf "\\n"
        printf "%s", s
    }
    END { printf "\"" }
    ' <<<"$1"
}

json_nullable_string() {
    if [ -n "$1" ]; then
        json_quote "$1"
    else
        printf 'null'
    fi
}

json_string_array() {
    local first=1 item
    printf '['
    for item in "$@"; do
        [ -n "$item" ] || continue
        if [ $first = 0 ]; then
            printf ','
        fi
        first=0
        json_quote "$item"
    done
    printf ']'
}

# Read bounded tail of a log file (last 2000 bytes, stripped of NUL bytes).
read_log_tail() {
    local file=$1
    if [ -s "$file" ]; then
        tr -d '\000' <"$file" | tail -c 2000
    fi
}

# Resolve a 7-40 hex prefix to a 40-char commit SHA in $repo when known.
resolve_git_sha() {
    local prefix=$1 resolved
    if [[ $prefix =~ $sha_re ]]; then
        printf '%s' "$prefix"
        return 0
    fi
    if [[ $prefix =~ ^[0-9a-f]{7,40}$ ]]; then
        resolved=$(git -C "$repo" rev-parse --verify --quiet "${prefix}^{commit}" 2>/dev/null || true)
        if [[ $resolved =~ $sha_re ]]; then
            printf '%s' "$resolved"
            return 0
        fi
    fi
    printf '%s' "$prefix"
}

is_upgrade_lock_contention() {
    local lower
    lower=$(tr '[:upper:]' '[:lower:]' <"$1")
    if grep -q 'could not release the lock' <<<"$lower"; then
        return 1
    fi
    if grep -q 'could not take the upgrade lock' <<<"$lower"; then
        return 0
    fi
    if grep -q ' holds ' <<<"$lower" &&
        grep -q 'agent-board-upgrade\.lock' <<<"$lower"; then
        return 0
    fi
    return 1
}

# Collect pending first-parent commits between $1 and $2 (from git when available,
# otherwise from the upgrade.sh plan log). Populates globals:
#   pending_count, pending_commits_arr
pending_count=0
pending_commits_arr=()
collect_pending_commits() {
    local from_ref=$1 to_ref=$2 plan_file=$3 line
    pending_count=0
    pending_commits_arr=()
    if [[ $from_ref =~ $sha_re ]] && [[ $to_ref =~ $sha_re ]] &&
        [ "$from_ref" != "$to_ref" ] &&
        git -C "$repo" cat-file -e "${from_ref}^{commit}" 2>/dev/null &&
        git -C "$repo" cat-file -e "${to_ref}^{commit}" 2>/dev/null &&
        git -C "$repo" merge-base --is-ancestor "$from_ref" "$to_ref" 2>/dev/null; then
        pending_count=$(git -C "$repo" rev-list --count --first-parent "${from_ref}..${to_ref}" 2>/dev/null || echo 0)
        while IFS= read -r line; do
            [ -n "$line" ] || continue
            pending_commits_arr+=("$line")
        done < <(git -C "$repo" log --oneline --first-parent -n 50 "${from_ref}..${to_ref}" 2>/dev/null || true)
        return 0
    fi
    if [ -s "$plan_file" ]; then
        local parsed_count in_block=0
        parsed_count=$(sed -n 's/^  pending commits (\([0-9][0-9]*\)):$/\1/p' "$plan_file" | head -n 1)
        if [ -n "$parsed_count" ]; then
            pending_count=$parsed_count
        fi
        while IFS= read -r line; do
            if [[ $line =~ ^\ \ pending\ commits\ \([0-9]+\):$ ]]; then
                in_block=1
                continue
            fi
            if [ $in_block = 1 ]; then
                if [[ $line =~ ^\ \ \ \ \.\.\.\ and\  ]]; then
                    continue
                elif [[ $line =~ ^\ \ \ \ (.*)$ ]]; then
                    pending_commits_arr+=("${BASH_REMATCH[1]}")
                else
                    in_block=0
                fi
            fi
        done <"$plan_file"
        if [ "$pending_count" = 0 ] && [ ${#pending_commits_arr[@]} -gt 0 ]; then
            pending_count=${#pending_commits_arr[@]}
        fi
    fi
}

# Parse skipped hosts and catch-up command from upgrade.sh exit-3 output.
skipped_hosts_arr=()
catch_up_command=""
parse_skipped_output() {
    local log_file=$1 fallback_sha=$2 line rest hosts_part h
    skipped_hosts_arr=()
    catch_up_command=""
    line=$(grep 'left out because ssh could not connect:' "$log_file" | tail -n 1 || true)
    if [ -n "$line" ]; then
        rest=${line#*left out because ssh could not connect:}
        rest=${rest# }
        if [[ $rest == *". Once they answer, run:"* ]]; then
            hosts_part=${rest%%. Once they answer, run:*}
            catch_up_command=${rest#*. Once they answer, run:}
            catch_up_command=${catch_up_command# }
        else
            hosts_part=${rest%.}
        fi
        for h in $hosts_part; do
            h=${h%.}
            [ -n "$h" ] || continue
            skipped_hosts_arr+=("$h")
        done
    fi
    if [ ${#skipped_hosts_arr[@]} -eq 0 ]; then
        while IFS= read -r line; do
            if [[ $line =~ ^[[:space:]]*device[[:space:]]+([^:]+):[[:space:]]+left\ out\ \(ssh\ could\ not\ connect\)$ ]]; then
                skipped_hosts_arr+=("${BASH_REMATCH[1]}")
            fi
        done <"$log_file"
    fi
    if [ -z "$catch_up_command" ] && [ -n "$fallback_sha" ]; then
        catch_up_command="deploy/upgrade.sh --yes $fallback_sha"
    fi
}

# Append one durable Trail Rule JSONL record to $state_file.
append_state_record() {
    local status=$1 exit_code=$2 from_sha=$3 to_sha=$4 health_state=$5
    local cmd_str=$6 failure_task=$7 output_tail=$8
    local finished_at commits_json skipped_json state_dir

    finished_at=$(date -u +%Y-%m-%dT%H:%M:%SZ)
    if [ ${#pending_commits_arr[@]} -gt 0 ]; then
        commits_json=$(json_string_array "${pending_commits_arr[@]}")
    else
        commits_json='[]'
    fi
    if [ ${#skipped_hosts_arr[@]} -gt 0 ]; then
        skipped_json=$(json_string_array "${skipped_hosts_arr[@]}")
    else
        skipped_json='[]'
    fi

    state_dir=$(dirname "$state_file")
    mkdir -p "$state_dir"

    printf '{"started_at":%s,"finished_at":%s,"actor":%s,"status":%s,"rev":%s,"from_sha":%s,"to_sha":%s,"pending_commits_count":%s,"pending_commits":%s,"exit_code":%s,"skipped_hosts":%s,"catch_up_command":%s,"health_url":%s,"health_ok":%s,"command":%s,"failure_task":%s,"output_tail":%s}\n' \
        "$(json_quote "$started_at")" \
        "$(json_quote "$finished_at")" \
        "$(json_quote "$actor")" \
        "$(json_quote "$status")" \
        "$(json_quote "$rev")" \
        "$(json_nullable_string "$from_sha")" \
        "$(json_nullable_string "$to_sha")" \
        "$pending_count" \
        "$commits_json" \
        "$exit_code" \
        "$skipped_json" \
        "$(json_nullable_string "$catch_up_command")" \
        "$(json_nullable_string "$health_url")" \
        "$health_state" \
        "$(json_quote "$cmd_str")" \
        "$(json_nullable_string "$failure_task")" \
        "$(json_nullable_string "$output_tail")" \
        >>"$state_file"
}

# File ONE deduplicated board task (or append a finding note to an existing open one)
# when deploy or health verification fails. Never aborts the script if board CLI is down.
failure_task_id=""
escalate_failure_to_board() {
    local status=$1 exit_code=$2 from_sha=$3 to_sha=$4 cmd_str=$5 output_tail=$6
    failure_task_id=""

    [ $dry_run = 0 ] || return 0
    [ $file_on_failure = 1 ] || return 0
    [ -n "$board_slug" ] || return 0

    if ! command -v "$board_bin" >/dev/null 2>&1; then
        printf 'deploy-train: board CLI (%s) not found; skipping failure task escalation (trail in %s)\n' \
            "$board_bin" "$state_file" >&2
        return 0
    fi

    local from_short=${from_sha:0:12}
    local to_short=${to_sha:0:12}
    : "${from_short:=unknown}"
    : "${to_short:=$rev}"

    local priority=p1
    if [ "$status" = plan_failed ]; then
        priority=p2
    fi

    local ls_out="" existing_id=""
    if ls_out=$("$board_bin" ls --agent "$actor" --register --board "$board_slug" --open --search "Deploy train failed" 2>/dev/null); then
        existing_id=$(printf '%s\n' "$ls_out" | awk '
            $1 ~ /^[a-z0-9][a-z0-9_-]*-[0-9]+$/ && index($0, "\"Deploy train failed") > 0 {
                print $1
                exit
            }
        ')
    fi

    if [ -n "$existing_id" ]; then
        local note_text
        note_text=$(printf 'Deploy train failed again (%s, exit %s) at %s by %s for %s..%s (%s pending commit(s)).\nCommand: %s\nTrail record: %s\nOutput tail:\n%s' \
            "$status" "$exit_code" "$started_at" "$actor" "$from_short" "$to_short" "$pending_count" \
            "$cmd_str" "$state_file" "$output_tail")
        if "$board_bin" note "$existing_id" --agent "$actor" --register --kind finding "$note_text" >/dev/null 2>&1; then
            failure_task_id=$existing_id
            printf 'deploy-train: appended failure finding to existing open task %s\n' "$existing_id" >&2
        else
            printf 'deploy-train: failed to append finding to %s (trail recorded in %s)\n' \
                "$existing_id" "$state_file" >&2
        fi
        return 0
    fi

    local title body accept add_out
    title="Deploy train failed: ${from_short}..${to_short} (${status}, exit ${exit_code})"
    # shellcheck disable=SC2016
    body=$(printf 'Deterministic batched fleet deploy train failed and requires investigation/recovery.\n\n- Timestamp: %s\n- Actor: %s\n- Status: %s (exit %s)\n- Revision range: %s -> %s (%s pending commit(s))\n- Command: `%s`\n- Trail Rule record: `%s`\n\nOutput tail:\n```\n%s\n```' \
        "$started_at" "$actor" "$status" "$exit_code" "${from_sha:-unknown}" "${to_sha:-$rev}" \
        "$pending_count" "$cmd_str" "$state_file" "$output_tail")
    # shellcheck disable=SC2016
    accept=$(printf 'Root cause of %s is fixed and batched fleet rollout succeeds (`deploy/deploy-train.sh main` exits 0 or 3)\n`deploy/deploy-train.sh --dry-run main` shows server and reachable devices at %s or a newer main descendant\nServer `/healthz` reports ok:true at the deployed commit' \
        "$status" "${to_sha:-$rev}")

    if add_out=$("$board_bin" add "$title" \
        --agent "$actor" --register --json \
        --board "$board_slug" \
        --priority "$priority" \
        --auto true \
        --origin agent \
        --size s \
        --requires deploy:upgrade-conf \
        --body "$body" \
        --accept "$accept" 2>/dev/null); then
        failure_task_id=$(printf '%s\n' "$add_out" | sed -n 's/.*"id"[[:space:]]*:[[:space:]]*"\([a-z0-9][a-z0-9_-]*-[0-9][0-9]*\)".*/\1/p' | head -n 1)
        if [ -n "$failure_task_id" ]; then
            printf 'deploy-train: filed failure task %s on board %s\n' "$failure_task_id" "$board_slug" >&2
        fi
    else
        printf 'deploy-train: failed to file failure task on board %s (trail recorded in %s)\n' \
            "$board_slug" "$state_file" >&2
    fi
}

# --- Phase 1: Plan check (zero CI dispatch, zero LLM) ----------------------------------

plan_args=(--config "$config")
if [ $skip_unreachable = 1 ]; then
    plan_args+=(--skip-unreachable)
fi
if [ $no_restart_local = 1 ]; then
    plan_args+=(--no-restart-local)
fi
plan_args+=("$rev")

plan_cmd_str="deploy/upgrade.sh ${plan_args[*]}"

set +e
"$upgrade_script" "${plan_args[@]}" >"$plan_log" 2>&1
plan_rc=$?
set -e

if [ "$plan_rc" -ne 0 ] && [ "$plan_rc" -ne 3 ]; then
    cat "$plan_log" >&2
    tail_out=$(read_log_tail "$plan_log")
    escalate_failure_to_board "plan_failed" "$plan_rc" "" "" "$plan_cmd_str" "$tail_out"
    append_state_record "plan_failed" "$plan_rc" "" "" "null" "$plan_cmd_str" "$failure_task_id" "$tail_out"
    exit "$plan_rc"
fi

# Extract target SHA, server previous revision, and whether any reachable host needs update.
target_sha=$(sed -n 's/^upgrade to [0-9a-f]\{12\} (\(.*\))$/\1/p' "$plan_log" | head -n 1 | grep -oE '[0-9a-f]{40}' | tail -n 1 || true)
server_prev_raw=$(awk '/^  server / { print $3; exit }' "$plan_log")
server_prev=$(resolve_git_sha "$server_prev_raw")
target_sha=$(resolve_git_sha "$target_sha")

needs_deploy=0
server_needs_deploy=0
while IFS= read -r line; do
    case "$line" in
    '  server '*)
        if [[ $line == *" -> "* ]]; then
            needs_deploy=1
            server_needs_deploy=1
        fi
        ;;
    '  device '*)
        if [[ $line == *" -> "* ]] || [[ $line == *"board watch restarts"* ]]; then
            needs_deploy=1
        fi
        ;;
    esac
done <"$plan_log"

collect_pending_commits "$server_prev" "$target_sha" "$plan_log"

if [ $needs_deploy = 0 ]; then
    short_target=${target_sha:0:12}
    : "${short_target:=$rev}"
    if [ "$plan_rc" -eq 3 ]; then
        parse_skipped_output "$plan_log" "$target_sha"
        printf 'deploy-train: all reachable hosts already at %s (%s unreachable device(s) skipped; 0 pending updates)\n' \
            "$short_target" "${#skipped_hosts_arr[@]}"
        if [ $dry_run = 0 ] && [ $record_noop = 1 ]; then
            append_state_record "noop" 0 "$server_prev" "$target_sha" "null" "$plan_cmd_str" "" "$(read_log_tail "$plan_log")"
        fi
    else
        printf 'deploy-train: fleet already at %s (0 pending updates; skipped CI/deploy)\n' "$short_target"
        if [ $dry_run = 0 ] && [ $record_noop = 1 ]; then
            append_state_record "noop" 0 "$server_prev" "$target_sha" "null" "$plan_cmd_str" "" ""
        fi
    fi
    exit 0
fi

# Build the apply command that will execute (or be shown in --dry-run).
apply_args=(--yes --config "$config")
if [ $use_ci = 1 ]; then
    apply_args+=(--ci)
elif [ $use_build = 1 ]; then
    apply_args+=(--build)
fi
if [ $skip_unreachable = 1 ]; then
    apply_args+=(--skip-unreachable)
fi
if [ $no_restart_local = 1 ]; then
    apply_args+=(--no-restart-local)
fi
apply_args+=("$rev")
apply_cmd_str="deploy/upgrade.sh ${apply_args[*]}"

# Defer when --min-commits > 1 and the server has fewer pending commits than the batch threshold.
if [ "$min_commits" -gt 1 ] && [ "$server_needs_deploy" = 1 ] && [ "$pending_count" -gt 0 ] && [ "$pending_count" -lt "$min_commits" ]; then
    printf 'deploy-train: deferring rollout (%s..%s has %s pending commit(s), below --min-commits %s)\n' \
        "${server_prev:0:12}" "${target_sha:0:12}" "$pending_count" "$min_commits"
    if [ $dry_run = 0 ]; then
        append_state_record "deferred_min_commits" 0 "$server_prev" "$target_sha" "null" "$plan_cmd_str" "" \
            "deferred: pending_commits=$pending_count < min_commits=$min_commits"
    fi
    exit 0
fi

if [ $dry_run = 1 ]; then
    cat "$plan_log"
    printf 'deploy-train (dry-run): would run: %s (%s pending commit(s) since %s)\n' \
        "$apply_cmd_str" "$pending_count" "${server_prev:0:12}"
    exit 0
fi

# --- Phase 2: Single batched deterministic rollout -------------------------------------

printf 'deploy-train: rolling out %s..%s (%s pending commit(s)) via %s\n' \
    "${server_prev:0:12}" "${target_sha:0:12}" "$pending_count" "$apply_cmd_str"

set +e
"$upgrade_script" "${apply_args[@]}" >"$apply_log" 2>&1
apply_rc=$?
set -e
cat "$apply_log"

# Update deployed SHA if --ci built a newer main commit during the workflow run.
deployed_sha=$target_sha
ci_newer_sha=$(sed -n 's/^ci: workflow run .* built newer main commit [0-9a-f]\{12\} (\([0-9a-f]\{40\}\)); upgrading to it$/\1/p' "$apply_log" | tail -n 1 || true)
if [[ $ci_newer_sha =~ $sha_re ]]; then
    deployed_sha=$ci_newer_sha
else
    done_short=$(sed -n 's/^done: the server runs \([0-9a-f]\{12\}\);.*/\1/p' "$apply_log" | tail -n 1 || true)
    if [ -n "$done_short" ] && [ "${deployed_sha:0:12}" != "$done_short" ]; then
        deployed_sha=$(resolve_git_sha "$done_short")
    fi
fi

if [ -n "$deployed_sha" ] && [ "$deployed_sha" != "$target_sha" ]; then
    collect_pending_commits "$server_prev" "$deployed_sha" "$plan_log"
fi

if [ "$apply_rc" -ne 0 ] && [ "$apply_rc" -ne 3 ]; then
    tail_out=$(read_log_tail "$apply_log")
    if is_upgrade_lock_contention "$apply_log"; then
        printf 'deploy-train: server upgrade lock busy; deferring without filing failure task (exit 75)\n' >&2
        append_state_record "deferred_lock" 75 "$server_prev" "$deployed_sha" "null" "$apply_cmd_str" "" "$tail_out"
        exit 75
    fi
    escalate_failure_to_board "deploy_failed" "$apply_rc" "$server_prev" "$deployed_sha" "$apply_cmd_str" "$tail_out"
    append_state_record "deploy_failed" "$apply_rc" "$server_prev" "$deployed_sha" "null" "$apply_cmd_str" "$failure_task_id" "$tail_out"
    exit "$apply_rc"
fi

if [ "$apply_rc" -eq 3 ]; then
    parse_skipped_output "$apply_log" "$deployed_sha"
fi

# --- Phase 3: Optional external /healthz verification ----------------------------------

health_state="null"
if [ -n "$health_url" ]; then
    health_ok=0
    health_err=""
    if health_body=$(curl -fsS --max-time 15 "$health_url" 2>&1); then
        if grep -Eq '"ok"[[:space:]]*:[[:space:]]*true' <<<"$health_body"; then
            reported_commit=$(printf '%s' "$health_body" | sed -n 's/.*"commit"[[:space:]]*:[[:space:]]*"\([0-9a-f]\{7,40\}\)".*/\1/p' | head -n 1)
            deployed_short=${deployed_sha:0:12}
            if [ -z "$deployed_short" ] || [ "$reported_commit" = "$deployed_short" ] || [ "$reported_commit" = "$deployed_sha" ]; then
                health_ok=1
            elif [ -n "$reported_commit" ]; then
                resolved_health=$(resolve_git_sha "$reported_commit")
                if [[ $deployed_sha =~ $sha_re ]] && [[ $resolved_health =~ $sha_re ]] &&
                    git -C "$repo" merge-base --is-ancestor "$deployed_sha" "$resolved_health" 2>/dev/null; then
                    health_ok=1
                else
                    health_err="healthz at $health_url reported commit '${reported_commit:-missing}', expected '$deployed_short' (body: $health_body)"
                fi
            else
                health_err="healthz at $health_url omitted commit field (expected '$deployed_short'; body: $health_body)"
            fi
        else
            health_err="healthz at $health_url did not report ok:true (body: $health_body)"
        fi
    else
        health_err="curl $health_url failed: $health_body"
    fi

    if [ $health_ok = 1 ]; then
        health_state="true"
    else
        health_state="false"
        printf 'deploy-train: post-deploy health check failed: %s\n' "$health_err" >&2
        escalate_failure_to_board "health_failed" 1 "$server_prev" "$deployed_sha" "$apply_cmd_str" "$health_err"
        append_state_record "health_failed" 1 "$server_prev" "$deployed_sha" "$health_state" "$apply_cmd_str" "$failure_task_id" "$health_err"
        exit 1
    fi
fi

# --- Phase 4: Trail Rule record on success ---------------------------------------------

final_status="deployed"
tail_record=""
if [ "$apply_rc" -eq 3 ]; then
    final_status="deployed_with_skipped"
    tail_record=$(read_log_tail "$apply_log")
fi

append_state_record "$final_status" "$apply_rc" "$server_prev" "$deployed_sha" "$health_state" "$apply_cmd_str" "" "$tail_record"

printf 'deploy-train: %s %s..%s (%s commit(s)); trail recorded in %s\n' \
    "$final_status" "${server_prev:0:12}" "${deployed_sha:0:12}" "$pending_count" "$state_file"
exit "$apply_rc"
