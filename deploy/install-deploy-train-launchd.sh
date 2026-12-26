#!/usr/bin/env bash
# Render, install, and load a macOS LaunchAgent for deploy/deploy-train.sh.
#
#   deploy/install-deploy-train-launchd.sh [OPTIONS] [REV]
#
# Prints the generated launchd plist to stdout by default. Pass --write to write
# it atomically, or --load to write, validate with plutil, and load it into
# launchd (gui/$(id -u)).
#
# Options:
#   --repo DIR             Path to persistent agent-board git checkout (default: this script's repo)
#   --config FILE          Path to upgrade.conf (default: ${XDG_CONFIG_HOME:-$HOME/.config}/agent-board/upgrade.conf)
#   --board-home DIR       BOARD_HOME directory (default: ${BOARD_HOME:-$HOME/.local/share/agent-board})
#   --log FILE             Stdout/stderr log file (default: <board-home>/deploy-train.log)
#   --label LABEL          LaunchAgent label (default: dev.agent-board.deploy-train)
#   --plist FILE           Plist destination for --write/--load (default: ~/Library/LaunchAgents/<label>.plist)
#   --interval SECS        StartInterval cadence in seconds, >= 60 (default: 21600 = 6h)
#   --health-url URL       Optional --health-url passed to deploy-train.sh
#   --min-commits N        Value for --min-commits passed to deploy-train.sh (default: 0)
#   --board SLUG           Optional --board slug passed to deploy-train.sh
#   --no-record-noop       Do not pass --record-noop to deploy-train.sh
#   --no-ci                Pass --no-ci to deploy-train.sh
#   --build                Pass --build to deploy-train.sh
#   --no-skip-unreachable  Pass --no-skip-unreachable to deploy-train.sh
#   --no-restart-local     Pass --no-restart-local to deploy-train.sh
#   --no-file-on-failure   Pass --no-file-on-failure to deploy-train.sh
#   --run-at-load          Set RunAtLoad=true (default: false)
#   --write                Write the plist atomically to --plist without loading it
#   --load                 Write, validate, and bootstrap the LaunchAgent via launchctl
#   --unload               Boot out the LaunchAgent from launchctl and exit
#   -h, --help             Show this help
set -euo pipefail

usage() {
    sed -n '2,31p' "$0" | sed 's/^# \{0,1\}//' >&2
    exit 2
}

die() {
    printf 'install-deploy-train-launchd: %s\n' "$*" >&2
    exit 1
}

reject_control_chars() {
    local name=$1 value=$2
    if [[ $value == *$'\n'* ]] || [[ $value == *$'\r'* ]]; then
        die "$name must not contain newlines"
    fi
}

require_absolute_path() {
    local name=$1 value=$2
    case "$value" in
    /*) ;;
    *) die "$name must be an absolute path (got '$value')" ;;
    esac
}

: "${HOME:?HOME is not set}"
default_repo=$(cd "$(dirname "$0")/.." && pwd)
repo=$default_repo
config="${XDG_CONFIG_HOME:-$HOME/.config}/agent-board/upgrade.conf"
board_home="${BOARD_HOME:-$HOME/.local/share/agent-board}"
log_file=""
label="dev.agent-board.deploy-train"
plist_path=""
interval=21600
health_url=""
min_commits=0
board_slug=""
record_noop=1
no_ci=0
use_build=0
no_skip_unreachable=0
no_restart_local=0
no_file_on_failure=0
run_at_load=0
do_write=0
do_load=0
do_unload=0
rev=""

while [ $# -gt 0 ]; do
    case "$1" in
    --repo)
        [ $# -ge 2 ] || usage
        repo=$2
        shift
        ;;
    --config)
        [ $# -ge 2 ] || usage
        config=$2
        shift
        ;;
    --board-home)
        [ $# -ge 2 ] || usage
        board_home=$2
        shift
        ;;
    --log)
        [ $# -ge 2 ] || usage
        log_file=$2
        shift
        ;;
    --label)
        [ $# -ge 2 ] || usage
        label=$2
        shift
        ;;
    --plist)
        [ $# -ge 2 ] || usage
        plist_path=$2
        shift
        ;;
    --interval)
        [ $# -ge 2 ] || usage
        interval=$2
        shift
        ;;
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
    --board)
        [ $# -ge 2 ] || usage
        board_slug=$2
        shift
        ;;
    --no-record-noop) record_noop=0 ;;
    --no-ci) no_ci=1 ;;
    --build) use_build=1 ;;
    --no-skip-unreachable) no_skip_unreachable=1 ;;
    --no-restart-local) no_restart_local=1 ;;
    --no-file-on-failure) no_file_on_failure=1 ;;
    --run-at-load) run_at_load=1 ;;
    --write) do_write=1 ;;
    --load)
        do_write=1
        do_load=1
        ;;
    --unload) do_unload=1 ;;
    -h | --help) usage ;;
    -*)
        printf 'install-deploy-train-launchd: unknown option %s: see --help\n' "$1" >&2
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
: "${log_file:=${board_home}/deploy-train.log}"
: "${plist_path:=${HOME}/Library/LaunchAgents/${label}.plist}"

if ! [[ $label =~ ^[A-Za-z0-9][A-Za-z0-9._-]*$ ]]; then
    die "--label must match ^[A-Za-z0-9][A-Za-z0-9._-]*$ (got '$label')"
fi

if [ $do_unload = 1 ]; then
    [ $do_load = 0 ] || die "--unload cannot be combined with --load"
    [ "$(uname -s)" = Darwin ] || die "--unload requires macOS launchctl"
    command -v launchctl >/dev/null 2>&1 || die "launchctl not found on PATH"
    domain="gui/$(id -u)"
    launchctl bootout "${domain}/${label}" >/dev/null 2>&1 || true
    printf 'install-deploy-train-launchd: unloaded %s/%s\n' "$domain" "$label"
    exit 0
fi

reject_control_chars "--repo" "$repo"
reject_control_chars "--config" "$config"
reject_control_chars "--board-home" "$board_home"
reject_control_chars "--log" "$log_file"
reject_control_chars "--plist" "$plist_path"

require_absolute_path "--repo" "$repo"
require_absolute_path "--config" "$config"
require_absolute_path "--board-home" "$board_home"
require_absolute_path "--log" "$log_file"
require_absolute_path "--plist" "$plist_path"

if [ $no_ci = 1 ] && [ $use_build = 1 ]; then
    die "--no-ci and --build cannot be used together"
fi

sha_re='^[0-9a-f]{40}$'
tag_re='^v[0-9]+\.[0-9]+\.[0-9]+(-[0-9A-Za-z.]+)?$'
if [ "$rev" != main ] && ! [[ $rev =~ $sha_re ]] && ! [[ $rev =~ $tag_re ]]; then
    die "'$rev' is not 'main', a full 40-character commit SHA, or a v* release tag"
fi

if ! [[ $interval =~ ^[0-9]+$ ]] || [ "$interval" -lt 60 ]; then
    die "--interval must be an integer >= 60 seconds (got '$interval')"
fi

[[ $min_commits =~ ^[0-9]+$ ]] ||
    die "--min-commits must be a non-negative integer (got '$min_commits')"

if [ -n "$board_slug" ] && ! [[ $board_slug =~ ^[a-z0-9][a-z0-9_-]*$ ]]; then
    die "--board must be a valid board slug (got '$board_slug')"
fi

if [ -n "$health_url" ] && ! [[ $health_url =~ ^https?://[A-Za-z0-9._:/-]+$ ]]; then
    die "--health-url must be a plain http(s) URL (got '$health_url')"
fi

script_path="${repo%/}/deploy/deploy-train.sh"
if [ $do_write = 1 ] || [ -d "$repo" ]; then
    [ -x "$script_path" ] || die "deploy-train script not executable: $script_path"
fi
if [ $do_load = 1 ]; then
    [ -f "$config" ] || die "upgrade config not found: $config"
fi

# Portable XML entity escaping (immune to bash patsub_replacement and awk gsub '&' quirks).
xml_escape() {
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
    BEGIN { ORS = "" }
    {
        s = $0
        s = replace_lit(s, "&", "&amp;")
        s = replace_lit(s, "<", "&lt;")
        s = replace_lit(s, ">", "&gt;")
        s = replace_lit(s, "\"", "&quot;")
        s = replace_lit(s, "\047", "&apos;")
        if (NR > 1) printf "\n"
        printf "%s", s
    }
    ' <<<"$1"
}

# Match systemd's SuccessExitStatus=0 3 75: launchd treats any non-zero exit as failing,
# which would false-alarm when an offline SSH device is skipped (exit 3) or server upgrade
# lock contention defers a tick (exit 75). All arguments are passed via "$@" with no shell
# interpolation; Trail Rule JSONL still records the exact exit_code (3 or 75).
# shellcheck disable=SC2016
launchd_exit_wrapper='"$@"; rc=$?; case "$rc" in 0|3|75) exit 0;; *) exit "$rc";; esac'

program_args=(
    /bin/sh
    -c
    "$launchd_exit_wrapper"
    deploy-train-launchd
    "$script_path"
    --config "$config"
)
if [ -n "$health_url" ]; then
    program_args+=(--health-url "$health_url")
fi
program_args+=(--min-commits "$min_commits")
if [ -n "$board_slug" ]; then
    program_args+=(--board "$board_slug")
fi
if [ $record_noop = 1 ]; then
    program_args+=(--record-noop)
fi
if [ $no_ci = 1 ]; then
    program_args+=(--no-ci)
elif [ $use_build = 1 ]; then
    program_args+=(--build)
fi
if [ $no_skip_unreachable = 1 ]; then
    program_args+=(--no-skip-unreachable)
fi
if [ $no_restart_local = 1 ]; then
    program_args+=(--no-restart-local)
fi
if [ $no_file_on_failure = 1 ]; then
    program_args+=(--no-file-on-failure)
fi
program_args+=("$rev")

path_env="${HOME}/.cargo/bin:${HOME}/.local/bin:/opt/homebrew/bin:/usr/local/bin:/usr/bin:/bin:/usr/sbin:/sbin"
run_at_load_tag="<false/>"
if [ $run_at_load = 1 ]; then
    run_at_load_tag="<true/>"
fi

render_plist() {
    local arg
    printf '<?xml version="1.0" encoding="UTF-8"?>\n'
    printf '<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">\n'
    printf '<plist version="1.0">\n'
    printf '<dict>\n'
    printf '  <key>Label</key>\n'
    printf '  <string>%s</string>\n' "$(xml_escape "$label")"
    printf '  <key>ProgramArguments</key>\n'
    printf '  <array>\n'
    for arg in "${program_args[@]}"; do
        printf '    <string>%s</string>\n' "$(xml_escape "$arg")"
    done
    printf '  </array>\n'
    printf '  <key>EnvironmentVariables</key>\n'
    printf '  <dict>\n'
    printf '    <key>HOME</key>\n'
    printf '    <string>%s</string>\n' "$(xml_escape "$HOME")"
    printf '    <key>BOARD_HOME</key>\n'
    printf '    <string>%s</string>\n' "$(xml_escape "$board_home")"
    printf '    <key>PATH</key>\n'
    printf '    <string>%s</string>\n' "$(xml_escape "$path_env")"
    printf '  </dict>\n'
    printf '  <key>StartInterval</key>\n'
    printf '  <integer>%s</integer>\n' "$interval"
    printf '  <key>RunAtLoad</key>\n'
    printf '  %s\n' "$run_at_load_tag"
    printf '  <key>ProcessType</key>\n'
    printf '  <string>Background</string>\n'
    printf '  <key>SoftResourceLimits</key>\n'
    printf '  <dict>\n'
    printf '    <key>NumberOfFiles</key>\n'
    printf '    <integer>8192</integer>\n'
    printf '  </dict>\n'
    printf '  <key>StandardOutPath</key>\n'
    printf '  <string>%s</string>\n' "$(xml_escape "$log_file")"
    printf '  <key>StandardErrorPath</key>\n'
    printf '  <string>%s</string>\n' "$(xml_escape "$log_file")"
    printf '</dict>\n'
    printf '</plist>\n'
}

plist_content=$(render_plist)

if [ $do_write = 0 ]; then
    printf '%s\n' "$plist_content"
    exit 0
fi

plist_dir=$(dirname "$plist_path")
mkdir -p "$plist_dir"
tmp_plist=$(mktemp "${plist_dir}/.${label}.XXXXXX")
trap '[ -z "${tmp_plist:-}" ] || rm -f "$tmp_plist"' EXIT

printf '%s\n' "$plist_content" >"$tmp_plist"
if command -v plutil >/dev/null 2>&1; then
    plutil -lint "$tmp_plist" >/dev/null || die "generated plist failed plutil -lint"
fi
chmod 0644 "$tmp_plist"
mv -f "$tmp_plist" "$plist_path"
tmp_plist=""

if [ $do_load = 0 ]; then
    # shellcheck disable=SC2016
    printf 'install-deploy-train-launchd: wrote %s (load with: launchctl bootstrap gui/$(id -u) %s)\n' \
        "$plist_path" "$plist_path"
    exit 0
fi

[ "$(uname -s)" = Darwin ] || die "--load requires macOS launchctl"
command -v launchctl >/dev/null 2>&1 || die "launchctl not found on PATH"

domain="gui/$(id -u)"
service="${domain}/${label}"
launchctl bootout "$service" >/dev/null 2>&1 || true
wait_ticks=0
while [ $wait_ticks -lt 25 ]; do
    if ! launchctl print "$service" >/dev/null 2>&1; then
        break
    fi
    sleep 0.2
    wait_ticks=$((wait_ticks + 1))
done
boot_attempts=0
while [ $boot_attempts -lt 5 ]; do
    if launchctl bootstrap "$domain" "$plist_path"; then
        printf 'install-deploy-train-launchd: loaded %s from %s (trigger now: launchctl kickstart %s)\n' \
            "$service" "$plist_path" "$service"
        exit 0
    fi
    boot_attempts=$((boot_attempts + 1))
    [ $boot_attempts -lt 5 ] && sleep 0.5
done
die "launchctl bootstrap $domain $plist_path failed after 5 attempts"
