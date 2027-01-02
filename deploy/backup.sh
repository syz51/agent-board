#!/bin/sh
# Copies the live database consistently (VACUUM INTO) and stores it with restic.
# Run by agent-board-backup.timer; settings come from /etc/agent-board/restic.env.
set -eu

restic_env=${BOARD_RESTIC_ENV:-/etc/agent-board/restic.env}
set -a
# shellcheck source=/dev/null
. "$restic_env"
set +a

db=${BOARD_BACKUP_DB:-/var/lib/agent-board/board.db}
dir=${BOARD_BACKUP_DIR:-/var/lib/agent-board/backup}
compose_file=${BOARD_BACKUP_COMPOSE_FILE:-/opt/agent-board/deploy/compose.yaml}
backup_lock="$db.host-backup.lock"
script_lock="$dir/backup.sh.lock"
backup_lock_wait=${BOARD_BACKUP_LOCK_WAIT:-300}
case "$backup_lock_wait" in
'' | *[!0-9]*)
    printf 'backup: BOARD_BACKUP_LOCK_WAIT must be a non-negative integer number of seconds (got %s)\n' \
        "$backup_lock_wait" >&2
    exit 1
    ;;
esac

mkdir -p "$dir"

# Serialize overlapping backup.sh runs across the full VACUUM INTO -> restic -> cleanup
# lifecycle so two runs never clobber the shared staging file "$dir/board.db", while
# keeping "$backup_lock" strictly around VACUUM INTO so deploy/upgrade-steps.sh is never
# delayed by restic uploads.
if command -v flock >/dev/null 2>&1; then
    exec 8>>"$script_lock"
    script_lock_rc=0
    if [ "$backup_lock_wait" = 0 ]; then
        flock -n 8 || script_lock_rc=$?
    else
        flock -w "$backup_lock_wait" 8 || script_lock_rc=$?
    fi
    if [ "$script_lock_rc" -ne 0 ]; then
        exec 8>&-
        printf 'backup: timed out after %ss waiting for %s; wait for the running backup to finish or raise BOARD_BACKUP_LOCK_WAIT\n' \
            "$backup_lock_wait" "$script_lock" >&2
        exit 1
    fi
fi

# Register cleanup only after acquiring script_lock so a blocked or timed-out second run
# never deletes the active run's staged "$dir/board.db".
active_child=""
trap '[ -n "$active_child" ] && { kill -TERM "$active_child" 2>/dev/null || true; wait "$active_child" 2>/dev/null || true; }; rm -f "$dir/board.db"' EXIT
trap '[ -n "$active_child" ] && { kill -TERM "$active_child" 2>/dev/null || true; wait "$active_child" 2>/dev/null || true; }; rm -f "$dir/board.db"; trap - EXIT INT; kill -INT $$' INT
trap '[ -n "$active_child" ] && { kill -TERM "$active_child" 2>/dev/null || true; wait "$active_child" 2>/dev/null || true; }; rm -f "$dir/board.db"; trap - EXIT TERM; kill -TERM $$' TERM

chown 10001:10001 "$dir"

# Serialize with deploy/upgrade-steps.sh (and any other host backup run) so two
# VACUUM INTO scans never overlap, including while an older container image is running.
run_backup() {
    rm -f "$dir/board.db" &&
        docker compose -f "$compose_file" exec -T board \
            board admin backup --db "$db" --out "$dir/board.db" 8>&- 9>&-
}

if command -v flock >/dev/null 2>&1; then
    backup_rc=0
    (
        if [ "$backup_lock_wait" = 0 ]; then
            flock -n 9 || exit 75
        else
            flock -w "$backup_lock_wait" 9 || exit 75
        fi
        run_backup
    ) 9>>"$backup_lock" || backup_rc=$?
    if [ "$backup_rc" -eq 75 ]; then
        printf 'backup: timed out after %ss waiting for %s; wait for the running backup to finish or raise BOARD_BACKUP_LOCK_WAIT\n' \
            "$backup_lock_wait" "$backup_lock" >&2
        exit 1
    fi
    [ "$backup_rc" -eq 0 ] || exit "$backup_rc"
else
    run_backup
fi

# Extra restic options, such as `-o s3.bucket-lookup=dns` for stores that need
# virtual-hosted bucket names.
restic_rc=0
# shellcheck disable=SC2086
restic ${BOARD_RESTIC_OPTIONS:-} backup --quiet --tag agent-board --host board "$dir/board.db" 8>&- &
active_child=$!
wait "$active_child" || restic_rc=$?
active_child=""
[ "$restic_rc" -eq 0 ] || exit "$restic_rc"
rm -f "$dir/board.db"

# Thin out old snapshots once a day.
if [ "$(date -u +%H%M)" -lt 0015 ]; then
    forget_rc=0
    # shellcheck disable=SC2086
    restic ${BOARD_RESTIC_OPTIONS:-} forget --quiet --tag agent-board --keep-within 2d --keep-daily 30 \
        --keep-weekly 26 --prune 8>&- &
    active_child=$!
    wait "$active_child" || forget_rc=$?
    active_child=""
    [ "$forget_rc" -eq 0 ] || exit "$forget_rc"
fi
