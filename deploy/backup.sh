#!/bin/sh
# Copies the live database consistently (VACUUM INTO) and stores it with restic.
# Run by agent-board-backup.timer; settings come from /etc/agent-board/restic.env.
set -eu

set -a
# shellcheck source=/dev/null
. /etc/agent-board/restic.env
set +a

db=/var/lib/agent-board/board.db
dir=/var/lib/agent-board/backup
backup_lock="$db.host-backup.lock"
backup_lock_wait=${BOARD_BACKUP_LOCK_WAIT:-300}
case "$backup_lock_wait" in
'' | *[!0-9]*)
    printf 'backup: BOARD_BACKUP_LOCK_WAIT must be a non-negative integer number of seconds (got %s)\n' \
        "$backup_lock_wait" >&2
    exit 1
    ;;
esac

mkdir -p "$dir"
chown 10001:10001 "$dir"

# Serialize with deploy/upgrade-steps.sh (and any other host backup run) so two
# VACUUM INTO scans never overlap, including while an older container image is running.
run_backup() {
    rm -f "$dir/board.db" &&
        docker compose -f /opt/agent-board/deploy/compose.yaml exec -T board \
            board admin backup --db "$db" --out "$dir/board.db"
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
# shellcheck disable=SC2086
restic ${BOARD_RESTIC_OPTIONS:-} backup --quiet --tag agent-board --host board "$dir/board.db"
rm -f "$dir/board.db"

# Thin out old snapshots once a day.
if [ "$(date -u +%H%M)" -lt 0015 ]; then
    # shellcheck disable=SC2086
    restic ${BOARD_RESTIC_OPTIONS:-} forget --quiet --tag agent-board --keep-within 2d --keep-daily 30 \
        --keep-weekly 26 --prune
fi
