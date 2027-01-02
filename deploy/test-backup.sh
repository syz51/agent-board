#!/bin/sh
# Hermetic tests for deploy/backup.sh covering staged board.db cleanup on restic
# failure/interruption, full-lifecycle backup.sh serialization, and VACUUM-only
# scoping of board.db.host-backup.lock.
set -eu

repo_root=$(CDPATH='' cd -- "$(dirname -- "$0")/.." && pwd)
backup_script="$repo_root/deploy/backup.sh"

tmp_root=$(mktemp -d)
trap 'rm -rf "$tmp_root"' EXIT

fail() {
    printf 'FAIL: %s\n' "$*" >&2
    exit 1
}

assert_eq() {
    if [ "$1" != "$2" ]; then
        fail "$3 (got: '$1', want: '$2')"
    fi
}

assert_contains() {
    case "$1" in
    *"$2"*) ;;
    *) fail "$3 (missing '$2' in: $1)" ;;
    esac
}

wait_for_file() {
    target=$1
    tries=0
    while [ ! -e "$target" ]; do
        tries=$((tries + 1))
        if [ "$tries" -gt 200 ]; then
            fail "timed out waiting for $target"
        fi
        sleep 0.05
    done
}

# Build a stub PATH with docker, restic, chown, date, and (on systems without util-linux
# flock, such as macOS) a Perl flock shim that acquires real kernel flock(2) locks on the
# inherited file descriptor.
setup_case() {
    case_dir="$tmp_root/$1"
    bin_dir="$case_dir/bin"
    data_dir="$case_dir/data"
    backup_dir="$case_dir/data/backup"
    state_dir="$case_dir/state"
    env_file="$case_dir/restic.env"
    compose_file="$case_dir/compose.yaml"
    mkdir -p "$bin_dir" "$data_dir" "$state_dir"
    : >"$compose_file"
    cat >"$env_file" <<'EOF'
RESTIC_REPOSITORY=local:/tmp/unused
RESTIC_PASSWORD=unused
EOF

    if ! command -v flock >/dev/null 2>&1; then
        cat >"$bin_dir/flock" <<'EOF'
#!/usr/bin/perl
use strict;
use warnings;
use Fcntl qw(:flock);
use Time::HiRes qw(time sleep);

my ($nonblock, $wait, $fd) = (0, undef, undef);
while (@ARGV) {
    my $a = shift @ARGV;
    if ($a eq '-n') {
        $nonblock = 1;
    } elsif ($a eq '-w') {
        $wait = shift @ARGV;
        die "flock: -w requires seconds\n" unless defined $wait;
    } elsif ($a =~ /^\d+$/) {
        $fd = $a;
    } else {
        die "flock: unsupported arg: $a\n";
    }
}
die "flock: missing fd\n" unless defined $fd;
my $fh;
open($fh, '>>&=', $fd) or open($fh, '<&=', $fd) or die "flock: fd $fd: $!\n";
if ($nonblock) {
    exit(flock($fh, LOCK_EX | LOCK_NB) ? 0 : 1);
}
if (defined $wait) {
    my $deadline = time() + $wait;
    while (1) {
        exit 0 if flock($fh, LOCK_EX | LOCK_NB);
        exit 1 if time() >= $deadline;
        sleep 0.02;
    }
}
exit(flock($fh, LOCK_EX) ? 0 : 1);
EOF
        chmod +x "$bin_dir/flock"
    fi

    cat >"$bin_dir/chown" <<'EOF'
#!/bin/sh
printf '%s\n' "$*" >>"$TEST_STATE/chown.log"
EOF
    chmod +x "$bin_dir/chown"

    cat >"$bin_dir/date" <<'EOF'
#!/bin/sh
printf '%s\n' "${TEST_DATE_HHMM:-1200}"
EOF
    chmod +x "$bin_dir/date"

    cat >"$bin_dir/docker" <<'EOF'
#!/bin/sh
set -eu
id=${TEST_RUN_ID:-run}
printf '%s:docker:start\n' "$id" >>"$TEST_STATE/events.log"
printf '%s\n' "$*" >>"$TEST_STATE/docker.log"
out=""
prev=""
for arg in "$@"; do
    if [ "$prev" = "--out" ]; then
        out=$arg
        break
    fi
    prev=$arg
done
[ -n "$out" ] || exit 91
printf '%s-payload\n' "$id" >"$out"
printf '%s:docker:end\n' "$id" >>"$TEST_STATE/events.log"
EOF
    chmod +x "$bin_dir/docker"

    cat >"$bin_dir/restic" <<'EOF'
#!/bin/sh
set -eu
id=${TEST_RUN_ID:-run}
printf '%s\n' "$*" >>"$TEST_STATE/restic.log"
# Last argument for `restic ... backup ... <path>` is the staged board.db path.
target=""
for arg in "$@"; do
    target=$arg
done
payload="missing"
if [ -f "$target" ]; then
    payload=$(cat "$target")
fi
printf '%s:restic:start:%s\n' "$id" "$payload" >>"$TEST_STATE/events.log"
if [ -n "${TEST_RESTIC_READY:-}" ]; then
    : >"$TEST_RESTIC_READY"
fi
if [ -n "${TEST_RESTIC_GATE:-}" ]; then
    while [ ! -e "$TEST_RESTIC_GATE" ]; do
        sleep 0.05
    done
fi
if [ -n "${TEST_RESTIC_SLEEP:-}" ]; then
    exec sleep "$TEST_RESTIC_SLEEP"
fi
if [ -n "${TEST_RESTIC_FAIL_CODE:-}" ]; then
    printf '%s:restic:fail:%s\n' "$id" "$TEST_RESTIC_FAIL_CODE" >>"$TEST_STATE/events.log"
    exit "$TEST_RESTIC_FAIL_CODE"
fi
after_payload="missing"
if [ -f "$target" ]; then
    after_payload=$(cat "$target")
fi
printf '%s:restic:end:%s\n' "$id" "$after_payload" >>"$TEST_STATE/events.log"
EOF
    chmod +x "$bin_dir/restic"
}

run_backup_script() {
    env \
        PATH="$bin_dir:$PATH" \
        TEST_STATE="$state_dir" \
        BOARD_RESTIC_ENV="$env_file" \
        BOARD_BACKUP_DB="$data_dir/board.db" \
        BOARD_BACKUP_DIR="$backup_dir" \
        BOARD_BACKUP_COMPOSE_FILE="$compose_file" \
        "$@" \
        "${TEST_SHELL:-sh}" "$backup_script"
}

exec_backup_script() {
    exec env \
        PATH="$bin_dir:$PATH" \
        TEST_STATE="$state_dir" \
        BOARD_RESTIC_ENV="$env_file" \
        BOARD_BACKUP_DB="$data_dir/board.db" \
        BOARD_BACKUP_DIR="$backup_dir" \
        BOARD_BACKUP_COMPOSE_FILE="$compose_file" \
        "$@" \
        "${TEST_SHELL:-sh}" "$backup_script"
}

# 1. Production defaults preserve exact /var/lib/agent-board/backup/board.db path,
#    normal run succeeds, and invalid BOARD_BACKUP_LOCK_WAIT is rejected.
grep -Fq "db=\${BOARD_BACKUP_DB:-/var/lib/agent-board/board.db}" "$backup_script" ||
    fail "default db path drifted from /var/lib/agent-board/board.db"
grep -Fq "dir=\${BOARD_BACKUP_DIR:-/var/lib/agent-board/backup}" "$backup_script" ||
    fail "default backup dir drifted from /var/lib/agent-board/backup"
grep -Fq "restic \${BOARD_RESTIC_OPTIONS:-} backup --quiet --tag agent-board --host board \"\$dir/board.db\"" "$backup_script" ||
    fail "restic backup invocation drifted from \"\$dir/board.db\""

setup_case "normal"
run_backup_script TEST_RUN_ID=ok
[ ! -e "$backup_dir/board.db" ] || fail "normal run left staged board.db behind"
assert_eq "$(cat "$state_dir/chown.log")" "10001:10001 $backup_dir" "chown target mismatch"
assert_eq "$(cat "$state_dir/restic.log")" "backup --quiet --tag agent-board --host board $backup_dir/board.db" "restic args mismatch"

err_rc=0
err_out=$(run_backup_script BOARD_BACKUP_LOCK_WAIT=notanumber 2>&1) || err_rc=$?
assert_eq "$err_rc" "1" "invalid BOARD_BACKUP_LOCK_WAIT should exit 1"
assert_contains "$err_out" "BOARD_BACKUP_LOCK_WAIT must be a non-negative integer" "invalid wait stderr"

# 2. Failed restic backup cleans up staged board.db via EXIT trap and preserves exit code.
setup_case "restic-fail"
fail_rc=0
run_backup_script TEST_RUN_ID=fail TEST_RESTIC_FAIL_CODE=42 || fail_rc=$?
assert_eq "$fail_rc" "42" "failed restic exit code should be preserved"
[ ! -e "$backup_dir/board.db" ] || fail "failed restic left unencrypted staged board.db on disk"
assert_contains "$(cat "$state_dir/events.log")" "fail:restic:start:fail-payload" "restic should have seen staged file before failing"

# 3. Interrupted (SIGTERM and SIGINT) restic backup cleans up staged board.db via trap.
setup_case "sigterm"
ready_file="$state_dir/restic.ready"
exec_backup_script TEST_RUN_ID=term TEST_RESTIC_READY="$ready_file" TEST_RESTIC_SLEEP=30 &
term_pid=$!
wait_for_file "$ready_file"
[ -f "$backup_dir/board.db" ] || fail "staged board.db should exist while restic is running"
kill -TERM "$term_pid"
term_rc=0
wait "$term_pid" || term_rc=$?
[ "$term_rc" -ne 0 ] || fail "SIGTERM run should exit nonzero"
[ ! -e "$backup_dir/board.db" ] || fail "SIGTERM during restic left staged board.db on disk"

setup_case "sigint"
ready_file="$state_dir/restic.ready"
# Launch with default SIGINT disposition (POSIX non-interactive `&` ignores SIGINT).
sigint_rc=0
PATH="$bin_dir:$PATH" \
    TEST_STATE="$state_dir" \
    TEST_RUN_ID=intr \
    TEST_RESTIC_READY="$ready_file" \
    TEST_RESTIC_SLEEP=30 \
    BOARD_RESTIC_ENV="$env_file" \
    BOARD_BACKUP_DB="$data_dir/board.db" \
    BOARD_BACKUP_DIR="$backup_dir" \
    BOARD_BACKUP_COMPOSE_FILE="$compose_file" \
    /usr/bin/perl -e '
        use strict;
        use warnings;
        use Time::HiRes qw(sleep);
        my ($shell, $script, $ready) = @ARGV;
        my $pid = fork();
        die "fork failed: $!" unless defined $pid;
        if ($pid == 0) {
            $SIG{INT} = "DEFAULT";
            exec($shell, $script) or die "exec failed: $!";
        }
        my $tries = 0;
        while (!-e $ready) {
            die "timed out waiting for ready\n" if ++$tries > 200;
            sleep 0.05;
        }
        kill("INT", $pid);
        waitpid($pid, 0);
        exit($? == 0 ? 0 : 1);
    ' "${TEST_SHELL:-sh}" "$backup_script" "$ready_file" || sigint_rc=$?
[ "$sigint_rc" -ne 0 ] || fail "SIGINT run should exit nonzero"
[ ! -e "$backup_dir/board.db" ] || fail "SIGINT during restic left staged board.db on disk"

# 4. board.db.host-backup.lock is released before restic runs, while backup.sh.lock stays
#    held, and a timed-out second backup.sh never deletes the active run's staged board.db.
setup_case "lock-scope-and-timeout"
ready_file="$state_dir/run1.ready"
gate_file="$state_dir/run1.gate"
run_backup_script TEST_RUN_ID=run1 TEST_RESTIC_READY="$ready_file" TEST_RESTIC_GATE="$gate_file" &
run1_pid=$!
wait_for_file "$ready_file"

# board.db.host-backup.lock MUST be free during restic upload so deploy/upgrade-steps.sh is unblocked.
if ! ( PATH="$bin_dir:$PATH" flock -n 9 ) 9>>"$data_dir/board.db.host-backup.lock"; then
    : >"$gate_file"
    wait "$run1_pid" || true
    fail "board.db.host-backup.lock was still held during restic backup"
fi

# backup.sh.lock MUST be held during restic upload.
if ( PATH="$bin_dir:$PATH" flock -n 8 ) 8>>"$backup_dir/backup.sh.lock"; then
    : >"$gate_file"
    wait "$run1_pid" || true
    fail "backup.sh.lock was NOT held during restic backup"
fi

# Timed-out second run (wait=0 and wait=1) must fail cleanly without deleting run1's board.db.
run2_rc=0
run2_err=$(run_backup_script TEST_RUN_ID=run2 BOARD_BACKUP_LOCK_WAIT=0 2>&1) || run2_rc=$?
assert_eq "$run2_rc" "1" "blocked run2 (wait=0) should exit 1"
assert_contains "$run2_err" "$backup_dir/backup.sh.lock" "timeout message should name backup.sh.lock"
assert_contains "$run2_err" "BOARD_BACKUP_LOCK_WAIT" "timeout message should mention BOARD_BACKUP_LOCK_WAIT"
[ -f "$backup_dir/board.db" ] || fail "timed-out second run deleted active run's staged board.db"
assert_eq "$(cat "$backup_dir/board.db")" "run1-payload" "timed-out second run modified active run's staged board.db"

run3_rc=0
run3_err=$(run_backup_script TEST_RUN_ID=run3 BOARD_BACKUP_LOCK_WAIT=1 2>&1) || run3_rc=$?
assert_eq "$run3_rc" "1" "blocked run3 (wait=1) should exit 1"
assert_contains "$run3_err" "timed out after 1s waiting for $backup_dir/backup.sh.lock" "wait=1 timeout stderr"
[ -f "$backup_dir/board.db" ] || fail "wait=1 timed-out run deleted active run's staged board.db"
assert_eq "$(cat "$backup_dir/board.db")" "run1-payload" "wait=1 timed-out run modified active run's staged board.db"

# A blocked second run killed by SIGTERM before acquiring backup.sh.lock must also leave
# the active run's staged board.db untouched.
exec_backup_script TEST_RUN_ID=run4 BOARD_BACKUP_LOCK_WAIT=30 >/dev/null 2>&1 &
run4_pid=$!
sleep 0.2
kill -TERM "$run4_pid"
run4_rc=0
wait "$run4_pid" || run4_rc=$?
[ "$run4_rc" -ne 0 ] || fail "SIGTERM-killed blocked run4 should exit nonzero"
[ -f "$backup_dir/board.db" ] || fail "SIGTERM-killed blocked run4 deleted active run's staged board.db"
assert_eq "$(cat "$backup_dir/board.db")" "run1-payload" "SIGTERM-killed blocked run4 modified active run's staged board.db"

: >"$gate_file"
wait "$run1_pid"
[ ! -e "$backup_dir/board.db" ] || fail "run1 did not remove staged board.db on completion"
assert_eq "$(grep -c '^run1:' "$state_dir/events.log")" "4" "run1 should have all 4 lifecycle events"
if grep -q '^run[234]:' "$state_dir/events.log"; then
    fail "timed-out or interrupted blocked runs should never have invoked docker or restic"
fi

# 5. Overlapping backup.sh runs serialize cleanly across full VACUUM -> restic -> cleanup.
setup_case "concurrent-serialize"
ready_file="$state_dir/run1.ready"
gate_file="$state_dir/run1.gate"
run_backup_script TEST_RUN_ID=run1 BOARD_BACKUP_LOCK_WAIT=10 TEST_RESTIC_READY="$ready_file" TEST_RESTIC_GATE="$gate_file" &
run1_pid=$!
wait_for_file "$ready_file"

run_backup_script TEST_RUN_ID=run2 BOARD_BACKUP_LOCK_WAIT=10 &
run2_pid=$!
sleep 0.3
if grep -q '^run2:' "$state_dir/events.log"; then
    : >"$gate_file"
    wait "$run1_pid" || true
    wait "$run2_pid" || true
    fail "run2 started before run1 finished restic upload and cleanup"
fi
assert_eq "$(cat "$backup_dir/board.db")" "run1-payload" "run1 staged board.db changed while run2 was waiting"

: >"$gate_file"
wait "$run1_pid"
wait "$run2_pid"
[ ! -e "$backup_dir/board.db" ] || fail "serialized runs left staged board.db behind"

expected_events="run1:docker:start
run1:docker:end
run1:restic:start:run1-payload
run1:restic:end:run1-payload
run2:docker:start
run2:docker:end
run2:restic:start:run2-payload
run2:restic:end:run2-payload"
assert_eq "$(cat "$state_dir/events.log")" "$expected_events" "overlapping runs did not serialize cleanly"

# 6. Contention on board.db.host-backup.lock (e.g. deploy/upgrade-steps.sh) is still honored.
setup_case "host-lock-contention"
host_ready="$state_dir/host.ready"
host_gate="$state_dir/host.gate"
(
    PATH="$bin_dir:$PATH" flock -n 9 || exit 99
    : >"$host_ready"
    while [ ! -e "$host_gate" ]; do
        sleep 0.05
    done
) 9>>"$data_dir/board.db.host-backup.lock" &
holder_pid=$!
wait_for_file "$host_ready"

host_rc=0
host_err=$(run_backup_script TEST_RUN_ID=blocked BOARD_BACKUP_LOCK_WAIT=0 2>&1) || host_rc=$?
: >"$host_gate"
wait "$holder_pid"
assert_eq "$host_rc" "1" "host-backup lock timeout should exit 1"
assert_contains "$host_err" "$data_dir/board.db.host-backup.lock" "timeout should name board.db.host-backup.lock"
[ ! -e "$state_dir/events.log" ] || fail "blocked VACUUM should not have invoked docker or restic"

printf 'PASS: deploy/test-backup.sh (6 test suites)\n'
