#!/usr/bin/env bash
# Runs the 13 rows (Details 1 §5.4 + Details 2 §4) unattended.
# From the repo root:   make && tests/selfcheck.sh      (TEAM=14 PORT=5000 by default)
cd "$(dirname "$0")/.." || exit 1
PORT=${PORT:-5000}
TEAM=${TEAM:-14}
C="./client 127.0.0.1 $PORT"
pass=0; fail=0
SPID=""; WPID=""

ok()  { echo "PASS  $1"; pass=$((pass+1)); }
bad() { echo "FAIL  $1   ($2)"; fail=$((fail+1)); }
expect() { if [ "$2" = "$3" ]; then ok "$1"; else bad "$1" "expected [$2] got [$3]"; fi; }
first() { head -n1; }
quiet_wait() { { wait "$1"; } 2>/dev/null; }

start_server() { ./server $PORT >>tests/server.out 2>&1 & SPID=$!; sleep 0.5; }
start_worker() { ./worker 127.0.0.1 $PORT "${1:-1}" >>tests/worker.out 2>&1 & WPID=$!; sleep 0.5; }
cleanup() {
    [ -n "$SPID" ] && kill -9 "$SPID" 2>/dev/null
    [ -n "$WPID" ] && kill -9 "$WPID" 2>/dev/null
    pkill -f "sleep 100" 2>/dev/null; pkill -f "sleep 30" 2>/dev/null
    true
}
trap cleanup EXIT

# status of $1 must become $2 within $3 seconds
wait_status() {
    local i
    for ((i = 0; i < $3 * 5; i++)); do
        [ "$($C status "$1" | first)" = "$1 $2" ] && return 0
        sleep 0.2
    done
    return 1
}

rm -f jobs.log tests/server.out tests/worker.out; rm -rf out

# ---- 1
make -s >/dev/null 2>&1
[ -x server ] && [ -x worker ] && [ -x client ] && have=1 || have=0
start_server; start_worker 1
if [ $have = 1 ] && grep -q "listening" tests/server.out && grep -q "connected" tests/worker.out
then ok "row 1  build + start lines"; else bad "row 1  build + start lines" "see tests/*.out"; fi

# ---- 2
id=$($C submit "echo hello" 10 | first); sleep 2
expect "row 2  status" "$id DONE 0" "$($C status "$id" | first)"
expect "row 2  fetch"  "hello" "$($C fetch "$id" | first)"

# ---- 3
a=$($C submit "exit 3" 10 | first); b=$($C submit "ls /nonexistent" 10 | first); sleep 3
expect "row 3  exit 3" "$a DONE 3" "$($C status "$a" | first)"
expect "row 3  ls fails" "$b DONE 2" "$($C status "$b" | first)"
if $C fetch "$b" | grep -q "No such file"; then ok "row 3  fetch has 'No such file'"; else bad "row 3  fetch" "no text"; fi

# ---- 4
id=$($C submit "sleep 100" 2 | first); sleep 4
expect "row 4  timeout" "$id KILLED TIMEOUT" "$($C status "$id" | first)"
expect "row 4  no sleep 100 left" "" "$(pgrep -xf 'sleep 100')"

# ---- 5
id=$($C submit "sleep 30" 60 | first); sleep 1
expect "row 5  running" "$id RUNNING" "$($C status "$id" | first)"
expect "row 5  cancel" "$id CANCELLED" "$($C cancel "$id" | first)"
expect "row 5  status" "$id CANCELLED" "$($C status "$id" | first)"
sleep 0.5
expect "row 5  nothing running" "" "$(pgrep -xf 'sleep 30')"

# ---- 6  (K = 1)
ids=(); for i in 1 2 3; do ids+=("$($C submit "sleep 3" 10 | first)"); done
max=0; t0=$SECONDS; alldone=0
while [ $((SECONDS - t0)) -lt 14 ]; do
    cnt=$(pgrep -xfc "sleep 3"); [ "$cnt" -gt "$max" ] && max=$cnt
    alldone=1; for i in "${ids[@]}"; do [ "$($C status "$i" | first)" = "$i DONE 0" ] || alldone=0; done
    [ $alldone = 1 ] && break; sleep 0.5
done
if [ "$max" -le 1 ] && [ $alldone = 1 ] && [ $((SECONDS - t0)) -le 12 ]
then ok "row 6  K=1 (max parallel $max, $((SECONDS - t0))s)"; else bad "row 6  K=1" "max=$max alldone=$alldone"; fi

# ---- 7
rm -f tests/id.*; pids=(); t0=$SECONDS
for i in 1 2 3 4 5 6 7 8; do ( $C submit "sleep 2" 10 | first > tests/id.$i ) & pids+=($!); done
wait "${pids[@]}"
n=$(cat tests/id.* | sort -u | grep -c .)
if [ "$n" = 8 ] && [ $((SECONDS - t0)) -le 2 ]; then ok "row 7  eight distinct ids within 2 s"; else bad "row 7  ids" "distinct=$n"; fi
allok=1; t0=$SECONDS
while [ $((SECONDS - t0)) -lt 25 ]; do
    allok=1; for f in tests/id.*; do i=$(cat "$f"); [ "$($C status "$i" | first)" = "$i DONE 0" ] || allok=0; done
    [ $allok = 1 ] && break; sleep 0.5
done
if [ $allok = 1 ]; then ok "row 7  all eight DONE 0 within 25 s"; else bad "row 7  all DONE" "timeout"; fi
rm -f tests/id.*

# ---- 8  (a silent connection must not block anybody)
exec 9<>/dev/tcp/127.0.0.1/$PORT
id=$(timeout 3 $C submit "echo x" 10 | first)
if [[ "$id" == T$TEAM-* ]]; then ok "row 8  submit while a client is silent"; else bad "row 8" "got [$id]"; fi
exec 9>&-

# ---- 9
out=$($C status T$TEAM-99999 | first); rc=${PIPESTATUS[0]}
$C status T$TEAM-99999 >/dev/null; rc=$?
expect "row 9  unknown id" "T$TEAM-99999 UNKNOWN" "$out"; expect "row 9  exit code" 2 "$rc"

# ---- 10 / 11  (zombies and descriptors; 100 echo jobs)
fds() { ls /proc/$1/fd | wc -l; }
s0=$(fds $SPID); w0=$(fds $WPID)
for i in $(seq 100); do last=$($C submit "echo hi" 10 | first); done
wait_status "$last" "DONE 0" 40 || echo "  (last of 100 not DONE yet)"
sleep 1
s1=$(fds $SPID); w1=$(fds $WPID)
expect "row 11 server fds before=after" "$s0" "$s1"
expect "row 11 worker fds before=after" "$w0" "$w1"
expect "row 10 no zombie under the worker" 0 "$(ps -o stat= --ppid $WPID | grep -c Z)"

# ---- 12
id=$($C submit "sleep 30" 60 | first); sleep 1
kill -TERM $WPID; sleep 2
expect "row 12 worker killed the job" "$id KILLED SIGNAL 9" "$($C status "$id" | first)"
expect "row 12 nothing running" "" "$(pgrep -xf 'sleep 30')"
if kill -0 $WPID 2>/dev/null; then bad "row 12 worker exited" "still alive"; else ok "row 12 worker exited"; fi
quiet_wait $WPID
expect "row 12 no zombie under the worker" 0 "$(ps -o stat= --ppid $WPID 2>/dev/null | grep -c Z)"
kill -TERM $SPID; t0=$(date +%s.%N); gone=0
for i in $(seq 25); do kill -0 $SPID 2>/dev/null || { gone=1; break; }; sleep 0.1; done
if [ $gone = 1 ]; then ok "row 12 server exited within 2 s"; else bad "row 12 server exit" "still alive after 2.5 s"; fi
quiet_wait $SPID
: > tests/server.out; start_server; sleep 0.5
if kill -0 $SPID 2>/dev/null && ! grep -q "already in use" tests/server.out
then ok "row 12 new server starts at once"; else bad "row 12 new server" "$(cat tests/server.out)"; fi

# ---- 13  (the journal)
kill -9 $SPID 2>/dev/null; quiet_wait $SPID; rm -f jobs.log
start_server; start_worker 1
A=$($C submit "echo a" 10 | first); sleep 2
B=$($C submit "sleep 4" 20 | first); Cc=$($C submit "echo c" 10 | first); sleep 1
kill -9 $SPID; kill -TERM $WPID; quiet_wait $SPID; quiet_wait $WPID
start_server; start_worker 1
sleep 12
expect "row 13 A" "$A DONE 0" "$($C status "$A" | first)"
expect "row 13 B (ran again)" "$B DONE 0" "$($C status "$B" | first)"
expect "row 13 C" "$Cc DONE 0" "$($C status "$Cc" | first)"
expect "row 13 fetch A" "a" "$($C fetch "$A" | first)"
expect "row 13 fetch C" "c" "$($C fetch "$Cc" | first)"
D=$($C submit "echo d" 10 | first)
if [ -n "$D" ] && [ "$D" != "$A" ] && [ "$D" != "$B" ] && [ "$D" != "$Cc" ]
then ok "row 13 D is a new id ($D)"; else bad "row 13 D" "got [$D]"; fi

echo; echo "passed $pass, failed $fail"
[ $fail = 0 ]
