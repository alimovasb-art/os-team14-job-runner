#!/bin/bash
# Records a real policy trace for report section 3 (about 75 s).
# Run from the repository root after make: bash tests/trace_policy.sh
# Shows that priority 9 jumps the queue and that aging lets a waiting
# priority-0 job overtake a stream of fresh priority-5 jobs.
cd "$(dirname "$0")/.." || exit 1
rm -rf trace && mkdir trace && cd trace || exit 1
../server 5000 > server.log 2>&1 &
SERVER=$!
sleep 0.3
C="../client 127.0.0.1 5000"
$C submit "sleep 2" 30 0 > /dev/null    # waits with the lowest priority
$C submit "sleep 2" 30 9 > /dev/null    # jumps over it
$C submit "sleep 2" 30 5 > /dev/null
../worker 127.0.0.1 5000 1 > worker.log 2>&1 &
WORKER=$!
for n in $(seq 32); do
    $C submit "sleep 2" 30 5 > /dev/null
    sleep 2
done
sleep 6
kill -TERM $WORKER
sleep 1
kill -TERM $SERVER
grep DISPATCH server.log
