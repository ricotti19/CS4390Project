#!/usr/bin/env bash
# run_demo.sh - starts the demo timeline. Usage: ./run_demo.sh
# Timeline: 0s peers 1,2 | 30s peers 3-8 | 90s peers 9-13 | after that kill peers 1,2
# All timings are variables at the top (no hardcoded values buried in the code).

T_GROUP1=30      # seconds after start: peers 3-8 begin
T_GROUP2=90      # seconds after start: peers 9-13 begin
T_KILL_DELAY=5   # seconds after peers 9-13 start: terminate peers 1 and 2
SMALL=small.bin
LARGE=large.bin
LOGDIR=logs

cd "$(dirname "$0")"
rm -f peer{3..13}/shared/* peer{3..13}/cache/*
mkdir -p "$LOGDIR"
rm -f "$LOGDIR"/*.log

start_seed() {   # $1 = peer number, $2 = file to share
    ( cd "peer$1" && exec ./peer share "$2" ) > "$LOGDIR/peer$1.log" 2>&1 &
    eval "PID$1=$!"
}
start_leech() {  # $1 = peer number
    ( cd "peer$1" && exec ./peer fetch "$SMALL" "$LARGE" ) > "$LOGDIR/peer$1.log" 2>&1 &
}

echo "t=0s: starting Peer1 (shares $SMALL) and Peer2 (shares $LARGE)"
start_seed 1 "$SMALL"
start_seed 2 "$LARGE"
sleep 2
cat "$LOGDIR/peer1.log" "$LOGDIR/peer2.log"

sleep $((T_GROUP1 - 2))
echo "t=${T_GROUP1}s: starting Peers 3-8"
for i in 3 4 5 6 7 8; do start_leech $i; done

sleep $((T_GROUP2 - T_GROUP1))
echo "t=${T_GROUP2}s: starting Peers 9-13"
for i in 9 10 11 12 13; do start_leech $i; done

until grep -q "large.bin download complete" "$LOGDIR"/peer{3..8}.log 2>/dev/null; do sleep 1; done
sleep $T_KILL_DELAY
kill -TERM "$PID1" "$PID2" 2>/dev/null
sleep 1
tail -n 1 "$LOGDIR/peer1.log" "$LOGDIR/peer2.log"

echo "Peers 1 and 2 terminated. Peers 3-13 keep downloading from each other."
echo "Watch live:  tail -f $LOGDIR/peer5.log     Logs in $LOGDIR/"
wait
