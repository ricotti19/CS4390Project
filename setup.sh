#!/bin/bash
# setup.sh [TRACKER_IP]
# Creates the config files, shared folders and test files.
#   Same machine test : ./setup.sh               (tracker IP = 127.0.0.1)
#   Two-machine demo  : ./setup.sh 192.168.1.20  (IP of the machine running ./tracker)
# Run it on BOTH machines with the same tracker IP.
if [ -z "$1" ]; then
    echo "Error: Tracker IP not provided!"
    echo "Usage for single machine : ./setup.sh 127.0.0.1"
    echo "Usage for two-machine    : ./setup.sh <TRACKER_IP>"
    exit 1
fi 

TRACKER_IP=$1
TRACKER_PORT=3490

# tracker config: line1 = port, line2 = shared dir for .track files
printf "%s\ntorrents\n" "$TRACKER_PORT" > sconfig
mkdir -p torrents

i=1
for p in peer1 peer2 peer3; do
    mkdir -p $p/shared $p/cache
    # tracker port, tracker IP, updatetracker interval in seconds (900 = 15 min default)
    printf "%s\n%s\n900\n" "$TRACKER_PORT" "$TRACKER_IP" > $p/clientThreadConfig.cfg
    # this peer's listening port, shared folder
    printf "%s\nshared\n" "$((4000 + i))" > $p/serverThreadConfig.cfg
    i=$((i + 1))
done

# test files that peer1 will seed
[ -f peer1/shared/hello.txt ] || { for n in $(seq 1 200); do echo "line $n: hello from peer1, P2P midterm test file"; done > peer1/shared/hello.txt; }
[ -f peer1/shared/data.bin ]  || head -c 1048576 /dev/urandom > peer1/shared/data.bin
echo "Setup done. Tracker IP = $TRACKER_IP, port = $TRACKER_PORT"
