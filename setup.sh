#!/usr/bin/env bash
set -euo pipefail
#turns on three strict safety modes in Bash
#      a.      -e (errexit) — Exit immediately on command failure
#.     b.      -u (nounset) — Treat unset variables as an error
#.     c.      -o pipefail — Return the exit status of ANY command in the pipeline that failed rather than just the last 


# setup.sh <TRACKER_IP>
# Creates the config files, shared folders and test files.
#   Same machine test : ./setup.sh 127.0.0.1 (tracker IP)
#   Two-machine demo  : ./setup.sh 192.168.1.20  (IP of the machine running ./tracker)
# One'd run it on both machines with the same tracker IP

if [[ -z "${1:-}" ]]; then
    echo "Error: Tracker IP not provided!" >&2
    echo "Usage (single machine) : $0 127.0.0.1" >&2
    echo "Usage (two machines)   : $0 <TRACKER_IP>" >&2
    exit 1
fi

TRACKER_IP="$1"
TRACKER_PORT=3490
PEER_TIMEOUT=1800   # seconds of silence before the tracker drops a peer

# Basic IPv4 format validation (prevents typos like 192.168.1)
if [[ ! "$TRACKER_IP" =~ ^[0-9]+\.[0-9]+\.[0-9]+\.[0-9]+$ ]]; then
    echo "Error: '$TRACKER_IP' does not look like a valid IPv4 address." >&2
    exit 1
fi

# Tracker config: line1 = port, line2 = shared dir for .track files, line3 = dead-peer timeout (s)
printf "%s\ntorrents\n%s\n" "$TRACKER_PORT" "$PEER_TIMEOUT" > sconfig
mkdir -p torrents

# Generate peer directories and config files
for i in $(seq 1 13); do
    p=peer$i
    mkdir -p $p/shared $p/cache
    printf "%s\n%s\n900\n" "$TRACKER_PORT" "$TRACKER_IP" > $p/clientThreadConfig.cfg
    printf "%s\nshared\n" "$((4000 + i))" > $p/serverThreadConfig.cfg
    printf "1200\n" > $p/serveDelay.cfg  
done

# Peer 1 shares only the small file (Peer 2's large file comes from generate_test_file.sh)
if [[ ! -f peer1/shared/small.bin ]]; then
    head -c 1048576 /dev/urandom > peer1/shared/small.bin
fi

echo "Setup done for 13 peers. Tracker = $TRACKER_IP:$TRACKER_PORT"
