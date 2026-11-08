# CS 4390 P2P File Sharing – Midterm

Files: `tracker.c` (tracker server), `peer.c` (peer), `common.h` (shared helpers), `makefile`, `setup.sh`.
Only external dependency: the system `md5sum` tool (`md5 -q` on macOS). Needs gcc + pthreads (Linux).

## Build and set up
    ./setup.sh <TRACKER_IP>     # run on BOTH machines (use 127.0.0.1 for a one-machine test)
    make -f makefile            # builds ./tracker and peer1/peer peer2/peer peer3/peer

## Run (two-machine demo)
Machine A (tracker + seed peer1):

    ./tracker                    # terminal 1
    cd peer1 && ./peer           # terminal 2

Machine B (downloader):

    cd peer2 && ./peer

Make sure Machine A's firewall allows ports 3490 (tracker) and 4001 (peer1), and that
`clientThreadConfig.cfg` on machine B has machine A's IP (find it with `hostname -I`).

## Peer prompt commands
| Command | What it does |
|---|---|
| `share data.bin my description` | computes size/MD5/IP, sends `<createtracker ...>` |
| `createtracker filename filesize description md5 ip port` | raw protocol message |
| `updatetracker filename start end ip port` | raw protocol message |
| `REQ LIST` (or `list`) | `<REP LIST X>` file list from tracker |
| `GET data.bin.track` | fetches tracker file, verifies MD5, caches it, auto-downloads the file in 1024-byte chunks with 3 threads |
| `update` | sends updatetracker for every file in the shared folder now |

## Config files
* `sconfig` (tracker): port, shared dir (`torrents`)
* `clientThreadConfig.cfg`: tracker port, tracker IP, update interval (seconds, default 900 = 15 min)
* `serverThreadConfig.cfg`: peer listening port, shared folder

## Design notes / assumptions
* Tracker: one detached thread per connection, one request per connection, mutex around `.track` files.
* Peer-to-peer chunk protocol (spec leaves it open): `<GET name start size>` -> `<GET ok N>` + N bytes, or `<GET invalid>` if size > 1024.
* Downloader: segments claimed sequentially, peer with newest timestamp chosen, stale/dead peers skipped.
* Incomplete downloads are kept as `shared/<file>.part`. (Resume-on-restart is still TODO.)
