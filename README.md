# CS 4390 P2P File Sharing Project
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

## Project Architecture and Code Design

### Tracker Server (`tracker.c`)
The tracker is responsible for maintaining information about files available in the peer-to-peer network. It handles incoming TCP connections using separate threads, processes file registration and update requests, and provides information about available files and peers.

### Peer Application (`peer.c`)
Each peer acts as both a client and a server. As a client, it contacts the tracker, requests file information, and downloads file segments from other peers. As a server, it responds to requests from other peers by providing available file data.

### File Download Process
The downloader retrieves file information from the tracker and downloads the file using multiple threads. Files are transferred in chunks of up to 1024 bytes. The current design uses peer timestamps to help select download sources.

### Configuration
The system uses configuration files for network settings, including tracker addresses, listening ports, shared directories, and update intervals. This allows the application to be configured for different machines without changing its source code.

## Large File Download Testing

### Objective
Test the peer-to-peer file-sharing system using a large file that requires at least 80 seconds (1 minute and 20 seconds) to download.

### Test Procedure
1. Generate a large binary test file.
2. Start the tracker server.
3. Start the source peer and register the test file.
4. Start another peer to download the file.
5. Measure the total download duration.
6. Verify that the downloaded file matches the original file.
7. Record the file size, number of peers, download time, and test results.

### Test Results
- Test file: `large_test_1500.bin`
- File size: 1,610,612,736 bytes (1.5 GiB)
- Number of peers: 2 (Peer 1 and Peer 2)
- Test environment: Ubuntu WSL2, localhost (127.0.0.1)
- Download threads: 3
- Download progress: 100%
- Observed test interval: 136 seconds (2 minutes 16 seconds)
- Timing method: Manual timestamps, including terminal switching overhead
- File integrity: MD5 verified successfully
- Tracker updates: Successful
- Test status: File transfer successful; exact download duration not independently verified

## References
- Linux Manual Pages: https://man7.org/linux/man-pages/
- GNU GCC Documentation: https://gcc.gnu.org/onlinedocs/
- POSIX Threads Documentation: https://man7.org/linux/man-pages/man7/pthreads.7.html

These are reference resources for the project documentation. The team should confirm which resources were actually consulted before submitting the final report. 
