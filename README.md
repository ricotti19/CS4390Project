# CS 4390 P2P File Sharing Project
Files: `tracker.c` (tracker server), `peer.c` (peer), `common.h` (shared helpers), `makefile`, `setup.sh`.
Only external dependency: the system `md5sum` tool (`md5 -q` on macOS). Needs gcc + pthreads (Linux).

## Build and set up
    ./setup.sh <TRACKER_IP>     # run on BOTH machines (use 127.0.0.1 for a one-machine test)
    make -f makefile            # builds ./tracker and peer1/peer peer2/peer peer3/peer


## Run (Final 13-Peer Two-Machine Demo)

Connect both computers to the same network.

### Machine A (Tracker Server)

    bash setup.sh <TRACKER_IP>
    make -f makefile
    rm -f torrents/*.track
    ./tracker

### Machine B (All 13 Peers)

Use Machine A's actual IP address as TRACKER_IP.

    bash setup.sh <TRACKER_IP>
    make -f makefile
    bash generate_test_file.sh

Verify that Peer 1 shares only small.bin and Peer 2
shares only large.bin.

Start the automated demonstration:

    bash run_demo.sh

### Demo Timeline

- 0 seconds: Start Peers 1 and 2.
- 30 seconds: Start Peers 3-8.
- 90 seconds: Start Peers 9-13.
- Terminate Peers 1 and 2 after a large-file download
  completes in the first downloading group and the
  five-second delay passes.
- Remaining peers continue downloading from each other.

### Monitor Download Activity

    tail -f logs/peer13.log

### Verify Downloaded Files

    for i in {3..13}; do
        ls -lh peer$i/shared/
    done

### Verify MD5 Checksums

    md5sum peer2/shared/large.bin peer13/shared/large.bin

Both MD5 checksums must match.

Machine A uses tracker port 3490.
Machine B uses peer ports 4001-4013.
Ensure the required TCP connections are permitted.
Replace TRACKER_IP with Machine A's actual reachable IP.
Use 127.0.0.1 only for local testing.

The two-computer setup and minimum 80-second download
duration still require validation.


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

### Test File Generation

The original test file was generated using the following command from the project root:

```bash
dd if=/dev/urandom of=peer1/shared/large_test_1500.bin bs=1M count=1536
```

This command generates a 1.5 GiB binary file containing random data.

A reproducible file generation script, `generate_test_file.sh`, is included in the project. Run it using:

```bash
chmod +x generate_test_file.sh
./generate_test_file.sh
```

The script preserves the existing test file if it is already present and displays its size and MD5 checksum.

### Test Procedure

1. Generate the large binary test file.
2. Start the tracker server using `./tracker`.
3. Start the source peer using `cd peer1 && ./peer`.
4. Register the test file at the peer prompt:

   ```
   share large_test_1500.bin Large file transfer test
   ```

5. Start the downloading peer in a separate terminal using `cd peer2 && ./peer` from the project root.
6. Request the file at the peer prompt:

   ```
   GET large_test_1500.bin.track
   ```

7. Measure the download duration.
8. Verify file integrity by comparing the original and downloaded file checksums from the project root:

   ```bash
   md5sum peer1/shared/large_test_1500.bin peer2/shared/large_test_1500.bin
   ```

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

## Notes
• .sh files: Human-readable shell script interpreted line-by-line by the OS to automate commands

• .c files: The C source code that must be compiled into machine code before execution

• .bin files: Non-readable compiled binary data / machine code executed directly by hardware/installers



## Final Demo Testing (13 Peers)

### Test Environment

- Test date: December 7, 2026
- Operating system: Ubuntu WSL2
- Network: Localhost (127.0.0.1)
- Total peers: 13
- Small file: small.bin (1 MiB)
- Large file: large.bin (200 MiB)

### Test Results

- Tracker and all 13 peer executables compiled successfully.
- Peers 1 and 2 registered their files successfully.
- Peers 3–8 started at 30 seconds.
- Peers 9–13 started at 90 seconds.
- Peers 1 and 2 terminated successfully.
- All 11 downloading peers received both files.
- All 22 downloaded files passed byte-by-byte verification.
- Peer 13 downloaded segments from Peers 3, 4, and 5.

### MD5 Verification

The original large file from Peer 2 and the downloaded
large file from Peer 13 produced matching MD5 checksums:

`3278bf825caa374a94f8ee4dc251c5e7`

### Remaining Testing

- Verify the minimum 80-second download requirement.
- Verify transfer timing after seed termination.
- Rehearse the final demo using two physical computers.
- Verify the complete demonstration fits within five minutes.
