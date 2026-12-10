# CS 4390 P2P File Sharing Project

A multi-threaded peer-to-peer (P2P) file-sharing system written in C using POSIX sockets and `pthreads`, with a centralized tracker server (`tracker.c`), peer client/server nodes (`peer.c`), shared helpers (`common.h`), build automation (`makefile`), and setup/demo scripts (`setup.sh`, `generate_test_file.sh`, `run_demo.sh`).

## Group Members & Roles (Sorted by Last Name)

- **Desai, Suha:** Operated Machine B and captured the slide 4 screenshot; overhauled the P2P download engine in `peer.c` so peers can upload pieces concurrently while downloading, refresh tracker state without blocking, select peers across threads, and resume crashed downloads; validated cross-laptop compatibility and contributed to the report.
- **Gudipati, Sanvi:** Hardened `tracker.c`, removed hardcoded defaults in favor of a 3-line `sconfig` format (port, shared directory, and configurable dead-peer timeout), added line-specific config validation and strict input/file/socket/thread error handling, refactored comments/report sections and edge cases, ran testing, operated a backup laptop for the live demo, and contributed to the report.
- **Haider, Khadija:** Reviewed project progress, created the test file generator script for large `.bin` transfers, verified transfer results, updated the README with progress and 13-peer test details, and contributed to the report.
- **Komaragiri, Laxmi (Akshaya):** Implemented `peer.c` download logic, crash recovery on startup (scanning cache and shared directories for incomplete files to fetch only missing byte ranges), and periodic tracker refreshes scoped to incomplete files; fixed bugs/edge cases in `setup.sh`, `tracker.c`, and `download_file`/typos; refactored comments/report sections, ran testing, operated a backup laptop for the live demo, and contributed to the report.
- **Shenoj, Shriya:** Operated Machine A (primary live demo machine), drafted the report, captured the remaining screenshots, integrated repository PRs, fixed bugs/edge cases and optimized `peer.c`, built `run_demo.sh` for the 13-peer demo timeline, refactored `setup.sh` and `makefile` for all 13 peer binaries, adjusted test file generation for Peer 2, verified download completion, and contributed to the report.

## Repository & Project Links

- **GitHub Repository:** https://github.com/ricotti19/CS4390Project
- **Midterm Slideshow:** https://docs.google.com/presentation/d/14lijPkG2j0uwb2Ss7abz18dsaPyjHJsIE1dhwh0uHaM/edit?slide=id.h56807e703f178508_0_78#slide=id.h56807e703f178508_0_78

## Project Architecture & Code Design

### Tracker Server (`tracker.c`)
- **Config & Startup:** `config_file()` reads and validates config values; `load_config()` loads the server port, shared `.track` directory, and dead-peer timeout from `sconfig`; `main()` ignores `SIGPIPE`, initializes `shared_dir`, sets up the TCP listener (`socket`, `SO_REUSEADDR`, `bind`, `listen`), and accepts connections into detached per-connection worker threads.
- **Validation & Reply Helpers:** `reply()` formats/sends responses and checks send completion; `valid_md5()` checks for a 32-character hex digest; `valid_Ip()` validates IPv4 strings with `inet_pton(AF_INET, ...)`; `valid_port()` parses and bounds-checks ports (`1..65535`).
- **Track & Command Handlers:** `Update_track()` atomically rewrites `<path>` via `<path>.tmp` and `rename()` while refreshing peer byte ranges/timestamps and pruning expired peers; `Handle_createtracker()` registers complete shared files; `Handle_updatetracker()` updates active peer ranges/timestamps; `Handle_list()` scans `*.track` files in `shared_dir`; `Handle_get()` validates `.track` names, reads/hashes under `file_lock`, releases the lock before sending over the socket, and streams the `.track` payload with MD5 footer.

### Peer Application (`peer.c`)
- **Initialization & Crash Resume:** Reads peer configuration (`clientThreadConfig.cfg`, `serverThreadConfig.cfg`, and delay/thread settings), starts the peer server listener and periodic tracker updater, checks local tracker cache and shared/`.part` files on startup, and resumes missing byte ranges.
- **Tracker Interaction:** Sends `createtracker` when seeding complete files, `REQ LIST` to discover available `.track` files, `GET <file>.track` to fetch and MD5-verify tracker metadata before caching, and `updatetracker` periodically (and upon completing segments) with current byte ranges and timestamps.
- **Concurrent Chunk Transfer & Serving:** Spawns downloader threads (default 3 threads) to claim sequential/mutually exclusive segments in chunks up to 1024 bytes, preferring peers with the newest timestamps and re-fetching `.track` / retrying if peers become unavailable; writes segments to `shared/<file>.part`, runs final MD5 verification before renaming to `shared/<file>`, and serves finished segments from a peer server thread.

### Configuration Files
- `sconfig` (tracker): 3 required lines — port number (`1..65535`), shared directory for `.track` files (e.g., `torrents`), and dead-peer timeout in seconds (e.g., `1800`).
- `clientThreadConfig.cfg`: tracker port, tracker IP address, and update interval in seconds (e.g., `900`).
- `serverThreadConfig.cfg`: peer listening port (e.g., `4001`–`4013`) and shared directory path.

## Protocol & Peer Commands

| Command / Message | Behavior |
|---|---|
| `share <file> <description>` | Computes file size, MD5, and local IP/port, then sends `<createtracker ...>` to the tracker |
| `createtracker <filename> <filesize> <description> <md5> <ip> <port>` | Registers a new `.track` entry with the tracker |
| `updatetracker <filename> <start_bytes> <end_bytes> <ip> <port>` | Adds/refreshes peer byte range and timestamp in `<filename>.track` and prunes dead peers |
| `REQ LIST` | Requests available `.track` files (`<REP LIST X>`, indexed entries, `<REP END LIST>`) |
| `GET <filename.track>` | Retrieves `.track` file (`<REP BEGIN GET>`, content, `<REP END FileMD5 GET>`), verifies MD5, caches it, and starts concurrent 1024-byte chunk downloads |
| Peer chunk transfer (`GET <name> <start> <size>`) | Transfers up to 1024 bytes (`<GET ok N>` + `N` bytes, or `<GET invalid>` if `size > 1024`) |

## Build, Installation & Running Guide

### 1. Build & Generate Test Files
- **Compiler flags:** Built with `gcc -Wall -Wextra -O2 -pthread` via `makefile`.
- **Dependencies:** C standard library, POSIX sockets/`pthreads`, `make`, `bash`, and `md5sum` (Linux) or `md5 -q` (macOS).
- Run `make -f makefile` to build `./tracker` and peer binaries across `peer1`–`peer13`.
- Run `./generate_test_file.sh` (or generate `small.bin` / `large.bin` in `peer1/shared` and `peer2/shared`) before running the demo.

### 2. Two-Machine Demo Workflow (Tracker & 13 Peers)
1. **Check network & IP addresses:** On the tracker machine (e.g., `10.84.196.132`), run `ipconfig getifaddr en0` (macOS) to get the reachable IP on the shared network/hotspot.
2. **Configure & start the tracker:** Verify the 3-line `sconfig`, clear stale track files with `rm -f torrents/*.track`, and start `./tracker` (listening on port `3490`).
3. **Prepare & start peers:** On the peer machine (e.g., `10.84.196.163`), verify peer configs and shared test files (`small.bin` on Peer 1, `large.bin` on Peer 2), stop stray peer processes (`pkill peer`), clear old logs (`rm -rf logs`), and optionally check TCP connectivity with `nc -vz <TRACKER_IP> 3490` before starting.
4. **Run the automated 13-peer timeline (`./run_demo.sh`):**
   - `t = 0s`: Start Peers 1 and 2 (`createtracker` for `small.bin` and `large.bin`).
   - `t = 30s`: Start Peers 3–8 (`LIST`, `GET`, and chunk downloads).
   - `t = 90s`: Start Peers 9–13, then terminate Peers 1 and 2 after a large-file download completes in the first downloading group plus the 5-second delay while Peers 3–13 continue exchanging segments.
5. **Verify completion & integrity:** Monitor `logs/peer5.log` or `logs/peer13.log`, confirm downloaded files in `peer{3..13}/shared/`, check `grep -c "download complete" logs/peer{3..13}.log`, confirm `grep -rn "unavailable\|incomplete" logs/*.log` finds no errors, and verify matching MD5 checksums across source and downloaded files.

## Verification & Testing Summary

- **13-Peer Localhost Test (Dec 7, 2026):** Compiled tracker and all 13 peer binaries; Peers 1–2 registered files, Peers 3–8 started at `30s`, Peers 9–13 started at `90s`, Peers 1–2 terminated cleanly, all 11 downloading peers received both files, and `large.bin` MD5 verified (`3278bf825caa374a94f8ee4dc251c5e7`).
- **Two-Machine / 13-Peer Runs:** Verified two-machine connectivity (`10.84.196.132:3490` tracker and `10.84.196.163` peer host running Peers 1–13 on ports `4001`–`4013`), `createtracker` responses, `t=30s`/`90s` progression, peer termination, multi-peer chunk downloads (including Peer 5 downloading `large.bin` from `10.84.196.163:4002`), end-to-end completion (`207s` / `287s` runs), and matching `large.bin` MD5 digests (`1e4734d0af8be70f8b678842376c32f7`).

## References & Tools

- Beej, Brian "Beej". *Beej's Guide to Network Programming: Using Internet Sockets* (1995–2001).
- Oracle Solaris / POSIX Architecture & Network Reference: https://docs.oracle.com/cd/E19048-01/chorus5/806-6897/architecture-9/index.html
- Linux Manual Pages (`pthreads`, `md5sum`): https://man7.org/linux/man-pages/ and https://man7.org/linux/man-pages/man1/md5sum.1.html
- GNU GCC Documentation: https://gcc.gnu.org/onlinedocs/
- Standard C headers (`<stdio.h>`, `<stdlib.h>`, `<string.h>`, `<ctype.h>`, `<errno.h>`, `<limits.h>`, `<time.h>`, `<stdarg.h>`, `<stdint.h>`, `<signal.h>`), POSIX headers (`<sys/socket.h>`, `<netinet/in.h>`, `<netinet/tcp.h>`, `<arpa/inet.h>`, `<pthread.h>`, `<unistd.h>`, `<fcntl.h>`, `<dirent.h>`, `<sys/stat.h>`, `<sys/types.h>`, `<sys/select.h>`, `<sys/time.h>`, `<strings.h>`), build/script tools (`gcc`, `make`, `bash`), and diagnostic utilities (`nc`, `ping`, `lsof`, `stat`, `dd`, `grep`, `pkill`, `caffeinate`, `md5sum` / `md5`).
```[cite: 5, 6, 7, 8, 9]
