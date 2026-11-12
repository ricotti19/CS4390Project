# CS 4390 P2P File Sharing – Project – Midterm Checkpoint Report

## Group Members
* Desai, Suha
* Gudipati, Sanvi
* Haider, Khadija
* Komaragiri, Laxmi
* Shenoj, Shriya

## 1. What has been done
* **Tracker server (tracker.c):** A multithreaded TCP server that starts a new worker thread for each connection. It reads its port and shared directory from `sconfig`. It implements `createtracker`, `updatetracker`, `REQ LIST` and `GET filename.track` with the exact message formats from the spec (`succ`/`fail`/`ferr`, `<REP LIST X>`, `<REP GET BEGIN>` ... `<REP GET END md5>`). It creates and updates `.track` files (peer list with timestamps) and removes dead peers.
* **Peer program (peer.c):** A server thread that serves file chunks to other peers (and rejects chunk sizes over 1024 bytes with `<GET invalid>`), an updater thread that sends periodic `updatetracker` messages (interval read from `clientThreadConfig.cfg`), and an interactive prompt for manually testing the four commands.
* **File download:** After `GET file.track`, the peer verifies the tracker file’s MD5 and caches it. It then downloads the file in 1024-byte segments using 3 parallel threads, choosing the peer with the newest timestamp and skipping unreachable peers. It verifies the final MD5, then registers itself with the tracker as a seed.
* **Demo:** The tracker and `peer1` ran on Machine A and `peer2` on Machine B (a different laptop on the same network). All four commands were tested manually, and a 1 MB file was transferred with a matching MD5.

## 2. What is left
* Resuming incomplete downloads when a peer restarts, and re-fetching the latest tracker file periodically.
* Updating the tracker after each completed segment (currently after the whole file or the periodic update).
* Spreading segments more evenly across several peers, and more thorough error handling and testing.
* Final report, documentation polish, and the final demo.

## 3. Role of each member

* **Suha:** - Operated machine B + the screenshot on slide 4
* **Sanvi:** - Refactored comments/report, fixed bugs/added edge cases in code
* **Khadija:** - 
* **Laxmi (Akshaya):** - worked on peer.c code for downloading files, Refactored comments/report, fixed bugs/added edge cases in setup.sh and tracker.c
* **Shriya:** - Operated machine A, report first draft, rest of the screenshots, fixed bugs/added edge cases in code


## 4. Tools and external resources
* Written in C with POSIX sockets and pthreads.
* [Oracle Architecture Documentation](https://docs.oracle.com/cd/E19048-01/chorus5/806-6897/architecture-9/index.html)
* MD5 uses the system `md5sum`/`md5` tool.
* [Linux `md5sum` manual](https://man7.org/linux/man-pages/man1/md5sum.1.html)
