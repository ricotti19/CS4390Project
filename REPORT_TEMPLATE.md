# CS 4390 Computer Networks – P2P File Sharing: Midterm Report -- *Only a Draft*

**Group members (sorted by last name):**
1. Shenoj, Shriya
2. Komaragiri, Akshaya
3. Gudipati, Sanvi
4. Desai, Suha
5. Haider, Khadija

## 1. What has been done
* **Tracker server (tracker.c)** – multi-threaded TCP server (one worker thread per connection). Reads port and shared directory from `sconfig`. Implements `createtracker`, `updatetracker`, `REQ LIST` and `GET filename.track` with the exact message formats from the spec (`succ/fail/ferr`, `<REP LIST X>`, `<REP GET BEGIN>` ... `<REP GET END md5>`). Creates and updates `.track` files (peer list with timestamps; dead peers removed).
* **Peer program (peer.c)** – server thread serving file chunks (rejects chunk size > 1024 with `<GET invalid>`), updater thread sending periodic `updatetracker` messages (interval from config), and an interactive prompt for manually testing all four commands.
* **File download** – after `GET file.track` the peer verifies the tracker file's MD5, caches it, then downloads the file in 1024-byte segments with 3 parallel threads, choosing the peer with the newest timestamp, skipping unreachable peers, and verifying the final MD5. The peer then becomes a seed via `updatetracker`.
* **Demo** – tracker + peer1 on machine A and peer2 on machine B: createtracker, updatetracker, LIST and GET all tested; 1 MB file transferred with matching MD5. (Screenshots attached below.)

## 2. What is left
* Resume of incomplete downloads on peer restart and re-fetching the latest tracker file periodically.
* Updating the tracker after every completed segment (currently after full file / periodic update).
* Spreading segments across several peers more evenly; more thorough error handling and edge-case testing.
* Final report, makefile/documentation polish, final demo.

## 3. Role of each member
| Member | Role |
|---|---|
| Name 1 | Tracker server: createtracker/updatetracker, tracker file format |
| Name 2 | Tracker server: LIST/GET, threading, config |
| Name 3 | Peer: chunk server thread, download threads |
| Name 4 | Peer: updater thread, interactive commands, testing, report |

(Edit to reflect who really did what – every member must contribute almost equally.)

## 4. Screenshots
(Paste: tracker terminal, peer1 `share`, peer2 `REQ LIST`, peer2 `GET data.bin.track` with 100% + MD5 verified, `md5sum` of both copies, code snippets.)
