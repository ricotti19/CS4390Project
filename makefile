CC      = gcc
CFLAGS  = -Wall -Wextra -O2 -pthread
PEERS   = peer1 peer2 peer3

all: tracker peers

# tracker server executable: ./tracker
tracker: tracker.c common.h
	$(CC) $(CFLAGS) -o tracker tracker.c

# one copy of peer.c compiled into each peer folder: peer1/peer peer2/peer peer3/peer
peers: peer.c common.h
	@for p in $(PEERS); do mkdir -p $$p; $(CC) $(CFLAGS) -o $$p/peer peer.c || exit 1; done

clean:
	rm -f tracker $(addsuffix /peer,$(PEERS))

.PHONY: all peers clean
