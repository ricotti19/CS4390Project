# recipe file for tool make, which runs long compile commands once written here in makefile and also compares file timestamps

CC      = gcc

CFLAGS  = -Wall -Wextra -O2 -pthread

PEERS   = peer1 peer2 peer3

# build each peer binary as its own target
PEER_BINS = $(addsuffix /peer,$(PEERS))		

all: tracker peers

# tracker server executable: ./tracker
tracker: tracker.c common.h
	$(CC) $(CFLAGS) -o tracker tracker.c

peers: $(PEER_BINS)

# one copy of peer.c compiled into each peer folder: peer1/peer peer2/peer peer3/peer

$(PEER_BINS): peer.c common.h
	@mkdir -p $(@D)
	$(CC) $(CFLAGS) -o $@ peer.c

clean:
	rm -f tracker $(PEER_BINS)

.PHONY: all peers clean
