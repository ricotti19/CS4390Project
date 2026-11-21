CC = gcc
CFLAGS = -Wall -Wextra -O2 -pthread

PEERS = $(addprefix peer,1 2 3 4 5 6 7 8 9 10 11 12 13)
PEER_BINS = $(addsuffix /peer,$(PEERS))

all: tracker peers

# 1. Build the tracker binary
tracker: tracker.c common.h
	$(CC) $(CFLAGS) -o tracker tracker.c

# 2. Build the master peer binary ONCE
peer: peer.c common.h
	$(CC) $(CFLAGS) -o peer peer.c

# 3. Copy the compiled binary into each peer directory
peers: $(PEER_BINS)

$(PEER_BINS): peer
	@mkdir -p $(@D)
	cp $< $@

clean:
	rm -f tracker peer $(PEER_BINS)

.PHONY: all peers clean
