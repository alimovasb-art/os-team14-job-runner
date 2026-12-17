# Job runner - SOC 3010 term project.   make [TEAM=<your team number>]
# Builds ./server ./worker ./client on a fresh Ubuntu (build-essential only).
TEAM   ?= 14
CC     ?= gcc
CFLAGS ?= -Wall -Wextra -O2 -g
CFLAGS += -DTEAM=$(TEAM)

HDRS = src/net.h src/journal.h

all: server worker client

server: src/server.c $(HDRS)
	$(CC) $(CFLAGS) -pthread -o $@ src/server.c

worker: src/worker.c $(HDRS)
	$(CC) $(CFLAGS) -o $@ src/worker.c

client: src/client.c $(HDRS)
	$(CC) $(CFLAGS) -o $@ src/client.c

check: all
	bash tests/selfcheck.sh

clean:
	rm -f server worker client jobs.log
	rm -rf out

.PHONY: all check clean
