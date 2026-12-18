# Builds the three programs on a fresh Ubuntu (build-essential is enough).
# TEAM is the team number: job ids are T$(TEAM)-1, T$(TEAM)-2, ...
TEAM ?= 14
CC = gcc
CFLAGS = -Wall -Wextra -DTEAM=$(TEAM)

all: server worker client

# The server runs one thread per connection: -pthread.
server: src/server.c src/journal.h
	$(CC) $(CFLAGS) -pthread -o server src/server.c

worker: src/worker.c
	$(CC) $(CFLAGS) -o worker src/worker.c

client: src/client.c
	$(CC) $(CFLAGS) -o client src/client.c

# Runs the 13 rows of the task without anyone watching: make check
check: all
	bash tests/selfcheck.sh

clean:
	rm -f server worker client

.PHONY: all check clean
