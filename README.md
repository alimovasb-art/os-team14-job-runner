# SOC 3010 Term Project: job runner (Team 14)

**Team number:** 14
**Team leader:** Alimov Azizbek

## Component owners

| Component | Owner |
|---|---|
| Protocol and client | Muxiddinov Sardorbek |
| Scheduler and policy | Muxiddinov Sardorbek |
| Worker and limits | Ashirov Asan |
| Durability and recovery | Alaverdyan Yuriy |
| Operations and report | Alimov Azizbek |
| Testing and load | Alimov Azizbek |

## What it is

A small job runner. A job is a shell command that is executed on another computer.
Three programs cooperate:

- `client` submits a job, asks for its status, cancels it, or fetches its output.
- `server` accepts clients and workers, keeps the job table, chooses which job runs
  next and on which worker, and keeps a journal (`jobs.log`) so that no accepted job
  is lost when the server is killed and started again.
- `worker` runs on another machine, connects to the server, runs each job with
  `fork` and `exec /bin/sh -c`, enforces its time limit and reports its exit status.

## Build and run

```sh
make                              # builds ./server ./worker ./client (team number 14)
./server 5000 &                   # in the directory where jobs.log should live
./worker <server-ip> 5000 [K] &   # on the other machine; K = jobs at once, default 1
./client <server-ip> 5000 submit "echo hello" 10 [priority 0-9]
./client <server-ip> 5000 status <id>
./client <server-ip> 5000 cancel <id>
./client <server-ip> 5000 fetch <id>
make check                        # runs the 13 rows of the task unattended
```

Job ids start with the team number: `T14-1`, `T14-2`, ...

## Repository layout

| Path | Content |
|---|---|
| `src/net.h`, `src/journal.h` | Headers given by the course, unchanged |
| `src/server.c`, `src/worker.c`, `src/client.c` | The three programs |
| `tests/selfcheck.sh` | The 13 rows from the task description |
| `docs/` | Protocol description and report notes |
| `report.pdf` | The report (added before the deadline) |

`jobs.log` and `out/` are created at run time and are not in the repository.
