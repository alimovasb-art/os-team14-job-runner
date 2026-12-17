# Report material: durability and recovery (Alaverdyan Yuriy)

Text for section 4 of `report.pdf`, and one real failure for section 5.
Everything below comes from `src/server.c` and from real runs on Ubuntu 22.04.

## 4. Part 2: the journal

**Line format.** `jobs.log` is a text file the server only appends to, one
line per change, written with `journal_append()` from the given `journal.h`
(one `write()`, then `fsync()`). Two kinds of line:

```
SUBMIT <id> <timeout> <priority> <command>     a job was accepted
STATE <id> <state>                             a job changed its state
```

`<state>` is `QUEUED`, `RUNNING`, `DONE <n>`, `KILLED TIMEOUT`,
`KILLED SIGNAL <n>` or `CANCELLED`. The journal of row 13 at the moment of
`kill -9` (A finished, B running, C queued):

```
SUBMIT T14-1 10 0 echo a
STATE T14-1 RUNNING
STATE T14-1 DONE 0
SUBMIT T14-2 20 0 sleep 4
STATE T14-2 RUNNING
SUBMIT T14-3 10 0 echo c
```

**Write first, then answer.** Every change goes through `commit(line)`:
first `journal_append()`, and only if the line is on the disk, `apply(line)`
changes the table. `do_submit()` sends the id to the client only after
`commit()` returned 0; `dispatch_locked()` sends `RUN` to a worker only
after `STATE <id> RUNNING` is written. The journal append and `apply()` run
under one lock of the job table's mutex, so the order of the lines in the
file is the order of the changes. A job's output is written to
`out/<id>.out` and synced (the file and the directory) before its final
`STATE` line, so a finished job always has its output.

**What the server does at restart, in order.**

1. `journal_read_open("jobs.log")`; no file means a first start with an empty table.
2. Every complete line goes to `apply()`, which only changes the table and
   never writes to the journal (otherwise each restart would copy every line
   again). A line it does not understand is skipped; a half-written last line
   has no `\n` and is never returned by `journal_next()`.
3. Every job still `RUNNING` becomes `QUEUED` again, through `apply()` but
   without a journal line: replaying the same file twice gives the same table.
4. The waiting clock of every queued job starts again at the same moment
   (see section 5).
5. `out/` is created if missing, and `journal_open("jobs.log")` opens the
   journal for appending and cuts off a half-written last line, so the next
   line is not glued onto it.
6. Only now the server listens. New ids continue after the last `SUBMIT`
   (job `T14-n` is entry n of the table), so an id is never issued twice.
   The worker is restarted by hand and gets the queued jobs.

**A command that must not run twice.** `echo paid >> payments.txt` (or
anything that sends an e-mail or moves money). The journal records that a
job started (`STATE ... RUNNING`), not how far the command itself got. If
the server dies while it runs, recovery puts it back in the queue and runs
it again from the start: the line is appended a second time. `echo hello`
is harmless to repeat; a command with a side effect outside its own output
is not.

## 5. One real failure: a restart broke the FIFO order

**What went wrong.** Row 13 passed, but the server log after the restart
showed the queued jobs started in the wrong order: C (`T14-3`, submitted
later) ran before B (`T14-2`), although both have priority 0 and on a tie
the older job must go first.

```
server: replayed 6 journal lines, 3 jobs
server: listening on port 5000
server: worker#1 connected, K=1
DISPATCH T14-3 prio=0 eff=0.00 waited=0.0s -> worker#1 (1/1)
server: finished T14-3 DONE 0
DISPATCH T14-2 prio=0 eff=0.02 waited=0.2s -> worker#1 (1/1)
```

**How we found the cause.** The `waited=` field said B had waited 0.2 s
*longer* than C. A job's waiting clock is set when `apply()` creates it
(`SUBMIT` line) and again when it becomes `QUEUED`. During replay C got its
clock when its `SUBMIT` line was read, but B, which was `RUNNING`, got a new
clock later, in `requeue_running_jobs()` after the whole file was read. So C
looked older than B, and aging put C first.

**What we changed.** `replay()` now calls `restart_waiting_clocks()` after
`requeue_running_jobs()`: every queued job starts waiting at the same
moment, and the tie goes to the older id again. The same run afterwards:

```
DISPATCH T14-2 prio=0 eff=0.00 waited=0.0s -> worker#1 (1/1)
DISPATCH T14-3 prio=0 eff=0.40 waited=4.0s -> worker#1 (1/1)
```

The waiting time before the crash is still lost (known limitation: the
journal does not store times).
