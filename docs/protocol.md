# Protocol (team 14)

Owner: Muxiddinov Sardorbek. Everything goes over TCP to the server; the
client and the worker connect to the server, never the other way round.
One message is one line ending in `\n`, read in a loop up to the `\n`
(one `write()` is not one `read()`). Data of any length (a job's output) is
sent as a length first and then exactly that many bytes.

## Client to server: one request, one answer, then the connection closes

| Request | Answer | Client prints (stdout), exit code |
|---|---|---|
| `SUBMIT <timeout> <priority> <command>` | `0 <id>` | `<id>`, 0 |
| `STATUS <id>` | `0 <id> <state>` | `<id> <state>`, 0 |
| `CANCEL <id>` | `0 <id> CANCELLED` or `1 <id> ALREADY FINISHED` | the text, 0 or 1 |
| `FETCH <id>` | `OK <length>`, then exactly `<length>` bytes | the bytes as they are, 0 |
| `FETCH <id>` of a job not finished | `1 <id> NOT FINISHED` | nothing on stdout; the text on stderr, 1 |
| any id the server never issued | `2 <id> UNKNOWN` | `<id> UNKNOWN`, 2 |
| a request the server refuses | `3 <reason>` | nothing on stdout; the reason on stderr, 1 |

`<command>` is the rest of the line: it may contain spaces, quotes and
pipes, it is never split into words, and it is 1 to 3000 bytes without a
newline. `<timeout>` is a whole number of seconds, at least 1. `<priority>`
is 0 to 9 (the client sends 0 when none is given; 9 is the highest).
`<state>` is `QUEUED`, `RUNNING`, `DONE <exit code>`, `KILLED TIMEOUT`,
`KILLED SIGNAL <signal number>` or `CANCELLED`. Ids are `T14-1`, `T14-2`, ...

The answer `<code> <text>` keeps the meaning of every answer in the server:
the client prints the text and exits with the code. The answer to `FETCH`
ends after exactly `<length>` bytes, because the output may have any length
and need not end in `\n`. A client that cannot connect prints
`client: cannot connect to <host>:<port>` on stderr and exits with 3.

## Worker and server: one connection for the worker's whole life

| Message | Direction | Meaning |
|---|---|---|
| `HELLO <K>` | worker → server | first line: I run at most K jobs at once |
| `RUN <id> <timeout> <command>` | server → worker | start this job (sent only while a slot is free) |
| `CANCEL <id>` | server → worker | kill this job's process group, outcome `CANCELLED` |
| `REPORT <id> <length> <outcome>`, then `<length>` bytes | worker → server | the job ended; the bytes are its stdout and stderr |

`<outcome>` is `DONE <n>`, `KILLED TIMEOUT`, `KILLED SIGNAL <n>` or
`CANCELLED`. A `REPORT` frees the job's slot. The server tells a worker from
a client by the first line: `HELLO` or not.
