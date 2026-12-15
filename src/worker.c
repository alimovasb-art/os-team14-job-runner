/* worker.c - runs the jobs the server sends, on another machine.
 * SOC 3010 Operating Systems, Term Project, team 14.
 * Component "Worker and limits", owner: Ashirov Asan.
 *
 *   ./worker <server-host> <server-port> [K]
 *
 * The worker connects to the server itself, says how many jobs it runs at
 * once, and waits for work. Messages, one line each (docs/protocol.md):
 *
 *   worker -> server   HELLO <K>
 *   server -> worker   RUN <id> <timeout> <command>
 *   server -> worker   CANCEL <id>
 *   worker -> server   REPORT <id> <length> <outcome>, then <length> bytes
 *
 * One process, one poll() loop: every 100 ms, or sooner when the server
 * writes, it reads messages, reaps finished children and kills late jobs.
 */
#include <ctype.h>
#include <errno.h>
#include <fcntl.h>
#include <netdb.h>
#include <poll.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/resource.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/time.h>
#include <sys/types.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>

#define MAX_JOBS                64      /* the largest K we accept */
#define JOB_ID_SIZE             32
#define OUTPUT_PATH_SIZE        96
#define MESSAGE_BUFFER_SIZE     8192    /* a RUN line is at most ~3100 bytes */
#define POLL_INTERVAL_MS        100
#define CONNECT_WAIT_SECONDS    10
#define CONNECT_RETRY_MS        200
#define OUTPUT_LIMIT_BYTES      (64L * 1024 * 1024)

/* Why the worker killed a job. waitpid() only says "killed by signal 9",
 * so the reason is written down before the kill. */
enum kill_reason {
    REASON_NONE,
    REASON_TIMEOUT,
    REASON_CANCEL
};

struct job {
    int in_use;
    char id[JOB_ID_SIZE];
    pid_t pid;                          /* also the id of its process group */
    char output_path[OUTPUT_PATH_SIZE];
    double deadline_seconds;
    enum kill_reason reason;
};

static struct job job_table[MAX_JOBS];
static int job_capacity = 1;            /* K: jobs at once */
static int server_socket = -1;
static int server_lost = 0;             /* a write to the server failed */
static volatile sig_atomic_t stop_requested = 0;

static char message_buffer[MESSAGE_BUFFER_SIZE];
static size_t message_length = 0;

static double now_seconds(void)
{
    struct timespec now;

    clock_gettime(CLOCK_MONOTONIC, &now);
    return now.tv_sec + now.tv_nsec / 1e9;
}

static void sleep_milliseconds(int milliseconds)
{
    struct timespec pause;

    pause.tv_sec = milliseconds / 1000;
    pause.tv_nsec = (milliseconds % 1000) * 1000000L;
    nanosleep(&pause, NULL);
}

/* TCP may take only part of a buffer in one write(): loop until all is sent. */
static int write_all(int fd, const char *data, size_t length)
{
    while (length > 0) {
        ssize_t written = write(fd, data, length);

        if (written < 0 && errno == EINTR)
            continue;
        if (written <= 0)
            return -1;
        data += written;
        length -= written;
    }
    return 0;
}

/* The handler only sets a flag: almost nothing is safe inside a handler,
 * so the main loop does the real work when it sees the flag. */
static void on_stop_signal(int signal_number)
{
    (void)signal_number;
    stop_requested = 1;
}

static void install_signal_handlers(void)
{
    struct sigaction action;

    memset(&action, 0, sizeof action);
    action.sa_handler = on_stop_signal;
    sigemptyset(&action.sa_mask);
    sigaction(SIGTERM, &action, NULL);  /* no SA_RESTART: poll() wakes up at once */
    sigaction(SIGINT, &action, NULL);
    /* A write to a closed socket must fail with EPIPE, not kill the worker. */
    signal(SIGPIPE, SIG_IGN);
}

static int connect_once(const char *host, const char *port)
{
    struct addrinfo hints;
    struct addrinfo *address_list;
    struct addrinfo *address;
    int fd = -1;

    memset(&hints, 0, sizeof hints);
    hints.ai_family = AF_UNSPEC;
    hints.ai_socktype = SOCK_STREAM;
    if (getaddrinfo(host, port, &hints, &address_list) != 0)
        return -1;
    for (address = address_list; address != NULL; address = address->ai_next) {
        fd = socket(address->ai_family, address->ai_socktype, address->ai_protocol);
        if (fd < 0)
            continue;
        if (connect(fd, address->ai_addr, address->ai_addrlen) == 0)
            break;
        close(fd);
        fd = -1;
    }
    freeaddrinfo(address_list);
    return fd;
}

/* The test starts the server and the worker together, so the worker may be
 * first. client_connect() from net.h gives up at once; we keep trying. */
static int connect_retry(const char *host, const char *port)
{
    double give_up_at = now_seconds() + CONNECT_WAIT_SECONDS;

    while (!stop_requested) {
        int fd = connect_once(host, port);

        if (fd >= 0)
            return fd;
        if (now_seconds() >= give_up_at)
            break;
        sleep_milliseconds(CONNECT_RETRY_MS);
    }
    return -1;
}

static struct job *find_job_by_id(const char *job_id)
{
    int slot;

    for (slot = 0; slot < job_capacity; slot++)
        if (job_table[slot].in_use && strcmp(job_table[slot].id, job_id) == 0)
            return &job_table[slot];
    return NULL;
}

static struct job *find_job_by_pid(pid_t pid)
{
    int slot;

    for (slot = 0; slot < job_capacity; slot++)
        if (job_table[slot].in_use && job_table[slot].pid == pid)
            return &job_table[slot];
    return NULL;
}

static struct job *find_free_slot(void)
{
    int slot;

    for (slot = 0; slot < job_capacity; slot++)
        if (!job_table[slot].in_use)
            return &job_table[slot];
    return NULL;
}

/* The id becomes part of a file name: allow only letters, digits and '-'. */
static int valid_job_id(const char *job_id)
{
    const char *character;

    if (*job_id == '\0')
        return 0;
    for (character = job_id; *character != '\0'; character++)
        if (!isalnum((unsigned char)*character) && *character != '-')
            return 0;
    return 1;
}

/* REPORT <id> <length> <outcome>, then exactly <length> bytes: the output
 * may be anything, even without a final '\n', so its length goes first. */
static void send_report(const char *job_id, const char *outcome,
                        const char *output, size_t output_length)
{
    char header[128];
    int header_length;

    if (server_lost)
        return;
    header_length = snprintf(header, sizeof header, "REPORT %s %zu %s\n",
                             job_id, output_length, outcome);
    if (write_all(server_socket, header, header_length) == -1 ||
        write_all(server_socket, output, output_length) == -1)
        server_lost = 1;
}

/* Reads the whole output file. Returns NULL (and length 0) if it cannot. */
static char *read_file(const char *path, size_t *length)
{
    struct stat file_info;
    char *data;
    size_t done = 0;
    int fd = open(path, O_RDONLY);

    *length = 0;
    if (fd < 0)
        return NULL;
    if (fstat(fd, &file_info) == -1 || (data = malloc(file_info.st_size + 1)) == NULL) {
        close(fd);
        return NULL;
    }
    while (done < (size_t)file_info.st_size) {
        ssize_t received = read(fd, data + done, file_info.st_size - done);

        if (received < 0 && errno == EINTR)
            continue;
        if (received <= 0)
            break;
        done += received;
    }
    close(fd);
    *length = done;
    return data;
}

/* Turns the waitpid() status into the outcome. The reason counts only when
 * a signal killed the job: a job that exited on its own is honestly DONE. */
static void describe_outcome(const struct job *job, int status,
                             char *outcome, size_t size)
{
    if (WIFEXITED(status))
        snprintf(outcome, size, "DONE %d", WEXITSTATUS(status));
    else if (job->reason == REASON_TIMEOUT)
        snprintf(outcome, size, "KILLED TIMEOUT");
    else if (job->reason == REASON_CANCEL)
        snprintf(outcome, size, "CANCELLED");
    else
        snprintf(outcome, size, "KILLED SIGNAL %d", WTERMSIG(status));
}

/* A reaped job: report its outcome and output, then free its slot. */
static void finish(struct job *job, int status)
{
    char outcome[64];
    char *output;
    size_t output_length;

    describe_outcome(job, status, outcome, sizeof outcome);
    printf("worker: finished %s %s\n", job->id, outcome);
    output = read_file(job->output_path, &output_length);
    send_report(job->id, outcome, output, output_length);
    free(output);
    unlink(job->output_path);
    job->in_use = 0;
}

/* Runs in the child after fork() and never returns. */
static void run_child(int output_fd, const char *command)
{
    struct rlimit output_limit;
    int null_fd;

    setpgid(0, 0);                      /* own group: kill(-pid) reaches all it starts */
    signal(SIGPIPE, SIG_DFL);           /* an ignored signal stays ignored after exec */
    signal(SIGTERM, SIG_DFL);
    signal(SIGINT, SIG_DFL);
    close(server_socket);               /* the job must not hold our connection */
    null_fd = open("/dev/null", O_RDONLY);
    if (null_fd >= 0) {
        dup2(null_fd, STDIN_FILENO);
        close(null_fd);
    }
    dup2(output_fd, STDOUT_FILENO);     /* stdout and stderr in one file, in order */
    dup2(output_fd, STDERR_FILENO);
    close(output_fd);
    output_limit.rlim_cur = OUTPUT_LIMIT_BYTES;
    output_limit.rlim_max = OUTPUT_LIMIT_BYTES;
    setrlimit(RLIMIT_FSIZE, &output_limit);   /* endless output must not fill the disk */
    execl("/bin/sh", "sh", "-c", command, (char *)NULL);
    dprintf(STDERR_FILENO, "worker: cannot run /bin/sh: %s\n", strerror(errno));
    _exit(127);
}

/* The only place that calls fork(). If the job cannot even be started, the
 * server still gets a REPORT (127, as sh says for "cannot run"), otherwise
 * its slot on this worker would stay busy forever. */
static void start_job(const char *job_id, int timeout_seconds, const char *command)
{
    struct job *job = find_free_slot();
    int output_fd;
    pid_t pid;

    if (job == NULL) {
        fprintf(stderr, "worker: no free slot for %s (K=%d), ignored\n", job_id, job_capacity);
        return;
    }
    snprintf(job->output_path, sizeof job->output_path, "/tmp/worker-%d-%s.out",
             (int)getpid(), job_id);
    output_fd = open(job->output_path, O_WRONLY | O_CREAT | O_TRUNC, 0600);
    pid = output_fd < 0 ? -1 : fork();
    if (pid < 0) {
        const char *problem = "worker: cannot start the job\n";

        if (output_fd >= 0)
            close(output_fd);
        unlink(job->output_path);
        send_report(job_id, "DONE 127", problem, strlen(problem));
        return;
    }
    if (pid == 0)
        run_child(output_fd, command);
    close(output_fd);                   /* only the child writes the output */
    setpgid(pid, pid);                  /* here too: whoever runs first, the group exists */
    job->in_use = 1;
    snprintf(job->id, sizeof job->id, "%s", job_id);
    job->pid = pid;
    job->deadline_seconds = now_seconds() + timeout_seconds;
    job->reason = REASON_NONE;
    printf("worker: started %s (pid %d, timeout %d s)\n", job_id, (int)pid, timeout_seconds);
}

/* First the reason, then the kill: waitpid() will only say "signal 9". */
static void kill_job(struct job *job, enum kill_reason reason)
{
    if (job->reason == REASON_NONE)
        job->reason = reason;
    kill(-job->pid, SIGKILL);           /* minus: the whole group, sh and its children */
}

static void cancel_job(const char *job_id)
{
    struct job *job = find_job_by_id(job_id);

    if (job == NULL)
        return;                         /* already finished and reported */
    printf("worker: cancelling %s\n", job_id);
    kill_job(job, REASON_CANCEL);
}

static void check_timeouts(void)
{
    double now = now_seconds();
    int slot;

    for (slot = 0; slot < job_capacity; slot++) {
        struct job *job = &job_table[slot];

        if (job->in_use && job->reason == REASON_NONE && now >= job->deadline_seconds) {
            printf("worker: %s timed out, killing group %d\n", job->id, (int)job->pid);
            kill_job(job, REASON_TIMEOUT);
        }
    }
}

/* Collects every child that has finished, without blocking. A finished
 * child stays a zombie until its parent calls waitpid() for it. */
static void reap_children(void)
{
    for (;;) {
        int status;
        pid_t pid = waitpid(-1, &status, WNOHANG);
        struct job *job;

        if (pid < 0 && errno == EINTR)
            continue;
        if (pid <= 0)
            break;                      /* 0: none finished yet, -1: no children */
        job = find_job_by_pid(pid);
        if (job != NULL)
            finish(job, status);
    }
}

/* RUN <id> <timeout> <command>: the command is the rest of the line and goes
 * to sh -c as it is, never split into words here. */
static void handle_run(const char *arguments)
{
    char job_id[JOB_ID_SIZE];
    int timeout_seconds;
    int command_offset = 0;

    if (sscanf(arguments, "%31s %d %n", job_id, &timeout_seconds, &command_offset) != 2 ||
        command_offset == 0 || arguments[command_offset] == '\0' ||
        timeout_seconds < 1 || !valid_job_id(job_id)) {
        fprintf(stderr, "worker: bad RUN message: %s\n", arguments);
        return;
    }
    start_job(job_id, timeout_seconds, arguments + command_offset);
}

static void handle_message(const char *line)
{
    char job_id[JOB_ID_SIZE];

    if (strncmp(line, "RUN ", 4) == 0)
        handle_run(line + 4);
    else if (strncmp(line, "CANCEL ", 7) == 0 && sscanf(line + 7, "%31s", job_id) == 1)
        cancel_job(job_id);
    else
        fprintf(stderr, "worker: unknown message: %s\n", line);
}

/* TCP is a stream of bytes: one write() by the server is not one read()
 * here. Bytes are collected in message_buffer and every complete line is
 * handled. Returns -1 when the server has closed the connection. */
static int read_from_server(void)
{
    char *line_start = message_buffer;
    char *newline;
    ssize_t received = read(server_socket, message_buffer + message_length,
                            sizeof message_buffer - message_length);

    if (received < 0 && errno == EINTR)
        return 0;
    if (received <= 0)
        return -1;
    message_length += received;
    while ((newline = memchr(line_start, '\n',
                             message_buffer + message_length - line_start)) != NULL) {
        *newline = '\0';
        if (newline > line_start && newline[-1] == '\r')
            newline[-1] = '\0';
        handle_message(line_start);
        line_start = newline + 1;
    }
    message_length -= line_start - message_buffer;
    memmove(message_buffer, line_start, message_length);
    if (message_length == sizeof message_buffer) {
        fprintf(stderr, "worker: message too long, dropped\n");
        message_length = 0;
    }
    return 0;
}

static void run_main_loop(void)
{
    while (!stop_requested && !server_lost) {
        struct pollfd server_watch;
        int ready;

        server_watch.fd = server_socket;
        server_watch.events = POLLIN;
        server_watch.revents = 0;
        ready = poll(&server_watch, 1, POLL_INTERVAL_MS);
        if (ready < 0 && errno != EINTR) {
            perror("worker: poll");
            return;
        }
        if (ready > 0 && read_from_server() < 0) {
            printf("worker: the server closed the connection\n");
            return;
        }
        reap_children();
        check_timeouts();
    }
}

/* SIGTERM, or the server is gone: kill every job, reap it, report it
 * (KILLED SIGNAL 9) and leave. The reports are best effort: if the server
 * cannot be reached the write fails (SIGPIPE is ignored) and we still exit. */
static void shutdown_all(void)
{
    struct timeval send_timeout = { 1, 0 };
    int slot;

    setsockopt(server_socket, SOL_SOCKET, SO_SNDTIMEO, &send_timeout, sizeof send_timeout);
    for (slot = 0; slot < job_capacity; slot++)
        if (job_table[slot].in_use)
            kill(-job_table[slot].pid, SIGKILL);
    for (slot = 0; slot < job_capacity; slot++) {
        struct job *job = &job_table[slot];
        int status;
        pid_t reaped;

        if (!job->in_use)
            continue;
        do
            reaped = waitpid(job->pid, &status, 0);
        while (reaped < 0 && errno == EINTR);
        if (reaped == job->pid)
            finish(job, status);
    }
    close(server_socket);
}

static int parse_capacity(int argc, char **argv)
{
    char *end;
    long value;

    if (argc < 4)
        return 1;
    value = strtol(argv[3], &end, 10);
    if (*end != '\0' || value < 1 || value > MAX_JOBS)
        return -1;
    return (int)value;
}

int main(int argc, char **argv)
{
    char hello[32];
    int hello_length;

    if (argc != 3 && argc != 4) {
        fprintf(stderr, "usage: %s <server-host> <server-port> [K]\n", argv[0]);
        return 1;
    }
    job_capacity = parse_capacity(argc, argv);
    if (job_capacity < 0) {
        fprintf(stderr, "worker: K must be a number from 1 to %d\n", MAX_JOBS);
        return 1;
    }
    setvbuf(stdout, NULL, _IOLBF, 0);   /* log lines appear at once, even in a file */
    install_signal_handlers();
    server_socket = connect_retry(argv[1], argv[2]);
    if (server_socket < 0) {
        fprintf(stderr, "worker: cannot connect to %s:%s\n", argv[1], argv[2]);
        return 1;
    }
    hello_length = snprintf(hello, sizeof hello, "HELLO %d\n", job_capacity);
    if (write_all(server_socket, hello, hello_length) == -1) {
        fprintf(stderr, "worker: cannot talk to %s:%s\n", argv[1], argv[2]);
        close(server_socket);
        return 1;
    }
    printf("worker: connected to %s:%s, K=%d\n", argv[1], argv[2], job_capacity);
    run_main_loop();
    if (stop_requested)
        printf("worker: stopping, killing the running jobs\n");
    shutdown_all();
    printf("worker: stopped\n");
    return 0;
}
