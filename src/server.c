/* server.c - keeps the job table and its journal, serves clients and workers.
 * SOC 3010 Operating Systems, Term Project, team 14.
 *
 *   ./server <port>
 *
 * Component "Durability and recovery", owner: Alaverdyan Yuriy:
 * the job table, the journal jobs.log, replay at start, the answers to
 * clients and the REPORT of workers. Every change of a job goes through
 * commit(): first the line is on the disk, then the table changes, and
 * only then the answer leaves. The state of a job is changed in one place
 * only, apply_state().
 *
 * Component "Scheduler and policy", owner: Muxiddinov Sardorbek:
 * eff_prio(), pick_next(), pick_worker(), dispatch_locked().
 */
#include <arpa/inet.h>
#include <ctype.h>
#include <errno.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <pthread.h>
#include <signal.h>
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/time.h>
#include <time.h>
#include <unistd.h>

#include "journal.h"

#ifndef TEAM
#define TEAM 14                         /* the Makefile passes -DTEAM=14 */
#endif

#define JOURNAL_PATH            "jobs.log"
#define OUTPUT_DIRECTORY        "out"
#define MAX_COMMAND_LENGTH      3000
#define JOB_ID_SIZE             32
#define STATE_TEXT_SIZE         32

enum job_state {
    STATE_QUEUED,
    STATE_RUNNING,
    STATE_DONE,                         /* exit code in final_value */
    STATE_KILLED_TIMEOUT,
    STATE_KILLED_SIGNAL,                /* signal number in final_value */
    STATE_CANCELLED
};

struct worker;                          /* one connected worker */

struct job {
    int number;                         /* the n of T14-n */
    enum job_state state;
    int final_value;
    int timeout_seconds;
    int priority;
    char *command;
    double queued_since_seconds;        /* for aging; starts again after a restart */
    struct worker *worker;              /* who holds the job; NULL when nobody does */
};

/* Job T14-n is job_table[n - 1]: ids are issued in order and never twice.
 * The table grows with realloc(), so a struct job pointer is valid only
 * while job_table_mutex is held. */
static struct job *job_table = NULL;
static int job_count = 0;
static int job_table_capacity = 0;
static pthread_mutex_t job_table_mutex = PTHREAD_MUTEX_INITIALIZER;

static double now_seconds(void)
{
    struct timespec now;

    clock_gettime(CLOCK_MONOTONIC, &now);
    return now.tv_sec + now.tv_nsec / 1e9;
}

static int is_finished(const struct job *job)
{
    return job->state != STATE_QUEUED && job->state != STATE_RUNNING;
}

static void job_id_of(const struct job *job, char *job_id, size_t size)
{
    snprintf(job_id, size, "T%d-%d", TEAM, job->number);
}

/* "T14-7" is job 7. The format is checked strictly, so that "T14-007",
 * "T14-7x" or "T12-7" are unknown ids and not job 7. Mutex held. */
static struct job *find_job(const char *job_id)
{
    char prefix[16];
    int prefix_length = snprintf(prefix, sizeof prefix, "T%d-", TEAM);
    const char *digit;
    long number = 0;

    if (strncmp(job_id, prefix, prefix_length) != 0)
        return NULL;
    digit = job_id + prefix_length;
    if (*digit < '1' || *digit > '9')   /* empty, or a leading zero */
        return NULL;
    for (; *digit != '\0'; digit++) {
        if (!isdigit((unsigned char)*digit) || number > job_count)
            return NULL;
        number = number * 10 + (*digit - '0');
    }
    if (number > job_count)
        return NULL;
    return &job_table[number - 1];
}

/* Adds the next job, T14-(job_count + 1), as QUEUED. NULL if out of memory.
 * Mutex held. */
static struct job *add_job(int timeout_seconds, int priority, const char *command)
{
    struct job *job;

    if (job_count == job_table_capacity) {
        int bigger_capacity = job_table_capacity == 0 ? 64 : job_table_capacity * 2;
        struct job *bigger_table = realloc(job_table, bigger_capacity * sizeof *bigger_table);

        if (bigger_table == NULL)
            return NULL;
        job_table = bigger_table;
        job_table_capacity = bigger_capacity;
    }
    job = &job_table[job_count];
    job->command = strdup(command);
    if (job->command == NULL)
        return NULL;
    job_count++;
    job->number = job_count;
    job->state = STATE_QUEUED;
    job->final_value = 0;
    job->timeout_seconds = timeout_seconds;
    job->priority = priority;
    job->queued_since_seconds = now_seconds();
    job->worker = NULL;
    return job;
}

/* The state as the client prints it: "QUEUED", "DONE 0", "KILLED SIGNAL 9"... */
static void state_str(const struct job *job, char *text, size_t size)
{
    switch (job->state) {
    case STATE_QUEUED:          snprintf(text, size, "QUEUED"); break;
    case STATE_RUNNING:         snprintf(text, size, "RUNNING"); break;
    case STATE_DONE:            snprintf(text, size, "DONE %d", job->final_value); break;
    case STATE_KILLED_TIMEOUT:  snprintf(text, size, "KILLED TIMEOUT"); break;
    case STATE_KILLED_SIGNAL:   snprintf(text, size, "KILLED SIGNAL %d", job->final_value); break;
    case STATE_CANCELLED:       snprintf(text, size, "CANCELLED"); break;
    }
}

/* Digits only, nothing after them, between low and high. */
static int parse_number(const char *text, int low, int high, int *value)
{
    char *end;
    long number;

    if (!isdigit((unsigned char)*text))
        return -1;
    errno = 0;
    number = strtol(text, &end, 10);
    if (*end != '\0' || errno != 0 || number < low || number > high)
        return -1;
    *value = (int)number;
    return 0;
}

/* The reverse of state_str(). Returns -1 for any other text. */
static int parse_state(const char *text, enum job_state *state, int *value)
{
    *value = 0;
    if (strcmp(text, "QUEUED") == 0)
        *state = STATE_QUEUED;
    else if (strcmp(text, "RUNNING") == 0)
        *state = STATE_RUNNING;
    else if (strcmp(text, "KILLED TIMEOUT") == 0)
        *state = STATE_KILLED_TIMEOUT;
    else if (strcmp(text, "CANCELLED") == 0)
        *state = STATE_CANCELLED;
    else if (strncmp(text, "DONE ", 5) == 0 && parse_number(text + 5, 0, 255, value) == 0)
        *state = STATE_DONE;
    else if (strncmp(text, "KILLED SIGNAL ", 14) == 0 &&
             parse_number(text + 14, 1, 64, value) == 0)
        *state = STATE_KILLED_SIGNAL;
    else
        return -1;
    return 0;
}

/* A worker's REPORT must carry a final state, never QUEUED or RUNNING. */
static int valid_final(const char *outcome)
{
    enum job_state state;
    int value;

    return parse_state(outcome, &state, &value) == 0 &&
           state != STATE_QUEUED && state != STATE_RUNNING;
}

/* SUBMIT <id> <timeout> <priority> <command>: the command is the rest of
 * the line. Ids come in order, so the id must be the next one. */
static void apply_submit(const char *arguments)
{
    char job_id[JOB_ID_SIZE];
    char next_id[JOB_ID_SIZE];
    int timeout_seconds;
    int priority;
    int command_offset = 0;

    if (sscanf(arguments, "%31s %d %d %n", job_id, &timeout_seconds, &priority,
               &command_offset) != 3 || command_offset == 0 ||
        arguments[command_offset] == '\0')
        return;
    snprintf(next_id, sizeof next_id, "T%d-%d", TEAM, job_count + 1);
    if (strcmp(job_id, next_id) != 0)
        return;
    add_job(timeout_seconds, priority, arguments + command_offset);
}

/* STATE <id> <state>, for example "STATE T14-7 DONE 0". */
static void apply_state(const char *arguments)
{
    char job_id[JOB_ID_SIZE];
    int id_length = 0;
    struct job *job;
    enum job_state state;
    int value;

    if (sscanf(arguments, "%31s%n", job_id, &id_length) != 1 || arguments[id_length] != ' ')
        return;
    job = find_job(job_id);
    if (job == NULL || parse_state(arguments + id_length + 1, &state, &value) != 0)
        return;
    job->state = state;
    job->final_value = value;
    if (state == STATE_QUEUED)
        job->queued_since_seconds = now_seconds();
}

/* Changes the table by one journal line and does nothing else. It never
 * writes to the journal: replay() calls it for lines that are already
 * there, and would otherwise write every line a second time.
 * A line it does not understand is skipped. Mutex held. */
static void apply(const char *line)
{
    if (strncmp(line, "SUBMIT ", 7) == 0)
        apply_submit(line + 7);
    else if (strncmp(line, "STATE ", 6) == 0)
        apply_state(line + 6);
}

/* The journal, open for appending; set by replay() before the server listens. */
static int journal_fd = -1;

/* The one way to change a job. First the line goes to the journal, and is
 * on the disk when journal_append() returns (it calls fsync); only then
 * the table changes. If the line could not be written, nothing changes.
 * Mutex held: the order of the lines in the file is the order of changes. */
static int commit(const char *line)
{
    if (journal_append(journal_fd, line) != 0) {
        fprintf(stderr, "server: cannot write the journal: %s\n", line);
        return -1;
    }
    apply(line);
    return 0;
}

/* commit() of "STATE <id> <state_text>". Mutex held. */
static int set_state(struct job *job, const char *state_text)
{
    char job_id[JOB_ID_SIZE];
    char line[JOURNAL_LINE];

    job_id_of(job, job_id, sizeof job_id);
    snprintf(line, sizeof line, "STATE %s %s", job_id, state_text);
    return commit(line);
}

/* A job that was RUNNING when the server died is QUEUED again and runs
 * again from the start: nobody knows how far it got. The change goes
 * through apply() but not into the journal: replaying the same journal
 * again gives the same table. */
static void requeue_running_jobs(void)
{
    char job_id[JOB_ID_SIZE];
    char line[JOURNAL_LINE];
    int index;

    for (index = 0; index < job_count; index++) {
        if (job_table[index].state == STATE_RUNNING) {
            job_id_of(&job_table[index], job_id, sizeof job_id);
            snprintf(line, sizeof line, "STATE %s QUEUED", job_id);
            apply(line);
        }
    }
}

/* The waiting time of a job does not survive a restart: the clock starts
 * again. Every QUEUED job starts waiting at the same moment, so that on a
 * tie the older job still goes first, as before the crash. */
static void restart_waiting_clocks(void)
{
    double now = now_seconds();
    int index;

    for (index = 0; index < job_count; index++)
        job_table[index].queued_since_seconds = now;
}

/* At start, before the server listens (one thread, so no mutex yet):
 * rebuild the table from the journal, line by line, with apply() alone.
 * No journal yet is a first start, not an error. Returns -1 on failure. */
static int replay(void)
{
    char line[JOURNAL_LINE];
    int reader = journal_read_open(JOURNAL_PATH);
    int line_count = 0;

    while (journal_next(reader, line, sizeof line) == 1) {
        apply(line);
        line_count++;
    }
    journal_read_close(reader);
    requeue_running_jobs();
    restart_waiting_clocks();
    if (mkdir(OUTPUT_DIRECTORY, 0755) == -1 && errno != EEXIST) {
        perror("server: mkdir " OUTPUT_DIRECTORY);
        return -1;
    }
    journal_fd = journal_open(JOURNAL_PATH);   /* cuts a half-written last line */
    if (journal_fd < 0) {
        perror("server: " JOURNAL_PATH);
        return -1;
    }
    printf("server: replayed %d journal lines, %d jobs\n", line_count, job_count);
    return 0;
}

/* ---- Connections: one message is one line ------------------------------ */

#define MAX_OUTPUT_BYTES        (128L * 1024 * 1024)
#define WORKER_SEND_TIMEOUT_SECONDS 2

/* A socket or a file may take only part of a buffer in one write(). */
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

/* Sends one message: the formatted text and its '\n', in one write. */
static int send_line(int fd, const char *format, ...)
{
    char line[JOURNAL_LINE + 64];
    va_list arguments;
    int length;

    va_start(arguments, format);
    length = vsnprintf(line, sizeof line - 1, format, arguments);
    va_end(arguments);
    if (length < 0 || length >= (int)sizeof line - 1)
        return -1;
    line[length] = '\n';
    return write_all(fd, line, length + 1);
}

/* TCP is a stream: one write() of the sender is not one read() here, so a
 * message is read byte by byte up to its '\n'. Returns 1 with a line, 0 when
 * the connection closed first (a half line is dropped, never handled),
 * -1 on an error or a line longer than size. */
static int read_line(int fd, char *line, int size)
{
    int length = 0;
    char character;

    for (;;) {
        ssize_t received = read(fd, &character, 1);

        if (received < 0 && errno == EINTR)
            continue;
        if (received <= 0)
            return received == 0 ? 0 : -1;
        if (character == '\n')
            break;
        if (length == size - 1)
            return -1;
        line[length++] = character;
    }
    if (length > 0 && line[length - 1] == '\r')
        length--;
    line[length] = '\0';
    return 1;
}

/* Exactly length bytes, for the output that follows a REPORT. */
static int read_exact(int fd, char *data, size_t length)
{
    while (length > 0) {
        ssize_t received = read(fd, data, length);

        if (received < 0 && errno == EINTR)
            continue;
        if (received <= 0)
            return -1;
        data += received;
        length -= received;
    }
    return 0;
}

struct worker {
    int socket;
    int number;                         /* worker#N in the log */
    int capacity;                       /* K, from HELLO */
    int busy;                           /* jobs sent and not yet reported */
    struct worker *next;
};

static struct worker *worker_list = NULL;   /* mutex held to use it */
static int workers_ever_connected = 0;

/* ---- Scheduler and policy (owner: Muxiddinov Sardorbek) ----------------
 * Policy: priority with aging. The effective priority of a QUEUED job is
 * its priority plus one for every AGING_SECONDS it has waited; the highest
 * goes first, and on a tie the older job (the smaller number) wins.
 * dispatch_locked() is called with the mutex held after every change that
 * may let a job start: a submit, a worker that connects, a REPORT, a worker
 * that leaves. */

#define AGING_SECONDS 10.0

/* A double, not an int: the fraction of the aging must not be lost. */
static double eff_prio(const struct job *job, double now)
{
    return job->priority + (now - job->queued_since_seconds) / AGING_SECONDS;
}

/* The QUEUED job with the highest effective priority, or NULL. The table
 * is in id order, and only a strictly higher value replaces the best:
 * on a tie the older job stays first, as in FIFO. */
static struct job *pick_next(double now)
{
    struct job *best = NULL;
    double best_priority = 0;
    int index;

    for (index = 0; index < job_count; index++) {
        struct job *job = &job_table[index];
        double priority;

        if (job->state != STATE_QUEUED)
            continue;
        priority = eff_prio(job, now);
        if (best == NULL || priority > best_priority) {
            best = job;
            best_priority = priority;
        }
    }
    return best;
}

/* The worker with the most free slots (K minus busy), or NULL if all full. */
static struct worker *pick_worker(void)
{
    struct worker *best = NULL;
    struct worker *worker;

    for (worker = worker_list; worker != NULL; worker = worker->next) {
        int free_slots = worker->capacity - worker->busy;

        if (free_slots > 0 && (best == NULL || free_slots > best->capacity - best->busy))
            best = worker;
    }
    return best;
}

/* While there is a free slot and a QUEUED job: pick both, journal RUNNING
 * first (set_state), and only then count the slot and send RUN. If the
 * journal cannot be written, the job is not sent. Mutex held. */
static void dispatch_locked(void)
{
    for (;;) {
        double now = now_seconds();
        struct worker *worker = pick_worker();
        struct job *job = worker == NULL ? NULL : pick_next(now);
        char job_id[JOB_ID_SIZE];
        double priority;

        if (job == NULL)
            return;
        priority = eff_prio(job, now);
        job_id_of(job, job_id, sizeof job_id);
        if (set_state(job, "RUNNING") != 0)
            return;
        job->worker = worker;
        worker->busy++;
        printf("DISPATCH %s prio=%d eff=%.2f waited=%.1fs -> worker#%d (%d/%d)\n",
               job_id, job->priority, priority, now - job->queued_since_seconds,
               worker->number, worker->busy, worker->capacity);
        send_line(worker->socket, "RUN %s %d %s", job_id, job->timeout_seconds, job->command);
    }
}

/* ---- Output files ------------------------------------------------------ */

static void output_path_of(const char *job_id, char *path, size_t size)
{
    snprintf(path, size, OUTPUT_DIRECTORY "/%s.out", job_id);
}

/* The output goes to out/<id>.out and to the disk before the job is
 * journalled as finished, so "finished" always means "its output is there".
 * The directory is synced too: the new file name must be on the disk. */
static int save_output(const char *job_id, const char *output, size_t length)
{
    char path[64];
    int file;
    int directory;
    int result = 0;

    output_path_of(job_id, path, sizeof path);
    file = open(path, O_WRONLY | O_CREAT | O_TRUNC, 0644);
    if (file < 0)
        return -1;
    if (write_all(file, output, length) == -1 || fsync(file) == -1)
        result = -1;
    close(file);
    directory = open(OUTPUT_DIRECTORY, O_RDONLY);
    if (directory >= 0) {
        fsync(directory);
        close(directory);
    }
    return result;
}

/* The saved output, or NULL and length 0 if there is none (a job that was
 * cancelled before it ran has no output file). */
static char *read_output(const char *job_id, size_t *length)
{
    char path[64];
    struct stat file_info;
    char *output;
    int file;

    *length = 0;
    output_path_of(job_id, path, sizeof path);
    file = open(path, O_RDONLY);
    if (file < 0)
        return NULL;
    output = fstat(file, &file_info) == 0 ? malloc(file_info.st_size + 1) : NULL;
    if (output != NULL && read_exact(file, output, file_info.st_size) == 0)
        *length = file_info.st_size;
    close(file);
    return output;
}

/* ---- Client requests: one request, one answer "<code> <text>" ---------- */

/* SUBMIT <timeout> <priority> <command>. The answer leaves only after the
 * SUBMIT line is in the journal: a printed id is never lost. */
static void do_submit(int client, const char *arguments)
{
    char job_id[JOB_ID_SIZE];
    char line[JOURNAL_LINE];
    const char *command;
    int timeout_seconds;
    int priority;
    int command_offset = 0;

    if (sscanf(arguments, "%d %d %n", &timeout_seconds, &priority, &command_offset) != 2 ||
        command_offset == 0 || timeout_seconds < 1 || priority < 0 || priority > 9 ||
        arguments[command_offset] == '\0' ||
        strlen(arguments + command_offset) > MAX_COMMAND_LENGTH) {
        send_line(client, "3 bad SUBMIT: timeout >= 1, priority 0-9, command 1-%d bytes",
                  MAX_COMMAND_LENGTH);
        return;
    }
    command = arguments + command_offset;
    pthread_mutex_lock(&job_table_mutex);
    snprintf(job_id, sizeof job_id, "T%d-%d", TEAM, job_count + 1);
    snprintf(line, sizeof line, "SUBMIT %s %d %d %s", job_id, timeout_seconds, priority, command);
    if (commit(line) != 0) {
        pthread_mutex_unlock(&job_table_mutex);
        send_line(client, "3 the server cannot write its journal");
        return;
    }
    printf("server: accepted %s (timeout %d s, priority %d): %s\n",
           job_id, timeout_seconds, priority, command);
    dispatch_locked();
    pthread_mutex_unlock(&job_table_mutex);
    send_line(client, "0 %s", job_id);
}

static void do_status(int client, const char *job_id)
{
    char state_text[STATE_TEXT_SIZE];
    struct job *job;
    int found;

    pthread_mutex_lock(&job_table_mutex);
    job = find_job(job_id);
    found = job != NULL;
    if (found)
        state_str(job, state_text, sizeof state_text);
    pthread_mutex_unlock(&job_table_mutex);
    if (found)
        send_line(client, "0 %s %s", job_id, state_text);
    else
        send_line(client, "2 %s UNKNOWN", job_id);
}

/* A QUEUED job is simply CANCELLED. A RUNNING one is CANCELLED at once too
 * (status shows it immediately), and its worker gets CANCEL <id>: it kills
 * the job's process group and REPORTs later, which frees the slot. */
static void do_cancel(int client, const char *job_id)
{
    const char *answer = "CANCELLED";
    struct job *job;
    int code = 0;

    pthread_mutex_lock(&job_table_mutex);
    job = find_job(job_id);
    if (job == NULL) {
        code = 2;
        answer = "UNKNOWN";
    } else if (is_finished(job)) {
        code = 1;
        answer = "ALREADY FINISHED";
    } else if (set_state(job, "CANCELLED") != 0) {
        code = 3;
        answer = "cannot write the journal";
    } else {
        if (job->worker != NULL)
            send_line(job->worker->socket, "CANCEL %s", job_id);
        printf("server: cancelled %s\n", job_id);
    }
    pthread_mutex_unlock(&job_table_mutex);
    send_line(client, "%d %s %s", code, job_id, answer);
}

/* The output may have any length and need not end in '\n', so the answer
 * is "OK <length>" and then exactly <length> bytes. */
static void do_fetch(int client, const char *job_id)
{
    struct job *job;
    char *output;
    size_t length;
    int found;
    int finished = 0;

    pthread_mutex_lock(&job_table_mutex);
    job = find_job(job_id);
    found = job != NULL;
    if (found)
        finished = is_finished(job);
    pthread_mutex_unlock(&job_table_mutex);
    if (!found) {
        send_line(client, "2 %s UNKNOWN", job_id);
        return;
    }
    if (!finished) {
        send_line(client, "1 %s NOT FINISHED", job_id);
        return;
    }
    output = read_output(job_id, &length);
    if (send_line(client, "OK %zu", length) == 0)
        write_all(client, output, length);
    free(output);
}

static void client_request(int client, const char *line)
{
    char job_id[JOB_ID_SIZE];

    printf("server: client connected: %.40s\n", line);
    if (strncmp(line, "SUBMIT ", 7) == 0)
        do_submit(client, line + 7);
    else if (strncmp(line, "STATUS ", 7) == 0 && sscanf(line + 7, "%31s", job_id) == 1)
        do_status(client, job_id);
    else if (strncmp(line, "CANCEL ", 7) == 0 && sscanf(line + 7, "%31s", job_id) == 1)
        do_cancel(client, job_id);
    else if (strncmp(line, "FETCH ", 6) == 0 && sscanf(line + 6, "%31s", job_id) == 1)
        do_fetch(client, job_id);
    else
        send_line(client, "3 unknown request");
}

/* ---- Workers ----------------------------------------------------------- */

/* Mutex held. Only a REPORT from the worker that holds the job counts.
 * A finished job is final: a late REPORT (it was cancelled meanwhile)
 * changes nothing, but the slot is freed all the same. */
static void finish_job(struct worker *worker, const char *job_id, const char *outcome,
                       const char *output, size_t length)
{
    struct job *job = find_job(job_id);

    if (job == NULL || job->worker != worker) {
        fprintf(stderr, "server: REPORT for %s ignored: not on worker#%d\n",
                job_id, worker->number);
        return;
    }
    if (job->state == STATE_RUNNING) {
        if (!valid_final(outcome) || save_output(job_id, output, length) != 0) {
            fprintf(stderr, "server: no usable result for %s, it runs again\n", job_id);
            set_state(job, "QUEUED");
        } else if (set_state(job, outcome) == 0) {
            printf("server: finished %s %s\n", job_id, outcome);
        }
    }
    job->worker = NULL;
    worker->busy--;
}

/* REPORT <id> <length> <outcome>, then <length> bytes of output. The bytes
 * are read before the mutex is taken: a slow worker must not stop the rest.
 * Returns -1 if the worker broke the protocol. */
static int handle_report(struct worker *worker, const char *arguments)
{
    char job_id[JOB_ID_SIZE];
    unsigned long length;
    int outcome_offset = 0;
    char *output;

    if (sscanf(arguments, "%31s %lu %n", job_id, &length, &outcome_offset) != 2 ||
        outcome_offset == 0 || length > MAX_OUTPUT_BYTES)
        return -1;
    output = malloc(length + 1);
    if (output == NULL || read_exact(worker->socket, output, length) != 0) {
        free(output);
        return -1;
    }
    pthread_mutex_lock(&job_table_mutex);
    finish_job(worker, job_id, arguments + outcome_offset, output, length);
    dispatch_locked();
    pthread_mutex_unlock(&job_table_mutex);
    free(output);
    return 0;
}

/* The worker's connection ended: it stopped or died. Its RUNNING jobs go
 * back to the queue so that they are not lost with it (our decision: the
 * task says nothing about this case). */
static void worker_disconnected(struct worker *worker)
{
    struct worker **link;
    int index;

    pthread_mutex_lock(&job_table_mutex);
    for (index = 0; index < job_count; index++) {
        struct job *job = &job_table[index];

        if (job->worker != worker)
            continue;
        if (job->state == STATE_RUNNING)
            set_state(job, "QUEUED");
        job->worker = NULL;
    }
    for (link = &worker_list; *link != NULL; link = &(*link)->next) {
        if (*link == worker) {
            *link = worker->next;
            break;
        }
    }
    printf("server: worker#%d disconnected\n", worker->number);
    dispatch_locked();
    pthread_mutex_unlock(&job_table_mutex);
}

/* A worker said HELLO <K>. This thread reads its REPORTs until it leaves. */
static void worker_session(int socket, int capacity)
{
    struct timeval send_timeout = { WORKER_SEND_TIMEOUT_SECONDS, 0 };
    struct worker *worker = calloc(1, sizeof *worker);
    char line[256];

    if (worker == NULL)
        return;
    /* RUN and CANCEL are sent with the mutex held: a worker that stops
     * reading must not stop the whole server. */
    setsockopt(socket, SOL_SOCKET, SO_SNDTIMEO, &send_timeout, sizeof send_timeout);
    worker->socket = socket;
    worker->capacity = capacity;
    pthread_mutex_lock(&job_table_mutex);
    worker->number = ++workers_ever_connected;
    worker->next = worker_list;
    worker_list = worker;
    printf("server: worker#%d connected, K=%d\n", worker->number, capacity);
    dispatch_locked();
    pthread_mutex_unlock(&job_table_mutex);
    while (read_line(socket, line, sizeof line) == 1) {
        if (strncmp(line, "REPORT ", 7) != 0 || handle_report(worker, line + 7) != 0) {
            fprintf(stderr, "server: bad message from worker#%d: %s\n", worker->number, line);
            break;
        }
    }
    worker_disconnected(worker);
    free(worker);
}

/* ---- Accepting connections --------------------------------------------- */

static int listen_socket = -1;

/* One thread per connection: a client that says nothing blocks only its own
 * thread. The first line tells a worker (HELLO <K>) from a client. */
static void *connection_thread(void *argument)
{
    int connection = *(int *)argument;
    char line[JOURNAL_LINE];
    int capacity;

    free(argument);
    if (read_line(connection, line, sizeof line) == 1) {
        if (sscanf(line, "HELLO %d", &capacity) == 1 && capacity >= 1)
            worker_session(connection, capacity);
        else
            client_request(connection, line);
    }
    close(connection);
    return NULL;
}

static int listen_on(const char *port_text)
{
    struct sockaddr_in address;
    int reuse = 1;
    int port;
    int fd;

    if (parse_number(port_text, 1, 65535, &port) != 0) {
        errno = EINVAL;
        return -1;
    }
    fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0)
        return -1;
    /* A new server takes the port at once after the old one stopped. */
    setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &reuse, sizeof reuse);
    memset(&address, 0, sizeof address);
    address.sin_family = AF_INET;
    address.sin_addr.s_addr = htonl(INADDR_ANY);
    address.sin_port = htons(port);
    if (bind(fd, (struct sockaddr *)&address, sizeof address) == -1 || listen(fd, 64) == -1) {
        int saved_errno = errno;

        close(fd);
        errno = saved_errno;
        return -1;
    }
    return fd;
}

/* SIGTERM: say so, free the port and leave. Only async-signal-safe calls
 * here. Nothing is lost: every change is already in the journal. */
static void on_terminate(int signal_number)
{
    static const char message[] = "server: SIGTERM, stopping\n";
    ssize_t ignored;

    (void)signal_number;
    ignored = write(STDOUT_FILENO, message, sizeof message - 1);
    (void)ignored;
    close(listen_socket);
    _exit(0);
}

static void serve_forever(void)
{
    for (;;) {
        int connection = accept(listen_socket, NULL, NULL);
        pthread_t thread;
        int *argument;

        if (connection < 0)
            continue;                   /* EINTR, or a client that already left */
        argument = malloc(sizeof *argument);
        if (argument == NULL) {
            close(connection);
            continue;
        }
        *argument = connection;
        if (pthread_create(&thread, NULL, connection_thread, argument) != 0) {
            close(connection);
            free(argument);
            continue;
        }
        pthread_detach(thread);
    }
}

int main(int argc, char **argv)
{
    struct sigaction action;

    if (argc != 2) {
        fprintf(stderr, "usage: %s <port>\n", argv[0]);
        return 1;
    }
    setvbuf(stdout, NULL, _IOLBF, 0);   /* log lines appear at once, even in a file */
    signal(SIGPIPE, SIG_IGN);           /* a peer that left: write() fails, we live on */
    if (replay() != 0)
        return 1;
    listen_socket = listen_on(argv[1]);
    if (listen_socket < 0) {
        fprintf(stderr, "server: cannot listen on port %s: %s\n", argv[1], strerror(errno));
        return 1;
    }
    memset(&action, 0, sizeof action);
    action.sa_handler = on_terminate;
    sigemptyset(&action.sa_mask);
    sigaction(SIGTERM, &action, NULL);
    sigaction(SIGINT, &action, NULL);
    printf("server: listening on port %s\n", argv[1]);
    serve_forever();
    return 0;
}
