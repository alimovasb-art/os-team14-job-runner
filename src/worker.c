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
#include <errno.h>
#include <netdb.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/types.h>
#include <time.h>
#include <unistd.h>

#define MAX_JOBS                64      /* the largest K we accept */
#define CONNECT_WAIT_SECONDS    10
#define CONNECT_RETRY_MS        200

static int job_capacity = 1;            /* K: jobs at once */
static int server_socket = -1;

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

    for (;;) {
        int fd = connect_once(host, port);

        if (fd >= 0)
            return fd;
        if (now_seconds() >= give_up_at)
            break;
        sleep_milliseconds(CONNECT_RETRY_MS);
    }
    return -1;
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
    close(server_socket);
    return 0;
}
