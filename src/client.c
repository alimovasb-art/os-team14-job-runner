/* client.c - one request to the job server, one answer, exit.
 * SOC 3010 Operating Systems, Term Project, team 14.
 * Component "Protocol and client", owner: Muxiddinov Sardorbek.
 *
 *   ./client <server-host> <server-port> submit "<command>" <timeout> [priority]
 *   ./client <server-host> <server-port> status <id>
 *   ./client <server-host> <server-port> cancel <id>
 *   ./client <server-host> <server-port> fetch <id>
 *
 * The server answers "<code> <text>": the client prints the text and exits
 * with the code, so the meaning of every answer lives in one place, the
 * server. Code 3 is a refused request: the text goes to standard error and
 * the client exits with 1. fetch is answered "OK <length>" and then exactly
 * <length> bytes, written to standard output as they are (docs/protocol.md).
 */
#include <errno.h>
#include <netdb.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/types.h>
#include <unistd.h>

#define MAX_COMMAND_LENGTH      3000
#define MAX_ID_LENGTH           31
#define ANSWER_SIZE             256
#define COPY_BUFFER_SIZE        65536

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

/* TCP is a stream: one write() of the server is not one read() here, so the
 * answer line is read byte by byte up to its '\n'. Returns 1 with a line,
 * 0 if the server closed the connection before a whole line came. */
static int read_line(int fd, char *line, int size)
{
    int length = 0;
    char character;

    for (;;) {
        ssize_t received = read(fd, &character, 1);

        if (received < 0 && errno == EINTR)
            continue;
        if (received <= 0)
            return 0;
        if (character == '\n')
            break;
        if (length < size - 1)
            line[length++] = character;
    }
    line[length] = '\0';
    return 1;
}

/* Copies exactly length bytes from the server to standard output, in a loop:
 * a big output arrives in many pieces. Returns -1 if the server stopped early. */
static int copy_exactly(int from, unsigned long length)
{
    char buffer[COPY_BUFFER_SIZE];

    while (length > 0) {
        size_t wanted = length < sizeof buffer ? length : sizeof buffer;
        ssize_t received = read(from, buffer, wanted);

        if (received < 0 && errno == EINTR)
            continue;
        if (received <= 0 || write_all(STDOUT_FILENO, buffer, received) == -1)
            return -1;
        length -= received;
    }
    return 0;
}

static int connect_to(const char *host, const char *port)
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

static void usage(const char *program)
{
    fprintf(stderr,
            "usage: %s <host> <port> submit \"<command>\" <timeout> [priority 0-9]\n"
            "       %s <host> <port> status|cancel|fetch <id>\n", program, program);
    exit(1);
}

/* Whole number between low and high, nothing else around it. */
static int parse_number(const char *text, long low, long high, long *value)
{
    char *end;

    errno = 0;
    *value = strtol(text, &end, 10);
    return *text != '\0' && *end == '\0' && errno == 0 && *value >= low && *value <= high;
}

/* Builds "SUBMIT <timeout> <priority> <command>". A message is one line, so
 * the command may not contain a newline. */
static void build_submit(int argc, char **argv, char *request, size_t size)
{
    const char *command = argv[4];
    long timeout_seconds;
    long priority = 0;

    if (argc < 6 || argc > 7)
        usage(argv[0]);
    if (!parse_number(argv[5], 1, 1000000, &timeout_seconds) ||
        (argc == 7 && !parse_number(argv[6], 0, 9, &priority))) {
        fprintf(stderr, "client: timeout is a whole number >= 1, priority 0-9\n");
        exit(1);
    }
    if (*command == '\0' || strlen(command) > MAX_COMMAND_LENGTH ||
        strchr(command, '\n') != NULL || strchr(command, '\r') != NULL) {
        fprintf(stderr, "client: the command must be 1-%d bytes on one line\n",
                MAX_COMMAND_LENGTH);
        exit(1);
    }
    snprintf(request, size, "SUBMIT %ld %ld %s\n", timeout_seconds, priority, command);
}

/* Builds "STATUS <id>", "CANCEL <id>" or "FETCH <id>". */
static void build_id_request(int argc, char **argv, const char *name, char *request, size_t size)
{
    const char *job_id = argv[4];

    if (argc != 5)
        usage(argv[0]);
    if (*job_id == '\0' || strlen(job_id) > MAX_ID_LENGTH || strpbrk(job_id, " \t\r\n") != NULL) {
        fprintf(stderr, "client: bad job id\n");
        exit(1);
    }
    snprintf(request, size, "%s %s\n", name, job_id);
}

/* "<code> <text>": the text goes to standard output and the code is the exit
 * code. Code 3 (refused request) goes to standard error with exit code 1, and
 * so does "NOT FINISHED" for fetch (code 1): fetch prints only the output. */
static int print_answer(const char *answer, int is_fetch)
{
    char *text;
    long code = strtol(answer, &text, 10);

    if (text == answer || *text != ' ' || code < 0 || code > 3) {
        fprintf(stderr, "client: strange answer from the server: %s\n", answer);
        return 1;
    }
    text++;
    if (code == 3 || (is_fetch && code == 1)) {
        fprintf(stderr, "%s\n", text);
        return 1;
    }
    printf("%s\n", text);
    return (int)code;
}

int main(int argc, char **argv)
{
    char request[MAX_COMMAND_LENGTH + 64];
    char answer[ANSWER_SIZE];
    unsigned long length;
    int is_fetch;
    int server;

    if (argc < 5)
        usage(argv[0]);
    is_fetch = strcmp(argv[3], "fetch") == 0;
    if (strcmp(argv[3], "submit") == 0)
        build_submit(argc, argv, request, sizeof request);
    else if (strcmp(argv[3], "status") == 0)
        build_id_request(argc, argv, "STATUS", request, sizeof request);
    else if (strcmp(argv[3], "cancel") == 0)
        build_id_request(argc, argv, "CANCEL", request, sizeof request);
    else if (is_fetch)
        build_id_request(argc, argv, "FETCH", request, sizeof request);
    else
        usage(argv[0]);
    server = connect_to(argv[1], argv[2]);
    if (server < 0) {
        fprintf(stderr, "client: cannot connect to %s:%s\n", argv[1], argv[2]);
        return 3;
    }
    if (write_all(server, request, strlen(request)) == -1 ||
        read_line(server, answer, sizeof answer) == 0) {
        fprintf(stderr, "client: no answer from %s:%s\n", argv[1], argv[2]);
        close(server);
        return 1;
    }
    if (is_fetch && sscanf(answer, "OK %lu", &length) == 1) {
        int result = copy_exactly(server, length);

        close(server);
        if (result == -1)
            fprintf(stderr, "client: the output was cut short\n");
        return result == -1 ? 1 : 0;
    }
    close(server);
    return print_answer(answer, is_fetch);
}
