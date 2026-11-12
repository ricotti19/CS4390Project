/*
 * common.h - helpers shared by tracker.c and peer.c
 */
#ifndef COMMON_H
#define COMMON_H

#include <limits.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <ctype.h>
#include <errno.h>
#include <sys/types.h>
#include <sys/socket.h>

#define MAX_LINE   4096

#define CHUNK_SIZE 1024        

#ifndef MSG_NOSIGNAL
#define MSG_NOSIGNAL 0
#endif

/* Write exactly n bytes to a socket. 

Returns 0 for success and -1 for error 

*/
static inline int write_full(int fd, const void *buf, size_t n)
{
    const char *p = buf;
    while (n > 0) {
        ssize_t w = send(fd, p, n, MSG_NOSIGNAL);
        if (w <= 0) {
            if (w < 0 && errno == EINTR) continue;
            return -1;
        }
        p += w;
        n -= (size_t)w;
    }
    return 0;
}

/* Read exactly n bytes from a socket. 
Return 0 on success and -1 for error/EOF. */
static inline int read_full(int fd, void *buf, size_t n)
{
    char *p = buf;
    while (n > 0) {
        ssize_t r = read(fd, p, n);
        if (r < 0) {
            if (errno == EINTR) continue;
            return -1;
        }
        if (r == 0) return -1;
        p += r;
        n -= (size_t)r;
    }
    return 0;
}

/* Reads one line without the trailing \r\n. 
 * Reads byte-by-byte so that nothing past the newline is consumed
 * Returns the line length or -1 for error / EOF before any data. */
static inline int read_line(int fd, char *buf, size_t max)
{
    size_t n = 0;
    char c;
    while (n + 1 < max) {
        ssize_t r = read(fd, &c, 1);
        if (r < 0) {
            if (errno == EINTR) continue;
            return -1;
        }
        if (r == 0) {
            if (n == 0) return -1;
            break;
        }
        if (c == '\n') break;
        buf[n++] = c;
    }
    while (n > 0 && buf[n - 1] == '\r') n--;
    buf[n] = '\0';
    return (int)n;
}

/* Turn "<some message>" into "some message"  */
static inline void strip_brackets(char *s)
{
    size_t len = strlen(s);
    while (len > 0 && isspace((unsigned char)s[len - 1])) s[--len] = '\0';
    if (len > 0 && s[len - 1] == '>') s[--len] = '\0';
    if (s[0] == '<') memmove(s, s + 1, strlen(s));
}

/* Splits a string on whitespace in place. \
Returns number of tokens. */
static inline int split_ws(char *s, char **tok, int max)
{
    int n = 0;
    while (*s && n < max) {
        while (*s && isspace((unsigned char)*s)) s++;
        if (!*s) break;
        tok[n++] = s;
        while (*s && !isspace((unsigned char)*s)) s++;
        if (*s) *s++ = '\0';
    }
    return n;
}

/* A filename is "safe" if it follows these rules:

 * letters, digits, '.', '_', '-' only, not starting with '.'. */
static inline int safe_name(const char *s)
{
    size_t len = strlen(s);
    if (len == 0 || len > 200 || s[0] == '.') return 0;
    for (size_t i = 0; i < len; i++) {
        unsigned char c = (unsigned char)s[i];
        if (!(isalnum(c) || c == '.' || c == '_' || c == '-')) return 0;
    }
    return 1;
}

/* Run an md5 command and grab the 32 hex chars it prints. */
static inline int run_md5_cmd(const char *cmd, char *out)
{
    FILE *p = popen(cmd, "r");
    if (!p) return -1;
    char buf[256];
    int ok = 0;
    if (fgets(buf, sizeof buf, p) && strlen(buf) >= 32) {
        ok = 1;
        for (int i = 0; i < 32; i++)
            if (!isxdigit((unsigned char)buf[i])) ok = 0;
        if (ok) { memcpy(out, buf, 32); out[32] = '\0'; }
    }
    pclose(p);
    return ok ? 0 : -1;
}

/* MD5 of a file as 32 lowercase hex chars.
 * Uses the system md5sum tool (Linux) or "md5 -q" (macOS). */
static inline int md5_file(const char *path, char *out)
{
    char cmd[1200];
    if (strchr(path, '\'')) return -1;
    snprintf(cmd, sizeof cmd, "md5sum '%s' 2>/dev/null", path);
    if (run_md5_cmd(cmd, out) == 0) return 0;
    snprintf(cmd, sizeof cmd, "md5 -q '%s' 2>/dev/null", path);
    return run_md5_cmd(cmd, out);
}

/* Parse a tracker-file peer line  ip:port:start:end:timestamp
 * Returns 1 if the line is a peer entry or 0 otherwise */
static inline int parse_peer_line(const char *line, char *ip, int *port,
                                  long long *s, long long *e, long *ts)
{
    if (!isdigit((unsigned char)line[0])) return 0;
    return sscanf(line, "%63[^:]:%d:%lld:%lld:%ld", ip, port, s, e, ts) == 5;
}

/* Parse a nonnegative decimal integer with an explicit upper bound. */
static inline int parse_decimal(const char *s,
                                long long limit,
                                long long *out)
{
    if (!s || !*s || limit < 0)
        return -1;

    for (const unsigned char *p = (const unsigned char *)s;
         *p; p++) {
        if (*p < '0' || *p > '9')
            return -1;
    }

    errno = 0;
    char *end;
    long long value = strtoll(s, &end, 10);

    if (errno == ERANGE || *end != '\0' ||
        value < 0 || value > limit)
        return -1;

    *out = value;
    return 0;
}

#endif /* COMMON_H */
