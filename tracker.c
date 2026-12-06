/*
 * tracker.c - multi-threaded tracker server for the P2P file sharing project
 *
 * Concept: Matchmaker for peers. It never touches the shared files themselves; it keeps
 * one small .track file per shared file in torrents/, listing who has what.
 * Peers ask the tracker "who has this file?" and then download from each other.
 *
 * Config file "sconfig" (all three lines are required, there are no built-in defaults):
 *   line 1 = port number (1-65535)
 *   line 2 = shared directory (where the .track files live)
 *   line 3 = dead-peer timeout in seconds (a peer silent for longer is purged)
 * Commands handled:
 *   <REQ LIST>
 *   <GET filename.track>
 *   <createtracker filename filesize description md5 ip-address port-number>
 *   <updatetracker filename start_bytes end_bytes ip-address port-number>
 */

#define _GNU_SOURCE
#include "common.h"
#include <pthread.h>
#include <dirent.h>
#include <signal.h>
#include <strings.h>
#include <time.h>
#include <stdarg.h>
#include <sys/stat.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <sys/time.h>
#include <stdint.h>
#include <limits.h>

#define CONFIG_PATH   "sconfig"
#define MAX_TIMEOUT   (365LL * 24 * 3600)   /* sanity cap on the configured timeout */
#define IO_TIMEOUT_S  10                    /* per-connection send/recv timeout */

/* All of these come from sconfig; load_config() fills them in or fails. */
static int  server_port  = 0;
static long peer_timeout = 0;      /* seconds without an update before a peer is considered dead */
static char shared_dir[256] = "";
static pthread_mutex_t file_lock = PTHREAD_MUTEX_INITIALIZER;  

typedef struct { int fd; char ip[INET_ADDRSTRLEN]; } conn_t;

/* ---------- small helpers ---------- */

/* Returns 0 on success, -1 if the message could not be formatted or sent. */
static int reply(int fd, const char *fmt, ...)
{
    char buf[MAX_LINE];
    va_list ap;
    va_start(ap, fmt);
    int n = vsnprintf(buf, sizeof buf, fmt, ap);
    va_end(ap);
    if (n < 0) return -1;
    if ((size_t)n >= sizeof buf) n = sizeof buf - 1;   /* truncated: send what fits */
    if (write_full(fd, buf, (size_t)n) != 0) {
        fprintf(stderr, "[tracker] send failed: %s\n", strerror(errno));
        return -1;
    }
    return 0;
}

/* Read one config line, strip surrounding whitespace. Returns 0 or -1. */
static int config_line(FILE *f, char *out, size_t max)
{
    if (!fgets(out, (int)max, f)) return -1;
    if (!strchr(out, '\n') && !feof(f)) return -1;        /* line too long */
    size_t len = strlen(out);
    while (len > 0 && isspace((unsigned char)out[len - 1])) out[--len] = '\0';
    char *p = out;
    while (*p && isspace((unsigned char)*p)) p++;
    memmove(out, p, strlen(p) + 1);
    return out[0] ? 0 : -1;
}

/* Load port, shared dir and dead-peer timeout from the config file.
 * Prints a specific message to stderr and returns -1 on any problem. */
static int load_config(const char *path)
{
    FILE *f = fopen(path, "r");
    char line[256];
    long long v;
    if (!f) {
        fprintf(stderr, "Cannot open %s: %s\n", path, strerror(errno));
        return -1;
    }

    if (config_line(f, line, sizeof line) != 0 || parse_decimal(line, 65535, &v) != 0 || v < 1) {
        fprintf(stderr, "%s line 1: expected a port number (1-65535)\n", path);
        goto fail;
    }
    server_port = (int)v;

    if (config_line(f, line, sizeof line) != 0) {
        fprintf(stderr, "%s line 2: expected the shared directory name\n", path);
        goto fail;
    }
    if (strlen(line) >= sizeof shared_dir - 80) {      /* leave room for "/<name>.track.tmp" */
        fprintf(stderr, "%s line 2: shared directory path is too long\n", path);
        goto fail;
    }
    snprintf(shared_dir, sizeof shared_dir, "%s", line);

    if (config_line(f, line, sizeof line) != 0 || parse_decimal(line, MAX_TIMEOUT, &v) != 0 || v < 1) {
        fprintf(stderr, "%s line 3: expected the dead-peer timeout in seconds (1-%lld)\n",
                path, MAX_TIMEOUT);
        goto fail;
    }
    peer_timeout = (long)v;

    fclose(f);
    return 0;
fail:
    fclose(f);
    return -1;
}

static int valid_md5(const char *s)
{
    if (strlen(s) != 32) return 0;
    for (int i = 0; i < 32; i++) if (!isxdigit((unsigned char)s[i])) return 0;
    return 1;
}

static int valid_ip(const char *s)
{
    struct in_addr a;
    return inet_pton(AF_INET, s, &a) == 1;
}

static int valid_port(const char *s)
{
    long long v;
    return parse_decimal(s, 65535, &v) == 0 && v >= 1;
}

/* ---------- createtracker ---------- */

/*
 * handle_createtracker - register a NEW file with the tracker.
 *
 * Request : <createtracker filename filesize description md5 ip port>
 * Replies : <createtracker succ>  tracker file created
 *           <createtracker fail>  malformed/invalid input or I/O error
 *           <createtracker ferr>  a tracker file for this name already exists
 *
 * A peer calls this when it wants to start sharing a file nobody has shared
 * before. The tracker creates "<shared_dir>/<filename>.track" containing the
 * file's metadata and lists the creating peer as the first seeder (it owns
 * the whole file, bytes 0..filesize).
 *
 * args   : everything after the command word (modified in place by split_ws)
 * client : the connecting client's IP, used only for log messages
 *
 * Parsing note: the description may contain spaces, so we can't count tokens
 * from the left. Instead filename and size are tokens 0 and 1, while md5, ip
 * and port are the LAST THREE tokens; whatever lies between is the description.
 */

static void handle_createtracker(int fd, char *args, const char *client)
{
    char *tok[64];
    int n = split_ws(args, tok, 64);
    if (n < 6 || n >= 64) {      /* too few tokens, or so many that split_ws may have truncated */
        reply(fd, "<createtracker fail>\n");
        return;
    }

    const char *fname = tok[0], *size_s = tok[1];
    const char *md5 = tok[n - 3], *ip = tok[n - 2], *port_s = tok[n - 1];
    char desc[512] = "";

    for (int i = 2; i < n - 3; i++) {
        size_t room = sizeof desc - strlen(desc) - 1;
        if (room == 0) 
            break;
        strncat(desc, tok[i], room);
        if (i < n - 4) {
            room = sizeof desc - strlen(desc) - 1;
            if (room > 0) 
                 strncat(desc, " ", room);
        }
    }

    long long size_v;
    if (!safe_name(fname) || parse_decimal(size_s, LLONG_MAX, &size_v) != 0 ||
        !valid_md5(md5) || !valid_ip(ip) || !valid_port(port_s)) {
        printf("[tracker] createtracker from %s rejected: invalid arguments\n", client);
        reply(fd, "<createtracker fail>\n");
        return;
    }

    char path[600];
    int plen = snprintf(path, sizeof path, "%s/%s.track", shared_dir, fname);
    if (plen < 0 || (size_t)plen >= sizeof path) {
        reply(fd, "<createtracker fail>\n");
        return;
    }

    pthread_mutex_lock(&file_lock);
    if (access(path, F_OK) == 0) {                 /* already exists */
        pthread_mutex_unlock(&file_lock);
        printf("[tracker] createtracker %s from %s: tracker file already exists\n", fname, client);
        reply(fd, "<createtracker ferr>\n");
        return;
    }
    FILE *f = fopen(path, "w");
    if (!f) {
        int err = errno;
        pthread_mutex_unlock(&file_lock);
        fprintf(stderr, "[tracker] cannot create %s: %s\n", path, strerror(err));
        reply(fd, "<createtracker fail>\n");
        return;
    }
    /* Tracker file format. Any failed write marks the whole file bad. */
    int ok = 1;
    ok &= fprintf(f, "Filename: %s\n", fname) > 0;
    ok &= fprintf(f, "Filesize: %s\n", size_s) > 0;
    ok &= fprintf(f, "Description: %s\n", desc) > 0;
    ok &= fprintf(f, "MD5: %s\n", md5) > 0;
    ok &= fprintf(f, "#list of peers follows next\n") > 0;
    ok &= fprintf(f, "%s:%s:0:%s:%ld\n", ip, port_s, size_s, (long)time(NULL)) > 0;
    if (fclose(f) != 0) ok = 0;
    if (!ok) {
        fprintf(stderr, "[tracker] error writing %s: %s\n", path, strerror(errno));
        remove(path);                 /* never leave a half-written tracker file behind */
    }
    pthread_mutex_unlock(&file_lock);

    if (ok) printf("[tracker] created %s.track for %s:%s (from %s)\n", fname, ip, port_s, client);
    reply(fd, ok ? "<createtracker succ>\n" : "<createtracker fail>\n");
}

/* ---------- updatetracker ---------- */

/*
 * update_track - rewrite a tracker file, adding/refreshing one peer and
 *                purging peers that have gone silent.
 *
 * path     : the .track file to modify
 * ip, port : the peer being added/refreshed
 * s, e     : the byte range [s, e] that peer now holds
 *
 * Caller MUST already hold file_lock.
 *
 * Safe-write technique: copy the file line by line into "<path>.tmp" with the
 * changes applied, then rename() the temp file over the original. rename() is
 * atomic, so readers never see a half-written tracker file, and if anything
 * fails the original is left untouched.
 *
 * Per line of the original file:
 *   - not a peer line (header / comment)  -> copied unchanged
 *   - same ip:port as the updating peer   -> replaced by the new range + a
 *                                            fresh timestamp (extra duplicate
 *                                            lines for the same peer are dropped)
 *   - another peer older than peer_timeout-> dropped (considered dead)
 *   - any other peer                      -> copied unchanged
 * If the peer wasn't present, a new line is appended at the end.
 *
 * Returns 0 on success, nonzero on any I/O error.
 */

/* Add/refresh peer ip:port in tracker file and drop dead peers. */
static int update_track(const char *path, const char *ip, int port,
                        long long s, long long e)
{
    FILE *f = fopen(path, "r");
    if (!f) {
        fprintf(stderr, "[tracker] cannot open %s: %s\n", path, strerror(errno));
        return -1;
    }
    char tmp[620];
    int tl = snprintf(tmp, sizeof tmp, "%s.tmp", path);
    if (tl < 0 || (size_t)tl >= sizeof tmp) { fclose(f); return -1; }
    FILE *o = fopen(tmp, "w");
    if (!o) {
        fprintf(stderr, "[tracker] cannot create %s: %s\n", tmp, strerror(errno));
        fclose(f);
        return -1;
    }

    char line[MAX_LINE];
    int found = 0, ok = 1;
    time_t now = time(NULL);
    while (ok && fgets(line, sizeof line, f)) {
        char pip[64]; int pport; long long ps, pe; long pts;
        if (parse_peer_line(line, pip, &pport, &ps, &pe, &pts)) {
             /* same peer: refresh */
            if (!strcmp(pip, ip) && pport == port) {
                if (!found &&
                    fprintf(o, "%s:%d:%lld:%lld:%ld\n", ip, port, s, e, (long)now) < 0)
                    ok = 0;
                found = 1;
                continue;
            }
             /* dead peer: remove */
            if (now - pts > peer_timeout) {
                printf("[tracker] removed dead peer %s:%d\n", pip, pport);
                continue;
            }
        }
        if (fputs(line, o) == EOF) { ok = 0; break; }
        if (line[strlen(line) - 1] != '\n' && fputc('\n', o) == EOF) ok = 0;
    }
    if (ferror(f)) ok = 0;                       /* read error, not just EOF */
    if (ok && !found &&
        fprintf(o, "%s:%d:%lld:%lld:%ld\n", ip, port, s, e, (long)now) < 0)
        ok = 0;

    fclose(f);
    if (fclose(o) != 0) ok = 0;
    if (!ok) {
        fprintf(stderr, "[tracker] error rewriting %s: %s\n", path, strerror(errno));
        remove(tmp);                             /* original is left untouched */
        return -1;
    }
    if (rename(tmp, path) != 0) {
        fprintf(stderr, "[tracker] rename %s -> %s failed: %s\n", tmp, path, strerror(errno));
        remove(tmp);
        return -1;
    }
    return 0;
}

/* args: filename start_bytes end_bytes ip port */
static void handle_updatetracker(int fd, char *args, const char *client)
{
    char *tok[8];
    int n = split_ws(args, tok, 8);
    if (n != 5 || !safe_name(tok[0])) {
        reply(fd, "<updatetracker %s fail>\n", n > 0 ? tok[0] : "unknown");
        return;
    }
    const char *fname = tok[0];
    long long sb, eb;
    if (parse_decimal(tok[1], LLONG_MAX, &sb) != 0 || parse_decimal(tok[2], LLONG_MAX, &eb) != 0 ||
        sb > eb || !valid_ip(tok[3]) || !valid_port(tok[4])) {
        printf("[tracker] updatetracker %s from %s rejected: invalid arguments\n", fname, client);
        reply(fd, "<updatetracker %s fail>\n", fname);
        return;
    }
    char path[600];
    int plen = snprintf(path, sizeof path, "%s/%s.track", shared_dir, fname);
    if (plen < 0 || (size_t)plen >= sizeof path) {
        reply(fd, "<updatetracker %s fail>\n", fname);
        return;
    }

    pthread_mutex_lock(&file_lock);
    if (access(path, F_OK) != 0) {
        pthread_mutex_unlock(&file_lock);
        reply(fd, "<updatetracker %s ferr>\n", fname);
        return;
    }
    int rc = update_track(path, tok[3], atoi(tok[4]), sb, eb);
    pthread_mutex_unlock(&file_lock);

    if (rc == 0) {
        printf("[tracker] updated %s.track for %s:%s bytes %s-%s (from %s)\n",
               fname, tok[3], tok[4], tok[1], tok[2], client);
        reply(fd, "<updatetracker %s succ>\n", fname);
    } else {
        reply(fd, "<updatetracker %s fail>\n", fname);
    }
}

/* ---------- LIST ---------- */

/*
 * handle_list - tell a client which files are available.
 *
 * Request : <REQ LIST>
 * Reply   : <REP LIST n>
 *           <1 name size md5>
 *           <2 name size md5>
 *           ...
 *           <REP LIST END>
 *
 * Scans the shared directory for every "*.track" file, reads the Filename,
 * Filesize and MD5 header lines from each, and sends a numbered summary so the
 * client can choose which file to GET. The count (n) must be sent BEFORE the
 * entries but is only known AFTER scanning, so the entries are first built in
 * a dynamically growing in-memory buffer (open_memstream) and sent at the end.
 *
 * client : the connecting client's IP, used only for the log message
 */

static void handle_list(int fd, const char *client)
{
    char *body = NULL;
    size_t blen = 0;
    FILE *m = open_memstream(&body, &blen);
    if (!m) {
        fprintf(stderr, "[tracker] LIST: open_memstream failed: %s\n", strerror(errno));
        reply(fd, "<REP LIST 0>\n<REP LIST END>\n");
        return;
    }

    int count = 0;
    pthread_mutex_lock(&file_lock);
    DIR *d = opendir(shared_dir);
    if (!d) fprintf(stderr, "[tracker] LIST: cannot open %s: %s\n", shared_dir, strerror(errno));
    struct dirent *de;
    while (d && (de = readdir(d)) != NULL) {
        size_t l = strlen(de->d_name);
        if (l <= 6 || strcmp(de->d_name + l - 6, ".track") != 0) continue;

        char path[600], line[MAX_LINE], name[256] = "", md5[64] = "";
        long long size = 0;
        int pl = snprintf(path, sizeof path, "%s/%s", shared_dir, de->d_name);
        if (pl < 0 || (size_t)pl >= sizeof path) continue;
        FILE *f = fopen(path, "r");
        if (!f) {
            fprintf(stderr, "[tracker] LIST: cannot read %s: %s\n", path, strerror(errno));
            continue;
        }
        while (fgets(line, sizeof line, f)) {
            if (!strncmp(line, "Filename:", 9)) sscanf(line + 9, "%255s", name);
            else if (!strncmp(line, "Filesize:", 9)) size = atoll(line + 9);
            else if (!strncmp(line, "MD5:", 4)) sscanf(line + 4, "%63s", md5);
        }
        fclose(f);
        if (name[0]) fprintf(m, "<%d %s %lld %s>\n", ++count, name, size, md5);
    }
    if (d) closedir(d);
    pthread_mutex_unlock(&file_lock);
    if (fclose(m) != 0) {            /* body may be incomplete: report nothing rather than garbage */
        fprintf(stderr, "[tracker] LIST: memstream error: %s\n", strerror(errno));
        free(body);
        reply(fd, "<REP LIST 0>\n<REP LIST END>\n");
        return;
    }

    int sent_ok = reply(fd, "<REP LIST %d>\n", count) == 0 &&
                  (blen == 0 || write_full(fd, body, blen) == 0) &&
                  reply(fd, "<REP LIST END>\n") == 0;
    free(body);
    if (sent_ok)
        printf("[tracker] LIST request from %s handled (%d files)\n", client, count);
    else
        fprintf(stderr, "[tracker] LIST reply to %s was not fully sent\n", client);
}

/* ---------- GET ---------- */

/*
 * handle_get - send a client the contents of one tracker file.
 *
 * Request : <GET filename.track>
 * Reply   : <REP GET BEGIN>
 *           ...raw contents of the .track file...
 *           <REP GET END md5>        (md5 of the .track file itself)
 *       or  <GET ferr>               (bad name, or file missing/unreadable)
 *
 * This is how a peer discovers WHO to download from: the .track file holds the
 * file's metadata plus the current peer list. The MD5 sent at the end lets the
 * client verify the tracker file arrived intact. (Note this is the md5 of the
 * .track file, not the md5 of the shared file stored inside it.)
 *
 * name   : requested tracker filename; must be safe (no path tricks) and end
 *          in ".track"
 * client : the connecting client's IP, used only for log messages
 */

static void handle_get(int fd, const char *name, const char *client)
{
    size_t l = strlen(name);
    if (!safe_name(name) || l <= 6 || strcmp(name + l - 6, ".track") != 0) {
        reply(fd, "<GET ferr>\n");
        return;
    }
    char path[600], md5[40];
    int pl = snprintf(path, sizeof path, "%s/%s", shared_dir, name);
    if (pl < 0 || (size_t)pl >= sizeof path) { reply(fd, "<GET ferr>\n"); return; }

    /* Read the whole file into memory under the lock, then send after unlocking so
     * a slow client can't stall every other request. */
    char *data = NULL;
    size_t dlen = 0;
    int ok = 0;
    pthread_mutex_lock(&file_lock);
    FILE *f = fopen(path, "r");
    if (f) {
        FILE *m = open_memstream(&data, &dlen);
        if (m) {
            char buf[MAX_LINE];
            size_t r;
            int werr = 0;
            while ((r = fread(buf, 1, sizeof buf, f)) > 0)
                if (fwrite(buf, 1, r, m) != r) { werr = 1; break; }
            if (!werr && !ferror(f)) {
                ok = 1;
            }
            if (fclose(m) != 0) ok = 0;
        }
        fclose(f);
        if (ok && md5_file(path, md5) != 0) ok = 0;
    }
    int err = errno;
    pthread_mutex_unlock(&file_lock);

    if (!ok) {
        free(data);
        printf("[tracker] GET %s from %s: no such tracker file (%s)\n", name, client,
               strerror(err));
        reply(fd, "<GET ferr>\n");
        return;
    }

    int sent_ok = reply(fd, "<REP GET BEGIN>\n") == 0 &&
                  (dlen == 0 || write_full(fd, data, dlen) == 0) &&
                  (dlen == 0 || data[dlen - 1] == '\n' || write_full(fd, "\n", 1) == 0) &&
                  reply(fd, "<REP GET END %s>\n", md5) == 0;
    free(data);
    if (sent_ok) printf("[tracker] GET %s served to %s\n", name, client);
    else fprintf(stderr, "[tracker] GET %s: transfer to %s failed\n", name, client);
}

/* ---------- worker thread--------- */

static void *worker(void *arg)
{
    conn_t *c = arg;
    char line[MAX_LINE];

    int got = read_line(c->fd, line, sizeof line);
    if (got < 0) {
        printf("[tracker] %s: no request received (%s)\n", c->ip,
               errno == EAGAIN || errno == EWOULDBLOCK ? "timed out" : "connection closed or read error");
    } else if (got == 0) {
        printf("[tracker] %s: empty request\n", c->ip);
        reply(c->fd, "<Unknown command>\n");
    } else {
        strip_brackets(line);

        char *leadingSp = line;
        while (isspace((unsigned char)*leadingSp)) 
            leadingSp++;
        memmove(line, leadingSp, strlen(leadingSp) + 1);
        
        
        char *sp = strchr(line, ' ');
        char *rest = sp ? sp + 1 : line + strlen(line);
        int cmdlen = sp ? (int)(sp - line) : (int)strlen(line);
        if (cmdlen > 31) cmdlen = 31;
        char cmd[32];
        snprintf(cmd, sizeof cmd, "%.*s", cmdlen, line);

        if (!strcasecmp(line, "REQ LIST")) {
            handle_list(c->fd, c->ip);
        } else if (!strcasecmp(cmd, "GET")) {
            char *tok[4];
            int n = split_ws(rest, tok, 4);
            if (n == 1) handle_get(c->fd, tok[0], c->ip);
            else reply(c->fd, "<GET ferr>\n");
        } else if (!strcasecmp(cmd, "createtracker")) {
            handle_createtracker(c->fd, rest, c->ip);
        } else if (!strcasecmp(cmd, "updatetracker")) {
            handle_updatetracker(c->fd, rest, c->ip);
        } else {
            printf("[tracker] unknown request from %s: %s\n", c->ip, line);
            reply(c->fd, "<Unknown command>\n");
        }
    }
    /* worker serves one request then terminates the connection */
    close(c->fd);   
    free(c);
    return NULL;
}

/* ---------- main ---------- */

int main(void)
{
    signal(SIGPIPE, SIG_IGN);
    setvbuf(stdout, NULL, _IOLBF, 0);

    if (load_config(CONFIG_PATH) != 0) {
        fprintf(stderr, "Config format: line 1 = port, line 2 = shared dir, "
                        "line 3 = dead-peer timeout (seconds)\n");
        return 1;
    }
    if (mkdir(shared_dir, 0755) != 0 && errno != EEXIST) {
        fprintf(stderr, "Cannot create shared dir '%s': %s\n", shared_dir, strerror(errno));
        return 1;
    }
    if (access(shared_dir, R_OK | W_OK | X_OK) != 0) {
        fprintf(stderr, "Shared dir '%s' is not usable: %s\n", shared_dir, strerror(errno));
        return 1;
    }

    int sockid = socket(AF_INET, SOCK_STREAM, 0);
    if (sockid < 0) { perror("socket"); return 1; }
    int yes = 1;
    if (setsockopt(sockid, SOL_SOCKET, SO_REUSEADDR, &yes, sizeof yes) < 0)
        perror("setsockopt(SO_REUSEADDR)");           /* not fatal */

    struct sockaddr_in server_addr;
    memset(&server_addr, 0, sizeof server_addr);
    server_addr.sin_family = AF_INET;
    server_addr.sin_port = htons((uint16_t)server_port);
    server_addr.sin_addr.s_addr = htonl(INADDR_ANY);   /* listen on all local interfaces */
    if (bind(sockid, (struct sockaddr *)&server_addr, sizeof server_addr) < 0) {
        fprintf(stderr, "bind to port %d failed: %s\n", server_port, strerror(errno));
        close(sockid);
        return 1;
    }
    if (listen(sockid, 20) < 0) { perror("listen"); close(sockid); return 1; }

    printf("Tracker server ready on port %d, shared dir '%s', dead-peer timeout %lds\n",
           server_port, shared_dir, peer_timeout);

    for (;;) {
        struct sockaddr_in client_addr;
        socklen_t clilen = sizeof client_addr;
        int fd = accept(sockid, (struct sockaddr *)&client_addr, &clilen);
        if (fd < 0) {
            if (errno == EINTR || errno == ECONNABORTED) continue;
            perror("accept");
            if (errno == EMFILE || errno == ENFILE || errno == ENOBUFS || errno == ENOMEM)
                sleep(1);                              /* out of resources: don't spin */
            continue;
        }
        conn_t *c = malloc(sizeof *c);
        if (!c) {
            fprintf(stderr, "[tracker] out of memory, dropping connection\n");
            close(fd);
            continue;
        }
        c->fd = fd;

        struct timeval timeout = { IO_TIMEOUT_S, 0 };
        if (setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof timeout) < 0 ||
            setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &timeout, sizeof timeout) < 0) {
            perror("setsockopt(timeout)");             /* a stuck client could hang a thread */
            close(fd);
            free(c);
            continue;
        }

        if (!inet_ntop(AF_INET, &client_addr.sin_addr, c->ip, sizeof c->ip))
            snprintf(c->ip, sizeof c->ip, "unknown");

        /* new worker thread per connection */
        pthread_t tid;
        int rc = pthread_create(&tid, NULL, worker, c);
        if (rc != 0) {
            fprintf(stderr, "[tracker] pthread_create failed: %s\n", strerror(rc));
            close(fd);
            free(c);
            continue;
        }
        pthread_detach(tid);
    }
}