/*
 * peer.c - peer program
 *
 * Threads:
 *   - main thread     : interactive prompt (manual commands for testing/demo)
 *   - server thread   : listens on our port and serves file chunks to other peers
 *   - updater thread  : occasionally sends updatetracker for each shared file
 *   - downloader      : DL_THREADS worker threads fetch different 1024-byte
 *                       segments in parallel. Segments are claimed in order;
 *                       thread k prefers the k-th newest peer that holds the
 *                       segment, so the threads pull from different peers.
 *   - reporter        : one per download; after segments complete it sends
 *                       updatetracker with the contiguous range we now hold
 *   - while a download runs, finished segments are already served to other
 *     peers (from the .part file), so leechers help each other
 *
 * Config files:
 *   clientThreadConfig.cfg : line1 tracker port, line2 tracker IP,
 *                            last line = updatetracker interval (seconds)
 *   serverThreadConfig.cfg : line1 our listening port, last line = shared folder
 *
 * Peer to peer chunk protocol 
 *   request : <GET filename start_byte chunk_size>\n      
 *   reply   : <GET ok N>\n  followed by N raw bytes
 *             <GET invalid>\n  if chunk_size > 1024 or request is bad
 */
#define _GNU_SOURCE
#include "common.h"
#include <pthread.h>
#include <dirent.h>
#include <fcntl.h>
#include <signal.h>
#include <strings.h>
#include <time.h>
#include <sys/stat.h>
#include <sys/select.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <arpa/inet.h>
#include <stdarg.h>

#define DL_THREADS 3
#define MAX_PEERS  128
#define CACHE_DIR  "cache"

static char tracker_ip[64] = "127.0.0.1";
static int  tracker_port = 3490;
static int  update_interval = 900;           
static int  my_port = 4001;
static char my_ip[64] = "127.0.0.1";
static char shared_dir[256] = "shared";
static int serve_delay_us = 0;

static char peer_name[64] = "Peer";
static pthread_mutex_t log_mu = PTHREAD_MUTEX_INITIALIZER;

static void plog(const char *fmt, ...)
{
    va_list ap;
    pthread_mutex_lock(&log_mu);
    printf("%s: ", peer_name);
    va_start(ap, fmt);
    vprintf(fmt, ap);
    va_end(ap);
    pthread_mutex_unlock(&log_mu);
}

/* ====================== configuration ====================== */

//read lines that are not empty and return count
static int read_cfg(const char *path, char lines[][256], int max)
{
    FILE *f = fopen(path, "r");
    if (!f) return -1;
    int n = 0;
    char buf[256];
    while (n < max && fgets(buf, sizeof buf, f)) {
        buf[strcspn(buf, "\r\n")] = '\0';
        if (buf[0] == '\0') continue;
        snprintf(lines[n++], 256, "%s", buf);
    }
    fclose(f);
    return n;
}
static int download_file(const char *trackpath);
static void resume_incomplete_downloads(void)
{
    DIR *d = opendir(shared_dir);
    if (!d) return;
    struct dirent *de;
    while ((de = readdir(d)) != NULL) {
        size_t l = strlen(de->d_name);
        //look for files ending in .part
        if (l > 5 && !strcmp(de->d_name + l - 5, ".part")) {
            char name[256];
            snprintf(name, sizeof name, "%.*s", (int)(l - 5), de->d_name);
            char cache_track[600];
            snprintf(cache_track, sizeof cache_track, "%s/%s.track", CACHE_DIR, name);
            
            //if the cached track file exists, resume downloading
            if (access(cache_track, F_OK) == 0) {
                plog("[startup] Found incomplete download: %s. Resuming...\n", name);
                download_file(cache_track);
            }
        }
    }
    closedir(d);
}

static int load_configs(void)
{
    char l[8][256];
    int n = read_cfg("clientThreadConfig.cfg", l, 8);
    if (n < 3) { fprintf(stderr, "clientThreadConfig.cfg needs: tracker port, tracker IP, interval\n"); return -1; }
    tracker_port = atoi(l[0]);
    snprintf(tracker_ip, sizeof tracker_ip, "%.63s", l[1]);
    update_interval = atoi(l[n - 1]);
    if (update_interval <= 0) update_interval = 900;

    n = read_cfg("serverThreadConfig.cfg", l, 8);
    if (n < 2) { fprintf(stderr, "serverThreadConfig.cfg needs: listening port, shared folder\n"); return -1; }
    my_port = atoi(l[0]);
    snprintf(shared_dir, sizeof shared_dir, "%s", l[n - 1]);
    

    char cwd[256];
    if (getcwd(cwd, sizeof cwd)) {
        const char *base = strrchr(cwd, '/');
        base = base ? base + 1 : cwd;
        snprintf(peer_name, sizeof peer_name, "%.62s", base);
        if (peer_name[0] >= 'a' && peer_name[0] <= 'z') 
            peer_name[0] -= 32;
    }
    
    char dl[1][256];
    if (read_cfg("serveDelay.cfg", dl, 1) == 1)
        serve_delay_us = atoi(dl[0]);
    return 0;
}

//networking helpers

static int connect_to(const char *ip, int port)
{
    int fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) return -1;

    struct sockaddr_in a;
    memset(&a, 0, sizeof a);
    a.sin_family = AF_INET;
    a.sin_port = htons(port);
    if (inet_pton(AF_INET, ip, &a.sin_addr) != 1) { close(fd); return -1; }

    int one = 1;
    setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof one);
    int flags = fcntl(fd, F_GETFL, 0);
    fcntl(fd, F_SETFL, flags | O_NONBLOCK);

    int res = connect(fd, (struct sockaddr *)&a, sizeof a);
    if (res < 0 && errno == EINPROGRESS) {
        fd_set wfds;
        FD_ZERO(&wfds);
        FD_SET(fd, &wfds);
        // 5 second connection timeout
        struct timeval tv = { 5, 0 }; 
        res = select(fd + 1, NULL, &wfds, NULL, &tv);
        if (res > 0) {
            int err = 0;
            socklen_t elen = sizeof err;
            if (getsockopt(fd, SOL_SOCKET, SO_ERROR, &err, &elen) < 0 || err != 0) {
                close(fd);
                return -1;
            }
        } else {
            close(fd); 
            return -1;
        }
    } else if (res < 0) {
        close(fd);
        return -1;
    }

    // blocking mode for future read/write helpers
    fcntl(fd, F_SETFL, flags);

    // timeouts for data phase
    struct timeval tv = { 5, 0 };
    setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof tv);
    setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof tv);

    return fd;
}


static void detect_my_ip(void)
{
    int fd = socket(AF_INET, SOCK_DGRAM, 0);
    if (fd < 0) return;
    struct sockaddr_in a, me;
    socklen_t len = sizeof me;
    memset(&a, 0, sizeof a);
    a.sin_family = AF_INET;
    a.sin_port = htons(tracker_port);
    if (inet_pton(AF_INET, tracker_ip, &a.sin_addr) == 1 &&
        connect(fd, (struct sockaddr *)&a, sizeof a) == 0 &&
        getsockname(fd, (struct sockaddr *)&me, &len) == 0)
        inet_ntop(AF_INET, &me.sin_addr, my_ip, sizeof my_ip);
    close(fd);
}

//connect to the tracker and send "<msg>\n"
static int tracker_open(const char *msg)
{
    int fd = connect_to(tracker_ip, tracker_port);
    if (fd < 0) return -1;
    char out[MAX_LINE];
    snprintf(out, sizeof out, "<%s>\n", msg);
    if (write_full(fd, out, strlen(out)) < 0) { close(fd); return -1; }
    return fd;
}

//sends a message whose reply is a only one line
static int tracker_cmd(const char *msg, char *reply, size_t n)
{
    int fd = tracker_open(msg);
    if (fd < 0) return -1;
    int r = read_line(fd, reply, n);
    close(fd);
    return r < 0 ? -1 : 0;
}

//Download state

typedef struct { char ip[64]; int port; long long start, end; long ts; } peer_t;
typedef struct {
    char name[256];
    long long size;
    char md5[40];
    peer_t peers[MAX_PEERS];
    int n;
} track_t;

/* State of one running download. It is shared by the worker threads, the
 * progress reporter and the peer server (which serves the finished segments
 * of a file that is still being downloaded). Fields below are protected by mu. */
typedef struct {
    track_t *t;
    int outfd; //the <name>.part file
    long long nsegs;
    pthread_mutex_t mu;
    pthread_cond_t cv;//wakes the reporter when something changed
    unsigned char *have;// have[s] = 1 once segment s is fully on disk
    long long next;// next segment to claim (sequential selection)
    long long done;// number of segments on disk
    long long prefix;//bytes [0, prefix) are on disk, no gaps
    long long last_sent;// prefix the tracker last acknowledged
    int failed, lastpct, finished;
    int gen;                 /* bumped when the peer list is reloaded */
    const char *trackpath;   /* cached .track path, used for refreshes */
} dl_t;

/* Downloads that are currently running; the peer server looks here when the
 * requested file is not complete yet. Lock order: active_mu, then d->mu. */
#define MAX_ACTIVE 8
static dl_t *active[MAX_ACTIVE];
static pthread_mutex_t active_mu = PTHREAD_MUTEX_INITIALIZER;

static void register_dl(dl_t *d)
{
    pthread_mutex_lock(&active_mu);
    for (int i = 0; i < MAX_ACTIVE; i++)
        if (!active[i]) { active[i] = d; break; }
    pthread_mutex_unlock(&active_mu);
}

// Safe to call twice. After it returns the server no longer touches d
static void unregister_dl(dl_t *d)
{
    pthread_mutex_lock(&active_mu);
    for (int i = 0; i < MAX_ACTIVE; i++)
        if (active[i] == d) active[i] = NULL;
    pthread_mutex_unlock(&active_mu);
}

/* Extend d->prefix over every segment that is now present
 * Caller holds d->mu (or is the only thread that can see d) */
static void advance_prefix(dl_t *d)
{
    long long s = d->prefix / CHUNK_SIZE;
    while (s < d->nsegs && d->have[s]) s++;
    d->prefix = s * CHUNK_SIZE;
    if (d->prefix > d->t->size) d->prefix = d->t->size;
}

static int ends_with(const char *s, const char *suffix)
{
    size_t a = strlen(s), b = strlen(suffix);
    return a >= b && !strcmp(s + a - b, suffix);
}

/* Serve [start, start+size) of a file that is still downloading. Only
 * succeeds if every segment touching that range is already on disk, so a
 * peer never receives the zero-filled holes of the preallocated .part file. */
static int read_partial_range(const char *name, long long start, long long size, char *buf)
{
    int rc = -1;
    pthread_mutex_lock(&active_mu);
    for (int i = 0; i < MAX_ACTIVE; i++) {
        dl_t *d = active[i];
        if (!d || strcmp(d->t->name, name) != 0) continue;

        pthread_mutex_lock(&d->mu);
        if (start + size <= d->t->size) {
            long long s0 = start / CHUNK_SIZE, s1 = (start + size - 1) / CHUNK_SIZE;
            int all = 1;
            for (long long s = s0; s <= s1; s++)
                if (!d->have[s]) { all = 0; break; }
            if (all && pread(d->outfd, buf, (size_t)size, (off_t)start) == (ssize_t)size)
                rc = 0;
        }
        pthread_mutex_unlock(&d->mu);
        break;
    }
    pthread_mutex_unlock(&active_mu);
    return rc;
}

/* Fill buf with [start, start+size) of shared file `name`: from the complete
 * file if we have it, otherwise from the finished part of a running download.
 * Returns 0 on success, -1 if we cannot serve that range. */
static int read_shared_range(const char *name, long long start, long long size, char *buf)
{
    char path[600];
    snprintf(path, sizeof path, "%s/%s", shared_dir, name);
    int ffd = open(path, O_RDONLY);
    if (ffd < 0)
        return read_partial_range(name, start, size, buf);

    struct stat st;
    int ok = fstat(ffd, &st) == 0 && S_ISREG(st.st_mode) &&
             start <= (long long)st.st_size &&
             size <= (long long)st.st_size - start &&
             pread(ffd, buf, (size_t)size, (off_t)start) == (ssize_t)size;
    close(ffd);
    return ok ? 0 : -1;
}

//peer server

typedef struct { int fd; char ip[INET_ADDRSTRLEN]; } conn_t;

static void *serve_conn(void *arg)
{
    conn_t *c = arg;
    char line[MAX_LINE];
    int chunks = 0;
    char last_file[256] = "";

    while (read_line(c->fd, line, sizeof line) > 0) {
        strip_brackets(line);
        char *tok[8];
        int n = split_ws(line, tok, 8);
        long long start = -1;
        long long size = -1;

        int ok =
            n == 4 &&
            !strcasecmp(tok[0], "GET") &&
            safe_name(tok[1]) &&
            !ends_with(tok[1], ".part");// partial data is only served via the bitmap

        if (ok) {
            ok =
                parse_decimal(tok[2], LLONG_MAX, &start) == 0 &&
                parse_decimal(tok[3], CHUNK_SIZE, &size) == 0 &&
                size > 0;
        }

        if (!ok) {
            const char *err = "<GET invalid>\n";
            if (write_full(c->fd, err, strlen(err)) < 0)
                break;
            continue;
        }
        // complete file, or the finished segments of a download in progress 
        char data[CHUNK_SIZE];
        if (read_shared_range(tok[1], start, size, data) != 0) {
            if (write_full(c->fd, "<GET invalid>\n", strlen("<GET invalid>\n")) < 0)
                break;
            continue;
        }
        
        if (serve_delay_us > 0) 
            usleep((useconds_t)serve_delay_us);
        char out[CHUNK_SIZE + 64];
        int hl = snprintf(out, 64, "<GET ok %lld>\n", size);
        memcpy(out + hl, data, (size_t)size);
        if (write_full(c->fd, out, (size_t)hl + (size_t)size) < 0)
            break;
        if (chunks++ == 0 || strcmp(last_file, tok[1]) != 0) {
            snprintf(last_file, sizeof last_file, "%s", tok[1]);
        }
    }
    close(c->fd);
    free(c);
    return NULL;
}

static void *server_thread(void *arg)
{
    (void)arg;
    int sockid = socket(AF_INET, SOCK_STREAM, 0);
    if (sockid < 0) { perror("server socket"); return NULL; }
    int yes = 1;
    setsockopt(sockid, SOL_SOCKET, SO_REUSEADDR, &yes, sizeof yes);
    struct sockaddr_in a;
    memset(&a, 0, sizeof a);
    a.sin_family = AF_INET;
    a.sin_port = htons(my_port);
    a.sin_addr.s_addr = htonl(INADDR_ANY);
    if (bind(sockid, (struct sockaddr *)&a, sizeof a) < 0) { perror("peer server bind"); exit(1); }
    if (listen(sockid, 20) < 0) { perror("peer server listen"); exit(1); }

    for (;;) {
        struct sockaddr_in ca;
        socklen_t cl = sizeof ca;
        int fd = accept(sockid, (struct sockaddr *)&ca, &cl);
        if (fd < 0) { if (errno == EINTR) continue; perror("accept"); continue; }
        conn_t *c = malloc(sizeof *c);
        if (!c) { close(fd); continue; }
        c->fd = fd;
        int one = 1;
        setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof one);
        inet_ntop(AF_INET, &ca.sin_addr, c->ip, sizeof c->ip);
        pthread_t t;
        if (pthread_create(&t, NULL, serve_conn, c) != 0) { close(fd); free(c); continue; }
        pthread_detach(t);
    }
    return NULL;
}

//updatetracker

static void send_updates(void)
{
    DIR *d = opendir(shared_dir);
    struct dirent *de;
    if (!d) return;
    while ((de = readdir(d)) != NULL) {
        size_t l = strlen(de->d_name);
        if (!safe_name(de->d_name)) continue;
        if (l > 5 && !strcmp(de->d_name + l - 5, ".part")) continue;   
        if (l > 6 && !strcmp(de->d_name + l - 6, ".track")) continue;
        char path[600];
        snprintf(path, sizeof path, "%s/%s", shared_dir, de->d_name);
        struct stat st;
        if (stat(path, &st) < 0 || !S_ISREG(st.st_mode)) continue;

        char msg[MAX_LINE], rep[MAX_LINE];
        snprintf(msg, sizeof msg, "updatetracker %s 0 %lld %s %d",
                 de->d_name, (long long)st.st_size, my_ip, my_port);
        tracker_cmd(msg, rep, sizeof rep);
    }
    closedir(d);
}
static void refresh_incomplete_trackers(void)
{
    DIR *d = opendir(shared_dir);
    if (!d) return;
    struct dirent *de;
    while ((de = readdir(d)) != NULL) {
        size_t l = strlen(de->d_name);
        //look for incomplete files ending in .part
        if (l > 5 && !strcmp(de->d_name + l - 5, ".part")) {
            char name[256];
            snprintf(name, sizeof name, "%.*s", (int)(l - 5), de->d_name);
            char track_name[300];
            snprintf(track_name, sizeof track_name, "%s.track", name);

            //rerequest tracker file from tracker server
            char msg[400];
            snprintf(msg, sizeof msg, "GET %s", track_name);
            int fd = tracker_open(msg);
            if (fd < 0) continue;

            char line[MAX_LINE];
            if (read_line(fd, line, sizeof line) >= 0 && strcmp(line, "<REP GET BEGIN>") == 0) {
                char cache_path[600];
                snprintf(cache_path, sizeof cache_path, "%s/%s", CACHE_DIR, track_name);
                FILE *f = fopen(cache_path, "w");
                if (f) {
                    while (read_line(fd, line, sizeof line) >= 0) {
                        if (!strncmp(line, "<REP GET END", 12)) break;
                        fprintf(f, "%s\n", line);
                    }
                    fclose(f);
                    plog("[refresher] Re-requested updated tracker file for incomplete download: %s\n", track_name);
                }
            }
            close(fd);
        }
    }
    closedir(d);
}
static void *updater_thread(void *arg)
{
    (void)arg;
    for (;;) {
        sleep((unsigned)update_interval);
        send_updates();
        refresh_incomplete_trackers();
    }
    return NULL;
}

//tracker file parsing n download

static int parse_track(const char *path, track_t *t)
{
    FILE *f = fopen(path, "r");
    if (!f) return -1;

    memset(t, 0, sizeof *t);
    t->size = -1;

    char line[MAX_LINE];
    int bad = 0;

    while (fgets(line, sizeof line, f)) {
        line[strcspn(line, "\r\n")] = '\0';

        char *s = line;
        while (isspace((unsigned char)*s)) s++;

        if (*s == '#' || *s == '\0')
            continue;

        if (!strncmp(s, "Filename:", 9)) {
            if (sscanf(s + 9, "%255s", t->name) != 1)
                bad = 1;
        } else if (!strncmp(s, "Filesize:", 9)) {
            char *v = s + 9;
            char *end;

            while (isspace((unsigned char)*v)) v++;

            errno = 0;
            long long size = strtoll(v, &end, 10);

            if (end == v || errno == ERANGE) {
                bad = 1;
            } else {
                while (isspace((unsigned char)*end)) end++;
                if (*end != '\0')
                    bad = 1;
                else
                    t->size = size;
            }
        } else if (!strncmp(s, "MD5:", 4)) {
            if (sscanf(s + 4, "%39s", t->md5) != 1)
                bad = 1;
        } else {
            peer_t p;
            struct in_addr addr;

            if (parse_peer_line(s, p.ip, &p.port,
                                &p.start, &p.end, &p.ts)) {
                if (inet_pton(AF_INET, p.ip, &addr) != 1 ||
                    p.port < 1 || p.port > 65535 ||
                    p.start < 0 || p.end < p.start ||
                    p.ts < 0) {
                    bad = 1;
                } else if (t->n < MAX_PEERS) {
                    t->peers[t->n++] = p;
                }
            }
        }
    }

    if (ferror(f)) bad = 1;
    if (fclose(f) != 0) bad = 1;

    if (!safe_name(t->name) ||
        t->size <= 0 ||
        t->size > 10LL * 1024 * 1024 * 1024 ||
        strlen(t->md5) != 32) {
        bad = 1;
    }

    for (size_t i = 0; i < strlen(t->md5); i++) {
        if (!isxdigit((unsigned char)t->md5[i]))
            bad = 1;
    }

    for (int i = 0; i < t->n; i++) {
        if (t->peers[i].end > t->size)
            bad = 1;
    }

    return bad ? -1 : 0;
}

static int cmp_newest_first(const void *a, const void *b)
{
    long x = ((const peer_t *)a)->ts, y = ((const peer_t *)b)->ts;
    return (y > x) - (y < x);
}

static int is_self(const peer_t *p) { return p->port == my_port && !strcmp(p->ip, my_ip); }

// Ask one peer for one chunk
static int fetch_chunk(int fd, const char *name, long long off, int len, char *buf)
{
    char req[512], line[128];
    int n;
    snprintf(req, sizeof req, "<GET %s %lld %d>\n", name, off, len);
    if (write_full(fd, req, strlen(req)) < 0) return -1;
    if (read_line(fd, line, sizeof line) < 0) return -1;
    if (sscanf(line, "<GET ok %d>", &n) != 1 || n != len) return -1;
    return read_full(fd, buf, (size_t)len);
}

typedef struct { dl_t *d; int id; } wk_t;


#define RETRY_ROUNDS  30
#define RETRY_WAIT_S  2

/* Re-fetch the tracker file and reload the peer list. Caller holds d->mu. */
static int refresh_peers(dl_t *d)
{
    track_t *t = d->t;
    char msg[400], line[MAX_LINE], tmp[700], want[64] = "", have[40] = "";
    snprintf(msg, sizeof msg, "GET %s.track", t->name);
    int fd = tracker_open(msg);
    if (fd < 0) return -1;
    if (read_line(fd, line, sizeof line) < 0 || strcmp(line, "<REP GET BEGIN>") != 0) {
        close(fd);
        return -1;
    }
    snprintf(tmp, sizeof tmp, "%s.refresh", d->trackpath);
    FILE *f = fopen(tmp, "w");
    if (!f) { close(fd); return -1; }
    int got_end = 0;
    while (read_line(fd, line, sizeof line) >= 0) {
        if (!strncmp(line, "<REP GET END", 12)) {
            sscanf(line, "<REP GET END %63[^>]>", want);
            got_end = 1;
            break;
        }
        fprintf(f, "%s\n", line);
    }
    fclose(f);
    close(fd);

    int rc = -1;
    track_t *nt = malloc(sizeof *nt);
    if (nt && got_end && md5_file(tmp, have) == 0 && !strcasecmp(have, want) &&
        parse_track(tmp, nt) == 0 && nt->size == t->size && !strcasecmp(nt->md5, t->md5)) {
        qsort(nt->peers, (size_t)nt->n, sizeof(peer_t), cmp_newest_first);
        memcpy(t->peers, nt->peers, sizeof t->peers);
        t->n = nt->n;
        d->gen++;
        rc = 0;
    }
    free(nt);
    remove(tmp);
    return rc;
}

static void *dl_worker(void *arg)
{
    wk_t *w = arg;
    dl_t *d = w->d;
    track_t *t = d->t;
    int fds[MAX_PEERS], dead[MAX_PEERS];
    peer_t lp[MAX_PEERS];
    int ln = 0, mygen = -1;
    char buf[CHUNK_SIZE];
    for (int i = 0; i < MAX_PEERS; i++) { fds[i] = -1; dead[i] = 0; }

    for (;;) {
        pthread_mutex_lock(&d->mu);
        while (d->next < d->nsegs && d->have[d->next]) d->next++;
        if (d->failed || d->next >= d->nsegs) { pthread_mutex_unlock(&d->mu); break; }
        long long seg = d->next++;
        pthread_mutex_unlock(&d->mu);

        long long off = seg * CHUNK_SIZE;
        int len = (t->size - off < CHUNK_SIZE) ? (int)(t->size - off) : CHUNK_SIZE;
        int ok = 0;

        for (int attempt = 0; attempt < RETRY_ROUNDS && !ok; attempt++) {
            pthread_mutex_lock(&d->mu);
            if (attempt > 0 && d->gen == mygen) refresh_peers(d);
            if (mygen != d->gen) {
                memcpy(lp, t->peers, sizeof(peer_t) * (size_t)t->n);
                ln = t->n;
                mygen = d->gen;
                for (int i = 0; i < MAX_PEERS; i++) {
                    if (fds[i] >= 0) { close(fds[i]); fds[i] = -1; }
                    dead[i] = 0;
                }
            }
            pthread_mutex_unlock(&d->mu);

            int cand[MAX_PEERS], nc = 0;
            for (int i = 0; i < ln; i++) {
                if (dead[i] || is_self(&lp[i])) continue;
                if (lp[i].start > off || lp[i].end < off + len) continue;
                cand[nc++] = i;
            }
            int first = nc ? (w->id - 1) % nc : 0;
            for (int k = -1; nc > 0 && k < nc && !ok; k++) {
                if (k == first) continue;
                int i = cand[k < 0 ? first : k];
                peer_t *p = &lp[i];
                if (fds[i] < 0) {
                    fds[i] = connect_to(p->ip, p->port);
                    if (fds[i] < 0) { dead[i] = 1; continue; }
                }
                if (fetch_chunk(fds[i], t->name, off, len, buf) == 0 &&
                    pwrite(d->outfd, buf, (size_t)len, (off_t)off) == len) {
                    ok = 1;
                    pthread_mutex_lock(&log_mu);
                    printf("%s downloading %lld to %lld bytes of %s from %s %d\n",
                           peer_name, off, off + len, t->name, p->ip, p->port);
                    pthread_mutex_unlock(&log_mu);
                } else {
                    close(fds[i]);
                    fds[i] = -1;
                    dead[i] = 1;
                }
            }
            if (!ok && attempt + 1 < RETRY_ROUNDS) sleep(RETRY_WAIT_S);
        }

        pthread_mutex_lock(&d->mu);
        if (!ok) {
            d->failed = 1;
            plog("[download] segment %lld unavailable from any peer\n", seg);
        } else {
            d->have[seg] = 1;
            d->done++;
            advance_prefix(d);
            pthread_cond_signal(&d->cv);
        }
        pthread_mutex_unlock(&d->mu);
        if (!ok) break;
    }
    for (int i = 0; i < MAX_PEERS; i++) if (fds[i] >= 0) close(fds[i]);
    return NULL;
}

//Set to 1 to print every single updatetracker (very chatty on big files)
#define VERBOSE_UPDATES 0
#define UPDATE_BACKOFF  3 

/* A progress update is due when new contiguous bytes are on disk. The final
 * range (whole file) is not sent from here: it is sent by download_file once
 * the MD5 has been verified, so we never advertise unchecked data as complete. */
static int report_due(const dl_t *d)
{
    return d->prefix > d->last_sent && d->prefix < d->t->size;
}

/* Reporter thread: every time completed segments extend the contiguous range
 * we hold, send <updatetracker name 0 prefix ip port>. It runs in its own
 * thread so a slow or unreachable tracker never stalls the download; if
 * several segments finish while one update is in flight, the next update
 * simply carries the newest range. */
static void *report_thread(void *arg)
{
    dl_t *d = arg;
    track_t *t = d->t;
    int printed_pct = 0, warned = 0;

    pthread_mutex_lock(&d->mu);
    for (;;) {
        while (!d->finished && !report_due(d))
            pthread_cond_wait(&d->cv, &d->mu);
        if (!report_due(d)) break;
        long long upto = d->prefix;
        pthread_mutex_unlock(&d->mu);

        char msg[MAX_LINE], rep[MAX_LINE], okrep[400];
        snprintf(msg, sizeof msg, "updatetracker %s 0 %lld %s %d", t->name, upto, my_ip, my_port);
        snprintf(okrep, sizeof okrep, "<updatetracker %s succ>", t->name);
        int rc = tracker_cmd(msg, rep, sizeof rep);

        pthread_mutex_lock(&d->mu);
        if (rc == 0 && !strcmp(rep, okrep)) {
            d->last_sent = upto;
            warned = 0;
            int pct = (int)(upto * 100 / t->size);
            if (VERBOSE_UPDATES || pct / 10 > printed_pct / 10) {
                ;
            }
        } else if (rc == 0 && strstr(rep, "ferr")) {
            plog("[update] tracker has no %s.track any more; stopping progress updates\n", t->name);
            break;
        } else {
            if (!warned) plog("[update] could not update tracker for %s, will retry\n", t->name);
            warned = 1;
            if (d->finished) break;
            //wait UPDATE_BACKOFF seconds (cv wake-ups from workers are ignored)
            struct timespec until;
            clock_gettime(CLOCK_REALTIME, &until);
            until.tv_sec += UPDATE_BACKOFF;
            while (!d->finished &&
                   pthread_cond_timedwait(&d->cv, &d->mu, &until) != ETIMEDOUT)
                ;
        }
    }
    pthread_mutex_unlock(&d->mu);
    return NULL;
}

static int download_file(const char *trackpath)
{
    static track_t t;
    char part[600], final_path[600], md5[40] = "", msg[MAX_LINE], rep[MAX_LINE];
    char check_buf[CHUNK_SIZE];
    static const char zeros[CHUNK_SIZE];   /* all zero bytes */
    pthread_t th[DL_THREADS], rep_th;
    wk_t wk[DL_THREADS];
    int created = 0, rep_started = 0, result = -1;
    struct stat st;
    dl_t d;

    if (parse_track(trackpath, &t) != 0) { plog("Bad tracker file %s\n", trackpath); return -1; }
    if (!safe_name(t.name)) { plog("Unsafe filename in tracker file\n"); return -1; }
    qsort(t.peers, (size_t)t.n, sizeof(peer_t), cmp_newest_first);// newest first

    snprintf(final_path, sizeof final_path, "%s/%s", shared_dir, t.name);
    snprintf(part, sizeof part, "%s/%s.part", shared_dir, t.name);

    if (access(final_path, F_OK) == 0) { plog("File %s already exists in %s\n", t.name, shared_dir); return 0; }

    int fd = open(part, O_RDWR | O_CREAT, 0644);
    if (fd < 0) { perror("open"); return -1; }
    if (fstat(fd, &st) < 0) { perror("fstat"); close(fd); return -1; }
    if (st.st_size != t.size) {
        if (ftruncate(fd, (off_t)t.size) < 0) { perror("ftruncate"); close(fd); return -1; }
    }

    memset(&d, 0, sizeof d);
    d.trackpath = trackpath;
    d.t = &t;
    d.outfd = fd;
    d.nsegs = (t.size + CHUNK_SIZE - 1) / CHUNK_SIZE;
    d.have = calloc((size_t)d.nsegs, 1);
    if (!d.have) { perror("calloc"); close(fd); return -1; }
    pthread_mutex_init(&d.mu, NULL);
    pthread_cond_init(&d.cv, NULL);

    /* Resume: a segment already on disk (non-zero data in the preallocated
     * .part file) is marked present and will not be downloaded again. */
    for (long long s = 0; s < d.nsegs; s++) {
        long long off = s * CHUNK_SIZE;
        int len = (t.size - off < CHUNK_SIZE) ? (int)(t.size - off) : CHUNK_SIZE;
        if (pread(fd, check_buf, (size_t)len, (off_t)off) != len) continue;
        if (memcmp(check_buf, zeros, (size_t)len) != 0) { //compares the first n bytes of two memory blocks
            d.have[s] = 1;
            d.done++;
        }
    }
    advance_prefix(&d);
    d.lastpct = (int)(d.done * 100 / d.nsegs);
    plog("Resuming/Downloading %s (%lld bytes, %lld segments, %lld already present)\n",
           t.name, t.size, d.nsegs, d.done);

    //From now on other peers can fetch our finished segments
    register_dl(&d);
    rep_started = (pthread_create(&rep_th, NULL, report_thread, &d) == 0);

    for (int i = 0; i < DL_THREADS; i++) {
        wk[i].d = &d;
        wk[i].id = i + 1;
        if (pthread_create(&th[i], NULL, dl_worker, &wk[i]) == 0) {
            created++;
        } else {
            pthread_mutex_lock(&d.mu);
            d.failed = 1;
            pthread_mutex_unlock(&d.mu);
        }
    }

    for (int i = 0; i < created; i++) {
        int rc = pthread_join(th[i], NULL);
        if (rc != 0) {
            fprintf(stderr, "pthread_join: %s\n", strerror(rc));
            //do not release state that a worker might still be using
            exit(EXIT_FAILURE);
        }
    }

    //workers are done so let the reporter flush and stop
    pthread_mutex_lock(&d.mu);
    d.finished = 1;
    pthread_cond_broadcast(&d.cv);
    pthread_mutex_unlock(&d.mu);
    if (rep_started) pthread_join(rep_th, NULL);

    if (fsync(fd) < 0) {
        perror("fsync partial download");
        d.failed = 1;
    }

    if (d.failed || d.done != d.nsegs) {
        plog("Download of %s incomplete (%lld/%lld segments). Partial data kept in %s\n",
               t.name, d.done, d.nsegs, part);
        goto out;                      
    }

    /* fd stays open and registered while we hash, so the finished segments
     * keep being served until the verified file replaces the .part file. */
    if (md5_file(part, md5) != 0) {
        plog("Cannot compute MD5 for %s; partial file retained\n", part);
        goto out;
    }

    if (strcasecmp(md5, t.md5) != 0) {
        plog("File %s checksum mismatch (got %s, expected %s)\n", t.name, md5, t.md5);
        /* Without per-chunk hashes we cannot tell which chunk is bad so
         * discard this attempt (stop serving it first) but keep the tracker */
        unregister_dl(&d);
        if (remove(part) != 0)
            perror("remove corrupt partial file");
        goto out;
    }

    if (rename(part, final_path) != 0) {
        perror("rename verified download");
        goto out;
    }
    result = 0;

out:
    unregister_dl(&d);
    close(fd);
    free(d.have);
    pthread_cond_destroy(&d.cv);
    pthread_mutex_destroy(&d.mu);
    if (result != 0) return -1;

    plog("File %s download complete, MD5 verified (%s)\n", t.name, md5);

    if (remove(trackpath) != 0)
        perror("remove cached tracker");

    // We now have the whole file - tell the tracker we are a seed too
    snprintf(msg, sizeof msg, "updatetracker %s 0 %lld %s %d",
             t.name, t.size, my_ip, my_port);
    if (tracker_cmd(msg, rep, sizeof rep) == 0)
        plog("[tracker] %s\n", rep);
    else
        plog("[tracker] registration failed; periodic updater will retry\n");

    return 0;
}

//manual commands

static void cmd_list(void)
{
    int fd = tracker_open("REQ LIST");
    if (fd < 0) { plog("Cannot connect to tracker %s:%d\n", tracker_ip, tracker_port); return; }
    char line[MAX_LINE];
    while (read_line(fd, line, sizeof line) >= 0) {
        puts(line);
        if (!strcmp(line, "<REP LIST END>")) break;
    }
    close(fd);
}

// get filename.track -- fetch tracker file, verify MD5, cache it, start download
static void cmd_get(const char *arg)
{
    char name[300];
    size_t l = strlen(arg);
    if (l > 6 && !strcmp(arg + l - 6, ".track")) snprintf(name, sizeof name, "%s", arg);
    else snprintf(name, sizeof name, "%s.track", arg);
    if (!safe_name(name)) { plog("Invalid file name\n"); return; }
    plog("Get %s\n", name);

    char msg[400];
    snprintf(msg, sizeof msg, "GET %s", name);
    int fd = tracker_open(msg);
    if (fd < 0) { plog("Cannot connect to tracker %s:%d\n", tracker_ip, tracker_port); return; }

    char line[MAX_LINE];
    if (read_line(fd, line, sizeof line) < 0) { plog("No reply from tracker\n"); close(fd); return; }
    if (strcmp(line, "<REP GET BEGIN>") != 0) {
        plog("Tracker replied: %s\n", line);
        close(fd);
        return;
    }
    char path[600];
    snprintf(path, sizeof path, "%s/%s", CACHE_DIR, name);
    FILE *f = fopen(path, "w");
    if (!f) { perror("cache"); close(fd); return; }

    char want[64] = "";
    int got_end = 0;
    while (read_line(fd, line, sizeof line) >= 0) {
        if (!strncmp(line, "<REP GET END", 12)) {
            sscanf(line, "<REP GET END %63[^>]>", want);
            got_end = 1;
            break;
        }
        fprintf(f, "%s\n", line);
    }
    fclose(f);
    close(fd);

    char have[40] = "";
    if (!got_end || md5_file(path, have) != 0 || strcasecmp(have, want) != 0) {
        plog("Tracker file MD5 mismatch (got %s, expected %s) - discarded\n", have, want);
        remove(path);
        return;
    }
    plog("Tracker file %s received, MD5 OK (%s), saved to %s\n", name, have, path);
    download_file(path);
}

static void cmd_share(char **tok, int n)
{
    if (n < 2 || !safe_name(tok[1])) { plog("usage: share filename [description]\n"); return; }
    char path[600], md5[40], desc[300] = "";
    snprintf(path, sizeof path, "%s/%s", shared_dir, tok[1]);
    struct stat st;
    if (stat(path, &st) < 0 || !S_ISREG(st.st_mode)) { plog("%s not found in %s\n", tok[1], shared_dir); return; }
    if (md5_file(path, md5) != 0) { plog("Cannot compute MD5\n"); return; }

    for (int i = 2; i < n; i++) {
        size_t remaining = sizeof desc - strlen(desc) - 1;
        if (remaining == 0) break;
        strncat(desc, tok[i], remaining);

        if (i < n - 1) {
            remaining = sizeof desc - strlen(desc) - 1;
            if (remaining > 0)
                strncat(desc, "_", remaining);
        }
    }
                    
    if (!desc[0]) snprintf(desc, sizeof desc, "no_description");

    char msg[MAX_LINE], rep[MAX_LINE];
    snprintf(msg, sizeof msg, "createtracker %s %lld %s %s %s %d",
             tok[1], (long long)st.st_size, desc, md5, my_ip, my_port);
    plog("%s\n", msg);
    if (tracker_cmd(msg, rep, sizeof rep) == 0) plog("tracker: %s\n", rep);
    else plog("Cannot reach tracker %s:%d\n", tracker_ip, tracker_port);
}

static void help(void)
{
    puts("Commands:\n"
         "  REQ LIST                      ask tracker for list of tracker files   (alias: list)\n"
         "  GET file.track                fetch tracker file, then download file  (alias: get file)\n"
         "  createtracker filename filesize description md5 ip port   (raw protocol message)\n"
         "  updatetracker filename start_byte end_byte ip port        (raw protocol message)\n"
         "  share filename [description]  compute size/MD5/IP and send createtracker\n"
         "  update                        send updatetracker for every file in shared folder now\n"
         "  help | quit");
}

static void on_term(int sig)
{
    (void)sig;
    char b[96];
    int n = snprintf(b, sizeof b, "%s terminated\n", peer_name);
    if (n > 0) write(STDOUT_FILENO, b, (size_t)n);
    _exit(0);
}

int main(int argc, char **argv)
{
    signal(SIGPIPE, SIG_IGN);
    signal(SIGTERM, on_term);
    signal(SIGINT, on_term);
    setvbuf(stdout, NULL, _IOLBF, 0);

    if (load_configs() != 0) return 1;
    mkdir(shared_dir, 0755);
    mkdir(CACHE_DIR, 0755);
    detect_my_ip();

    pthread_t ts, tu;
    pthread_create(&ts, NULL, server_thread, NULL);
    pthread_create(&tu, NULL, updater_thread, NULL);
    pthread_detach(ts);
    pthread_detach(tu);
    usleep(200000);                       /* let the server socket bind */

    /* ---- auto mode: ./peer share FILE [desc]   |   ./peer fetch FILE... ---- */
    if (argc >= 3 && !strcmp(argv[1], "share")) {
        cmd_share(argv + 1, argc - 1);
        for (;;) pause();                 /* keep serving until killed */
    }
    if (argc >= 3 && !strcmp(argv[1], "fetch")) {
        plog("LIST\n");
        cmd_list();
        for (int i = 2; i < argc; i++) cmd_get(argv[i]);
        for (;;) pause();                 /* stay up as a seed */
    }

    /* ---- interactive mode (manual testing) ---- */
    resume_incomplete_downloads();
    plog("%s:%d | tracker %s:%d | shared folder '%s' | update every %ds\n",
         my_ip, my_port, tracker_ip, tracker_port, shared_dir, update_interval);
    help();

    char line[MAX_LINE];
    for (;;) {
        printf("peer> ");
        fflush(stdout);
        if (!fgets(line, sizeof line, stdin)) { sleep(1); break; }
        strip_brackets(line);
        if (!line[0]) continue;

        char copy[MAX_LINE];
        snprintf(copy, sizeof copy, "%s", line);
        char *tok[64];
        int n = split_ws(copy, tok, 64);
        if (n == 0) continue;

        if (!strcasecmp(tok[0], "quit") || !strcasecmp(tok[0], "exit")) break;
        else if (!strcasecmp(tok[0], "help")) help();
        else if (!strcasecmp(line, "REQ LIST") || !strcasecmp(line, "list")) cmd_list();
        else if (!strcasecmp(tok[0], "GET") && n >= 2) cmd_get(tok[1]);
        else if (!strcasecmp(tok[0], "share")) cmd_share(tok, n);
        else if (!strcasecmp(tok[0], "update")) send_updates();
        else if (!strcasecmp(tok[0], "createtracker") || !strcasecmp(tok[0], "updatetracker")) {
            char rep[MAX_LINE];
            if (tracker_cmd(line, rep, sizeof rep) == 0) plog("tracker: %s\n", rep);
            else plog("Cannot reach tracker %s:%d\n", tracker_ip, tracker_port);
        } else plog("Unknown command. Type 'help'.\n");
    }
    
    return 0;
}
