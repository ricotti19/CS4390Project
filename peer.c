
/*
 * peer.c - P2P file sharing peer program
 *
 * Threads:
 * - Main thread: interactive commands
 * - Server thread: serves file chunks
 * - Updater thread: updates tracker periodically
 * - Download workers: download chunks in parallel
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

#define DL_THREADS 3
#define MAX_PEERS 128
#define CACHE_DIR "cache"

static char tracker_ip[64] = "127.0.0.1";
static int tracker_port = 3490;
static int update_interval = 900;
static int my_port = 4001;
static char my_ip[64] = "127.0.0.1";
static char shared_dir[256] = "shared";

/* Configuration */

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

static int load_configs(void)
{
    char l[8][256];

    int n = read_cfg("clientThreadConfig.cfg", l, 8);
    if (n < 3) {
        fprintf(stderr, "Invalid client configuration\n");
        return -1;
    }

    tracker_port = atoi(l[0]);
    snprintf(tracker_ip, sizeof tracker_ip, "%.63s", l[1]);
    update_interval = atoi(l[n - 1]);

    if (update_interval <= 0)
        update_interval = 900;

    n = read_cfg("serverThreadConfig.cfg", l, 8);
    if (n < 2) {
        fprintf(stderr, "Invalid server configuration\n");
        return -1;
    }

    my_port = atoi(l[0]);
    snprintf(shared_dir, sizeof shared_dir, "%s", l[n - 1]);

    return 0;
}

/* Networking */

static int connect_to(const char *ip, int port)
{
    int fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) return -1;

    struct sockaddr_in a;
    memset(&a, 0, sizeof a);
    a.sin_family = AF_INET;
    a.sin_port = htons(port);

    if (inet_pton(AF_INET, ip, &a.sin_addr) != 1) {
        close(fd);
        return -1;
    }

    int one = 1;
    setsockopt(fd, IPPROTO_TCP, TCP_NODELAY,
               &one, sizeof one);

    int flags = fcntl(fd, F_GETFL, 0);
    if (flags < 0 ||
        fcntl(fd, F_SETFL, flags | O_NONBLOCK) < 0) {
        close(fd);
        return -1;
    }

    int res = connect(fd, (struct sockaddr *)&a, sizeof a);

    if (res < 0 && errno == EINPROGRESS) {
        fd_set wfds;
        FD_ZERO(&wfds);
        FD_SET(fd, &wfds);

        struct timeval tv = {5, 0};
        res = select(fd + 1, NULL, &wfds, NULL, &tv);

        if (res > 0) {
            int err = 0;
            socklen_t elen = sizeof err;

            if (getsockopt(fd, SOL_SOCKET, SO_ERROR,
                           &err, &elen) < 0 || err != 0) {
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

    fcntl(fd, F_SETFL, flags);

    struct timeval tv = {5, 0};
    setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO,
               &tv, sizeof tv);
    setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO,
               &tv, sizeof tv);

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
        getsockname(fd, (struct sockaddr *)&me, &len) == 0) {
        inet_ntop(AF_INET, &me.sin_addr,
                  my_ip, sizeof my_ip);
    }

    close(fd);
}

static int tracker_open(const char *msg)
{
    int fd = connect_to(tracker_ip, tracker_port);
    if (fd < 0) return -1;

    char out[MAX_LINE];
    snprintf(out, sizeof out, "<%s>\n", msg);

    if (write_full(fd, out, strlen(out)) < 0) {
        close(fd);
        return -1;
    }

    return fd;
}

static int tracker_cmd(const char *msg,
                       char *reply, size_t n)
{
    int fd = tracker_open(msg);
    if (fd < 0) return -1;

    int r = read_line(fd, reply, n);
    close(fd);

    return r < 0 ? -1 : 0;
}

/* Peer server */

typedef struct {
    int fd;
    char ip[INET_ADDRSTRLEN];
} conn_t;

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

        int ok = (n == 4 &&
                  !strcasecmp(tok[0], "GET") &&
                  safe_name(tok[1]));

        if (ok) {
            start = atoll(tok[2]);
            size = atoll(tok[3]);
        }

        if (!ok || size <= 0 ||
            size > CHUNK_SIZE || start < 0) {
            write_full(c->fd, "<GET invalid>\n", 14);
            continue;
        }

        char path[600];
        snprintf(path, sizeof path,
                 "%s/%s", shared_dir, tok[1]);

        int ffd = open(path, O_RDONLY);
        struct stat st;

        if (ffd < 0 ||
            fstat(ffd, &st) < 0 ||
            start + size > st.st_size) {
            if (ffd >= 0) close(ffd);
            write_full(c->fd, "<GET invalid>\n", 14);
            continue;
        }

        char data[CHUNK_SIZE];
        ssize_t got = pread(ffd, data,
                            (size_t)size, (off_t)start);
        close(ffd);

        if (got != size) {
            write_full(c->fd, "<GET invalid>\n", 14);
            continue;
        }

        char out[CHUNK_SIZE + 64];
        int hl = snprintf(out, 64,
                          "<GET ok %lld>\n", size);

        memcpy(out + hl, data, (size_t)size);

        if (write_full(c->fd, out,
                       (size_t)hl + (size_t)size) < 0)
            break;

        if (chunks++ == 0 ||
            strcmp(last_file, tok[1]) != 0) {
            printf("\n[server] file %s requested by %s\n",
                   tok[1], c->ip);
            snprintf(last_file, sizeof last_file,
                     "%s", tok[1]);
        }
    }

    if (chunks > 0)
        printf("[server] served %d chunk(s) to %s\n",
               chunks, c->ip);

    close(c->fd);
    free(c);
    return NULL;
}

static void *server_thread(void *arg)
{
    (void)arg;

    int sockid = socket(AF_INET, SOCK_STREAM, 0);
    if (sockid < 0) {
        perror("server socket");
        return NULL;
    }

    int yes = 1;
    setsockopt(sockid, SOL_SOCKET, SO_REUSEADDR,
               &yes, sizeof yes);

    struct sockaddr_in a;
    memset(&a, 0, sizeof a);

    a.sin_family = AF_INET;
    a.sin_port = htons(my_port);
    a.sin_addr.s_addr = htonl(INADDR_ANY);

    if (bind(sockid, (struct sockaddr *)&a,
             sizeof a) < 0) {
        perror("peer server bind");
        exit(1);
    }

    if (listen(sockid, 20) < 0) {
        perror("peer server listen");
        exit(1);
    }

    for (;;) {
        struct sockaddr_in ca;
        socklen_t cl = sizeof ca;

        int fd = accept(sockid,
                        (struct sockaddr *)&ca, &cl);

        if (fd < 0) {
            if (errno == EINTR) continue;
            perror("accept");
            continue;
        }

        conn_t *c = malloc(sizeof *c);
        if (!c) {
            close(fd);
            continue;
        }

        c->fd = fd;

        int one = 1;
        setsockopt(fd, IPPROTO_TCP, TCP_NODELAY,
                   &one, sizeof one);

        inet_ntop(AF_INET, &ca.sin_addr,
                  c->ip, sizeof c->ip);

        pthread_t t;
        if (pthread_create(&t, NULL,
                           serve_conn, c) != 0) {
            close(fd);
            free(c);
            continue;
        }

        pthread_detach(t);
    }

    return NULL;
}

/* Tracker updates */

static void send_updates(void)
{
    DIR *d = opendir(shared_dir);
    if (!d) return;

    struct dirent *de;

    while ((de = readdir(d)) != NULL) {
        size_t l = strlen(de->d_name);

        if (!safe_name(de->d_name)) continue;

        if (l > 5 &&
            !strcmp(de->d_name + l - 5, ".part"))
            continue;

        if (l > 6 &&
            !strcmp(de->d_name + l - 6, ".track"))
            continue;

        char path[600];
        snprintf(path, sizeof path,
                 "%s/%s", shared_dir, de->d_name);

        struct stat st;

        if (stat(path, &st) < 0 ||
            !S_ISREG(st.st_mode))
            continue;

        char msg[MAX_LINE], rep[MAX_LINE];

        snprintf(msg, sizeof msg,
                 "updatetracker %s 0 %lld %s %d",
                 de->d_name, (long long)st.st_size,
                 my_ip, my_port);

        if (tracker_cmd(msg, rep, sizeof rep) == 0)
            printf("[updater] %s -> %s\n", msg, rep);
        else
            printf("[updater] cannot reach tracker for %s\n",
                   de->d_name);
    }

    closedir(d);
}

static void *updater_thread(void *arg)
{
    (void)arg;

    for (;;) {
        sleep((unsigned)update_interval);
        send_updates();
    }

    return NULL;
}

/* Tracker parsing and file downloads */

typedef struct {
    char ip[64];
    int port;
    long long start, end;
    long ts;
} peer_t;

typedef struct {
    char name[256];
    long long size;
    char md5[40];
    peer_t peers[MAX_PEERS];
    int n;
} track_t;

/*
 * BUG FIX 1:
 * Read all tracker fields before validating file size.
 * This prevents rejection when Filename appears
 * before Filesize.
 */
static int parse_track(const char *path, track_t *t)
{
    FILE *f = fopen(path, "r");
    if (!f) return -1;

    memset(t, 0, sizeof *t);
    t->size = -1;

    char line[MAX_LINE];

    while (fgets(line, sizeof line, f)) {
        line[strcspn(line, "\r\n")] = '\0';

        if (line[0] == '#' || line[0] == '\0')
            continue;

        peer_t p;

        if (!strncmp(line, "Filename:", 9)) {
            sscanf(line + 9, "%255s", t->name);
        }
        else if (!strncmp(line, "Filesize:", 9)) {
            t->size = atoll(line + 9);
        }
        else if (!strncmp(line, "MD5:", 4)) {
            sscanf(line + 4, "%39s", t->md5);
        }
        else if (parse_peer_line(line, p.ip, &p.port,
                                 &p.start, &p.end, &p.ts)
                 && t->n < MAX_PEERS) {
            t->peers[t->n++] = p;
        }
    }

    int valid =
        t->name[0] != '\0' &&
        safe_name(t->name) &&
        t->md5[0] != '\0' &&
        t->size > 0 &&
        t->size <= 10LL * 1024 * 1024 * 1024;

    if (ferror(f))
        valid = 0;

    fclose(f);

    return valid ? 0 : -1;
}

static int cmp_newest_first(const void *a,
                            const void *b)
{
    long x = ((const peer_t *)a)->ts;
    long y = ((const peer_t *)b)->ts;

    return (y > x) - (y < x);
}

typedef struct {
    track_t *t;
    int outfd;
    long long nsegs, next, done;
    int failed, lastpct;
    pthread_mutex_t mu;
} dl_t;

static int is_self(const peer_t *p)
{
    return p->port == my_port &&
           !strcmp(p->ip, my_ip);
}

static int fetch_chunk(int fd, const char *name,
                       long long off, int len, char *buf)
{
    char req[512], line[128];
    int n;

    snprintf(req, sizeof req,
             "<GET %s %lld %d>\n", name, off, len);

    if (write_full(fd, req, strlen(req)) < 0)
        return -1;

    if (read_line(fd, line, sizeof line) < 0)
        return -1;

    if (sscanf(line, "<GET ok %d>", &n) != 1 ||
        n != len)
        return -1;

    return read_full(fd, buf, (size_t)len);
}

typedef struct {
    dl_t *d;
    int id;
} wk_t;

static void *dl_worker(void *arg)
{
    wk_t *w = arg;
    dl_t *d = w->d;
    track_t *t = d->t;

    int fds[MAX_PEERS], dead[MAX_PEERS];
    char buf[CHUNK_SIZE];

    for (int i = 0; i < MAX_PEERS; i++) {
        fds[i] = -1;
        dead[i] = 0;
    }

    for (;;) {
        pthread_mutex_lock(&d->mu);

        if (d->failed || d->next >= d->nsegs) {
            pthread_mutex_unlock(&d->mu);
            break;
        }

        long long seg = d->next++;

        pthread_mutex_unlock(&d->mu);

        long long off = seg * CHUNK_SIZE;

        int len = (t->size - off < CHUNK_SIZE)
                      ? (int)(t->size - off)
                      : CHUNK_SIZE;

        int ok = 0;

        for (int i = 0; i < t->n && !ok; i++) {
            peer_t *p = &t->peers[i];

            if (dead[i] || is_self(p))
                continue;

            if (p->start > off ||
                p->end < off + len)
                continue;

            if (fds[i] < 0) {
                fds[i] = connect_to(p->ip, p->port);

                if (fds[i] < 0) {
                    dead[i] = 1;

                    printf("[download] cannot connect to "
                           "%s:%d, trying other peers\n",
                           p->ip, p->port);
                    continue;
                }
            }

            if (fetch_chunk(fds[i], t->name,
                            off, len, buf) == 0 &&
                pwrite(d->outfd, buf,
                       (size_t)len, (off_t)off) == len) {
                ok = 1;
            } else {
                close(fds[i]);
                fds[i] = -1;
                dead[i] = 1;
            }
        }

        pthread_mutex_lock(&d->mu);

        if (!ok) {
            d->failed = 1;
            printf("[download] segment %lld unavailable\n",
                   seg);
        } else {
            d->done++;

            int pct = (int)(d->done * 100 / d->nsegs);

            if (pct / 10 > d->lastpct / 10) {
                d->lastpct = pct;

                printf("[download] %s: %d%% (thread %d)\n",
                       t->name, pct, w->id);
            }
        }

        pthread_mutex_unlock(&d->mu);

        if (!ok) break;
    }

    for (int i = 0; i < MAX_PEERS; i++)
        if (fds[i] >= 0)
            close(fds[i]);

    return NULL;
}

static int download_file(const char *trackpath)
{
    static track_t t;

    if (parse_track(trackpath, &t) != 0) {
        printf("Bad tracker file %s\n", trackpath);
        return -1;
    }

    if (!safe_name(t.name)) {
        printf("Unsafe filename\n");
        return -1;
    }

    qsort(t.peers, (size_t)t.n,
          sizeof(peer_t), cmp_newest_first);

    char part[600], final_path[600];

    snprintf(final_path, sizeof final_path,
             "%s/%s", shared_dir, t.name);

    snprintf(part, sizeof part,
             "%s/%s.part", shared_dir, t.name);

    if (access(final_path, F_OK) == 0) {
        printf("File %s already exists in %s\n",
               t.name, shared_dir);
        return 0;
    }

    int fd = open(part, O_RDWR | O_CREAT, 0644);

    if (fd < 0) {
        perror("open");
        return -1;
    }

    if (ftruncate(fd, (off_t)t.size) < 0) {
        perror("ftruncate");
        close(fd);
        return -1;
    }

    dl_t d;
    memset(&d, 0, sizeof d);

    d.t = &t;
    d.outfd = fd;
    d.nsegs = (t.size + CHUNK_SIZE - 1) / CHUNK_SIZE;

    pthread_mutex_init(&d.mu, NULL);

    printf("Downloading %s (%lld bytes, %lld segments)\n",
           t.name, t.size, d.nsegs);

    /*
     * BUG FIX 2:
     * Only join successfully created threads.
     * Stop creating new threads if creation fails.
     */
    pthread_t th[DL_THREADS];
    wk_t wk[DL_THREADS];

    int created = 0;

    for (int i = 0; i < DL_THREADS; i++) {
        wk[i].d = &d;
        wk[i].id = i + 1;

        if (pthread_create(&th[i], NULL,
                           dl_worker, &wk[i]) != 0) {
            pthread_mutex_lock(&d.mu);
            d.failed = 1;
            pthread_mutex_unlock(&d.mu);

            fprintf(stderr,
                    "Could not start download worker %d\n",
                    i + 1);
            break;
        }

        created++;
    }

    for (int i = 0; i < created; i++)
        pthread_join(th[i], NULL);

    pthread_mutex_destroy(&d.mu);
    close(fd);

    if (d.failed || d.done != d.nsegs) {
        printf("Download incomplete (%lld/%lld segments)\n",
               d.done, d.nsegs);
        return -1;
    }

    if (rename(part, final_path) != 0) {
        perror("rename");
        return -1;
    }

    char md5[40] = "";

    int md5_ok =
        (md5_file(final_path, md5) == 0 &&
         strcasecmp(md5, t.md5) == 0);

    if (md5_ok) {
        printf("File %s download complete, MD5 verified\n",
               t.name);

        remove(trackpath);

        char msg[MAX_LINE], rep[MAX_LINE];

        snprintf(msg, sizeof msg,
                 "updatetracker %s 0 %lld %s %d",
                 t.name, t.size, my_ip, my_port);

        if (tracker_cmd(msg, rep, sizeof rep) == 0)
            printf("[tracker] %s\n", rep);

        return 0;
    }

    printf("MD5 mismatch: got %s, expected %s\n",
           md5, t.md5);

    remove(final_path);
    return -1;
}

/* User commands */

static void cmd_list(void)
{
    int fd = tracker_open("REQ LIST");

    if (fd < 0) {
        printf("Cannot connect to tracker\n");
        return;
    }

    char line[MAX_LINE];

    while (read_line(fd, line, sizeof line) >= 0) {
        puts(line);

        if (!strcmp(line, "<REP LIST END>"))
            break;
    }

    close(fd);
}

static void cmd_get(const char *arg)
{
    char name[300];
    size_t l = strlen(arg);

    if (l > 6 && !strcmp(arg + l - 6, ".track"))
        snprintf(name, sizeof name, "%s", arg);
    else
        snprintf(name, sizeof name, "%s.track", arg);

    if (!safe_name(name)) {
        printf("Invalid file name\n");
        return;
    }

    char msg[400];

    snprintf(msg, sizeof msg, "GET %s", name);

    int fd = tracker_open(msg);

    if (fd < 0) {
        printf("Cannot connect to tracker\n");
        return;
    }

    char line[MAX_LINE];

    if (read_line(fd, line, sizeof line) < 0) {
        printf("No reply from tracker\n");
        close(fd);
        return;
    }

    if (strcmp(line, "<REP GET BEGIN>") != 0) {
        printf("Tracker replied: %s\n", line);
        close(fd);
        return;
    }

    char path[600];

    snprintf(path, sizeof path,
             "%s/%s", CACHE_DIR, name);

    FILE *f = fopen(path, "w");

    if (!f) {
        perror("cache");
        close(fd);
        return;
    }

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

    if (!got_end ||
        md5_file(path, have) != 0 ||
        strcasecmp(have, want) != 0) {
        printf("Tracker file MD5 mismatch - discarded\n");
        remove(path);
        return;
    }

    printf("Tracker file %s received, MD5 OK\n",
           name);

    download_file(path);
}

static void cmd_share(char **tok, int n)
{
    if (n < 2 || !safe_name(tok[1])) {
        printf("usage: share filename [description]\n");
        return;
    }

    char path[600], md5[40], desc[300] = "";

    snprintf(path, sizeof path,
             "%s/%s", shared_dir, tok[1]);

    struct stat st;

    if (stat(path, &st) < 0 ||
        !S_ISREG(st.st_mode)) {
        printf("%s not found\n", tok[1]);
        return;
    }

    if (md5_file(path, md5) != 0) {
        printf("Cannot compute MD5\n");
        return;
    }

    for (int i = 2; i < n; i++) {
        size_t remaining =
            sizeof desc - strlen(desc) - 1;

        if (remaining == 0) break;

        strncat(desc, tok[i], remaining);

        if (i < n - 1) {
            remaining = sizeof desc - strlen(desc) - 1;
            if (remaining > 0)
                strncat(desc, "_", remaining);
        }
    }

    if (!desc[0])
        snprintf(desc, sizeof desc, "no_description");

    char msg[MAX_LINE], rep[MAX_LINE];

    snprintf(msg, sizeof msg,
             "createtracker %s %lld %s %s %s %d",
             tok[1], (long long)st.st_size,
             desc, md5, my_ip, my_port);

    printf("sending: <%s>\n", msg);

    if (tracker_cmd(msg, rep, sizeof rep) == 0)
        printf("tracker: %s\n", rep);
    else
        printf("Cannot reach tracker\n");
}

static void help(void)
{
    puts("Commands:\n"
         "  REQ LIST\n"
         "  GET file.track\n"
         "  createtracker filename filesize description md5 ip port\n"
         "  updatetracker filename start_byte end_byte ip port\n"
         "  share filename [description]\n"
         "  update\n"
         "  help | quit");
}

/* Main */

int main(void)
{
    signal(SIGPIPE, SIG_IGN);
    setvbuf(stdout, NULL, _IOLBF, 0);

    if (load_configs() != 0)
        return 1;

    mkdir(shared_dir, 0755);
    mkdir(CACHE_DIR, 0755);

    detect_my_ip();

    pthread_t ts, tu;

    pthread_create(&ts, NULL, server_thread, NULL);
    pthread_create(&tu, NULL, updater_thread, NULL);

    pthread_detach(ts);
    pthread_detach(tu);

    printf("Peer %s:%d | Tracker %s:%d | Folder %s\n",
           my_ip, my_port, tracker_ip,
           tracker_port, shared_dir);

    help();

    char line[MAX_LINE];

    for (;;) {
        printf("peer> ");
        fflush(stdout);

        if (!fgets(line, sizeof line, stdin)) {
            sleep(1);
            break;
        }

        strip_brackets(line);

        if (!line[0])
            continue;

        char copy[MAX_LINE];
        snprintf(copy, sizeof copy, "%s", line);

        char *tok[64];
        int n = split_ws(copy, tok, 64);

        if (n == 0)
            continue;

        if (!strcasecmp(tok[0], "quit") ||
            !strcasecmp(tok[0], "exit"))
            break;

        else if (!strcasecmp(tok[0], "help"))
            help();

        else if (!strcasecmp(line, "REQ LIST") ||
                 !strcasecmp(line, "list"))
            cmd_list();

        else if (!strcasecmp(tok[0], "GET") && n >= 2)
            cmd_get(tok[1]);

        else if (!strcasecmp(tok[0], "share"))
            cmd_share(tok, n);

        else if (!strcasecmp(tok[0], "update"))
            send_updates();

        else if (!strcasecmp(tok[0], "createtracker") ||
                 !strcasecmp(tok[0], "updatetracker")) {
            char rep[MAX_LINE];

            if (tracker_cmd(line, rep, sizeof rep) == 0)
                printf("tracker: %s\n", rep);
            else
                printf("Cannot reach tracker\n");
        }
        else {
            printf("Unknown command. Type 'help'.\n");
        }
    }

    return 0;
}
