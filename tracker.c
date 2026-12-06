/*
 * tracker.c - multi-threaded tracker server for the P2P file sharing project
 *
 * Concept: Matchmaker for peers. It never touches the shared files themselves; it keeps
 * one small .track file per shared file in torrents/, listing who has what.
 * Peers ask the tracker "who has this file?" and then download from each other.
 *
 * Config file "sconfig": line 1 = port number, line 2 = shared directory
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

#define PEER_TIMEOUT 1800   /* if seconds pass without an update, can assume peer is dead */

static int  server_port = 3490;
static char shared_dir[256] = "torrents";
static pthread_mutex_t file_lock = PTHREAD_MUTEX_INITIALIZER;  

typedef struct { int fd; char ip[INET_ADDRSTRLEN]; } conn_t;

/* ---------- small helpers ---------- */

static void reply(int fd, const char *fmt, ...)
{
    char buf[MAX_LINE];
    va_list ap;
    va_start(ap, fmt);
    vsnprintf(buf, sizeof buf, fmt, ap);
    va_end(ap);
    write_full(fd, buf, strlen(buf));
}

static int load_config(const char *path)
{
    FILE *f = fopen(path, "r");
    char line[256];
    if (!f) return -1;
    if (!fgets(line, sizeof line, f)) { fclose(f); return -1; }
    server_port = atoi(line);
    if (!fgets(line, sizeof line, f)) { fclose(f); return -1; }
    line[strcspn(line, "\r\n")] = '\0';
    snprintf(shared_dir, sizeof shared_dir, "%s", line);
    fclose(f);
    return server_port > 0 ? 0 : -1;
}

static int valid_md5(const char *s)
{
    if (strlen(s) != 32) return 0;
    for (int i = 0; i < 32; i++) if (!isxdigit((unsigned char)s[i])) return 0;
    return 1;
}

static int all_digits(const char *s)
{
    if (!*s) return 0;
    for (; *s; s++) if (!isdigit((unsigned char)*s)) return 0;
    return 1;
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
    if (n < 6) { reply(fd, "<createtracker fail>\n"); return; }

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

    if (!safe_name(fname) || !all_digits(size_s) || !valid_md5(md5) ||
        !all_digits(port_s) || atoi(port_s) <= 0 || atoi(port_s) > 65535) {
        reply(fd, "<createtracker fail>\n");
        return;
    }

    char path[600];
    snprintf(path, sizeof path, "%s/%s.track", shared_dir, fname);

    pthread_mutex_lock(&file_lock);
    if (access(path, F_OK) == 0) {                 /* already exists */
        pthread_mutex_unlock(&file_lock);
        printf("[tracker] createtracker %s from %s: tracker file already exists\n", fname, client);
        reply(fd, "<createtracker ferr>\n");
        return;
    }
    FILE *f = fopen(path, "w");
    if (!f) {
        pthread_mutex_unlock(&file_lock);
        reply(fd, "<createtracker fail>\n");
        return;
    }
    /* Tracker file format */
    fprintf(f, "Filename: %s\n", fname);
    fprintf(f, "Filesize: %s\n", size_s);
    fprintf(f, "Description: %s\n", desc);
    fprintf(f, "MD5: %s\n", md5);
    fprintf(f, "#list of peers follows next\n");
    fprintf(f, "%s:%s:0:%s:%ld\n", ip, port_s, size_s, (long)time(NULL));
    int ok = (fclose(f) == 0);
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
 *   - another peer older than PEER_TIMEOUT-> dropped (considered dead)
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
    if (!f) return -1;
    char tmp[620];
    snprintf(tmp, sizeof tmp, "%s.tmp", path);
    FILE *o = fopen(tmp, "w");
    if (!o) { fclose(f); return -1; }

    char line[MAX_LINE];
    int found = 0;
    time_t now = time(NULL);
    while (fgets(line, sizeof line, f)) {
        char pip[64]; int pport; long long ps, pe; long pts;
        if (parse_peer_line(line, pip, &pport, &ps, &pe, &pts)) {
             /* same peer: refresh */
            if (!strcmp(pip, ip) && pport == port) {     
                if (!found)
                    fprintf(o, "%s:%d:%lld:%lld:%ld\n", ip, port, s, e, (long)now);
                found = 1;
                continue;
            }
             /* dead peer: remove */
            if (now - pts > PEER_TIMEOUT) {               
                printf("[tracker] removed dead peer %s:%d\n", pip, pport);
                continue;
            }
        }
        fputs(line, o);
        if (line[strlen(line) - 1] != '\n') fputc('\n', o);
    }
    if (!found) fprintf(o, "%s:%d:%lld:%lld:%ld\n", ip, port, s, e, (long)now);

    fclose(f);
    if (fclose(o) != 0) { remove(tmp); return -1; }
    return rename(tmp, path);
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
    if (!all_digits(tok[1]) || !all_digits(tok[2]) || !all_digits(tok[4]) ||
        atoll(tok[1]) > atoll(tok[2])) {
        reply(fd, "<updatetracker %s fail>\n", fname);
        return;
    }
    char path[600];
    snprintf(path, sizeof path, "%s/%s.track", shared_dir, fname);

    pthread_mutex_lock(&file_lock);
    if (access(path, F_OK) != 0) {
        pthread_mutex_unlock(&file_lock);
        reply(fd, "<updatetracker %s ferr>\n", fname);
        return;
    }
    int rc = update_track(path, tok[3], atoi(tok[4]), atoll(tok[1]), atoll(tok[2]));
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
    if (!m) { reply(fd, "<REP LIST 0>\n<REP LIST END>\n"); return; }

    int count = 0;
    pthread_mutex_lock(&file_lock);
    DIR *d = opendir(shared_dir);
    struct dirent *de;
    while (d && (de = readdir(d)) != NULL) {
        size_t l = strlen(de->d_name);
        if (l <= 6 || strcmp(de->d_name + l - 6, ".track") != 0) continue;

        char path[600], line[MAX_LINE], name[256] = "", md5[64] = "";
        long long size = 0;
        snprintf(path, sizeof path, "%s/%s", shared_dir, de->d_name);
        FILE *f = fopen(path, "r");
        if (!f) continue;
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
    fclose(m);

    reply(fd, "<REP LIST %d>\n", count);
    if (blen) write_full(fd, body, blen);
    reply(fd, "<REP LIST END>\n");
    free(body);
    printf("[tracker] LIST request from %s handled (%d files)\n", client, count);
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
    snprintf(path, sizeof path, "%s/%s", shared_dir, name);

    pthread_mutex_lock(&file_lock);
    FILE *f = fopen(path, "r");
    if (!f || md5_file(path, md5) != 0) {
        if (f) fclose(f);
        pthread_mutex_unlock(&file_lock);
        printf("[tracker] GET %s from %s: no such tracker file\n", name, client);
        reply(fd, "<GET ferr>\n");
        return;
    }
    reply(fd, "<REP GET BEGIN>\n");
    char buf[MAX_LINE];
    size_t r, last = '\n';
    while ((r = fread(buf, 1, sizeof buf, f)) > 0) {
        write_full(fd, buf, r);
        last = (unsigned char)buf[r - 1];
    }
    if (last != '\n') write_full(fd, "\n", 1);
    fclose(f);
    pthread_mutex_unlock(&file_lock);

    reply(fd, "<REP GET END %s>\n", md5);
    printf("[tracker] GET %s served to %s\n", name, client);
}

/* ---------- worker thread--------- */

static void *worker(void *arg)
{
    conn_t *c = arg;
    char line[MAX_LINE];

    if (read_line(c->fd, line, sizeof line) > 0) {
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
            if (n >= 1) handle_get(c->fd, tok[0], c->ip);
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

    if (load_config("sconfig") != 0) {
        fprintf(stderr, "Cannot read sconfig (line 1: port, line 2: shared dir)\n");
        return 1;
    }
    mkdir(shared_dir, 0755);

    int sockid = socket(AF_INET, SOCK_STREAM, 0);
    if (sockid < 0) { perror("socket"); return 1; }
    int yes = 1;
    setsockopt(sockid, SOL_SOCKET, SO_REUSEADDR, &yes, sizeof yes);

    struct sockaddr_in server_addr;
    memset(&server_addr, 0, sizeof server_addr);
    server_addr.sin_family = AF_INET;
    server_addr.sin_port = htons(server_port);
    server_addr.sin_addr.s_addr = htonl(INADDR_ANY);   
    if (bind(sockid, (struct sockaddr *)&server_addr, sizeof server_addr) < 0) {
        perror("bind");
        return 1;
    }
    if (listen(sockid, 20) < 0) { perror("listen"); return 1; }

    printf("Tracker server ready on port %d, shared dir '%s'\n", server_port, shared_dir);

    for (;;) {
        struct sockaddr_in client_addr;
        socklen_t clilen = sizeof client_addr;
        int fd = accept(sockid, (struct sockaddr *)&client_addr, &clilen);
        if (fd < 0) {
            if (errno == EINTR) continue;
            perror("accept");
            continue;
        }
        conn_t *c = malloc(sizeof *c);
        if (!c) { close(fd); continue; }
        c->fd = fd;

        struct timeval timeout = { 10, 0 };
        setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof timeout);
        /* socket, level, option a)name, b)value, c)length 
        *returns -1 on error, 0 otherwise  */
        
        
        inet_ntop(AF_INET, &client_addr.sin_addr, c->ip, sizeof c->ip);
         /* new worker thread per connection */
        pthread_t tid;  
        if (pthread_create(&tid, NULL, worker, c) != 0) {
            close(fd);
            free(c);
            continue;
        }
        pthread_detach(tid);
    }
}
