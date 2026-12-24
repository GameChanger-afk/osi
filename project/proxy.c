#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <arpa/inet.h>
#include <strings.h>
#include <netdb.h>
#include <pthread.h>
#include <signal.h>
#include <sys/socket.h>

#define REQUEST_BUF_SIZE 8192
#define MAX_URL_LEN 8192
#define DEFAULT_PORT 80

static const char ERR_400[] = "HTTP/1.0 400 Bad Request\r\nContent-Length: 0\r\n\r\n";
static const char ERR_500[] = "HTTP/1.0 500 Internal Server Error\r\nContent-Length: 0\r\n\r\n";
static const char ERR_502[] = "HTTP/1.0 502 Bad Gateway\r\nContent-Length: 0\r\n\r\n";

static volatile sig_atomic_t g_stop = 0;
static int g_server_fd = -1;
static volatile int active_threads = 0;

typedef struct {
    char method[16];
    char url[MAX_URL_LEN];
    char host[256];
    int port;
    char path[2048];
} http_request_t;

typedef struct cache_entry {
    char url[MAX_URL_LEN];
    char *data;
    size_t received_size;
    int is_complete;
    int failed;
    pthread_mutex_t mutex;
    pthread_cond_t cond;
    struct cache_entry *next;
} cache_entry_t;

static cache_entry_t *cache_head = NULL;
static pthread_mutex_t cache_mutex = PTHREAD_MUTEX_INITIALIZER;

static void on_sigint(int sig){
    (void)sig;
    g_stop = 1;
    if (g_server_fd >= 0) {
        shutdown(g_server_fd, SHUT_RDWR);
    }
    pthread_mutex_lock(&cache_mutex);
    for (cache_entry_t *e = cache_head; e; e = e->next) {
        pthread_mutex_lock(&e->mutex);
        e->failed = 1;
        e->is_complete = 1;
        pthread_cond_broadcast(&e->cond);
        pthread_mutex_unlock(&e->mutex);
    }
    pthread_mutex_unlock(&cache_mutex);
}

static int parse_args(int argc, char *argv[], int *out_port) {
    *out_port = DEFAULT_PORT;
    int i = 1;
    while (i < argc) {
        if (strcmp(argv[i], "-p") == 0) {
            if (i + 1 >= argc) {
                fprintf(stderr, "Ошибка: после -p должен быть указан номер порта\n");
                return -1;
            }
            char *endptr;
            long port_long = strtol(argv[i + 1], &endptr, 10);
            if (*endptr != '\0') {
                fprintf(stderr, "Ошибка: порт должен быть числом, получено '%s'\n", argv[i + 1]);
                return -1;
            }
            if (port_long < 1 || port_long > 65535) {
                fprintf(stderr, "Ошибка: порт должен быть в диапазоне 1-65535, получено %ld\n", port_long);
                return -1;
            }
            *out_port = (int)port_long;
            i += 2;
        } else {
            fprintf(stderr, "Ошибка: неизвестный аргумент '%s'\n", argv[i]);
            fprintf(stderr, "Использование: %s [-p порт]\n", argv[0]);
            return -1;
        }
    }
    return 0;
}

int parse_request(const char *buf, http_request_t *req) {
    memset(req, 0, sizeof(*req));
    char method[16], target[2048], version[16];
    if (sscanf(buf, "%15s %2047s %15s", method, target, version) != 3) return -1;
    if (strcmp(method, "GET") != 0) return -1;
    strcpy(req->method, method);

    if (strncmp(target, "http://", 7) == 0) {
        const char *p = target + 7;
        const char *slash = strchr(p, '/');
        size_t hostlen = slash ? (size_t)(slash - p) : strlen(p);
        if (hostlen == 0 || hostlen >= sizeof(req->host)) return -1;
        strncpy(req->host, p, hostlen);
        req->host[hostlen] = '\0';
        char *colon = strchr(req->host, ':');
        if (colon) {
            *colon = '\0';
            req->port = atoi(colon+1);
        } else {
            req->port = 80;
        }
        if (slash) {
            strncpy(req->path, slash, sizeof(req->path) -1);
        } else {
            strcpy(req->path, "/");
        }
    } else {
        strncpy(req->path, target, sizeof(req->path) - 1);
        req->host[0] = '\0';
        req->port = 80;
        const char *line = strstr(buf, "\r\n");
        if (!line) return -1;
        line += 2;
        while (*line && !(line[0] == '\r' && line[1] == '\n')) {
            if (strncasecmp(line, "Host:", 5) == 0) {
                const char *v = line + 5;
                while (*v == ' ' || *v == '\t') v++;
                const char *end = v;
                while (*end && *end != '\r') end++;
                size_t vlen = (size_t)(end - v);
                if (vlen == 0 || vlen >= sizeof(req->host)) return -1;
                strncpy(req->host, v, vlen);
                req->host[vlen] = '\0';
                char *colon = strchr(req->host, ':');
                if (colon) {
                    *colon = '\0';
                    req->port = atoi(colon+1);
                }
                break;
            }
            const char *next = strstr(line, "\r\n");
            if (!next) break;
            line = next + 2;
        }
        if (req->host[0] == '\0') return -1;
    }

    if (req->port == 80) {
        snprintf(req->url, sizeof(req->url), "http://%s%s", req->host, req->path);
    } else {
        snprintf(req->url, sizeof(req->url), "http://%s:%d%s", req->host, req->port, req->path);
    }
    return 0;
}

int connect_to_host(const char *host, int port) {
    struct addrinfo hints, *res, *p;
    int sockfd = -1;
    char port_str[8];
    snprintf(port_str, sizeof(port_str), "%d", port);
    memset(&hints, 0, sizeof(hints));
    hints.ai_family = AF_INET;
    hints.ai_socktype = SOCK_STREAM;
    int rc = getaddrinfo(host, port_str, &hints, &res);
    if (rc != 0) {
        fprintf(stderr, "getaddrinfo(%s): %s\n", host, gai_strerror(rc));
        return -1;
    }
    for (p = res; p != NULL; p = p->ai_next) {
        sockfd = socket(p->ai_family, p->ai_socktype, p->ai_protocol);
        if (sockfd == -1) continue;
        if (connect(sockfd, p->ai_addr, p->ai_addrlen) == 0) break;
        close(sockfd);
        sockfd = -1;
    }
    freeaddrinfo(res);
    return sockfd;
}

int send_all(int fd, const char *buf, size_t len) {
    size_t sent = 0;
    while (sent < len) {
        ssize_t n = send(fd, buf + sent, len - sent, 0);
        if (n <= 0) return -1;
        sent += (size_t)n;
    }
    return 0;
}

static cache_entry_t *cache_find(const char *url){
    for (cache_entry_t *e = cache_head; e; e = e->next){
        if (strcmp(e->url, url) == 0) return e;
    }
    return NULL;
}

static cache_entry_t *cache_create(const char *url) {
    cache_entry_t *e = calloc(1, sizeof(*e));
    if (!e) return NULL;
    strncpy(e->url, url, MAX_URL_LEN - 1);
    e->url[MAX_URL_LEN-1] = '\0';
    e->data = NULL;
    e->received_size = 0;
    e->is_complete = 0;
    e->failed = 0;
    pthread_mutex_init(&e->mutex, NULL);
    pthread_cond_init(&e->cond, NULL);
    e->next = cache_head;
    cache_head = e;
    return e;
}

static void cache_entry_free(cache_entry_t *e) {
    free(e->data);
    pthread_mutex_destroy(&e->mutex);
    pthread_cond_destroy(&e->cond);
    free(e);
}

void *handle_client(void *arg) {
    __sync_fetch_and_add(&active_threads, 1);
    int client_fd = *(int *)arg;
    free(arg);
    unsigned long tid = (unsigned long)pthread_self();

    char request[REQUEST_BUF_SIZE];
    size_t total = 0;
    while (total < sizeof(request) - 1) {
        ssize_t n = recv(client_fd, request + total, sizeof(request) - 1 - total, 0);
        if (n <= 0) break;
        total += (size_t)n;
        if (total >= 4 && memcmp(request + total - 4, "\r\n\r\n", 4) == 0) break;
    }
    request[total] = '\0';

    http_request_t req;
    if (parse_request(request, &req) != 0) {
        send_all(client_fd, ERR_400, sizeof(ERR_400) - 1);
        close(client_fd);
        __sync_fetch_and_sub(&active_threads, 1);
        return NULL;
    }

    pthread_mutex_lock(&cache_mutex);
    cache_entry_t *entry = cache_find(req.url);

    if (entry) {
        pthread_mutex_unlock(&cache_mutex);
        size_t last_sent = 0;
        int failed = 0;
        pthread_mutex_lock(&entry->mutex);
        while (1) {
            while (entry->received_size == last_sent && !entry->is_complete && !entry->failed) {
                pthread_cond_wait(&entry->cond, &entry->mutex);
            }
            size_t to_send = entry->received_size - last_sent;
            failed = entry->failed;
            int done = entry->is_complete;
            char *chunk = NULL;
            if (to_send > 0) {
                chunk = malloc(to_send);
                if (chunk) {
                    memcpy(chunk, entry->data + last_sent, to_send);
                    last_sent = entry->received_size;
                } else {
                    last_sent = entry->received_size;
                }
            }
            pthread_mutex_unlock(&entry->mutex);
            if (chunk) {
                int rc = send_all(client_fd, chunk, to_send);
                free(chunk);
                if (rc != 0) {
                    pthread_mutex_lock(&entry->mutex);
                    break;
                }
            }
            pthread_mutex_lock(&entry->mutex);
            if (failed || done) break;
        }
        pthread_mutex_unlock(&entry->mutex);
        if (failed && last_sent == 0) {
            send_all(client_fd, ERR_502, sizeof(ERR_502) - 1);
        }
        close(client_fd);
        __sync_fetch_and_sub(&active_threads, 1);
        return NULL;
    }

    entry = cache_create(req.url);
    pthread_mutex_unlock(&cache_mutex);
    if (!entry) {
        send_all(client_fd, ERR_500, sizeof(ERR_500) - 1);
        close(client_fd);
        __sync_fetch_and_sub(&active_threads, 1);
        return NULL;
    }

    int remote_fd = connect_to_host(req.host, req.port);
    if (remote_fd == -1) {
        pthread_mutex_lock(&entry->mutex);
        entry->failed = 1;
        entry->is_complete = 1;
        pthread_cond_broadcast(&entry->cond);
        pthread_mutex_unlock(&entry->mutex);
        send_all(client_fd, ERR_502, sizeof(ERR_502) - 1);
        close(client_fd);
        __sync_fetch_and_sub(&active_threads, 1);
        return NULL;
    }

    char fwd[4096];
    int flen = snprintf(fwd, sizeof(fwd), "GET %s HTTP/1.0\r\nHost: %s\r\n\r\n", req.path, req.host);
    if (send_all(remote_fd, fwd, (size_t)flen) != 0) {
        pthread_mutex_lock(&entry->mutex);
        entry->failed = 1;
        entry->is_complete = 1;
        pthread_cond_broadcast(&entry->cond);
        pthread_mutex_unlock(&entry->mutex);
        send_all(client_fd, ERR_502, sizeof(ERR_502) - 1);
        close(remote_fd);
        close(client_fd);
        __sync_fetch_and_sub(&active_threads, 1);
        return NULL;
    }

    char buf[4096];
    ssize_t n;
    size_t total_bytes = 0;
    while ((n = recv(remote_fd, buf, sizeof(buf), 0)) > 0) {
        pthread_mutex_lock(&entry->mutex);
        char *new_data = realloc(entry->data, entry->received_size + (size_t)n);
        if (!new_data) {
            entry->failed = 1;
            entry->is_complete = 1;
            pthread_cond_broadcast(&entry->cond);
            pthread_mutex_unlock(&entry->mutex);
            break;
        }
        entry->data = new_data;
        memcpy(entry->data + entry->received_size, buf, (size_t)n);
        entry->received_size += (size_t)n;
        pthread_cond_broadcast(&entry->cond);
        pthread_mutex_unlock(&entry->mutex);
        if (send_all(client_fd, buf, (size_t)n) != 0) break;
        total_bytes += (size_t)n;
    }

    pthread_mutex_lock(&entry->mutex);
    if (!entry->failed) entry->is_complete = 1;
    pthread_cond_broadcast(&entry->cond);
    pthread_mutex_unlock(&entry->mutex);

    close(remote_fd);
    close(client_fd);
    __sync_fetch_and_sub(&active_threads, 1);
    return NULL;
}

int main(int argc, char *argv[]) {
    int listen_port;
    if (parse_args(argc, argv, &listen_port) != 0) {
        return EXIT_FAILURE;
    }

    signal(SIGPIPE, SIG_IGN);

    struct sigaction sa;
    memset(&sa, 0, sizeof(sa));
    sa.sa_handler = on_sigint;
    sa.sa_flags = 0;
    sigemptyset(&sa.sa_mask);
    sigaction(SIGINT, &sa, NULL);

    int server_fd = socket(AF_INET, SOCK_STREAM, 0);
    if (server_fd == -1) {
        perror("socket");
        exit(EXIT_FAILURE);
    }
    g_server_fd = server_fd;

    int opt = 1;
    setsockopt(server_fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));

    struct sockaddr_in addr;
    memset(&addr, 0, sizeof(addr));
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = INADDR_ANY;
    addr.sin_port = htons(listen_port);

    if (bind(server_fd, (struct sockaddr *)&addr, sizeof(addr)) == -1) {
        perror("bind");
        if (listen_port < 1024) {
            fprintf(stderr, "порты ниже 1024 требуют прав root. Попробуй: sudo %s -p %d\n",
                    argv[0], listen_port);
        }
        exit(EXIT_FAILURE);
    }
    printf("слушаю на порту %d...\n", listen_port);

    if (listen(server_fd, 10) == -1) {
        perror("listen");
        exit(EXIT_FAILURE);
    }

    while (!g_stop) {
        struct sockaddr_in client_addr;
        socklen_t client_len = sizeof(client_addr);
        int client_fd = accept(server_fd, (struct sockaddr *)&client_addr, &client_len);
        if (client_fd == -1) {
            if (g_stop) break;
            perror("accept");
            continue;
        }

        int *arg = malloc(sizeof(int));
        if (!arg) {
            close(client_fd);
            continue;
        }
        *arg = client_fd;

        pthread_t tid;
        if (pthread_create(&tid, NULL, handle_client, arg) != 0) {
            perror("pthread_create");
            close(client_fd);
            free(arg);
            continue;
        }
        pthread_detach(tid);
    }

    g_server_fd = -1;
    close(server_fd);

    int timeout = 30;
    while (active_threads > 0 && timeout > 0) {
        usleep(100000);
        timeout--;
    }

    pthread_mutex_lock(&cache_mutex);
    cache_entry_t *e = cache_head;
    while (e) {
        cache_entry_t *next = e->next;
        cache_entry_free(e);
        e = next;
    }
    cache_head = NULL;
    pthread_mutex_unlock(&cache_mutex);
    pthread_mutex_destroy(&cache_mutex);

    return 0;
}