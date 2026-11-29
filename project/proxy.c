#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <arpa/inet.h>
#include <strings.h> 
#include <netdb.h>
#include <pthread.h>

#define REQUEST_BUF_SIZE 8192

typedef struct {
    char method[16];
    char host[256];
    int port;
    char path[2048];
} http_request_t;

int parse_request(const char *buf, http_request_t *req) {
    memset(req, 0, sizeof(*req));

    char method[16], target[2048], version[16];
    if (sscanf(buf, "%15s %2047s %15s", method, target, version) != 3) {
        return -1;
    }
    if (strcmp(method, "GET") != 0){
        return -1;
    }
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

        if (connect(sockfd, p->ai_addr, p->ai_addrlen) == 0) {
            break;
        }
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

void *handle_client (void *arg) {
    int client_fd = *(int *)arg;
    free(arg);

    unsigned long tid = (unsigned long)pthread_self();
    printf("[tid=%lu] принят client_fd = %d\n", tid, client_fd);

    char request[REQUEST_BUF_SIZE];
    size_t total = 0;

    while (total < sizeof(request) - 1) {
        ssize_t n = recv(client_fd, request + total, sizeof(request) - 1 - total, 0);
        if (n <= 0) break;
        total += (size_t)n;
        if (total >= 4 && memcmp(request + total -4, "\r\n\r\n", 4) == 0) break;
    }
    request[total] = '\0';

    printf("[tid=%lu] получено %zu байт запроса\n", tid, total);

    http_request_t req;
    if (parse_request(request, &req) != 0) {
        printf("[tid=%lu] ошибка парсинга\n", tid);
        const char *err = "HTTP/1.0 400 Bad Request\r\nContent-Length: 0\r\n\r\n";
        send_all(client_fd, err, strlen(err));
        close(client_fd);
        return NULL;
    }
    
    printf("[tid=%lu] запрос: %s %s:%d%s\n", tid, req.method, req.host, req.port, req.path);

    int remote_fd = connect_to_host(req.host, req.port);
    if (remote_fd == -1) {
        const char *err = "HTTP/1.0 502 Bas Gateway\r\nContent-Length: 0\r\n\r\n";
        send_all(client_fd, err, strlen(err));
        close(client_fd);
        return NULL;
    } 

    char fwd[4096];
    int flen = snprintf(fwd, sizeof(fwd), "GET %s HTTP/1.0\r\nHost: %s\r\n\r\n", req.path, req.host);
        
    if (send_all(remote_fd, fwd, (size_t)flen) == 0) {
        char buf[4096];
        ssize_t n;
        size_t total_bytes = 0;
        while ((n = recv(remote_fd, buf, sizeof(buf), 0)) > 0) {
            if (send_all(client_fd, buf, (size_t)n) != 0) break;
            total_bytes += (size_t)n;
        }
        printf("Переслано %zu байт от %s\n", total_bytes, req.host);
    } else {
        fprintf(stderr, "send_all к remote_fd failed\n");
    }

    close(remote_fd);
    close(client_fd);
    return NULL;
}

int main(void) {

    int server_fd = socket(AF_INET, SOCK_STREAM, 0);
    if (server_fd == -1) {
        perror("socket");
        exit(EXIT_FAILURE);
    }
    printf("сокет создан, fd = %d\n", server_fd);

    int opt = 1;
    setsockopt(server_fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));

    struct sockaddr_in addr;
    memset(&addr, 0, sizeof(addr));
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = INADDR_ANY;
    addr.sin_port = htons(80);

    if (bind(server_fd, (struct sockaddr *)&addr, sizeof(addr)) == -1) {
        perror("bind");
        exit(EXIT_FAILURE);
    }
    printf("порт 80 привязан\n");

    if (listen(server_fd, 10) == -1) {
        perror("listen");
        exit(EXIT_FAILURE);
    }
    printf("слушаю на порту 80...\n");

    while (1) {
        struct sockaddr_in client_addr;
        socklen_t client_len = sizeof(client_addr);
        int client_fd = accept(server_fd, (struct sockaddr *)&client_addr, &client_len);
        if (client_fd == -1) {
            perror("accept");
            continue;
        }
        printf("принято соединение client_fd = %d, клиент = %s\n", client_fd, inet_ntoa(client_addr.sin_addr));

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

    close(server_fd);
    return 0;
}