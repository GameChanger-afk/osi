#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <arpa/inet.h>
#include <strings.h> 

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

        char request[REQUEST_BUF_SIZE];
        size_t total = 0;

        while (total < sizeof(request) - 1) {
            ssize_t n = recv(client_fd, request + total, sizeof(request) - 1 - total, 0);
            if (n <= 0) {
                break;
            }
            total += (size_t)n;

            if (total >= 4 && memcmp(request + total -4, "\r\n\r\n", 4) == 0) {
                break;
            }
        }

        request[total] = '\0';

        printf("Получен запрос (%zu байт)\n", total);
        printf("%s\n", request);

        http_request_t req;
        if (parse_request(request, &req) != 0) {
            printf("ошибка парсинга\n");
        } else {
            printf("Разобранный запрос\n    Метод: %s\n    Хост: %s\n    Порт: %d\n    Путь: %s\n ", req.method, req.host, req.port, req.path);
        }


        close(client_fd);
    }
    close(server_fd);
    return 0;
}