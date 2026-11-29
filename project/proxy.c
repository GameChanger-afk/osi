#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <arpa/inet.h>

#define REQUEST_BUF_SIZE 8192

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

    struct sockaddr_in client_addr;
    socklen_t client_len = sizeof(client_addr);
    int client_fd = accept(server_fd, (struct sockaddr *)&client_addr, &client_len);
    if (client_fd == -1) {
        perror("accept");
        exit(EXIT_FAILURE);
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

    close(client_fd);
    close(server_fd);
    return 0;
}