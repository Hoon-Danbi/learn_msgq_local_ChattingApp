#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <pthread.h>
#include <mqueue.h>
#include <unistd.h>

#define MAX_CLIENTS 10
#define MSG_SIZE 256
#define SERVER_QUEUE "/server_queue"
#define INTERNAL_QUEUE_SIZE 100

typedef struct {
    char name[64];
    char queue_name[64];
    mqd_t mq;
} client_t;

typedef struct {
    char sender[64];
    char text[MSG_SIZE];
} msg_t;

client_t clients[MAX_CLIENTS];
int client_count = 0;
pthread_mutex_t client_mutex = PTHREAD_MUTEX_INITIALIZER;

// 내부 메시지 큐
msg_t msg_queue[INTERNAL_QUEUE_SIZE];
int msg_count = 0;
pthread_mutex_t msg_mutex = PTHREAD_MUTEX_INITIALIZER;

// 클라이언트에게 브로드캐스트
void broadcast_message(const char *sender, const char *msg) {
    pthread_mutex_lock(&msg_mutex);
    if (msg_count < INTERNAL_QUEUE_SIZE) {
        strncpy(msg_queue[msg_count].sender, sender, sizeof(msg_queue[msg_count].sender) - 1);
        strncpy(msg_queue[msg_count].text, msg, sizeof(msg_queue[msg_count].text) - 1);
        msg_count++;
    }
    pthread_mutex_unlock(&msg_mutex);
}

// 메시지 브로드캐스트 쓰레드
void *broadcast_thread(void *arg) {
    while (1) {
        pthread_mutex_lock(&msg_mutex);
        for (int i = 0; i < msg_count; i++) {
            char buffer[MSG_SIZE];
            snprintf(buffer, MSG_SIZE, "[%s] %s", msg_queue[i].sender, msg_queue[i].text);

            pthread_mutex_lock(&client_mutex);
            for (int j = 0; j < client_count; j++) {
                if (mq_send(clients[j].mq, buffer, strlen(buffer)+1, 0) == -1) {
                    perror("mq_send");
                }
            }
            pthread_mutex_unlock(&client_mutex);
        }
        msg_count = 0;
        pthread_mutex_unlock(&msg_mutex);
        usleep(100000); // 0.1초
    }
    return NULL;
}

// 클라이언트 메시지 수신 처리
void *receive_thread(void *arg) {
    mqd_t server_mq = *(mqd_t*)arg;
    char buffer[MSG_SIZE];

    while (1) {
        ssize_t n = mq_receive(server_mq, buffer, MSG_SIZE, NULL);
        if (n >= 0) {
            buffer[n] = '\0';

            // 클라이언트 등록
            if (strncmp(buffer, "REGISTER:", 9) == 0) {
                char *rest = buffer + 9;
                char *nickname = strtok(rest, ":");
                char *queue_name = strtok(NULL, ":");

                pthread_mutex_lock(&client_mutex);
                if (client_count < MAX_CLIENTS) {
                    strcpy(clients[client_count].name, nickname);
                    strcpy(clients[client_count].queue_name, queue_name);
                    clients[client_count].mq = mq_open(queue_name, O_WRONLY);
                    if (clients[client_count].mq == (mqd_t)-1) {
                        perror("mq_open client");
                    } else {
                        printf("New client registered: %s (%s)\n", nickname, queue_name);
                        client_count++;
                        broadcast_message("Server", nickname);
                        broadcast_message("Server", "joined the chat.");
                    }
                }
                pthread_mutex_unlock(&client_mutex);

            // 클라이언트 퇴장
            } else if (strncmp(buffer, "DEREGISTER:", 11) == 0) {
                char *nickname = buffer + 11;

                pthread_mutex_lock(&client_mutex);
                for (int i = 0; i < client_count; i++) {
                    if (strcmp(clients[i].name, nickname) == 0) {
                        mq_close(clients[i].mq);
                        for (int j = i; j < client_count - 1; j++) {
                            clients[j] = clients[j + 1];
                        }
                        client_count--;
                        printf("Client disconnected: %s\n", nickname);
                        broadcast_message("Server", nickname);
                        broadcast_message("Server", "left the chat.");
                        break;
                    }
                }
                pthread_mutex_unlock(&client_mutex);

            // 일반 메시지
            } else {
                char *sender = strtok(buffer, ":");
                char *msg = strtok(NULL, "");
                if (sender && msg) {
                    printf("Received from client: sender='%s', msg='%s'\n", sender, msg+1);
                    broadcast_message(sender, msg+1);
                }
            }
        } else {
            perror("mq_receive");
        }
    }
    return NULL;
}

int main() {
    struct mq_attr attr;
    attr.mq_flags = 0;
    attr.mq_maxmsg = 10;
    attr.mq_msgsize = MSG_SIZE;
    attr.mq_curmsgs = 0;

    mqd_t server_mq = mq_open(SERVER_QUEUE, O_RDONLY | O_CREAT, 0666, &attr);
    if (server_mq == (mqd_t)-1) {
        perror("mq_open server");
        exit(1);
    }

    pthread_t recv_tid, broadcast_tid;
    pthread_create(&recv_tid, NULL, receive_thread, &server_mq);
    pthread_create(&broadcast_tid, NULL, broadcast_thread, NULL);

    printf("Server running...\n");

    pthread_join(recv_tid, NULL);
    pthread_join(broadcast_tid, NULL);

    mq_close(server_mq);
    mq_unlink(SERVER_QUEUE);
    return 0;
}
