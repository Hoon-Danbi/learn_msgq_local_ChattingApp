#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <pthread.h>
#include <mqueue.h>
#include <unistd.h>
#include <fcntl.h>    
#include <sys/stat.h> 
#include <signal.h>

#define MSG_SIZE 256
#define SERVER_QUEUE "/server_queue"

char client_queue_name[64];
mqd_t server_mq, client_mq;
char nickname[64];
pthread_t tid;

// 수신 스레드
void *receive_thread(void *arg) {
    char buffer[MSG_SIZE];
    while (1) {
        ssize_t n = mq_receive(client_mq, buffer, MSG_SIZE, NULL);
        if (n >= 0) {
            if (n < MSG_SIZE) buffer[n] = '\0';
            else buffer[MSG_SIZE-1] = '\0';
            printf("%s\n", buffer);
        } else {
            perror("mq_receive");
        }
    }
    return NULL;
}

// 종료 시 서버에 DEREGISTER 메시지 전송
void cleanup() {
    char exit_msg[MSG_SIZE];
    snprintf(exit_msg, MSG_SIZE, "DEREGISTER:%s", nickname);
    mq_send(server_mq, exit_msg, strlen(exit_msg)+1, 0);

    pthread_cancel(tid);
    pthread_join(tid, NULL);

    mq_close(client_mq);
    mq_unlink(client_queue_name);
    mq_close(server_mq);
}

// Ctrl+C 핸들러
void sigint_handler(int sig) {
    printf("\nExiting...\n");
    exit(0); // atexit(cleanup) 호출
}

int main() {
    // 시그널 처리 등록
    signal(SIGINT, sigint_handler);
    atexit(cleanup);

    // 1. 닉네임 입력
    printf("Enter your nickname: ");
    if (fgets(nickname, sizeof(nickname), stdin) == NULL) {
        fprintf(stderr, "Failed to read nickname.\n");
        exit(1);
    }
    nickname[strcspn(nickname, "\n")] = '\0';

    // 2. 클라이언트 큐 이름 생성
    snprintf(client_queue_name, sizeof(client_queue_name), "/client_%d", getpid());

    // 3. 메시지 큐 속성
    struct mq_attr attr;
    attr.mq_flags = 0;
    attr.mq_maxmsg = 10;
    attr.mq_msgsize = MSG_SIZE;
    attr.mq_curmsgs = 0;

    // 4. 클라이언트 큐 생성
    client_mq = mq_open(client_queue_name, O_RDONLY | O_CREAT, 0666, &attr);
    if (client_mq == (mqd_t)-1) { perror("mq_open client"); exit(1); }

    // 5. 서버 큐 오픈
    server_mq = mq_open(SERVER_QUEUE, O_WRONLY);
    if (server_mq == (mqd_t)-1) { perror("mq_open server"); exit(1); }

    // 6. 서버에 등록 메시지 전송
    char reg_msg[MSG_SIZE];
    snprintf(reg_msg, MSG_SIZE, "REGISTER:%.*s:%s", 63, nickname, client_queue_name);
    if (mq_send(server_mq, reg_msg, strlen(reg_msg)+1, 0) == -1) {
        perror("mq_send register");
        exit(1);
    }

    // 7. 수신 스레드 생성
    if (pthread_create(&tid, NULL, receive_thread, NULL) != 0) {
        perror("pthread_create");
        exit(1);
    }

    // 8. 메시지 입력 루프
    char msg[MSG_SIZE];
    while (fgets(msg, sizeof(msg), stdin) != NULL) {
        msg[strcspn(msg, "\n")] = '\0';
        char send_msg[MSG_SIZE];
        snprintf(send_msg, MSG_SIZE, "%.*s: %.*s", 63, nickname, MSG_SIZE-64, msg);

        if (mq_send(server_mq, send_msg, strlen(send_msg)+1, 0) == -1) {
            perror("mq_send message");
        }
    }

    // 9. 프로그램 종료 시 cleanup 자동 호출
    return 0;
}
