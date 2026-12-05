/*
 * Задание 2. "Болталка" на одной очереди сообщений.
 *
 * Программа получает два параметра:
 *   argv[1] - номер (тип сообщений), на который она ПРИНИМАЕТ сообщения;
 *   argv[2] - номер (тип сообщений), на который она ОТПРАВЛЯЕТ сообщения.
 *
 * Можно запустить сколько угодно экземпляров: все они работают через ОДНУ
 * очередь System V, а роль "адреса" играет тип сообщения (mtype).
 *
 * После fork():
 *   ПОТОМОК  - читает из очереди сообщения своего типа (msgrcv с msgtyp = recv_num)
 *              и печатает их;
 *   РОДИТЕЛЬ - читает строки с клавиатуры и отправляет каждую строку
 *              (по нажатию Enter) сообщением типа send_num.
 *
 * Выход:
 *   Ctrl+D или строка "exit" - завершает этот экземпляр;
 *   введённая строка "exit"  - завершает и экземпляр-адресата;
 *   Ctrl+C                   - аварийно завершает экземпляр.
 *
 * Очередь после работы остаётся в системе (её нельзя удалять, пока работают
 * другие экземпляры). Удалить вручную:
 *   ipcs -q            - посмотреть очереди и их msqid
 *   ipcrm -q <msqid>   - удалить очередь
 *
 * Компиляция (Linux/WSL):
 *   gcc -x c 2_Q.c -o q2
 */

#include <sys/types.h>
#include <sys/ipc.h>
#include <sys/msg.h>
#include <sys/wait.h>
#include <signal.h>
#include <unistd.h>
#include <string.h>
#include <stdio.h>
#include <stdlib.h>
#include <errno.h>

#define MESSAGE_LENGTH 256
#define QUEUE_FILE     "2_Q.c"   /* файл, по которому строится ключ очереди */
#define QUEUE_ID       0         /* одинаковый у всех экземпляров */

struct mymsgbuf
{
    long mtype;
    char mtext[MESSAGE_LENGTH];
};

int main(int argc, char *argv[])
{
    int recv_num, send_num;
    key_t key;
    int msqid;
    pid_t pid;
    struct mymsgbuf mybuf;
    char line[MESSAGE_LENGTH];

    if (argc != 3)
    {
        fprintf(stderr, "Использование: %s <номер_приёма> <номер_отправки>\n", argv[0]);
        fprintf(stderr, "Пример:        %s 1 2\n", argv[0]);
        return 1;
    }

    recv_num = atoi(argv[1]);
    send_num = atoi(argv[2]);
    if (recv_num <= 0 || send_num <= 0)
    {
        fprintf(stderr, "Номера должны быть положительными целыми числами\n");
        return 1;
    }

    /* Очередь: создаём, если её ещё нет, иначе подключаемся к существующей */
    key = ftok(QUEUE_FILE, QUEUE_ID);
    if (key == (key_t)-1)
    {
        perror("ftok: нет файла 2_Q.c в текущем каталоге");
        return 1;
    }

    msqid = msgget(key, 0666 | IPC_CREAT);
    if (msqid < 0)
    {
        perror("msgget");
        return 1;
    }

    printf("Экземпляр pid=%d: принимаю тип %d, отправляю тип %d (msqid=%d)\n",
           (int)getpid(), recv_num, send_num, msqid);
    printf("Вводите строки и жмите Enter. Выход: Ctrl+D, \"exit\" или Ctrl+C\n> ");
    fflush(stdout);

    pid = fork();
    if (pid < 0)
    {
        perror("fork");
        return 1;
    }

    if (pid == 0)
    {
        /* ---------- ПОТОМОК: только приём ---------- */
        struct mymsgbuf rbuf;

        for (;;)
        {
            /* msgtyp = recv_num -> берём только сообщения своего номера */
            ssize_t len = msgrcv(msqid, (struct msgbuf *)&rbuf,
                                 sizeof(rbuf.mtext) - 1, (long)recv_num, 0);
            if (len < 0)
            {
                if (errno == EINTR)
                    continue;
                perror("msgrcv");
                _exit(1);
            }
            rbuf.mtext[len] = '\0';

            printf("\n[%d] <- %s\n> ", recv_num, rbuf.mtext);
            fflush(stdout);

            if (strcmp(rbuf.mtext, "exit") == 0)
            {
                /* Адресат попросил выйти - гасим весь свой экземпляр */
                printf("[%d] получен \"exit\" - завершаюсь\n", recv_num);
                fflush(stdout);
                kill(getppid(), SIGTERM);
                _exit(0);
            }
        }
    }

    /* ---------- РОДИТЕЛЬ: ввод с клавиатуры и отправка ---------- */
    while (fgets(line, sizeof(line), stdin) != NULL)
    {
        size_t n = strlen(line);

        /* убираем перевод строки (Enter) - сообщение уйдёт без него */
        while (n > 0 && (line[n - 1] == '\n' || line[n - 1] == '\r'))
            line[--n] = '\0';

        if (n == 0)
            continue;

        memcpy(mybuf.mtext, line, n + 1);
        mybuf.mtype = send_num;

        if (msgsnd(msqid, (struct msgbuf *)&mybuf, n + 1, 0) < 0)
        {
            perror("msgsnd");
            break;
        }

        if (strcmp(line, "exit") == 0)
            break;
    }

    kill(pid, SIGTERM);          /* останавливаем своего читателя */
    waitpid(pid, NULL, 0);

    printf("\nОчередь msqid=%d осталась в системе.\n", msqid);
    printf("Посмотреть: ipcs -q    Удалить: ipcrm -q %d\n", msqid);

    return 0;
}
