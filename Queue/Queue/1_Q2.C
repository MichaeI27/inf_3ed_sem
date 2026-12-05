/*
 * Задание 1, программа-ПОЛУЧАТЕЛЬ (пара к 1_Q1.C).
 *
 * Что делает:
 *   1) подключается к той же очереди (тот же ключ ftok по файлу 1_Q1.C);
 *   2) в бесконечном цикле читает сообщения и печатает их тип и текст;
 *   3) получив сообщение типа LAST_MESSAGE (255), удаляет очередь
 *      (msgctl с IPC_RMID) и завершается.
 *
 * Компиляция (Linux/WSL):
 *   gcc -x c 1_Q2.C -o q1_recv
 *
 * Порядок запуска: сначала получатель, потом отправитель (в другом терминале).
 */

#include <sys/types.h>
#include <sys/ipc.h>
#include <sys/msg.h>
#include <string.h>
#include <stdio.h>
#include <stdlib.h>
#include <errno.h>

#define LAST_MESSAGE 255
#define MAX_TEXT 81

struct mymsgbuf
{
    long mtype;
    char mtext[MAX_TEXT];
};

int main(void)
{
    int msqid;
    const char pathname[] = "1_Q1.C";   /* тот же файл, что у отправителя! */
    key_t key;
    int len;
    struct mymsgbuf mybuf;

    key = ftok(pathname, 0);
    if (key == (key_t)-1)
    {
        perror("ftok: нет файла 1_Q1.C в текущем каталоге");
        return 1;
    }

    msqid = msgget(key, 0666 | IPC_CREAT);
    if (msqid < 0)
    {
        perror("msgget");
        return 1;
    }
    printf("Жду сообщения, msqid = %d (Ctrl+C - выйти)\n", msqid);

    for (;;)
    {
        /* maxlen = размер буфера - 1, чтобы всегда осталось место под '\0' */
        len = (int)msgrcv(msqid, (struct msgbuf *)&mybuf,
                          sizeof(mybuf.mtext) - 1, 0, 0);
        if (len < 0)
        {
            if (errno == EINTR)   /* прерывание сигналом - просто повторяем */
                continue;
            perror("msgrcv");
            return 1;
        }
        mybuf.mtext[len] = '\0';

        if (mybuf.mtype == LAST_MESSAGE)
        {
            printf("Получено завершающее сообщение - удаляю очередь\n");
            msgctl(msqid, IPC_RMID, (struct msqid_ds *)NULL);
            break;
        }

        printf("тип = %ld, текст = \"%s\"\n", mybuf.mtype, mybuf.mtext);
    }

    return 0;
}
