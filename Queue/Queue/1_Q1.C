/*
 * Задание 1, программа-ОТПРАВИТЕЛЬ (пара к 1_Q2.C).
 *
 * Что делает:
 *   1) создаёт (или подключается к) очереди сообщений System V;
 *   2) отправляет в неё 5 сообщений с типом 1 и текстом "This is text message";
 *   3) отправляет завершающее сообщение типа LAST_MESSAGE (255) нулевой длины -
 *      это сигнал получателю "сообщений больше не будет, очередь можно удалять".
 *
 * Ключ очереди строится через ftok() по файлу 1_Q1.C, поэтому запускать
 * программу нужно из каталога, где этот файл лежит (и ключ должен совпадать
 * с ключом в 1_Q2.C).
 *
 * Компиляция (Linux/WSL):
 *   gcc -x c 1_Q1.C -o q1_send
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
    const char pathname[] = "1_Q1.C";   /* файл, по которому строится ключ */
    key_t key;
    int i, len;
    struct mymsgbuf mybuf;

    /* Создаём или подключаемся к очереди */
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
    printf("Очередь создана/найдена, msqid = %d\n", msqid);

    /* Отправляем 5 обычных сообщений */
    for (i = 1; i <= 5; i++)
    {
        mybuf.mtype = 1;
        strcpy(mybuf.mtext, "This is text message");
        len = (int)strlen(mybuf.mtext) + 1;   /* +1 - завершающий '\0' */

        if (msgsnd(msqid, (struct msgbuf *)&mybuf, (size_t)len, 0) < 0)
        {
            perror("msgsnd");
            /* Очередь не удаляем: её должен удалить получатель */
            return 1;
        }
        printf("  отправлено сообщение %d типа %ld\n", i, mybuf.mtype);
    }

    /* Отправляем завершающее сообщение: тип 255, текст пустой, длина 0 */
    mybuf.mtype = LAST_MESSAGE;
    memset(mybuf.mtext, 0, sizeof(mybuf.mtext));

    if (msgsnd(msqid, (struct msgbuf *)&mybuf, 0, 0) < 0)
    {
        perror("msgsnd (LAST_MESSAGE)");
        return 1;
    }
    printf("Отправлено завершающее сообщение типа %d\n", LAST_MESSAGE);
    printf("Готово. Получатель удалит очередь сам.\n");

    return 0;
}
