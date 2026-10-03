/* Пример создания нового процесса с разной работой процессов ребенка и родителя
Исследовать как изменяться результаты, если продлить время жизни одного из процессов
при помощи задержки.
*/

#include <sys/types.h>
#include <unistd.h>
#include <stdio.h>
#include <stdlib.h>

int main()
{
    pid_t pid, ppid, chpid;
    int a = 2;

    chpid = fork();
    if (chpid < 0)
    {
        /* Ошибка */
        printf("Ошибка\n");
    }
    else if (chpid == 0)
    {
        sleep(3);
        /* Порожденный процесс */
        a = a+1;
        pid = getpid();
        ppid = getppid();

        printf("pid = %d, ppid = %d, a = %d\n", (int)pid, (int)ppid, a);
    }
    else
    {
        /* Родительский процесс */
        pid = getpid();
        ppid = getppid();

        printf("My pid = %d, my ppid = %d, result = %d\n", (int)pid, (int)ppid, a);

    }
    sleep(1);
    return 0;
}
