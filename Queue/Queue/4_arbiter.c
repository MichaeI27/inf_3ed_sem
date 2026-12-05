/*
 * Задание 4. АРБИТР ОЧЕРЕДИ.
 *
 * Отдельный процесс, который:
 *   - создаёт очередь сообщений и владеет ею;
 *   - регистрирует клиентов по имени и выдаёт каждому уникальный номер
 *     (номер = тип сообщений, на который клиент принимает);
 *   - по запросу сообщает клиенту номер другого абонента (по имени);
 *   - следит за "пульсом": клиент раз в 5 секунд шлёт PING, если 15 секунд
 *     тишины - арбитр выкидывает его из списка;
 *   - сообщает остальным, кто вышел/отвалился;
 *   - живёт до Ctrl+C, очередь удаляется при остановке арбитра.
 *
 * Запускать ПЕРВЫМ, из каталога с файлом 4_arbiter.c:
 *   gcc -pthread 4_arbiter.c -o chat_arbiter
 *   ./chat_arbiter
 */

#include <sys/types.h>
#include <sys/ipc.h>
#include <sys/msg.h>
#include <signal.h>
#include <time.h>
#include <unistd.h>
#include <errno.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <stdarg.h>

#include "4_chat.h"

#define CLIENT_TIMEOUT 15   /* секунд без PING - клиент считается ушедшим */

struct client
{
    int    used;
    int    num;
    char   name[MAX_NAME];
    time_t last_seen;
};

static struct client clients[MAX_CLIENTS];
static int msqid = -1;
static volatile sig_atomic_t stop = 0;

/* ------------------------------------------------------------------ */
/* журнал арбитра                                                     */
/* ------------------------------------------------------------------ */
static void log_line(const char *fmt, ...)
{
    char tbuf[16];
    struct tm lt;
    time_t now = time(NULL);

    localtime_r(&now, &lt);
    strftime(tbuf, sizeof(tbuf), "%H:%M:%S", &lt);

    printf("[%s] ", tbuf);
    va_list ap;
    va_start(ap, fmt);
    vprintf(fmt, ap);
    va_end(ap);
    printf("\n");
    fflush(stdout);
}

/* ------------------------------------------------------------------ */
/* база пользователей (логин:пароль)                                  */
/* ------------------------------------------------------------------ */
#define MAX_ACCOUNTS 32

struct account
{
    char login[MAX_NAME];
    char pass[MAX_NAME];
};

static struct account accounts[MAX_ACCOUNTS];
static int account_count = 0;

static void trim(char *s)
{
    size_t n;

    while (*s == ' ' || *s == '\t')
        memmove(s, s + 1, strlen(s));

    n = strlen(s);
    while (n > 0 &&
           (s[n - 1] == '\n' || s[n - 1] == '\r' ||
            s[n - 1] == ' '  || s[n - 1] == '\t'))
        s[--n] = '\0';
}

static void load_users(const char *path)
{
    FILE *f = fopen(path, "r");
    char line[256];

    if (!f)
    {
        log_line("! база %s не найдена - вход без пароля", path);
        return;
    }

    while (fgets(line, sizeof(line), f) && account_count < MAX_ACCOUNTS)
    {
        char *login = line;
        char *colon;

        trim(login);
        if (!*login || *login == '#')
            continue;

        colon = strchr(login, ':');
        if (!colon)
            continue;

        *colon = '\0';
        trim(login);
        trim(colon + 1);
        if (!*login)
            continue;

        snprintf(accounts[account_count].login, MAX_NAME, "%.*s", MAX_NAME - 1, login);
        snprintf(accounts[account_count].pass,  MAX_NAME, "%.*s", MAX_NAME - 1, colon + 1);
        account_count++;
    }
    fclose(f);

    log_line("база %s: пользователей %d", path, account_count);
}

/* если база загружена - пускаем только с верным логином/паролем */
static int check_credentials(const char *login, const char *pass)
{
    int i;

    if (account_count == 0)
        return 1;

    for (i = 0; i < account_count; i++)
        if (strcmp(accounts[i].login, login) == 0)
            return strcmp(accounts[i].pass, pass) == 0;

    return 0;
}

static int account_exists(const char *login)
{
    int i;

    for (i = 0; i < account_count; i++)
        if (strcmp(accounts[i].login, login) == 0)
            return 1;
    return 0;
}

/* ------------------------------------------------------------------ */
/* ящик недоставленных сообщений (адресат офлайн)                     */
/* ------------------------------------------------------------------ */
#define MAX_MAIL 256

struct mail
{
    int  used;
    char to[MAX_NAME];
    char from[MAX_NAME];
    int  msg_id;
    char text[MAX_TEXT];
};

static struct mail mails[MAX_MAIL];

static void mail_store(const char *to, const char *from, int msg_id, const char *text)
{
    int i;

    for (i = 0; i < MAX_MAIL; i++)
    {
        if (mails[i].used)
            continue;

        mails[i].used = 1;
        snprintf(mails[i].to,   MAX_NAME, "%s", to);
        snprintf(mails[i].from, MAX_NAME, "%s", from);
        mails[i].msg_id = msg_id;
        snprintf(mails[i].text, MAX_TEXT, "%s", text);
        log_line("ящик: %s -> %s сохранено (адресат офлайн)", from, to);
        return;
    }

    log_line("! ящик переполнен, письмо %s -> %s потеряно", from, to);
}

/* ------------------------------------------------------------------ */
/* история сообщений на диске: <ts>\x1f<от>\x1f<кому>\x1f<id>\x1f<read>\x1f<text>\x1e */
/* ------------------------------------------------------------------ */
#define MAX_HIST_ARB 1000

struct hrec
{
    long ts;
    char from[MAX_NAME];
    char to[MAX_NAME];
    int  msg_id;
    int  read;
    char text[MAX_TEXT];
};

static struct hrec hist[MAX_HIST_ARB];
static int hist_count = 0;

static void save_history(void)
{
    FILE *f = fopen("history.tmp", "wb");
    int i;

    if (!f)
        return;

    for (i = 0; i < hist_count; i++)
        fprintf(f, "%ld\x1f%s\x1f%s\x1f%d\x1f%d\x1f%s\x1e",
                hist[i].ts, hist[i].from, hist[i].to,
                hist[i].msg_id, hist[i].read, hist[i].text);

    fclose(f);
    rename("history.tmp", "history.dat");
}

static void load_history_file(void)
{
    FILE *f = fopen("history.dat", "rb");
    long sz;
    char *buf, *rec;

    if (!f)
        return;

    if (fseek(f, 0, SEEK_END) != 0) { fclose(f); return; }
    sz = ftell(f);
    if (sz <= 0 || sz > (8L << 20)) { fclose(f); return; }
    rewind(f);

    buf = (char *)malloc((size_t)sz + 1);
    if (!buf) { fclose(f); return; }
    if (fread(buf, 1, (size_t)sz, f) != (size_t)sz)
    {
        free(buf);
        fclose(f);
        return;
    }
    fclose(f);
    buf[sz] = '\0';

    rec = buf;
    while (rec && *rec && hist_count < MAX_HIST_ARB)
    {
        char *end = strchr(rec, 0x1e);
        char *p1, *p2, *p3, *p4, *p5;

        if (end)
            *end = '\0';

        p1 = strchr(rec, 0x1f);
        p2 = p1 ? strchr(p1 + 1, 0x1f) : NULL;
        p3 = p2 ? strchr(p2 + 1, 0x1f) : NULL;
        p4 = p3 ? strchr(p3 + 1, 0x1f) : NULL;

        if (p1 && p2 && p3 && p4)
        {
            char *text;
            int rd = 0;

            *p1++ = '\0';
            *p2++ = '\0';
            *p3++ = '\0';
            *p4++ = '\0';

            p5 = strchr(p4, 0x1f);
            if (p5)
            {
                *p5 = '\0';
                if (strcmp(p4, "0") == 0 || strcmp(p4, "1") == 0)
                {
                    rd = atoi(p4);
                    text = p5 + 1;
                }
                else
                {
                    *p5 = 0x1f;   /* разделитель оказался внутри текста */
                    rd = 0;
                    text = p4;
                }
            }
            else
            {
                rd = 0;          /* старый формат без статуса */
                text = p4;
            }

            hist[hist_count].ts = atol(rec);
            snprintf(hist[hist_count].from, MAX_NAME, "%s", p1);
            snprintf(hist[hist_count].to, MAX_NAME, "%s", p2);
            hist[hist_count].msg_id = atoi(p3);
            hist[hist_count].read = rd;
            snprintf(hist[hist_count].text, MAX_TEXT, "%s", text);
            hist_count++;
        }

        if (!end)
            break;
        rec = end + 1;
    }
    free(buf);

    save_history();   /* приводим файл к новому формату */
}

static void record_history(const char *from, const char *to, int msg_id, const char *text)
{
    if (hist_count == MAX_HIST_ARB)
    {
        memmove(&hist[0], &hist[1], sizeof(hist[0]) * (size_t)(MAX_HIST_ARB - 1));
        hist_count--;
    }

    hist[hist_count].ts = (long)time(NULL);
    snprintf(hist[hist_count].from, MAX_NAME, "%s", from);
    snprintf(hist[hist_count].to, MAX_NAME, "%s", to);
    hist[hist_count].msg_id = msg_id;
    hist[hist_count].read = 0;
    snprintf(hist[hist_count].text, MAX_TEXT, "%s", text);
    hist_count++;

    save_history();
}

static void mark_read(int msg_id, const char *reader, const char *sender)
{
    int i, changed = 0;

    for (i = 0; i < hist_count; i++)
    {
        if (hist[i].msg_id == msg_id &&
            strcmp(hist[i].from, sender) == 0 &&
            strcmp(hist[i].to, reader) == 0 &&
            !hist[i].read)
        {
            hist[i].read = 1;
            changed = 1;
        }
    }

    if (changed)
        save_history();
}

/* ------------------------------------------------------------------ */
/* работа со списком клиентов                                         */
/* ------------------------------------------------------------------ */
static int find_free_slot(void)
{
    for (int i = 0; i < MAX_CLIENTS; i++)
        if (!clients[i].used)
            return i;
    return -1;
}

static int find_by_name(const char *name)
{
    for (int i = 0; i < MAX_CLIENTS; i++)
        if (clients[i].used && strcmp(clients[i].name, name) == 0)
            return i;
    return -1;
}

static int find_by_num(int num)
{
    for (int i = 0; i < MAX_CLIENTS; i++)
        if (clients[i].used && clients[i].num == num)
            return i;
    return -1;
}

static int count_clients(void)
{
    int n = 0;
    for (int i = 0; i < MAX_CLIENTS; i++)
        if (clients[i].used)
            n++;
    return n;
}

/* отдаём клиенту всё, что для него накопилось, пока он был офлайн */
static void mail_flush(int slot)
{
    int i;

    for (i = 0; i < MAX_MAIL; i++)
    {
        struct chat_msg m;
        int from_slot;

        if (!mails[i].used || strcmp(mails[i].to, clients[slot].name) != 0)
            continue;

        memset(&m, 0, sizeof(m));
        m.mtype = clients[slot].num;
        m.kind  = MSG_CHAT;
        m.msg_id = mails[i].msg_id;

        from_slot = find_by_name(mails[i].from);
        m.from = (from_slot >= 0) ? clients[from_slot].num : 0;

        snprintf(m.from_name, MAX_NAME, "%s", mails[i].from);
        snprintf(m.text, MAX_TEXT, "%s", mails[i].text);

        if (msgsnd(msqid, &m, MSG_SIZE, IPC_NOWAIT) == 0)
        {
            mails[i].used = 0;
            log_line("ящик: %s -> %s доставлено при входе",
                     mails[i].from, clients[slot].name);
        }
    }
}

/* ------------------------------------------------------------------ */
/* отправка ответов                                                   */
/* ------------------------------------------------------------------ */
static void send_reply(const struct chat_msg *req, int kind, int num, const char *text)
{
    struct chat_msg r;

    memset(&r, 0, sizeof(r));
    r.mtype = req->reply > 0 ? (long)req->reply : (long)ARBITER_TYPE;
    r.kind  = kind;
    r.from  = 0;
    r.to    = num;
    r.ref_id = req->msg_id;
    if (text)
        snprintf(r.text, MAX_TEXT, "%s", text);

    if (msgsnd(msqid, &r, MSG_SIZE, IPC_NOWAIT) < 0)
        log_line("! не смог ответить клиенту: %s", strerror(errno));
}

static void broadcast_sys(int except_slot, const char *text)
{
    for (int i = 0; i < MAX_CLIENTS; i++)
    {
        struct chat_msg r;

        if (!clients[i].used || i == except_slot)
            continue;

        memset(&r, 0, sizeof(r));
        r.mtype = clients[i].num;
        r.kind  = MSG_SYS;
        r.from  = 0;
        r.to    = clients[i].num;
        snprintf(r.text, MAX_TEXT, "%s", text);
        msgsnd(msqid, &r, MSG_SIZE, IPC_NOWAIT);
    }
}

/* ------------------------------------------------------------------ */
/* обработка запросов                                                 */
/* ------------------------------------------------------------------ */
static void do_register(struct chat_msg *m)
{
    int slot, other;

    if (m->from_name[0] == '\0')
    {
        send_reply(m, MSG_SYS, 0, "Пустое имя");
        return;
    }

    /* пароль приходит в поле text */
    if (!check_credentials(m->from_name, m->text))
    {
        send_reply(m, MSG_SYS, 0, "Неверный логин или пароль");
        log_line("отказ: неверный логин/пароль (%s)", m->from_name);
        return;
    }

    slot  = (m->from > 0) ? find_by_num(m->from) : -1;  /* смена имени */
    other = find_by_name(m->from_name);

    if (other >= 0 && other != slot)
    {
        send_reply(m, MSG_SYS, 0, "Это имя уже занято");
        log_line("отказ: имя \"%s\" уже занято", m->from_name);
        return;
    }

    if (slot < 0)
    {
        slot = find_free_slot();
        if (slot < 0)
        {
            send_reply(m, MSG_SYS, 0, "Нет свободных мест (MAX_CLIENTS)");
            log_line("отказ: нет свободных мест");
            return;
        }
        clients[slot].used = 1;
        clients[slot].num  = CLIENT_BASE + slot;
    }

    snprintf(clients[slot].name, MAX_NAME, "%s", m->from_name);
    clients[slot].last_seen = time(NULL);

    send_reply(m, MSG_REGISTER_OK, clients[slot].num, NULL);
    log_line("+ %s (#%d) на связи", clients[slot].name, clients[slot].num);

    mail_flush(slot);
}

static void do_lookup(struct chat_msg *m)
{
    int slot = find_by_name(m->from_name);

    if (slot >= 0)
        send_reply(m, MSG_LOOKUP_OK, clients[slot].num, NULL);
    else if (account_exists(m->from_name))
        send_reply(m, MSG_LOOKUP_OK, 0, NULL);   /* есть в базе, но офлайн */
    else
        send_reply(m, MSG_LOOKUP_FAIL, 0, "Пользователь не найден");
}

/* "Имя:номер:онлайн;..." - все из базы (или все онлайн, если базы нет) */
static void do_list(struct chat_msg *m)
{
    char buf[MAX_TEXT];
    size_t n = 0;
    int first = 1;

    buf[0] = '\0';

    if (account_count > 0)
    {
        for (int i = 0; i < account_count; i++)
        {
            int slot = find_by_name(accounts[i].login);
            int k = snprintf(buf + n, sizeof(buf) - n, "%s%s:%d:%d",
                             first ? "" : ";",
                             accounts[i].login,
                             slot >= 0 ? clients[slot].num : 0,
                             slot >= 0 ? 1 : 0);
            if (k < 0 || (size_t)k >= sizeof(buf) - n)
                break;
            n += (size_t)k;
            first = 0;
        }
    }
    else
    {
        for (int i = 0; i < MAX_CLIENTS; i++)
        {
            int k;

            if (!clients[i].used)
                continue;

            k = snprintf(buf + n, sizeof(buf) - n, "%s%s:%d:1",
                         first ? "" : ";", clients[i].name, clients[i].num);
            if (k < 0 || (size_t)k >= sizeof(buf) - n)
                break;
            n += (size_t)k;
            first = 0;
        }
    }

    send_reply(m, MSG_LIST_RESULT, 0, buf);
}

/* клиент отдаёт сообщение арбитру: онлайн - сразу переслать,
   офлайн - положить в ящик до следующего входа адресата */
static void do_store(struct chat_msg *m)
{
    int slot = find_by_num(m->from);
    int to_slot;

    if (slot < 0 || m->to_name[0] == '\0')
        return;

    to_slot = find_by_name(m->to_name);

    if (to_slot < 0 && !account_exists(m->to_name))
    {
        send_reply(m, MSG_SYS, 0, "Пользователь не найден");
        return;
    }

    record_history(clients[slot].name, m->to_name, m->msg_id, m->text);

    if (to_slot >= 0)
    {
        struct chat_msg f;

        memset(&f, 0, sizeof(f));
        f.mtype = clients[to_slot].num;
        f.kind  = MSG_CHAT;
        f.from  = clients[slot].num;
        f.msg_id = m->msg_id;
        snprintf(f.from_name, MAX_NAME, "%s", clients[slot].name);
        snprintf(f.text, MAX_TEXT, "%s", m->text);

        if (msgsnd(msqid, &f, MSG_SIZE, IPC_NOWAIT) < 0)
        {
            /* очередь переполнена - не теряем сообщение */
            mail_store(m->to_name, clients[slot].name, m->msg_id, m->text);
        }
        else
        {
            log_line("%s -> %s (#%d) переслано",
                     clients[slot].name, clients[to_slot].name,
                     clients[to_slot].num);
        }
    }
    else
    {
        mail_store(m->to_name, clients[slot].name, m->msg_id, m->text);
    }

    /* одна галочка отправителю: сообщение принято сервером */
    send_reply(m, MSG_ACK_DELIVERED, 0, NULL);
}

static void do_ping(struct chat_msg *m)
{
    int slot = find_by_num(m->from);
    if (slot >= 0)
        clients[slot].last_seen = time(NULL);
}

/* получатель прочитал сообщение - отмечаем в истории */
static void do_ack_read(struct chat_msg *m)
{
    int slot = find_by_num(m->from);

    if (slot < 0 || m->to_name[0] == '\0')
        return;

    mark_read(m->ref_id, clients[slot].name, m->to_name);
}

static void do_unregister(struct chat_msg *m)
{
    int slot = find_by_num(m->from);
    char text[MAX_TEXT];

    if (slot < 0)
        return;

    log_line("- %s (#%d) вышел", clients[slot].name, clients[slot].num);
    snprintf(text, sizeof(text), "%s покинул(а) чат", clients[slot].name);

    clients[slot].used = 0;
    broadcast_sys(slot, text);

    if (count_clients() == 0)
        log_line("клиентов не осталось - жду новых подключений");
}

static void check_timeouts(void)
{
    time_t now = time(NULL);

    for (int i = 0; i < MAX_CLIENTS; i++)
    {
        char text[MAX_TEXT];

        if (!clients[i].used)
            continue;
        if (now - clients[i].last_seen <= CLIENT_TIMEOUT)
            continue;

        log_line("- %s (#%d): нет PING %d сек, удаляю из списка",
                 clients[i].name, clients[i].num, CLIENT_TIMEOUT);
        snprintf(text, sizeof(text), "%s отключился(ась) (нет сигнала)", clients[i].name);

        clients[i].used = 0;
        broadcast_sys(i, text);

        if (count_clients() == 0)
            log_line("клиентов не осталось - жду новых подключений");
    }
}

static void dispatch(struct chat_msg *m)
{
    switch (m->kind)
    {
    case MSG_REGISTER:   do_register(m);   break;
    case MSG_LOOKUP:     do_lookup(m);     break;
    case MSG_LIST:       do_list(m);       break;
    case MSG_STORE:      do_store(m);      break;
    case MSG_ACK_READ:   do_ack_read(m);   break;
    case MSG_PING:       do_ping(m);       break;
    case MSG_UNREGISTER: do_unregister(m); break;
    default:
        log_line("? неизвестный запрос kind=%d от #%d", m->kind, m->from);
        break;
    }
}

/* ------------------------------------------------------------------ */
static void on_signal(int sig)
{
    (void)sig;
    stop = 1;
}

int main(void)
{
    key_t key;
    struct sigaction sa;

    setvbuf(stdout, NULL, _IOLBF, 0);

    key = ftok(QUEUE_FILE, QUEUE_ID);
    if (key == (key_t)-1)
    {
        perror("ftok: запускайте арбитра из каталога с файлом " QUEUE_FILE);
        return 1;
    }

    msqid = msgget(key, 0666 | IPC_CREAT);
    if (msqid < 0)
    {
        perror("msgget");
        return 1;
    }

    /* Чистый старт: выбрасываем очередь прошлого запуска (арбитр - её владелец) */
    if (msgctl(msqid, IPC_RMID, NULL) == 0)
    {
        msqid = msgget(key, 0666 | IPC_CREAT);
        if (msqid < 0)
        {
            perror("msgget");
            return 1;
        }
    }

    memset(&sa, 0, sizeof(sa));
    sa.sa_handler = on_signal;
    sigaction(SIGINT,  &sa, NULL);
    sigaction(SIGTERM, &sa, NULL);

    printf("=== АРБИТР ОЧЕРЕДИ (задание 4) ===\n");
    printf("msqid = %d, файл ключа = %s\n", msqid, QUEUE_FILE);
    load_users("users.db");
    load_history_file();
    printf("Клиенты подключаются:  ./chat_client\n");
    printf("Ctrl+C - остановить арбитра и удалить очередь\n\n");
    fflush(stdout);

    while (!stop)
    {
        struct chat_msg m;
        ssize_t r = msgrcv(msqid, &m, MSG_SIZE, ARBITER_TYPE, IPC_NOWAIT);

        if (r >= 0)
        {
            dispatch(&m);
            continue;
        }

        if (errno != ENOMSG && errno != EINTR)
        {
            perror("msgrcv");
            break;
        }

        check_timeouts();
        usleep(200000);
    }

    msgctl(msqid, IPC_RMID, (struct msqid_ds *)NULL);
    printf("\nАрбитр остановлен, очередь удалена.\n");
    return 0;
}
