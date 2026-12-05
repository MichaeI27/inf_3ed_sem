/*
 * Задание 4. GUI-КЛИЕНТ (окно в браузере, стиль Telegram).
 *
 * Это тот же клиент очереди, что и 4_client.c, но вместо терминального
 * экрана он поднимает маленький HTTP-сервер и отдаёт страницу 4_gui.html.
 * Браузер (Chrome/Edge в Windows) открывает http://localhost:8080 —
 * и вы получаете обычное окно: список чатов, пузыри, галочки доставки.
 *
 * Сеть/логика не изменились: арбитр 4_arbiter.c, одна очередь System V,
 * номера клиентов, ACK_DELIVERED / ACK_READ.
 *
 * В интерфейсе:
 *   - слева все пользователи из users.db, у онлайн - зелёная точка,
 *     видно последнее сообщение и число непрочитанных;
 *   - в шапке чата "в сети" / "не в сети";
 *   - офлайн-адресату сообщение сохраняет арбитр и отдаёт при его входе.
 *
 * Запуск:
 *   ./chat_gui                   - логин и пароль на странице входа
 *   ./chat_gui 8081              - только порт (для второго окна 8081)
 *   ./chat_gui user1 user1       - сразу войти как user1, порт 8080
 *   ./chat_gui user1 user1 8081  - логин + пароль + порт
 *
 * Аккаунты берутся из users.db: user1/user1, user2/user2, user3/user3.
 *
 * Сборка:
 *   gcc -pthread 4_gui.c -o chat_gui
 */

#include <sys/types.h>
#include <sys/ipc.h>
#include <sys/msg.h>
#include <sys/socket.h>
#include <sys/select.h>
#include <sys/time.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <pthread.h>
#include <signal.h>
#include <time.h>
#include <unistd.h>
#include <errno.h>
#include <ctype.h>
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <strings.h>

#include "4_chat.h"

#define MAX_MSGS        300
#define HTTP_MAX        65536
#define TEMP_TYPE_BASE  1000000000L

/* ------------------------------------------------------------------ */
/* состояние                                                          */
/* ------------------------------------------------------------------ */
struct msg
{
    int    outgoing;
    int    status;        /* 0 отправляется, 1 доставлено, 2 прочитано */
    int    id;
    int    from_num;
    int    acked_read;
    char   peer[MAX_NAME];
    char   name[MAX_NAME];
    char   text[MAX_TEXT];
    time_t ts;
};

struct contact
{
    char name[MAX_NAME];
    int  num;
    int  online;
};

static struct msg msgs[MAX_MSGS];
static int msg_count = 0;

static struct contact contacts[64];
static int contact_count = 0;
static char last_list[MAX_TEXT] = "";

static int   msqid = -1;
static int   my_num = 0;
static long  my_recv_type = 0;
static char  my_name[MAX_NAME] = "";
static char  active_name[MAX_NAME] = "";
static int   active_num = 0;
static char  status_line[512] = "";
static unsigned rev = 1;
static int   next_id = 1;

static volatile sig_atomic_t running = 1;

static pthread_mutex_t mtx = PTHREAD_MUTEX_INITIALIZER;
static pthread_mutex_t wait_mtx = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t  wait_cv  = PTHREAD_COND_INITIALIZER;
static int wait_done = 0, wait_ok = 0, wait_num = 0;

/* ------------------------------------------------------------------ */
/* мелочи                                                             */
/* ------------------------------------------------------------------ */
static int valid_name(const char *n)
{
    const char *p;

    if (!n || !*n || strlen(n) >= MAX_NAME)
        return 0;

    for (p = n; *p; )
    {
        unsigned char c = (unsigned char)*p;
        if (c < 0x80)
        {
            if (!(isalnum(c) || c == '_' || c == '-' || c == '.'))
                return 0;
            p++;
        }
        else
        {
            int l = 1;
            if ((c & 0xE0) == 0xC0) l = 2;
            else if ((c & 0xF0) == 0xE0) l = 3;
            else if ((c & 0xF8) == 0xF0) l = 4;
            for (int i = 0; i < l; i++)
                if (!*p++)
                    return 0;
        }
    }
    return 1;
}

static void set_status(const char *fmt, ...)
{
    char buf[512];
    va_list ap;

    va_start(ap, fmt);
    vsnprintf(buf, sizeof(buf), fmt, ap);
    va_end(ap);

    pthread_mutex_lock(&mtx);
    snprintf(status_line, sizeof(status_line), "%s", buf);
    rev++;
    pthread_mutex_unlock(&mtx);
}

static int contact_find_locked(const char *name)
{
    int i;

    for (i = 0; i < contact_count; i++)
        if (strcmp(contacts[i].name, name) == 0)
            return i;
    return -1;
}

static void contact_set_locked(const char *name, int num, int online)
{
    int i;

    if (!name || !*name)
        return;

    i = contact_find_locked(name);
    if (i < 0)
    {
        if (contact_count >= (int)(sizeof(contacts) / sizeof(contacts[0])))
            return;
        i = contact_count++;
        snprintf(contacts[i].name, MAX_NAME, "%s", name);
    }

    contacts[i].num    = num;
    contacts[i].online = online;
}

static void contact_touch_locked(const char *name, int num)
{
    /* пришло сообщение: если у отправителя есть номер - он точно в сети,
       если номер 0 (письмо из ящика от офлайн-отправителя) - не врём про онлайн */
    contact_set_locked(name, num, num > 0);
}

static void contact_touch(const char *name, int num)
{
    pthread_mutex_lock(&mtx);
    contact_touch_locked(name, num);
    rev++;
    pthread_mutex_unlock(&mtx);
}

static int contact_num_locked(const char *name)
{
    int i;
    for (i = 0; i < contact_count; i++)
        if (strcmp(contacts[i].name, name) == 0)
            return contacts[i].num;
    return 0;
}

static void add_msg_locked(int outgoing, int status, const char *peer,
                           const char *name, const char *text,
                           int id, int from_num, time_t ts)
{
    struct msg *m;

    if (msg_count == MAX_MSGS)
    {
        memmove(&msgs[0], &msgs[1], sizeof(msgs[0]) * (size_t)(MAX_MSGS - 1));
        msg_count--;
    }

    m = &msgs[msg_count++];
    memset(m, 0, sizeof(*m));
    m->outgoing = outgoing;
    m->status   = status;
    m->id       = id;
    m->from_num = from_num;
    m->ts       = ts;
    snprintf(m->peer, MAX_NAME, "%s", peer);
    snprintf(m->name, MAX_NAME, "%s", name);
    snprintf(m->text, MAX_TEXT, "%s", text);
}

static int unread_locked(const char *peer)
{
    int i, n = 0;
    for (i = 0; i < msg_count; i++)
        if (!msgs[i].outgoing && !msgs[i].acked_read &&
            strcmp(msgs[i].peer, peer) == 0)
            n++;
    return n;
}

/* ------------------------------------------------------------------ */
/* история на диске (history.dat пишет арбитр)                        */
/* ------------------------------------------------------------------ */
static int msg_has_incoming_locked(const char *from, int id)
{
    int i;

    for (i = 0; i < msg_count; i++)
        if (!msgs[i].outgoing && msgs[i].id == id &&
            strcmp(msgs[i].name, from) == 0)
            return 1;
    return 0;
}

static void load_history(const char *me)
{
    FILE *f;
    long sz;
    char *buf, *rec;

    if (!me || !*me)
        return;

    f = fopen("history.dat", "rb");
    if (!f)
        return;

    if (fseek(f, 0, SEEK_END) != 0)
    {
        fclose(f);
        return;
    }
    sz = ftell(f);
    if (sz <= 0 || sz > (8L << 20))
    {
        fclose(f);
        return;
    }
    rewind(f);

    buf = (char *)malloc((size_t)sz + 1);
    if (!buf)
    {
        fclose(f);
        return;
    }
    if (fread(buf, 1, (size_t)sz, f) != (size_t)sz)
    {
        free(buf);
        fclose(f);
        return;
    }
    fclose(f);
    buf[sz] = '\0';

    rec = buf;
    while (rec && *rec)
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
            time_t ts;
            int id, rd = 0;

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
                    *p5 = 0x1f;
                    rd = 0;
                    text = p4;
                }
            }
            else
            {
                rd = 0;
                text = p4;          /* старый формат */
            }

            ts = (time_t)atol(rec);
            id = atoi(p3);

            {
                int outgoing = (strcmp(p1, me) == 0);
                int mine = outgoing || (strcmp(p2, me) == 0);

                if (mine)
                {
                    const char *peer = outgoing ? p2 : p1;
                    int exists = 0, k;

                    pthread_mutex_lock(&mtx);
                    for (k = 0; k < msg_count; k++)
                    {
                        if (msgs[k].outgoing == outgoing &&
                            msgs[k].id == id &&
                            strcmp(msgs[k].peer, peer) == 0)
                        {
                            exists = 1;
                            if (!outgoing && rd)
                                msgs[k].acked_read = 1;
                            if (outgoing && rd && msgs[k].status < 2)
                            {
                                msgs[k].status = 2;
                                rev++;
                            }
                            break;
                        }
                    }

                    if (!exists)
                    {
                        if (outgoing)
                        {
                            add_msg_locked(1, rd ? 2 : 1, p2, me, text, id, 0, ts);
                        }
                        else
                        {
                            add_msg_locked(0, 0, p1, p1, text, id, 0, ts);
                            msgs[msg_count - 1].acked_read = rd;
                        }
                    }
                    pthread_mutex_unlock(&mtx);
                }
            }
        }

        if (!end)
            break;
        rec = end + 1;
    }

    free(buf);

    pthread_mutex_lock(&mtx);
    rev++;
    pthread_mutex_unlock(&mtx);
}

/* ------------------------------------------------------------------ */
/* JSON                                                               */
/* ------------------------------------------------------------------ */
static void jprintf(char **p, char *end, const char *fmt, ...)
{
    va_list ap;
    int n;

    if (*p >= end)
        return;

    va_start(ap, fmt);
    n = vsnprintf(*p, (size_t)(end - *p), fmt, ap);
    va_end(ap);

    if (n > 0)
    {
        *p += n;
        if (*p > end)
            *p = end;
    }
}

static void jstr(char **p, char *end, const char *s)
{
    jprintf(p, end, "\"");
    for (; s && *s; s++)
    {
        unsigned char c = (unsigned char)*s;

        if (c == '"' || c == '\\')
            jprintf(p, end, "\\%c", c);
        else if (c == '\n')
            jprintf(p, end, "\\n");
        else if (c == '\r')
            jprintf(p, end, "\\r");
        else if (c == '\t')
            jprintf(p, end, "\\t");
        else if (c < 0x20)
            jprintf(p, end, "\\u%04x", c);
        else
            jprintf(p, end, "%c", c);
    }
    jprintf(p, end, "\"");
}

static size_t build_state(char *buf, size_t cap, long client_rev)
{
    char *p = buf;
    char *end = buf + cap - 1;
    int i, first;

    jprintf(&p, end, "{\"rev\":%u,", rev);

    if (client_rev == (long)rev)
    {
        jprintf(&p, end, "\"same\":true}");
        *p = '\0';
        return (size_t)(p - buf);
    }

    jprintf(&p, end, "\"same\":false,\"me\":{\"name\":");
    jstr(&p, end, my_name);
    jprintf(&p, end, ",\"num\":%d},", my_num);

    {
        int ai = active_name[0] ? contact_find_locked(active_name) : -1;
        int anum = (ai >= 0) ? contacts[ai].num : active_num;
        int aon  = (ai >= 0) ? contacts[ai].online : (active_num > 0);

        jprintf(&p, end, "\"active\":{\"name\":");
        jstr(&p, end, active_name);
        jprintf(&p, end, ",\"num\":%d,\"online\":%d},", anum, aon);
    }

    jprintf(&p, end, "\"status\":");
    jstr(&p, end, status_line);
    jprintf(&p, end, ",");

    jprintf(&p, end, "\"contacts\":[");
    first = 1;
    for (i = 0; i < contact_count; i++)
    {
        const char *last = "";
        int last_out = 0;
        int k;

        if (my_name[0] && strcmp(contacts[i].name, my_name) == 0)
            continue;

        for (k = msg_count - 1; k >= 0; k--)
        {
            if (strcmp(msgs[k].peer, contacts[i].name) == 0)
            {
                last = msgs[k].text;
                last_out = msgs[k].outgoing;
                break;
            }
        }

        if (!first)
            jprintf(&p, end, ",");
        first = 0;
        jprintf(&p, end, "{\"name\":");
        jstr(&p, end, contacts[i].name);
        jprintf(&p, end, ",\"num\":%d,\"online\":%d,\"unread\":%d,\"last_out\":%d,\"last\":",
                contacts[i].num, contacts[i].online,
                unread_locked(contacts[i].name), last_out);
        jstr(&p, end, last);
        jprintf(&p, end, "}");
    }
    jprintf(&p, end, "],");

    jprintf(&p, end, "\"messages\":[");
    {
        int total = 0, skip;

        for (i = 0; i < msg_count; i++)
            if (active_name[0] && strcmp(msgs[i].peer, active_name) == 0)
                total++;
        skip = total > 100 ? total - 100 : 0;

        first = 1;
        for (i = 0; i < msg_count; i++)
        {
            struct msg *m = &msgs[i];
            char tbuf[8];
            struct tm lt;
            time_t t = m->ts;

            if (!active_name[0] || strcmp(m->peer, active_name) != 0)
                continue;
            if (skip > 0)
            {
                skip--;
                continue;
            }

            localtime_r(&t, &lt);
            strftime(tbuf, sizeof(tbuf), "%H:%M", &lt);

            if (!first)
                jprintf(&p, end, ",");
            first = 0;

            jprintf(&p, end, "{\"id\":%d,\"out\":%d,\"text\":",
                    m->id, m->outgoing);
            jstr(&p, end, m->text);
            jprintf(&p, end, ",\"time\":\"%s\",\"status\":%d,\"read\":%d}",
                    tbuf, m->status, m->outgoing ? 1 : m->acked_read);
        }
    }
    jprintf(&p, end, "]}");

    *p = '\0';
    return (size_t)(p - buf);
}

/* ------------------------------------------------------------------ */
/* обращения к арбитру                                                */
/* ------------------------------------------------------------------ */
static void wait_notify(int ok, int num)
{
    pthread_mutex_lock(&wait_mtx);
    wait_ok   = ok;
    wait_num  = num;
    wait_done = 1;
    pthread_cond_signal(&wait_cv);
    pthread_mutex_unlock(&wait_mtx);
}

static int rpc(int kind, const char *arg, const char *pass,
               int *out, char *err, size_t errcap)
{
    struct chat_msg m;
    struct timespec ts;
    int ok, done;

    if (err && errcap)
        err[0] = '\0';

    memset(&m, 0, sizeof(m));
    m.mtype = ARBITER_TYPE;
    m.kind  = kind;

    pthread_mutex_lock(&mtx);
    m.from  = my_num;
    m.reply = (int)my_recv_type;
    pthread_mutex_unlock(&mtx);

    if (arg)
        snprintf(m.from_name, MAX_NAME, "%s", arg);
    if (pass)
        snprintf(m.text, MAX_TEXT, "%s", pass);

    pthread_mutex_lock(&wait_mtx);
    wait_done = 0;
    wait_ok   = 0;
    wait_num  = 0;
    pthread_mutex_unlock(&wait_mtx);

    if (msgsnd(msqid, &m, MSG_SIZE, IPC_NOWAIT) < 0)
    {
        if (err)
            snprintf(err, errcap, "Не удалось отправить запрос арбитру");
        return 0;
    }

    clock_gettime(CLOCK_REALTIME, &ts);
    ts.tv_sec += 3;

    pthread_mutex_lock(&wait_mtx);
    while (!wait_done)
    {
        if (pthread_cond_timedwait(&wait_cv, &wait_mtx, &ts) == ETIMEDOUT)
            break;
    }
    done = wait_done;
    ok   = wait_done && wait_ok;
    if (ok && out)
        *out = wait_num;
    pthread_mutex_unlock(&wait_mtx);

    if (!done)
    {
        set_status("Арбитр не отвечает. Запущен ли ./chat_arbiter?");
        if (err)
            snprintf(err, errcap, "Арбитр не отвечает (запустите ./chat_arbiter)");
        return 0;
    }

    if (!ok && err)
    {
        pthread_mutex_lock(&mtx);
        snprintf(err, errcap, "%s", status_line[0] ? status_line : "Ошибка запроса");
        pthread_mutex_unlock(&mtx);
    }

    return ok;
}

static void send_ack(int kind, int to, int ref_id)
{
    struct chat_msg a;

    if (to <= 0)
        return;

    memset(&a, 0, sizeof(a));
    a.mtype = to;
    a.kind  = kind;
    a.to    = to;
    a.ref_id = ref_id;

    pthread_mutex_lock(&mtx);
    a.from = my_num;
    snprintf(a.from_name, MAX_NAME, "%s", my_name);
    pthread_mutex_unlock(&mtx);

    msgsnd(msqid, &a, MSG_SIZE, IPC_NOWAIT);
}

static void send_simple(int kind)
{
    struct chat_msg m;
    int num;

    pthread_mutex_lock(&mtx);
    num = my_num;
    memset(&m, 0, sizeof(m));
    m.reply = (int)my_recv_type;
    pthread_mutex_unlock(&mtx);

    if (num <= 0)
        return;

    m.mtype = ARBITER_TYPE;
    m.kind  = kind;
    m.from  = num;
    msgsnd(msqid, &m, MSG_SIZE, IPC_NOWAIT);
}

static int gui_register(const char *name, const char *pass,
                        char *err, size_t cap)
{
    int num;

    if (!valid_name(name))
    {
        if (err)
            snprintf(err, cap, "Имя: буквы, цифры, _ - . (без пробелов, до 31 байта)");
        return 0;
    }

    if (!rpc(MSG_REGISTER, name, pass, &num, err, cap))
        return 0;

    {
        int first;

        pthread_mutex_lock(&mtx);
        first = (my_name[0] == '\0');
        my_num       = num;
        my_recv_type = num;
        snprintf(my_name, sizeof(my_name), "%s", name);
        rev++;
        pthread_mutex_unlock(&mtx);

        if (first)
            load_history(name);
    }

    return 1;
}

static int gui_select(const char *name, int *num_out, char *err, size_t cap)
{
    int num;

    if (!valid_name(name))
    {
        if (err)
            snprintf(err, cap, "Некорректное имя");
        return 0;
    }

    pthread_mutex_lock(&mtx);
    if (my_name[0] && strcmp(name, my_name) == 0)
    {
        pthread_mutex_unlock(&mtx);
        if (err)
            snprintf(err, cap, "Это вы");
        return 0;
    }
    num = contact_num_locked(name);
    pthread_mutex_unlock(&mtx);

    if (num <= 0)
    {
        if (!rpc(MSG_LOOKUP, name, NULL, &num, err, cap))
        {
            if (err && !err[0])
                snprintf(err, cap, "Пользователь не найден");
            return 0;
        }
        if (num > 0)
            contact_touch(name, num);   /* num == 0 - человек в базе, но офлайн */
    }

    pthread_mutex_lock(&mtx);
    active_num = num;
    snprintf(active_name, sizeof(active_name), "%s", name);
    rev++;
    pthread_mutex_unlock(&mtx);

    if (num_out)
        *num_out = num;
    return 1;
}

static int gui_send(const char *text, char *err, size_t cap)
{
    struct chat_msg m;
    char peer[MAX_NAME];
    int id;
    size_t len = strlen(text);

    pthread_mutex_lock(&mtx);
    snprintf(peer, sizeof(peer), "%s", active_name);
    pthread_mutex_unlock(&mtx);

    if (peer[0] == '\0')
    {
        if (err)
            snprintf(err, cap, "Сначала выберите собеседника");
        return 0;
    }
    if (len == 0)
    {
        if (err)
            snprintf(err, cap, "Пустое сообщение");
        return 0;
    }
    if (len >= MAX_TEXT)
    {
        if (err)
            snprintf(err, cap, "Слишком длинное сообщение (до %d байт)", MAX_TEXT - 1);
        return 0;
    }

    memset(&m, 0, sizeof(m));

    pthread_mutex_lock(&mtx);
    id = next_id++;
    m.from  = my_num;
    m.reply = (int)my_recv_type;
    snprintf(m.from_name, MAX_NAME, "%s", my_name);
    pthread_mutex_unlock(&mtx);

    /* всегда через арбитра: он сам решит - переслать или положить в ящик */
    m.mtype = ARBITER_TYPE;
    m.kind  = MSG_STORE;
    m.msg_id = id;
    snprintf(m.to_name, MAX_NAME, "%s", peer);
    snprintf(m.text, MAX_TEXT, "%s", text);

    if (msgsnd(msqid, &m, MSG_SIZE, IPC_NOWAIT) < 0)
    {
        if (err)
            snprintf(err, cap, "Очередь переполнена, попробуйте ещё раз");
        return 0;
    }

    pthread_mutex_lock(&mtx);
    add_msg_locked(1, 0, peer, my_name, text, id, 0, time(NULL));
    rev++;
    pthread_mutex_unlock(&mtx);

    return 1;
}

static void gui_read(const char *peer)
{
    int to[MAX_MSGS];
    int ids[MAX_MSGS];
    int n = 0, i;

    pthread_mutex_lock(&mtx);
    for (i = 0; i < msg_count; i++)
    {
        struct msg *m = &msgs[i];

        if (m->outgoing || m->acked_read)
            continue;
        if (strcmp(m->peer, peer) != 0)
            continue;

        m->acked_read = 1;
        to[n]  = m->from_num;
        ids[n] = m->id;
        n++;
        rev++;
    }
    pthread_mutex_unlock(&mtx);

    for (i = 0; i < n; i++)
    {
        struct chat_msg r;

        send_ack(MSG_ACK_READ, to[i], ids[i]);

        /* арбитру: сохрани "прочитано" в истории */
        memset(&r, 0, sizeof(r));
        r.mtype = ARBITER_TYPE;
        r.kind  = MSG_ACK_READ;
        r.from  = my_num;
        r.reply = (int)my_recv_type;
        r.ref_id = ids[i];
        snprintf(r.from_name, MAX_NAME, "%s", my_name);
        snprintf(r.to_name, MAX_NAME, "%s", peer);
        msgsnd(msqid, &r, MSG_SIZE, IPC_NOWAIT);
    }
}

/* ------------------------------------------------------------------ */
/* приём из очереди                                                   */
/* ------------------------------------------------------------------ */
static void parse_list_locked(const char *s)
{
    char tmp[MAX_TEXT];
    char *save = NULL;
    char *tok;

    snprintf(tmp, sizeof(tmp), "%s", s);

    for (tok = strtok_r(tmp, ";", &save); tok; tok = strtok_r(NULL, ";", &save))
    {
        char *c2 = strrchr(tok, ':');
        char *c1;
        int num, online;

        if (!c2)
            continue;
        *c2 = '\0';
        online = atoi(c2 + 1);

        c1 = strrchr(tok, ':');
        if (!c1)
            continue;
        *c1 = '\0';
        num = atoi(c1 + 1);

        if (tok[0])
            contact_set_locked(tok, online ? num : 0, online ? 1 : 0);
    }
}

static void handle_msg(struct chat_msg *m)
{
    switch (m->kind)
    {
    case MSG_CHAT:
    {
        const char *who = m->from_name[0] ? m->from_name : "?";

        pthread_mutex_lock(&mtx);
        if (!msg_has_incoming_locked(who, m->msg_id))
            add_msg_locked(0, 0, who, who, m->text, m->msg_id, m->from, time(NULL));
        contact_touch_locked(who, m->from);
        rev++;
        pthread_mutex_unlock(&mtx);

        send_ack(MSG_ACK_DELIVERED, m->from, m->msg_id);
        break;
    }

    case MSG_ACK_DELIVERED:
    case MSG_ACK_READ:
    {
        int need = (m->kind == MSG_ACK_READ) ? 2 : 1;
        int i;

        pthread_mutex_lock(&mtx);
        for (i = 0; i < msg_count; i++)
        {
            if (msgs[i].outgoing && msgs[i].id == m->ref_id &&
                msgs[i].status < need)
            {
                msgs[i].status = need;
                rev++;
            }
        }
        pthread_mutex_unlock(&mtx);
        break;
    }

    case MSG_REGISTER_OK:
        wait_notify(1, m->to);
        break;

    case MSG_LOOKUP_OK:
        wait_notify(1, m->to);
        break;

    case MSG_LOOKUP_FAIL:
        wait_notify(0, 0);
        if (m->text[0])
            set_status("%s", m->text);
        break;

    case MSG_LIST_RESULT:
        pthread_mutex_lock(&mtx);
        if (strcmp(last_list, m->text) != 0)
        {
            snprintf(last_list, sizeof(last_list), "%s", m->text);
            parse_list_locked(m->text);
            rev++;
        }
        pthread_mutex_unlock(&mtx);
        break;

    case MSG_SYS:
    {
        int pending;

        pthread_mutex_lock(&wait_mtx);
        pending = !wait_done;
        pthread_mutex_unlock(&wait_mtx);

        if (pending)
            wait_notify(0, 0);
        set_status("%s", m->text);
        break;
    }

    default:
        break;
    }
}

static void *receiver_thread(void *arg)
{
    (void)arg;

    while (running)
    {
        struct chat_msg m;
        long type;
        ssize_t r;

        pthread_mutex_lock(&mtx);
        type = my_recv_type;
        pthread_mutex_unlock(&mtx);

        r = msgrcv(msqid, &m, MSG_SIZE, type, IPC_NOWAIT);
        if (r >= 0)
        {
            handle_msg(&m);
            continue;
        }

        if (errno == ENOMSG)
        {
            usleep(120000);
            continue;
        }
        if (errno == EINTR)
            continue;

        usleep(200000);
    }

    return NULL;
}

static void *ticker_thread(void *arg)
{
    int ticks = 0;

    (void)arg;

    while (running)
    {
        usleep(200000);
        if (!running)
            break;

        ticks++;
        if (ticks % 25 == 0)     /* раз в 5 секунд - пульс арбитру */
            send_simple(MSG_PING);
        if (ticks % 10 == 0)     /* раз в 2 секунды - список участников */
            send_simple(MSG_LIST);
    }

    return NULL;
}

/* ------------------------------------------------------------------ */
/* HTTP                                                               */
/* ------------------------------------------------------------------ */
static void send_all(int fd, const void *data, size_t len)
{
    const char *p = (const char *)data;

    while (len > 0)
    {
        ssize_t n = send(fd, p, len, 0);
        if (n <= 0)
        {
            if (errno == EINTR)
                continue;
            return;
        }
        p += n;
        len -= (size_t)n;
    }
}

static void http_reply(int fd, int code, const char *reason,
                       const char *ctype, const char *body, size_t len)
{
    char head[512];
    int n = snprintf(head, sizeof(head),
                     "HTTP/1.1 %d %s\r\n"
                     "Content-Type: %s\r\n"
                     "Content-Length: %zu\r\n"
                     "Cache-Control: no-store\r\n"
                     "Connection: close\r\n\r\n",
                     code, reason, ctype, len);

    send_all(fd, head, (size_t)n);
    if (len)
        send_all(fd, body, len);
}

static void json_ok(int fd)
{
    const char *s = "{\"ok\":true}";
    http_reply(fd, 200, "OK", "application/json; charset=utf-8", s, strlen(s));
}

static void json_quote(char *dst, size_t cap, const char *src)
{
    size_t n = 0;

    while (*src && n + 7 < cap)
    {
        unsigned char c = (unsigned char)*src++;

        if (c == '"' || c == '\\')
        {
            dst[n++] = '\\';
            dst[n++] = (char)c;
        }
        else if (c < 0x20)
        {
            n += (size_t)snprintf(dst + n, cap - n, "\\u%04x", c);
        }
        else
        {
            dst[n++] = (char)c;
        }
    }
    dst[n] = '\0';
}

static void json_err(int fd, const char *msg)
{
    char q[1024];
    char out[1200];

    json_quote(q, sizeof(q), msg);
    snprintf(out, sizeof(out), "{\"ok\":false,\"error\":\"%s\"}", q);
    http_reply(fd, 200, "OK", "application/json; charset=utf-8", out, strlen(out));
}

static void not_found(int fd)
{
    const char *s = "{\"ok\":false,\"error\":\"not found\"}";
    http_reply(fd, 404, "Not Found", "application/json; charset=utf-8", s, strlen(s));
}

static int read_request(int fd, char *buf, size_t cap,
                        size_t *body_off, size_t *body_len)
{
    size_t used = 0;
    char *hdr_end = NULL;
    size_t header_len, content_len = 0;

    while (used + 1 < cap)
    {
        ssize_t n = recv(fd, buf + used, cap - used - 1, 0);
        if (n <= 0)
            return -1;
        used += (size_t)n;
        buf[used] = '\0';
        hdr_end = strstr(buf, "\r\n\r\n");
        if (hdr_end)
            break;
    }
    if (!hdr_end)
        return -1;

    header_len = (size_t)(hdr_end - buf) + 4;

    for (char *p = buf; p < hdr_end; )
    {
        if (strncasecmp(p, "Content-Length:", 15) == 0)
        {
            content_len = (size_t)strtoul(p + 15, NULL, 10);
            break;
        }

        char *nl = strstr(p, "\r\n");
        if (!nl || nl >= hdr_end)
            break;
        p = nl + 2;
    }

    if (header_len + content_len + 1 > cap)
        return -1;

    while (used < header_len + content_len)
    {
        ssize_t n = recv(fd, buf + used, header_len + content_len - used, 0);
        if (n <= 0)
            return -1;
        used += (size_t)n;
    }

    buf[used] = '\0';
    *body_off = header_len;
    *body_len = content_len;
    return 0;
}

static void url_decode(char *dst, size_t cap, const char *src)
{
    size_t n = 0;

    while (*src && n + 1 < cap)
    {
        if (*src == '%' && isxdigit((unsigned char)src[1]) &&
            isxdigit((unsigned char)src[2]))
        {
            char hex[3];
            hex[0] = src[1];
            hex[1] = src[2];
            hex[2] = '\0';
            dst[n++] = (char)strtol(hex, NULL, 16);
            src += 3;
        }
        else if (*src == '+')
        {
            dst[n++] = ' ';
            src++;
        }
        else
        {
            dst[n++] = *src++;
        }
    }
    dst[n] = '\0';
}

static int form_get(const char *body, const char *key, char *out, size_t cap)
{
    size_t klen = strlen(key);
    const char *p = body;

    out[0] = '\0';

    while (p && *p)
    {
        const char *amp = strchr(p, '&');
        size_t len = amp ? (size_t)(amp - p) : strlen(p);

        if (len > klen && p[klen] == '=' && strncmp(p, key, klen) == 0)
        {
            char tmp[16384];
            size_t vlen = len - klen - 1;

            if (vlen >= sizeof(tmp))
                vlen = sizeof(tmp) - 1;
            memcpy(tmp, p + klen + 1, vlen);
            tmp[vlen] = '\0';
            url_decode(out, cap, tmp);
            return 1;
        }

        p = amp ? amp + 1 : NULL;
    }

    return 0;
}

static void serve_file(int fd, const char *name)
{
    FILE *f = fopen(name, "rb");
    long sz;
    char *buf;

    if (!f)
    {
        const char *e =
            "<!doctype html><meta charset=utf-8>"
            "<h1>4_gui.html не найден</h1>"
            "<p>Запускайте chat_gui из каталога, где лежит 4_gui.html.</p>";
        http_reply(fd, 500, "Internal Server Error",
                   "text/html; charset=utf-8", e, strlen(e));
        return;
    }

    fseek(f, 0, SEEK_END);
    sz = ftell(f);
    fseek(f, 0, SEEK_SET);

    if (sz <= 0)
    {
        fclose(f);
        not_found(fd);
        return;
    }

    buf = (char *)malloc((size_t)sz);
    if (!buf)
    {
        fclose(f);
        not_found(fd);
        return;
    }

    if (fread(buf, 1, (size_t)sz, f) != (size_t)sz)
    {
        free(buf);
        fclose(f);
        not_found(fd);
        return;
    }
    fclose(f);

    http_reply(fd, 200, "OK", "text/html; charset=utf-8", buf, (size_t)sz);
    free(buf);
}

/* ------------------------------------------------------------------ */
/* API                                                                */
/* ------------------------------------------------------------------ */
static void api_state(int fd, const char *query)
{
    static char buf[1 << 18];
    long client_rev = -1;
    const char *p;
    size_t n;

    if (query && (p = strstr(query, "rev=")) != NULL)
        client_rev = strtol(p + 4, NULL, 10);

    pthread_mutex_lock(&mtx);
    n = build_state(buf, sizeof(buf), client_rev);
    pthread_mutex_unlock(&mtx);

    http_reply(fd, 200, "OK", "application/json; charset=utf-8", buf, n);
}

static void api_register(int fd, const char *body)
{
    char name[256];
    char pass[256];
    char err[512] = "";

    if (!form_get(body, "name", name, sizeof(name)))
    {
        json_err(fd, "Не указан логин");
        return;
    }
    if (!form_get(body, "password", pass, sizeof(pass)))
        pass[0] = '\0';

    if (!gui_register(name, pass, err, sizeof(err)))
    {
        json_err(fd, err[0] ? err : "Не удалось войти");
        return;
    }

    json_ok(fd);
}

static void api_select(int fd, const char *body)
{
    char name[256];
    char err[512] = "";
    char out[128];
    int num;

    if (!form_get(body, "name", name, sizeof(name)))
    {
        json_err(fd, "Не указано имя");
        return;
    }

    if (!gui_select(name, &num, err, sizeof(err)))
    {
        json_err(fd, err[0] ? err : "Не удалось открыть чат");
        return;
    }

    snprintf(out, sizeof(out), "{\"ok\":true,\"num\":%d}", num);
    http_reply(fd, 200, "OK", "application/json; charset=utf-8", out, strlen(out));
}

static void api_send(int fd, const char *body)
{
    char text[MAX_TEXT * 6];
    char err[512] = "";

    if (!form_get(body, "text", text, sizeof(text)))
    {
        json_err(fd, "Пустое сообщение");
        return;
    }

    if (!gui_send(text, err, sizeof(err)))
    {
        json_err(fd, err[0] ? err : "Не удалось отправить");
        return;
    }

    json_ok(fd);
}

static void api_read(int fd, const char *body)
{
    char peer[256];

    if (!form_get(body, "peer", peer, sizeof(peer)))
    {
        json_err(fd, "Не указан собеседник");
        return;
    }

    gui_read(peer);
    json_ok(fd);
}

static void handle_client(int fd)
{
    static char req[HTTP_MAX];
    char method[8], target[2048];
    char *path, *query = (char *)"";
    const char *body;
    size_t body_off = 0, body_len = 0;

    if (read_request(fd, req, sizeof(req), &body_off, &body_len) != 0)
        return;

    if (sscanf(req, "%7s %2047s", method, target) != 2)
        return;

    body = req + body_off;

    path = target;
    {
        char *q = strchr(target, '?');
        if (q)
        {
            *q = '\0';
            query = q + 1;
        }
    }

    if (strcmp(method, "GET") == 0)
    {
        if (strcmp(path, "/") == 0 || strcmp(path, "/index.html") == 0)
            serve_file(fd, "4_gui.html");
        else if (strcmp(path, "/api/state") == 0)
            api_state(fd, query);
        else if (strcmp(path, "/api/quit") == 0)
        {
            json_ok(fd);
            running = 0;
        }
        else
            not_found(fd);
    }
    else if (strcmp(method, "POST") == 0)
    {
        if (strcmp(path, "/api/register") == 0)
            api_register(fd, body);
        else if (strcmp(path, "/api/select") == 0)
            api_select(fd, body);
        else if (strcmp(path, "/api/send") == 0)
            api_send(fd, body);
        else if (strcmp(path, "/api/read") == 0)
            api_read(fd, body);
        else if (strcmp(path, "/api/quit") == 0)
        {
            json_ok(fd);
            running = 0;
        }
        else
            not_found(fd);
    }
    else
    {
        not_found(fd);
    }

    (void)body_len;
}

static void run_server(int port)
{
    int ls;
    int one = 1;
    struct sockaddr_in addr;

    ls = socket(AF_INET, SOCK_STREAM, 0);
    if (ls < 0)
    {
        perror("socket");
        return;
    }

    setsockopt(ls, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one));

    memset(&addr, 0, sizeof(addr));
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_ANY);   /* чтобы порт был виден Windows */
    addr.sin_port = htons((unsigned short)port);

    if (bind(ls, (struct sockaddr *)&addr, sizeof(addr)) < 0)
    {
        perror("bind");
        close(ls);
        return;
    }
    if (listen(ls, 16) < 0)
    {
        perror("listen");
        close(ls);
        return;
    }

    while (running)
    {
        fd_set rfds;
        struct timeval tv;
        int r, cfd;

        FD_ZERO(&rfds);
        FD_SET(ls, &rfds);
        tv.tv_sec = 0;
        tv.tv_usec = 300000;

        r = select(ls + 1, &rfds, NULL, NULL, &tv);
        if (r <= 0)
            continue;

        cfd = accept(ls, NULL, NULL);
        if (cfd < 0)
        {
            if (errno == EINTR)
                continue;
            break;
        }

        {
            struct timeval rcv;
            rcv.tv_sec = 5;
            rcv.tv_usec = 0;
            setsockopt(cfd, SOL_SOCKET, SO_RCVTIMEO, &rcv, sizeof(rcv));
        }

        handle_client(cfd);
        close(cfd);
    }

    close(ls);
}

/* ------------------------------------------------------------------ */
static void on_signal(int sig)
{
    (void)sig;
    running = 0;
}

int main(int argc, char *argv[])
{
    key_t key;
    struct sigaction sa;
    pthread_t th;
    const char *name = NULL;
    const char *pass = NULL;
    int port = 8080;

    setvbuf(stdout, NULL, _IOLBF, 0);

    /* ./chat_gui [логин [пароль]] [порт] */
    if (argc > 1 && argv[1][0] >= '0' && argv[1][0] <= '9')
    {
        port = atoi(argv[1]);
    }
    else
    {
        name = (argc > 1) ? argv[1] : NULL;

        if (argc > 2)
        {
            if (argv[2][0] >= '0' && argv[2][0] <= '9')
            {
                port = atoi(argv[2]);
            }
            else
            {
                pass = argv[2];
                if (argc > 3)
                    port = atoi(argv[3]);
            }
        }
    }

    if (port <= 0 || port > 65535)
        port = 8080;

    key = ftok(QUEUE_FILE, QUEUE_ID);
    if (key == (key_t)-1)
    {
        fprintf(stderr, "ftok: запускайте из каталога с файлом " QUEUE_FILE "\n");
        return 1;
    }

    msqid = msgget(key, 0666);
    if (msqid < 0)
    {
        fprintf(stderr, "Очередь не найдена. Сначала запустите ./chat_arbiter\n");
        return 1;
    }

    my_recv_type = TEMP_TYPE_BASE + (long)getpid();

    /* id сообщений уникальны между запусками - нужно для истории */
    next_id = (int)((time(NULL) % 1000000L) * 1000L + (long)(getpid() % 1000));
    if (next_id <= 0)
        next_id = 1;

    memset(&sa, 0, sizeof(sa));
    sa.sa_handler = on_signal;
    sigaction(SIGINT,  &sa, NULL);
    sigaction(SIGTERM, &sa, NULL);
    signal(SIGPIPE, SIG_IGN);

    pthread_create(&th, NULL, receiver_thread, NULL);
    pthread_create(&th, NULL, ticker_thread, NULL);

    if (name)
    {
        char err[512] = "";

        if (!gui_register(name, pass ? pass : "", err, sizeof(err)))
            fprintf(stderr, "Не удалось войти как %s: %s\n", name,
                    err[0] ? err : "ошибка");
        else
            printf("Вы вошли как %s (#%d)\n", name, my_num);
    }

    printf("GUI готов: http://localhost:%d\n", port);
    if (!my_name[0])
        printf("Имя не задано - введите его на странице входа.\n");
    printf("Остановить: Ctrl+C\n");
    fflush(stdout);

    run_server(port);

    if (my_num > 0)
    {
        struct chat_msg m;

        memset(&m, 0, sizeof(m));
        m.mtype = ARBITER_TYPE;
        m.kind  = MSG_UNREGISTER;
        m.from  = my_num;
        m.reply = (int)my_recv_type;
        msgsnd(msqid, &m, MSG_SIZE, IPC_NOWAIT);
    }

    printf("\nGUI остановлен.\n");
    return 0;
}
