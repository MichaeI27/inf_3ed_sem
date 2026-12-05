/*
 * Задание 4. КЛИЕНТ ЧАТА (терминал в стиле Telegram, тёмная тема).
 *
 * Работает через арбитра (./chat_arbiter) и одну очередь System V.
 * Вход - по базе users.db (логин:пароль). Демо-аккаунты:
 *   user1 / user1, user2 / user2, user3 / user3.
 *
 * Команды:
 *   ↑ / ↓ или клик мышью - выбрать чат в списке слева
 *   Enter               - отправить сообщение в открытый чат
 *   ##                  - выйти из чата
 *   Ctrl+D / Ctrl+C     - выйти
 *
 * История переписки хранится в history.dat (её пишет арбитр) и
 * восстанавливается при каждом входе.
 *
 * Статусы своих сообщений:
 *   …   - ещё не подтверждено,
 *   ✓   - доставлено (получатель забрал из очереди),
 *   ✓✓  - прочитано (сообщение показано получателю 4 секунды
 *         или он нажал любую клавишу).
 *
 * Компиляция:
 *   gcc -pthread 4_client.c -o chat_client
 * Запуск (в отдельном терминале на каждого участника):
 *   ./chat_client           - спросит логин и пароль
 *   ./chat_client user1     - логин сразу, пароль спросит
 */

#include <sys/types.h>
#include <sys/ipc.h>
#include <sys/msg.h>
#include <sys/ioctl.h>
#include <termios.h>
#include <unistd.h>
#include <pthread.h>
#include <signal.h>
#include <time.h>
#include <errno.h>
#include <ctype.h>
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "4_chat.h"

#define MAX_HISTORY     200
#define MAX_INPUT       400
#define MAX_WRAP_LINES  48
#define WRAP_LINE_BYTES 512
#define TEMP_TYPE_BASE  1000000000L   /* временный тип до регистрации */
#define READ_DELAY_SEC  4             /* через сколько сообщение "прочитано" */

/* ------------------------------------------------------------------ */
/* оформление: тёмная тема Telegram                                   */
/* ------------------------------------------------------------------ */
#define COL_HEADER1 "\033[48;2;23;33;43m\033[38;2;255;255;255m"   /* #17212b */
#define COL_HEADER2 "\033[48;2;14;22;33m\033[38;2;255;255;255m"   /* #0e1621 */
#define COL_CHAT    "\033[48;2;14;22;33m"                          /* #0e1621 */
#define COL_IN      "\033[48;2;24;37;51m\033[38;2;255;255;255m"   /* #182533 */
#define COL_OUT     "\033[48;2;43;82;120m\033[38;2;255;255;255m"  /* #2b5278 */
#define COL_INPUT   "\033[48;2;23;33;43m\033[38;2;255;255;255m"   /* #17212b */
#define COL_MUTED   "\033[38;2;112;132;153m"                      /* #708499 */
#define COL_ACCENT  "\033[38;2;100;181;239m"                      /* #64b5ef */
#define COL_ERROR   "\033[38;2;229;115;115m"                      /* #e57373 */
#define COL_SIDE     "\033[48;2;23;33;43m\033[38;2;233;237;242m"  /* #17212b */
#define COL_SIDE_SEL "\033[48;2;43;82;120m\033[38;2;255;255;255m" /* #2b5278 */
#define COL_GREEN    "\033[38;2;79;174;78m"                       /* #4fae4e */
#define COL_LINE     "\033[38;2;42;58;74m"                        /* #2a3a4a */
#define COL_IN_EDGE  "\033[38;2;24;37;51m"                        /* = фон входящего */
#define COL_OUT_EDGE "\033[38;2;43;82;120m"                       /* = фон исходящего */
#define COL_RESET   "\033[0m"

/* ------------------------------------------------------------------ */
/* состояние клиента                                                  */
/* ------------------------------------------------------------------ */
struct hist
{
    int    used;
    int    outgoing;    /* 1 - моё сообщение, 0 - входящее */
    int    sys;         /* 1 - системная строка в чате     */
    int    status;      /* 0 отправляется, 1 доставлено, 2 прочитано */
    int    id;          /* msg_id отправителя */
    int    from_num;    /* номер отправителя (для ack)    */
    int    acked_read;  /* входящее уже подтверждено как прочитанное */
    char   name[MAX_NAME];
    char   text[MAX_TEXT];
    time_t ts;
};

static struct hist hist[MAX_HISTORY];
static int hist_count = 0;

static int  msqid = -1;
static int  my_num = 0;
static long my_recv_type = 0;
static char my_name[MAX_NAME] = "";
static char chat_name[MAX_NAME] = "";
static int  chat_num = 0;

static char input[MAX_INPUT];
static int  input_len = 0;
static int  next_id = 1;

static volatile sig_atomic_t running = 1;
static char status_line[512] = "";

static pthread_mutex_t mtx = PTHREAD_MUTEX_INITIALIZER;

/* ожидание ответа арбитра (RPC) */
static pthread_mutex_t wait_mtx = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t  wait_cv  = PTHREAD_COND_INITIALIZER;
static int wait_done = 0;
static int wait_ok   = 0;
static int wait_num  = 0;

/* ------------------------------------------------------------------ */
/* мелкие утилиты                                                     */
/* ------------------------------------------------------------------ */
static int utf8_len(unsigned char c)
{
    if (c < 0x80) return 1;
    if ((c & 0xE0) == 0xC0) return 2;
    if ((c & 0xF0) == 0xE0) return 3;
    if ((c & 0xF8) == 0xF0) return 4;
    return 1;
}

/* ширина строки в колонках (приближение: 1 кодовая точка = 1 колонка) */
static int cols(const char *s)
{
    int n = 0;
    while (*s)
    {
        int l = utf8_len((unsigned char)*s);
        if (l < 1) l = 1;
        s += l;
        n++;
    }
    return n;
}

static int term_width(void)
{
    struct winsize ws;
    if (ioctl(STDOUT_FILENO, TIOCGWINSZ, &ws) == 0 && ws.ws_col >= 20)
        return ws.ws_col;
    return 80;
}

static int term_rows(void)
{
    struct winsize ws;
    if (ioctl(STDOUT_FILENO, TIOCGWINSZ, &ws) == 0 && ws.ws_row >= 10)
        return ws.ws_row;
    return 24;
}

/* ------------------------------------------------------------------ */
/* терминал (посимвольный ввод)                                       */
/* ------------------------------------------------------------------ */
static int tty_raw = 0;
static struct termios saved_tio;

static void term_init(void)
{
    struct termios t;

    if (tcgetattr(STDIN_FILENO, &saved_tio) != 0)
        return;                       /* не терминал (например, конвейер) */

    t = saved_tio;
    t.c_lflag &= (tcflag_t)~(ICANON | ECHO);
    t.c_cc[VMIN]  = 1;
    t.c_cc[VTIME] = 0;
    if (tcsetattr(STDIN_FILENO, TCSANOW, &t) == 0)
        tty_raw = 1;
}

static void term_restore(void)
{
    if (tty_raw)
        tcsetattr(STDIN_FILENO, TCSANOW, &saved_tio);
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
    pthread_mutex_unlock(&mtx);
}

/* ------------------------------------------------------------------ */
/* буфер кадра (можно переключать на отдельные буферы для панелей)    */
/* ------------------------------------------------------------------ */
static char   frame_storage[1 << 17];
static char  *fb = frame_storage;
static size_t fblen = 0;
static size_t fbcap = sizeof(frame_storage);

static void fr_add(const char *fmt, ...)
{
    va_list ap;
    int n;

    if (fblen + 1 >= fbcap)
        return;

    va_start(ap, fmt);
    n = vsnprintf(fb + fblen, fbcap - fblen, fmt, ap);
    va_end(ap);

    if (n > 0)
    {
        fblen += (size_t)n;
        if (fblen >= fbcap)
            fblen = fbcap - 1;
    }
}

static void fr_pad(int n)
{
    if (n <= 0)
        return;

    if (fblen + (size_t)n >= fbcap)
        n = (int)(fbcap - fblen - 1);
    if (n <= 0)
        return;

    memset(fb + fblen, ' ', (size_t)n);
    fblen += (size_t)n;
    fb[fblen] = '\0';
}

static void flush_frame(void)
{
    if (fblen > 0)
    {
        ssize_t rc = write(STDOUT_FILENO, fb, fblen);
        (void)rc;
        fblen = 0;
    }
}

/* ------------------------------------------------------------------ */
/* история сообщений                                                  */
/* ------------------------------------------------------------------ */
static void hist_push(const struct hist *h)
{
    if (hist_count == MAX_HISTORY)
    {
        memmove(&hist[0], &hist[1], sizeof(hist[0]) * (size_t)(MAX_HISTORY - 1));
        hist_count--;
    }
    hist[hist_count++] = *h;
}

/* ------------------------------------------------------------------ */
/* история на диске (history.dat пишет арбитр)                        */
/* ------------------------------------------------------------------ */
static void hist_add_loaded(int outgoing, const char *peer,
                            const char *text, int id, int rd, time_t ts)
{
    struct hist h;
    int i;

    memset(&h, 0, sizeof(h));
    h.used     = 1;
    h.outgoing = outgoing;
    h.status   = outgoing ? (rd ? 2 : 1) : 0;
    h.acked_read = outgoing ? 0 : rd;   /* 0 - значит, было непрочитанным */
    h.id       = id;
    h.ts       = ts;
    snprintf(h.name, MAX_NAME, "%s", peer);
    snprintf(h.text, MAX_TEXT, "%s", text);

    pthread_mutex_lock(&mtx);
    /* если сообщение уже пришло из ящика до загрузки истории - не дублируем */
    for (i = 0; i < hist_count; i++)
    {
        if (hist[i].outgoing == outgoing && hist[i].id == id &&
            strcmp(hist[i].name, peer) == 0)
        {
            if (!outgoing && rd)
                hist[i].acked_read = 1;
            if (outgoing && rd && hist[i].status < 2)
                hist[i].status = 2;
            pthread_mutex_unlock(&mtx);
            return;
        }
    }
    hist_push(&h);
    pthread_mutex_unlock(&mtx);
}

static int hist_has_incoming_locked(const char *from, int id)
{
    int i;

    for (i = 0; i < hist_count; i++)
        if (!hist[i].outgoing && !hist[i].sys &&
            hist[i].id == id && strcmp(hist[i].name, from) == 0)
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
                    *p5 = 0x1f;   /* это был не статус, а разделитель в тексте */
                    rd = 0;
                    text = p4;
                }
            }
            else
            {
                rd = 0;
                text = p4;        /* старый формат без статуса */
            }

            ts = (time_t)atol(rec);
            id = atoi(p3);

            if (strcmp(p1, me) == 0)
                hist_add_loaded(1, p2, text, id, rd, ts);
            else if (strcmp(p2, me) == 0)
                hist_add_loaded(0, p1, text, id, rd, ts);
        }

        if (!end)
            break;
        rec = end + 1;
    }

    free(buf);
}

/* ------------------------------------------------------------------ */
/* контакты: все пользователи из базы + кто в сети                    */
/* ------------------------------------------------------------------ */
struct contact
{
    char name[MAX_NAME];
    int  num;
    int  online;
};

static struct contact contacts[64];
static int contact_count = 0;
static int sel_index = -1;
static char last_list[MAX_TEXT] = "";

static int contact_find_locked(const char *name)
{
    int i;

    if (!name || !*name)
        return -1;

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

static int unread_locked(const char *peer)
{
    int i, n = 0;

    for (i = 0; i < hist_count; i++)
        if (!hist[i].outgoing && !hist[i].sys && !hist[i].acked_read &&
            strcmp(hist[i].name, peer) == 0)
            n++;
    return n;
}

static void chat_select_locked(int idx)
{
    if (idx < 0 || idx >= contact_count)
        return;

    sel_index = idx;
    snprintf(chat_name, sizeof(chat_name), "%s", contacts[idx].name);
    chat_num = contacts[idx].num;
}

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

        if (tok[0] && strcmp(tok, my_name) != 0)
            contact_set_locked(tok, online ? num : 0, online ? 1 : 0);
    }
}

/* ------------------------------------------------------------------ */
/* перенос текста по ширине (с учётом UTF-8)                          */
/* ------------------------------------------------------------------ */
static int content_limit(int W)
{
    int l = W - 8;
    if (l > 46) l = 46;
    if (l < 10) l = 10;
    return l;
}

static int wrap_text(const char *text, int width,
                     char lines[][WRAP_LINE_BYTES], int max_lines)
{
    int n = 0;
    const char *p = text;

    if (width < 1) width = 1;

    while (*p && n < max_lines)
    {
        const char *line_start;
        const char *last_space = NULL;
        const char *q;
        int col = 0;

        while (*p == ' ')
            p++;
        if (!*p)
            break;

        line_start = p;
        q = p;

        while (*q)
        {
            int l = utf8_len((unsigned char)*q);
            if (col + 1 > width)
                break;
            if (*q == ' ')
                last_space = q;
            col++;
            q += l;
        }

        if (*q && last_space && last_space > line_start)
        {
            int len = (int)(last_space - line_start);
            if (len >= WRAP_LINE_BYTES)
                len = WRAP_LINE_BYTES - 1;
            memcpy(lines[n], line_start, (size_t)len);
            lines[n][len] = '\0';
            n++;
            p = last_space + 1;
        }
        else
        {
            int len = (int)(q - line_start);
            if (len >= WRAP_LINE_BYTES)
                len = WRAP_LINE_BYTES - 1;
            memcpy(lines[n], line_start, (size_t)len);
            lines[n][len] = '\0';
            n++;
            p = q;
        }
    }

    if (n == 0)
    {
        lines[n][0] = '\0';
        n = 1;
    }

    return n;
}

/* ------------------------------------------------------------------ */
/* отрисовка                                                          */
/* ------------------------------------------------------------------ */
static void draw_header(int W)
{
    char left[160], right[160], l2[256], r2[160];
    int lw, rw;

    snprintf(left, sizeof(left), " \u2708 ");
    if (my_num)
        snprintf(right, sizeof(right), "\u0412\u044b: %s  #%d ", my_name, my_num);
    else
        snprintf(right, sizeof(right), "\u0432\u0445\u043e\u0434 \u043d\u0435 \u0432\u044b\u043f\u043e\u043b\u043d\u0435\u043d ");

    fr_add("%s", COL_HEADER1);
    lw = cols(left);
    rw = cols(right);
    if (lw + rw <= W)
    {
        fr_add("%s", left);
        fr_pad(W - lw - rw);
        fr_add("%s", right);
    }
    else if (lw < W)
    {
        fr_add("%s", left);
        fr_pad(W - lw);
    }
    else
    {
        fr_pad(W);
    }
    fr_add(COL_RESET "\n");

    if (chat_name[0])
        snprintf(l2, sizeof(l2), " \u0427\u0430\u0442: %s%s", chat_name,
                 chat_num ? " \u00b7 \u0432 \u0441\u0435\u0442\u0438" : " \u00b7 \u043d\u0435 \u0432 \u0441\u0435\u0442\u0438");
    else
        snprintf(l2, sizeof(l2), " \u0421\u043e\u0431\u0435\u0441\u0435\u0434\u043d\u0438\u043a \u043d\u0435 \u0432\u044b\u0431\u0440\u0430\u043d: \u0432\u044b\u0431\u0435\u0440\u0438\u0442\u0435 \u0447\u0430\u0442 \u0441\u043b\u0435\u0432\u0430");

    snprintf(r2, sizeof(r2), "## \u2014 \u0432\u044b\u0445\u043e\u0434  ");

    fr_add("%s", COL_HEADER2);
    lw = cols(l2);
    rw = cols(r2);
    if (lw + rw <= W)
    {
        fr_add("%s", l2);
        fr_pad(W - lw - rw);
        fr_add("%s", r2);
    }
    else if (lw < W)
    {
        fr_add("%s", l2);
        fr_pad(W - lw);
    }
    else
    {
        fr_pad(W);
    }
    fr_add(COL_RESET "\n");
}

static int block_height(const struct hist *m, int W)
{
    char lns[MAX_WRAP_LINES][WRAP_LINE_BYTES];
    int n;

    if (m->sys)
        return 1;

    n = wrap_text(m->text, content_limit(W), lns, MAX_WRAP_LINES);
    return n + 3 + (m->outgoing ? 0 : 1);
}

static void draw_block(const struct hist *m, int W)
{
    char lns[MAX_WRAP_LINES][WRAP_LINE_BYTES];
    char tbuf[16];
    char footer[32];
    struct tm lt;
    time_t t;
    const char *check;
    const char *bg;
    const char *bc;
    int nl, cw, fw, inner, total, indent, i;

    if (m->sys)
    {
        int w = cols(m->text);
        int ind = (W - w) / 2;

        if (ind < 0) ind = 0;
        fr_add(COL_CHAT COL_MUTED);
        fr_pad(ind);
        fr_add("%s", m->text);
        fr_add(COL_CHAT);
        if (ind + w < W)
            fr_pad(W - ind - w);
        fr_add(COL_RESET "\n");
        return;
    }

    nl = wrap_text(m->text, content_limit(W), lns, MAX_WRAP_LINES);
    cw = 0;
    for (i = 0; i < nl; i++)
    {
        int w = cols(lns[i]);
        if (w > cw)
            cw = w;
    }

    t = m->ts;
    localtime_r(&t, &lt);
    strftime(tbuf, sizeof(tbuf), "%H:%M", &lt);

    check = "";
    if (m->outgoing)
    {
        if (m->status >= 2)      check = "\u2713\u2713";
        else if (m->status == 1) check = "\u2713";
        else                     check = "\u2026";
    }

    if (*check)
        snprintf(footer, sizeof(footer), "%s %s", tbuf, check);
    else
        snprintf(footer, sizeof(footer), "%s", tbuf);

    fw = cols(footer);
    inner = (cw > fw ? cw : fw) + 2;
    if (inner < 9)
        inner = 9;
    total = inner + 2;
    if (total > W)
    {
        total = W;
        inner = W - 2;
        if (inner < 1) inner = 1;
    }

    indent = m->outgoing ? (W - total) : 0;
    if (indent < 0)
        indent = 0;

    bg = m->outgoing ? COL_OUT : COL_IN;
    bc = m->outgoing ? COL_OUT_EDGE : COL_IN_EDGE;

    /* верхняя граница: цвет совпадает с фоном пузыря, без белой обводки */
    fr_add(COL_CHAT);
    fr_pad(indent);
    fr_add("%s\u256d", bc);
    for (i = 0; i < inner; i++)
        fr_add("\u2500");
    fr_add("\u256e");
    fr_add(COL_CHAT);
    fr_pad(W - indent - total);
    fr_add(COL_RESET "\n");

    /* имя (только у входящих) */
    if (!m->outgoing)
    {
        int nw = cols(m->name);
        int p  = inner - nw - 2;
        if (p < 0) p = 0;
        fr_add(COL_CHAT);
        fr_pad(indent);
        fr_add("%s\u2502", bc);
        fr_add("%s ", bg);
        fr_add(COL_ACCENT "%s", m->name);
        fr_add("%s", bg);
        fr_pad(p);
        fr_add(" ");
        fr_add("%s\u2502", bc);
        fr_add(COL_CHAT);
        fr_pad(W - indent - total);
        fr_add(COL_RESET "\n");
    }

    /* текст */
    for (i = 0; i < nl; i++)
    {
        int w = cols(lns[i]);
        int p = inner - w - 2;
        if (p < 0) p = 0;
        fr_add(COL_CHAT);
        fr_pad(indent);
        fr_add("%s\u2502", bc);
        fr_add("%s ", bg);
        fr_add("%s", lns[i]);
        fr_add("%s", bg);
        fr_pad(p);
        fr_add(" ");
        fr_add("%s\u2502", bc);
        fr_add(COL_CHAT);
        fr_pad(W - indent - total);
        fr_add(COL_RESET "\n");
    }

    /* время + галочки */
    {
        int padleft = inner - fw - 2;
        if (padleft < 0) padleft = 0;

        fr_add(COL_CHAT);
        fr_pad(indent);
        fr_add("%s\u2502", bc);
        fr_add("%s", bg);
        fr_pad(padleft + 1);
        fr_add(COL_MUTED "%s", tbuf);
        fr_add("%s", bg);
        if (*check)
        {
            fr_add(" ");
            if (m->outgoing && m->status >= 2)
                fr_add(COL_ACCENT "%s", check);
            else
                fr_add(COL_MUTED "%s", check);
            fr_add("%s", bg);
        }
        fr_add(" ");
        fr_add("%s\u2502", bc);
        fr_add(COL_CHAT);
        fr_pad(W - indent - total);
        fr_add(COL_RESET "\n");
    }

    /* нижняя граница */
    fr_add(COL_CHAT);
    fr_pad(indent);
    fr_add("%s\u2570", bc);
    for (i = 0; i < inner; i++)
        fr_add("\u2500");
    fr_add("\u256f");
    fr_add(COL_CHAT);
    fr_pad(W - indent - total);
    fr_add(COL_RESET "\n");
}

/* подходит ли сообщение для открытого чата */
static int hist_matches_locked(const struct hist *h)
{
    if (h->sys)
        return 1;
    return chat_name[0] && strcmp(h->name, chat_name) == 0;
}

static void draw_chat(int W, int area)
{
    int idx[MAX_HISTORY];
    int nb = 0, used = 0, i, k;

    for (i = hist_count - 1; i >= 0; i--)
    {
        int h, need;

        if (!hist_matches_locked(&hist[i]))
            continue;

        h = block_height(&hist[i], W);
        need = h + (nb ? 1 : 0);

        if (used + need > area)
            break;
        idx[nb++] = i;
        used += need;
    }

    if (nb == 0)
    {
        for (i = hist_count - 1; i >= 0; i--)
        {
            if (!hist_matches_locked(&hist[i]))
                continue;
            idx[nb++] = i;   /* хотя бы одно, пусть и не влезло */
            used = area;
            break;
        }
    }

    for (k = nb - 1; k >= 0; k--)
    {
        if (k != nb - 1)
        {
            fr_add(COL_CHAT);
            fr_pad(W);
            fr_add(COL_RESET "\n");
        }
        draw_block(&hist[idx[k]], W);
    }

    while (used < area)
    {
        fr_add(COL_CHAT);
        fr_pad(W);
        fr_add(COL_RESET "\n");
        used++;
    }
}

/* обрезать строку по количеству колонок (UTF-8) */
static void cut_cols(char *dst, size_t cap, const char *src, int maxcols)
{
    size_t n = 0;
    int c = 0;

    while (*src && c < maxcols && n + 5 < cap)
    {
        int l = utf8_len((unsigned char)*src);
        int i;

        if (c + 1 > maxcols)
            break;
        for (i = 0; i < l && n + 1 < cap; i++)
            dst[n++] = *src++;
        c++;
    }
    dst[n] = '\0';
}

/* левая панель: чаты (все из базы, зелёная точка - в сети) */
static void draw_sidebar(int LW, int area)
{
    int shown = 0, i, online = 0;
    char buf[256];
    char right[32];
    int lw, rw;

    for (i = 0; i < contact_count; i++)
        if (contacts[i].online)
            online++;

    snprintf(buf, sizeof(buf), " \u0427\u0410\u0422\u042b");
    snprintf(right, sizeof(right), "%d \u0432 \u0441\u0435\u0442\u0438", online);
    lw = cols(buf);
    rw = cols(right);

    fr_add(COL_SIDE);
    fr_add("%s", buf);
    if (lw + rw < LW)
    {
        fr_pad(LW - lw - rw);
        fr_add(COL_MUTED "%s", right);
    }
    else if (lw < LW)
    {
        fr_pad(LW - lw);
    }
    fr_add(COL_RESET "\n");
    shown++;

    for (i = 0; i < contact_count && shown < area; i++, shown++)
    {
        const char *dot = contacts[i].online ? "\u25cf" : "\u25cb";
        const char *base = (i == sel_index) ? COL_SIDE_SEL : COL_SIDE;
        char namepart[128];
        char cnt[32] = "";
        int nw, cw = 0, avail, remain, unread;

        unread = unread_locked(contacts[i].name);
        if (unread > 0)
        {
            snprintf(cnt, sizeof(cnt), "%d ", unread);
            cw = cols(cnt);
        }

        avail = LW - 3 - cw;      /* " ● " занимает 3 колонки */
        if (avail < 1)
            avail = 1;

        cut_cols(namepart, sizeof(namepart), contacts[i].name, avail);
        nw = cols(namepart);

        fr_add("%s", base);
        fr_add(" ");
        if (contacts[i].online)
            fr_add(COL_GREEN "%s", dot);
        else
            fr_add(COL_MUTED "%s", dot);
        fr_add("%s", base);
        fr_add(" %s", namepart);

        remain = LW - 3 - nw - cw;
        if (remain > 0)
            fr_pad(remain);

        if (unread > 0)
        {
            if (i == sel_index)
                fr_add(COL_SIDE_SEL "%s", cnt);
            else
                fr_add(COL_ACCENT "%s", cnt);
        }
        fr_add(COL_RESET "\n");
    }

    while (shown < area)
    {
        fr_add(COL_SIDE);
        fr_pad(LW);
        fr_add(COL_RESET "\n");
        shown++;
    }
}

/* склеиваем левую панель и правую (чат) построчно */
static void compose_panels(const char *body, const char *side,
                           int area, int LW)
{
    const char *bp = body;
    const char *sp = side;
    int i;

    (void)LW;

    for (i = 0; i < area; i++)
    {
        const char *be = strchr(bp, '\n');
        const char *se = strchr(sp, '\n');
        size_t bl = be ? (size_t)(be - bp) : strlen(bp);
        size_t sl = se ? (size_t)(se - sp) : strlen(sp);

        if (sl)
            fr_add("%.*s", (int)sl, sp);

        fr_add(COL_SIDE COL_LINE "\u2502");

        if (bl)
            fr_add("%.*s", (int)bl, bp);

        fr_add(COL_RESET "\n");

        bp = be ? be + 1 : bp + bl;
        sp = se ? se + 1 : sp + sl;
    }
}

static void draw_status(int W)
{
    const char *txt;
    char cut[1024];
    int n = 0, col = 0, room;
    const char *p;

    txt = status_line[0] ? status_line
                         : "\u041f\u043e\u0434\u0441\u043a\u0430\u0437\u043a\u0430: \u2191/\u2193 \u0438\u043b\u0438 \u043a\u043b\u0438\u043a \u2014 \u0432\u044b\u0431\u0440\u0430\u0442\u044c \u0447\u0430\u0442 \u00b7 Enter \u2014 \u043e\u0442\u043f\u0440\u0430\u0432\u0438\u0442\u044c \u00b7 ## \u2014 \u0432\u044b\u0439\u0442\u0438";

    room = W - 2;
    p = txt;
    while (*p && col < room)
    {
        int l = utf8_len((unsigned char)*p);
        int j;
        if (col + 1 > room)
            break;
        for (j = 0; j < l; j++)
            cut[n++] = *p++;
        col++;
        if (n > (int)sizeof(cut) - 8)
            break;
    }
    cut[n] = '\0';

    fr_add(COL_CHAT COL_MUTED " ");
    fr_add("%s", cut);
    fr_add(COL_CHAT);
    fr_pad(W - 1 - col);
    fr_add(COL_RESET "\n");
}

static void draw_input(int W)
{
    const char *s = input;
    int sc = cols(s);
    int avail = W - 5;

    if (avail < 1) avail = 1;
    while (sc > avail)
    {
        s += utf8_len((unsigned char)*s);
        sc--;
    }

    fr_add("%s", COL_INPUT);
    fr_add(" > %s", s);
    fr_add("\033[7m \033[0m");
    fr_add("%s", COL_INPUT);
    fr_add("\033[K");
    fr_add(COL_RESET);
}

static void ui_render(void)
{
    int W, H, area, LW = 0, RW;
    static char body[1 << 16];
    static char side[1 << 14];
    char *save_fb;
    size_t save_cap;

    if (!running && !tty_raw)
        return;

    W = term_width();
    H = term_rows();
    area = H - 4;
    if (area < 3)
        area = 3;

    if (W >= 60)
    {
        LW = W / 3;
        if (LW < 22) LW = 22;
        if (LW > 32) LW = 32;
    }
    RW = W - (LW ? LW + 1 : 0);

    pthread_mutex_lock(&mtx);

    save_fb  = fb;
    save_cap = fbcap;

    if (LW > 0)
    {
        fb = body;
        fbcap = sizeof(body);
        fblen = 0;
        fb[0] = '\0';
        draw_chat(RW, area);

        fb = side;
        fbcap = sizeof(side);
        fblen = 0;
        fb[0] = '\0';
        draw_sidebar(LW, area);
    }

    fb = save_fb;
    fbcap = save_cap;
    fblen = 0;
    fb[0] = '\0';

    fr_add("\033[H");
    draw_header(W);

    if (LW > 0)
        compose_panels(body, side, area, LW);
    else
        draw_chat(W, area);

    draw_status(W);
    draw_input(W);

    if (fblen > 0)
    {
        ssize_t rc = write(STDOUT_FILENO, fb, fblen);
        (void)rc;
    }
    pthread_mutex_unlock(&mtx);
}

/* ------------------------------------------------------------------ */
/* отправка сообщений                                                 */
/* ------------------------------------------------------------------ */
static int rpc(int kind, const char *arg, const char *pass, int *out);

static void send_ack(int kind, int to, int ref_id)
{
    struct chat_msg a;

    if (my_num <= 0)
        return;

    memset(&a, 0, sizeof(a));
    a.mtype = to;
    a.kind  = kind;
    a.from  = my_num;
    a.to    = to;
    a.ref_id = ref_id;
    snprintf(a.from_name, MAX_NAME, "%s", my_name);
    msgsnd(msqid, &a, MSG_SIZE, IPC_NOWAIT);
}

static int send_chat(int to, const char *to_name, const char *text)
{
    struct chat_msg m;
    struct hist h;

    (void)to;

    if (!to_name || !to_name[0])
    {
        set_status("\u0421\u043d\u0430\u0447\u0430\u043b\u0430 \u0432\u044b\u0431\u0435\u0440\u0438\u0442\u0435 \u0447\u0430\u0442 \u0441\u043b\u0435\u0432\u0430");
        return 0;
    }

    if (strlen(text) >= MAX_TEXT)
    {
        set_status("\u0421\u043b\u0438\u0448\u043a\u043e\u043c \u0434\u043b\u0438\u043d\u043d\u043e\u0435 \u0441\u043e\u043e\u0431\u0449\u0435\u043d\u0438\u0435");
        return 0;
    }

    memset(&m, 0, sizeof(m));
    pthread_mutex_lock(&mtx);
    m.msg_id = next_id++;
    m.from   = my_num;
    m.reply  = (int)my_recv_type;
    snprintf(m.from_name, MAX_NAME, "%s", my_name);
    pthread_mutex_unlock(&mtx);

    /* всё идёт через арбитра: он перешлёт или сохранит до входа адресата,
       а также запишет сообщение в историю */
    m.mtype = ARBITER_TYPE;
    m.kind  = MSG_STORE;
    snprintf(m.to_name, MAX_NAME, "%s", to_name);
    snprintf(m.text, MAX_TEXT, "%s", text);

    if (msgsnd(msqid, &m, MSG_SIZE, IPC_NOWAIT) < 0)
    {
        set_status("\u041d\u0435 \u0443\u0434\u0430\u043b\u043e\u0441\u044c \u043e\u0442\u043f\u0440\u0430\u0432\u0438\u0442\u044c: %s", strerror(errno));
        return 0;
    }

    memset(&h, 0, sizeof(h));
    h.used     = 1;
    h.outgoing = 1;
    h.status   = 0;
    h.id       = m.msg_id;
    h.ts       = time(NULL);
    snprintf(h.name, MAX_NAME, "%s", to_name);
    snprintf(h.text, MAX_TEXT, "%s", text);

    pthread_mutex_lock(&mtx);
    hist_push(&h);
    pthread_mutex_unlock(&mtx);

    return 1;
}

/* подтверждаем прочтение входящих: force=1 - по нажатию клавиши,
   force=0 - тем, что провисели READ_DELAY_SEC секунд                */
static void flush_read_acks(int force)
{
    static char peers[MAX_HISTORY][MAX_NAME];
    int to[MAX_HISTORY];
    int ids[MAX_HISTORY];
    int n = 0, i;
    time_t now = time(NULL);

    pthread_mutex_lock(&mtx);
    for (i = 0; i < hist_count; i++)
    {
        struct hist *h = &hist[i];

        if (h->outgoing || h->sys || h->acked_read)
            continue;
        /* прочитано только в открытом чате */
        if (!chat_name[0] || strcmp(h->name, chat_name) != 0)
            continue;
        if (force || now - h->ts >= READ_DELAY_SEC)
        {
            h->acked_read = 1;
            if (n < MAX_HISTORY)
            {
                to[n]  = h->from_num;
                ids[n] = h->id;
                snprintf(peers[n], MAX_NAME, "%s", h->name);
                n++;
            }
        }
    }
    pthread_mutex_unlock(&mtx);

    for (i = 0; i < n; i++)
    {
        struct chat_msg r;

        send_ack(MSG_ACK_READ, to[i], ids[i]);

        /* сообщаем арбитру: сохрани "прочитано" в истории */
        memset(&r, 0, sizeof(r));
        r.mtype = ARBITER_TYPE;
        r.kind  = MSG_ACK_READ;
        r.from  = my_num;
        r.reply = (int)my_recv_type;
        r.ref_id = ids[i];
        snprintf(r.from_name, MAX_NAME, "%s", my_name);
        snprintf(r.to_name, MAX_NAME, "%s", peers[i]);
        msgsnd(msqid, &r, MSG_SIZE, IPC_NOWAIT);
    }
}

/* выбрать чат стрелками: сдвиг по списку контактов */
static void chat_move(int delta)
{
    pthread_mutex_lock(&mtx);
    if (contact_count > 0)
    {
        int idx = sel_index;

        if (idx < 0)
            idx = (delta > 0) ? 0 : contact_count - 1;
        else
            idx += delta;

        if (idx < 0) idx = 0;
        if (idx >= contact_count) idx = contact_count - 1;
        chat_select_locked(idx);
    }
    pthread_mutex_unlock(&mtx);

    flush_read_acks(1);
    ui_render();
}

/* клик мышью по строке списка чатов: ESC [ < b ; x ; y M */
static void handle_mouse(const char *seq)
{
    int b, x, y, W, LW, idx;

    if (sscanf(seq, "%d;%d;%d", &b, &x, &y) != 3)
        return;
    if (b != 0)                    /* только нажатие левой кнопки */
        return;

    W = term_width();
    if (W < 60)
        return;

    LW = W / 3;
    if (LW < 22) LW = 22;
    if (LW > 32) LW = 32;

    if (x < 1 || x > LW)           /* клик только по левой панели */
        return;
    if (y < 4)                     /* 2 строки шапки + заголовок "ЧАТЫ" */
        return;

    idx = y - 4;
    if (idx < 0 || idx >= contact_count)
        return;

    pthread_mutex_lock(&mtx);
    chat_select_locked(idx);
    pthread_mutex_unlock(&mtx);

    flush_read_acks(1);
    ui_render();
}

/* ------------------------------------------------------------------ */
/* RPC к арбитру                                                      */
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

static int rpc(int kind, const char *arg, const char *pass, int *out)
{
    struct chat_msg m;
    struct timespec ts;
    int ok, done;

    memset(&m, 0, sizeof(m));
    m.mtype = ARBITER_TYPE;
    m.kind  = kind;
    m.from  = my_num;

    pthread_mutex_lock(&mtx);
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
        set_status("\u041d\u0435 \u0443\u0434\u0430\u043b\u043e\u0441\u044c \u0441\u0432\u044f\u0437\u0430\u0442\u044c\u0441\u044f \u0441 \u0430\u0440\u0431\u0438\u0442\u0440\u043e\u043c: %s", strerror(errno));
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
        set_status("\u0410\u0440\u0431\u0438\u0442\u0440 \u043d\u0435 \u043e\u0442\u0432\u0435\u0447\u0430\u0435\u0442. \u0417\u0430\u043f\u0443\u0449\u0435\u043d \u043b\u0438 ./chat_arbiter?");

    return ok;
}

/* ------------------------------------------------------------------ */
/* приём сообщений                                                    */
/* ------------------------------------------------------------------ */
static void handle_msg(struct chat_msg *m)
{
    switch (m->kind)
    {
    case MSG_CHAT:
    {
        struct hist h;

        memset(&h, 0, sizeof(h));
        h.used     = 1;
        h.outgoing = 0;
        h.status   = 0;
        h.id       = m->msg_id;
        h.from_num = m->from;
        h.ts       = time(NULL);
        snprintf(h.name, MAX_NAME, "%s",
                 m->from_name[0] ? m->from_name : "?");
        snprintf(h.text, MAX_TEXT, "%s", m->text);

        pthread_mutex_lock(&mtx);
        if (!hist_has_incoming_locked(h.name, h.id))
            hist_push(&h);
        pthread_mutex_unlock(&mtx);

        send_ack(MSG_ACK_DELIVERED, m->from, m->msg_id);
        ui_render();
        break;
    }

    case MSG_ACK_DELIVERED:
    case MSG_ACK_READ:
    {
        int need = (m->kind == MSG_ACK_READ) ? 2 : 1;
        int changed = 0, i;

        pthread_mutex_lock(&mtx);
        for (i = 0; i < hist_count; i++)
        {
            if (hist[i].outgoing && hist[i].id == m->ref_id &&
                hist[i].status < need)
            {
                hist[i].status = need;
                changed = 1;
            }
        }
        pthread_mutex_unlock(&mtx);

        if (changed)
            ui_render();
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
        ui_render();
        break;

    case MSG_SYS:
    {
        int pending;

        pthread_mutex_lock(&wait_mtx);
        pending = !wait_done;
        pthread_mutex_unlock(&wait_mtx);

        if (pending)
        {
            wait_notify(0, 0);
            set_status("%s", m->text);
        }
        else
        {
            struct hist h;

            memset(&h, 0, sizeof(h));
            h.used = 1;
            h.sys  = 1;
            h.ts   = time(NULL);
            snprintf(h.text, MAX_TEXT, "%s", m->text);

            pthread_mutex_lock(&mtx);
            hist_push(&h);
            pthread_mutex_unlock(&mtx);
        }
        ui_render();
        break;
    }

    case MSG_LIST_RESULT:
    {
        int changed = 0;

        pthread_mutex_lock(&mtx);
        if (strcmp(last_list, m->text) != 0)
        {
            snprintf(last_list, sizeof(last_list), "%s", m->text);
            parse_list_locked(m->text);

            if (chat_name[0])
            {
                int idx = contact_find_locked(chat_name);
                if (idx >= 0)
                {
                    sel_index = idx;
                    chat_num = contacts[idx].num;
                }
            }
            changed = 1;
        }
        pthread_mutex_unlock(&mtx);

        if (changed)
            ui_render();
        break;
    }

    default:
        break;
    }
}

static void *receiver(void *arg)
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
            flush_read_acks(0);
            usleep(120000);
            continue;
        }
        if (errno == EINTR)
            continue;

        set_status("msgrcv: %s", strerror(errno));
        usleep(200000);
    }

    return NULL;
}

static void *pinger(void *arg)
{
    int ticks = 0;

    (void)arg;

    while (running)
    {
        usleep(200000);
        if (!running)
            break;

        ticks++;
        if (my_num <= 0)
            continue;

        if (ticks % 25 == 0)          /* раз в 5 секунд - пульс */
        {
            struct chat_msg m;

            memset(&m, 0, sizeof(m));
            m.mtype = ARBITER_TYPE;
            m.kind  = MSG_PING;
            m.from  = my_num;
            m.reply = (int)my_recv_type;
            msgsnd(msqid, &m, MSG_SIZE, IPC_NOWAIT);
        }

        if (ticks % 10 == 0)          /* раз в 2 секунды - список чатов */
        {
            struct chat_msg m;

            memset(&m, 0, sizeof(m));
            m.mtype = ARBITER_TYPE;
            m.kind  = MSG_LIST;
            m.from  = my_num;
            m.reply = (int)my_recv_type;
            msgsnd(msqid, &m, MSG_SIZE, IPC_NOWAIT);
        }
    }

    return NULL;
}

/* ------------------------------------------------------------------ */
/* ввод                                                               */
/* ------------------------------------------------------------------ */
static void input_append(char c)
{
    pthread_mutex_lock(&mtx);
    if (input_len < MAX_INPUT - 1)
    {
        input[input_len++] = c;
        input[input_len] = '\0';
    }
    pthread_mutex_unlock(&mtx);
}

static void input_backspace(void)
{
    pthread_mutex_lock(&mtx);
    if (input_len > 0)
    {
        int i = input_len - 1;

        while (i > 0 && ((unsigned char)input[i] & 0xC0) == 0x80)
            i--;
        input_len = i;
        input[input_len] = '\0';
    }
    pthread_mutex_unlock(&mtx);
}

static int valid_name(const char *n)
{
    const char *p;

    if (!n || !*n)
        return 0;
    if (strlen(n) >= MAX_NAME)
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
            int l = utf8_len(c);
            if (l < 2)
                return 0;
            p += l;
            if (!*p && l > 1)
                break;
        }
    }
    return 1;
}

static int do_register(const char *name, const char *pass)
{
    int num;

    if (!rpc(MSG_REGISTER, name, pass, &num))
        return 0;

    pthread_mutex_lock(&mtx);
    my_num       = num;
    my_recv_type = num;
    snprintf(my_name, sizeof(my_name), "%s", name);
    pthread_mutex_unlock(&mtx);

    set_status("\u0412\u044b \u0432\u043e\u0448\u043b\u0438 \u043a\u0430\u043a %s (#%d)", name, num);
    return 1;
}

/* ------------------------------------------------------------------ */
/* экран входа (до запуска TUI)                                       */
/* ------------------------------------------------------------------ */
static void trim_nl(char *s)
{
    size_t n = strlen(s);
    while (n > 0 && (s[n - 1] == '\n' || s[n - 1] == '\r'))
        s[--n] = '\0';
}

static int read_password(char *out, size_t cap)
{
    struct termios oldt, t;
    int have = (tcgetattr(STDIN_FILENO, &oldt) == 0);
    int ok;

    if (have)
    {
        t = oldt;
        t.c_lflag &= (tcflag_t)~ECHO;
        tcsetattr(STDIN_FILENO, TCSANOW, &t);
    }

    ok = (fgets(out, (int)cap, stdin) != NULL);

    if (have)
        tcsetattr(STDIN_FILENO, TCSANOW, &oldt);

    printf("\n");
    fflush(stdout);

    if (!ok)
        return 0;
    trim_nl(out);
    return 1;
}

static void login_bar(const char *text, const char *color)
{
    int W = term_width();
    int w = cols(text);
    int i;

    fr_add("%s%s", color, text);
    for (i = w; i < W; i++)
        fr_add(" ");
    fr_add(COL_RESET "\n");
}

static int login_screen(const char *prelogin)
{
    char login[MAX_NAME];
    char pass[MAX_NAME];
    char tmp[32];

    for (;;)
    {
        fblen = 0;
        fb[0] = '\0';

        fr_add("\033[2J\033[H");
        login_bar(" \u2708 ", COL_HEADER1);
        login_bar(" \u0432\u0445\u043e\u0434 \u0432 \u0430\u043a\u043a\u0430\u0443\u043d\u0442 \u00b7 \u0442\u0451\u043c\u043d\u0430\u044f \u0442\u0435\u043c\u0430", COL_HEADER2);
        fr_add("\n   " COL_MUTED
               "\u0434\u0435\u043c\u043e-\u0430\u043a\u043a\u0430\u0443\u043d\u0442\u044b: user1, user2, user3 (\u043f\u0430\u0440\u043e\u043b\u044c = \u043b\u043e\u0433\u0438\u043d)"
               COL_RESET "\n\n");

        if (prelogin && *prelogin)
        {
            snprintf(login, sizeof(login), "%s", prelogin);
            fr_add("   \u041b\u043e\u0433\u0438\u043d: " COL_ACCENT "%s" COL_RESET "\n", login);
        }
        else
        {
            fr_add("   \u041b\u043e\u0433\u0438\u043d: ");
        }
        flush_frame();

        if (!prelogin || !*prelogin)
        {
            if (!fgets(login, sizeof(login), stdin))
                return 0;
            trim_nl(login);
            if (!login[0])
                continue;
        }

        fr_add("   \u041f\u0430\u0440\u043e\u043b\u044c: ");
        flush_frame();

        if (!read_password(pass, sizeof(pass)))
            return 0;

        if (!valid_name(login))
        {
            printf(COL_ERROR "\n   \u041d\u0435\u043a\u043e\u0440\u0440\u0435\u043a\u0442\u043d\u044b\u0439 \u043b\u043e\u0433\u0438\u043d" COL_RESET
                   "\n   Enter \u2014 \u043f\u043e\u0432\u0442\u043e\u0440\u0438\u0442\u044c...");
            fflush(stdout);
            if (!fgets(tmp, sizeof(tmp), stdin))
                return 0;
            continue;
        }

        if (do_register(login, pass))
        {
            printf(COL_MUTED "\n   \u0414\u043e\u0431\u0440\u043e \u043f\u043e\u0436\u0430\u043b\u043e\u0432\u0430\u0442\u044c, %s!\n" COL_RESET, login);
            fflush(stdout);
            usleep(400000);
            return 1;
        }

        printf(COL_ERROR "\n   %s" COL_RESET "\n", status_line[0] ? status_line : "\u041d\u0435 \u0443\u0434\u0430\u043b\u043e\u0441\u044c \u0432\u043e\u0439\u0442\u0438");
        printf("   Enter \u2014 \u043f\u043e\u0432\u0442\u043e\u0440\u0438\u0442\u044c...");
        fflush(stdout);
        if (!fgets(tmp, sizeof(tmp), stdin))
            return 0;
    }
}

static void submit_line(void)
{
    char line[MAX_INPUT];
    char to_name[MAX_NAME];
    int  to;

    pthread_mutex_lock(&mtx);
    snprintf(line, sizeof(line), "%s", input);
    input_len = 0;
    input[0]  = '\0';
    to = chat_num;
    snprintf(to_name, sizeof(to_name), "%s", chat_name);
    pthread_mutex_unlock(&mtx);

    if (strcmp(line, "##") == 0)
    {
        running = 0;
        return;
    }

    if (line[0] == '\0')
        return;

    if (to_name[0] == '\0')
    {
        set_status("\u0421\u043d\u0430\u0447\u0430\u043b\u0430 \u0432\u044b\u0431\u0435\u0440\u0438\u0442\u0435 \u0447\u0430\u0442 \u0441\u043b\u0435\u0432\u0430 (\u2191/\u2193 \u0438\u043b\u0438 \u043a\u043b\u0438\u043a)");
        return;
    }

    send_chat(to, to_name, line);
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
    pthread_t th_recv, th_ping;

    setvbuf(stdout, NULL, _IOLBF, 0);

    key = ftok(QUEUE_FILE, QUEUE_ID);
    if (key == (key_t)-1)
    {
        fprintf(stderr, "ftok: запускайте клиента из каталога с файлом " QUEUE_FILE "\n");
        return 1;
    }

    /* Клиент НЕ создаёт очередь - её создаёт арбитр */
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
    sigaction(SIGINT,  &sa, NULL);   /* без SA_RESTART: read() проснётся */
    sigaction(SIGTERM, &sa, NULL);

    pthread_create(&th_recv, NULL, receiver, NULL);

    if (!login_screen(argc > 1 ? argv[1] : NULL))
    {
        running = 0;
        printf(COL_RESET "\n");
        return 0;
    }

    load_history(my_name);

    term_init();

    /* включаем клики мышью (SGR) */
    printf("\033[?1000h\033[?1006h");
    fflush(stdout);

    pthread_create(&th_ping, NULL, pinger, NULL);

    ui_render();

    {
        unsigned char buf[128];
        int esc_state = 0;
        char escbuf[64];
        int esclen = 0;

        while (running)
        {
            ssize_t r = read(STDIN_FILENO, buf, sizeof(buf));
            int activity = 0;

            if (r < 0)
            {
                if (errno == EINTR)
                {
                    if (running)
                        ui_render();
                    continue;
                }
                break;
            }
            if (r == 0)
                break;                       /* Ctrl+D на конвейере */

            for (ssize_t i = 0; i < r && running; i++)
            {
                unsigned char c = buf[i];

                if (esc_state == 1)
                {
                    if (c == '[')
                    {
                        esc_state = 2;
                        esclen = 0;
                    }
                    else
                    {
                        esc_state = 0;
                    }
                    continue;
                }
                if (esc_state == 2)
                {
                    if (c == '<')
                    {
                        esc_state = 3;
                        esclen = 0;
                        continue;
                    }
                    if (c >= 0x40 && c <= 0x7e)
                    {
                        esc_state = 0;
                        if (c == 'A')
                        {
                            chat_move(-1);
                            continue;
                        }
                        if (c == 'B')
                        {
                            chat_move(1);
                            continue;
                        }
                    }
                    continue;
                }
                if (esc_state == 3)
                {
                    if ((c >= '0' && c <= '9') || c == ';')
                    {
                        if (esclen < (int)sizeof(escbuf) - 1)
                            escbuf[esclen++] = (char)c;
                        continue;
                    }
                    if (c == 'M' || c == 'm')
                    {
                        escbuf[esclen] = '\0';
                        esc_state = 0;
                        if (c == 'M')
                            handle_mouse(escbuf);
                    }
                    else
                    {
                        esc_state = 0;
                    }
                    continue;
                }
                if (c == 0x1b)
                {
                    esc_state = 1;
                    continue;
                }

                if (c == '\r' || c == '\n')
                {
                    activity = 1;
                    submit_line();
                    continue;
                }
                if (c == 0x7f || c == 0x08)
                {
                    activity = 1;
                    input_backspace();
                    continue;
                }
                if (c == 0x04)               /* Ctrl+D */
                {
                    running = 0;
                    break;
                }
                if (c == 0x10)               /* Ctrl+P - чат выше */
                {
                    chat_move(-1);
                    continue;
                }
                if (c == 0x0e)               /* Ctrl+N - чат ниже */
                {
                    chat_move(1);
                    continue;
                }
                if (c < 0x20)
                    continue;

                input_append((char)c);
                activity = 1;
            }

            if (activity)
                flush_read_acks(1);
            if (running)
                ui_render();
        }
    }

    running = 0;

    /* сообщаем арбитру, что уходим */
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

    term_restore();
    printf("\033[?1000l\033[?1006l");
    printf("\033[2J\033[H\033[0m");
    printf("Вы вышли из чата%s%s\n",
           my_name[0] ? ": " : "", my_name[0] ? my_name : "");
    fflush(stdout);

    return 0;
}
