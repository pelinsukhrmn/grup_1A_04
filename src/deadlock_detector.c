/*
 * deadlock_detector.c - kilitlenme dedektörü
 * Her taramada registry'nin kopyası alınır, ilerleyebilen thread'ler işaretlenir,
 * kalanlar (takılı küme) üzerinde wait-for graph'ta DFS ile döngü aranır.
 * Aynı döngü üst üste iki taramada aynı epoch'larla görülürse kilitlenme sayıyoruz.
 * Takılı kümenin her güçlü bağlı bileşeni (birbirini karşılıklı bekleyen grup) ayrı
 * bir kilitlenme olarak izleniyor.
 */
#include "deadlock_detector.h"
#include "logger.h"
#include "common/context.h"
#include "common/utils.h"

#include <pthread.h>
#include <stdatomic.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#define LONG_BLOCK_NS   1000000000LL   /* 1 s'den uzun bekleyene uyarı */
#define REMIND_NS       5000000000LL
#define CONTENTION_LOG_NS 1000000000LL /* log taşmasın diye saniyede en fazla bir */

typedef struct {
    thread_state_t state;
    int res;            /* beklenen tampon, -1 ise yok */
    uint32_t held;      /* bit maskesi */
    uint64_t epoch;
    int64_t since_ns;
    int abort_req;
} entry_t;

static app_t *g_app = NULL;
static int g_n = 0;
static entry_t g_reg[MAX_THREADS];
static int g_holder[MAX_BUFFERS];
static pthread_mutex_t g_reg_mx = PTHREAD_MUTEX_INITIALIZER;
/* kurbanın geri alma yaptığı an, kilitlenme süresini doğru hesaplamak için */
static int64_t g_last_abort_ns = 0;

/* semafor jetonu sayaçları, [tampon][DD_SEM_ITEM / DD_SEM_SLOT].
 * posts sem_post'tan önce, takes jeton alındıktan sonra artıyor; bekleyerek
 * alınanlarda takes defterle aynı kilit altında artıyor. */
static atomic_ullong g_posts[MAX_BUFFERS][2];
static atomic_ullong g_takes[MAX_BUFFERS][2];

static pthread_t g_det_thread;
static atomic_int g_det_stop;
static int g_det_running = 0;

/* bunlara sadece dedektör yazıyor, main join'den sonra okuyor */
static dd_stats_t g_stats;

typedef struct {
    int n;
    int idx[MAX_THREADS];
    uint64_t epoch[MAX_THREADS];
} sig_t_;

/* her kilitlenmede en az iki thread var, en fazla bu kadar eşzamanlı kilitlenme olur */
#define MAX_CYCLES (MAX_THREADS / 2)

typedef struct {
    sig_t_ sig;
    uint64_t no;              /* kaçıncı kilitlenme */
    int64_t start_ns;         /* döngüyü kapatan son bekleme */
    int64_t last_remind_ns;
} active_t;

static sig_t_ g_prev_cycles[MAX_CYCLES];   /* önceki taramada görülen kilitlenmeler */
static int g_n_prev = 0;
static active_t g_active[MAX_CYCLES];      /* raporlanmış, hâlâ süren kilitlenmeler */
static int g_n_active = 0;
static int64_t g_dl_start_ns = 0;          /* en az bir döngünün sürdüğü aralığın başı */
static sig_t_ g_prev_stuck, g_reported_stuck;
static uint64_t g_warned_epoch[MAX_THREADS];
static int64_t g_last_contention_log[MAX_BUFFERS][3];

const char *dd_state_name(thread_state_t st)
{
    switch (st) {
    case TS_NEW:       return "başlamadı";
    case TS_RUNNING:   return "çalışıyor";
    case TS_SLEEPING:  return "uyuyor";
    case TS_WAIT_LOCK: return "kilit bekliyor";
    case TS_WAIT_ITEM: return "öğe bekliyor";
    case TS_WAIT_SLOT: return "boş yer bekliyor";
    case TS_DONE:      return "bitti";
    }
    return "?";
}

static int is_waiting(thread_state_t s)
{
    return s == TS_WAIT_LOCK || s == TS_WAIT_ITEM || s == TS_WAIT_SLOT;
}

/* --- registry: worker thread'ler bunları çağırıyor --- */

int dd_init(app_t *app)
{
    g_app = app;
    g_n = app->n_workers;
    memset(g_reg, 0, sizeof g_reg);
    memset(&g_stats, 0, sizeof g_stats);
    g_stats.first_deadlock_s = -1.0;
    for (int b = 0; b < MAX_BUFFERS; b++) {
        g_holder[b] = -1;
        for (int k = 0; k < 2; k++) {
            atomic_store(&g_posts[b][k], 0);
            atomic_store(&g_takes[b][k], 0);
        }
    }
    for (int i = 0; i < g_n; i++) {
        g_reg[i].state = TS_NEW;
        g_reg[i].res = -1;
        g_reg[i].since_ns = now_ns();
    }
    atomic_store(&g_det_stop, 0);
    return 0;
}

void dd_set_state(int tid, thread_state_t st, int res)
{
    pthread_mutex_lock(&g_reg_mx);
    entry_t *e = &g_reg[tid];
    e->state = st;
    e->res = res;
    e->epoch++;
    e->since_ns = now_ns();
    pthread_mutex_unlock(&g_reg_mx);
}

void dd_lock_acquired(int tid, int buf)
{
    pthread_mutex_lock(&g_reg_mx);
    entry_t *e = &g_reg[tid];
    e->held |= (1u << buf);
    e->state = TS_RUNNING;
    e->res = -1;
    e->epoch++;
    e->since_ns = now_ns();
    /* kilidi zaten aldıysa eski abort isteği boşa çıkar */
    e->abort_req = 0;
    g_holder[buf] = tid;
    pthread_mutex_unlock(&g_reg_mx);
}

void dd_lock_released(int tid, int buf)
{
    pthread_mutex_lock(&g_reg_mx);
    entry_t *e = &g_reg[tid];
    e->held &= ~(1u << buf);
    e->epoch++;
    if (g_holder[buf] == tid)
        g_holder[buf] = -1;
    pthread_mutex_unlock(&g_reg_mx);
}

int dd_lock_holder(int buf)
{
    pthread_mutex_lock(&g_reg_mx);
    int h = g_holder[buf];
    pthread_mutex_unlock(&g_reg_mx);
    return h;
}

int dd_take_abort(int tid)
{
    pthread_mutex_lock(&g_reg_mx);
    int r = g_reg[tid].abort_req;
    g_reg[tid].abort_req = 0;
    if (r)
        g_last_abort_ns = now_ns();
    pthread_mutex_unlock(&g_reg_mx);
    return r;
}

void dd_sem_posting(int buf, int sem)
{
    atomic_fetch_add(&g_posts[buf][sem], 1);
}

void dd_sem_taken(int buf, int sem)
{
    atomic_fetch_add(&g_takes[buf][sem], 1);
}

void dd_wait_done(int tid, int buf, int sem, int got)
{
    pthread_mutex_lock(&g_reg_mx);
    if (got)
        atomic_fetch_add(&g_takes[buf][sem], 1);
    entry_t *e = &g_reg[tid];
    e->abort_req = 0;      /* beklemeden çıktıysa eski kurban isteği boşa çıkar */
    e->state = TS_RUNNING;
    e->res = -1;
    e->epoch++;
    e->since_ns = now_ns();
    pthread_mutex_unlock(&g_reg_mx);
}

/* --- analiz --- */
typedef struct {
    int n, nb;
    entry_t snap[MAX_THREADS];
    int holder[MAX_BUFFERS];
    int full_val[MAX_BUFFERS];
    int empty_val[MAX_BUFFERS];
    int prog[MAX_THREADS];       /* ilerleyebilir mi */
    int in_s[MAX_THREADS];       /* takılı kümede mi */
    int skip[MAX_THREADS];       /* döngü aranırken atlanacaklar */
    uint64_t takes[MAX_BUFFERS][2];
    /* semaforu geçmiş ama defteri henüz güncellememiş thread sayısı (üst sınır) */
    int64_t inflight[MAX_BUFFERS][2];
    int64_t now;
} scan_t;

static const char *wname(int i) { return g_app->workers[i].id; }
static const char *bname(int b) { return g_app->buffers[b].name; }

/* t'nin beklediği thread'ler (sadece takılı kümedekiler, skip işaretliler hariç).
 * lock_only=1 ise tampon kenarları atlanır. */
static int edges_of(const scan_t *s, int t, int lock_only, int *out)
{
    int k = 0;
    const entry_t *e = &s->snap[t];
    if (e->state == TS_WAIT_LOCK) {
        int h = s->holder[e->res];
        if (h >= 0 && h != t && s->in_s[h] && !s->skip[h])
            out[k++] = h;
    } else if (!lock_only && e->state == TS_WAIT_ITEM) {
        /* öğe bekleyen, o tampona yazan herkesi bekliyor sayılır */
        for (int j = 0; j < s->n; j++)
            if (j != t && s->in_s[j] && !s->skip[j] && g_app->workers[j].out_buf == e->res)
                out[k++] = j;
    } else if (!lock_only && e->state == TS_WAIT_SLOT) {
        for (int j = 0; j < s->n; j++)
            if (j != t && s->in_s[j] && !s->skip[j] && g_app->workers[j].in_buf == e->res)
                out[k++] = j;
    }
    return k;
}

/* döngü bulursa cyc'ye yazıp uzunluğu döner, yoksa 0 */
static int dfs(const scan_t *s, int u, int lock_only, int *color, int *path, int *depth, int *cyc)
{
    color[u] = 1;                 /* gri */
    path[(*depth)++] = u;
    int nb[MAX_THREADS];
    int k = edges_of(s, u, lock_only, nb);
    for (int i = 0; i < k; i++) {
        int v = nb[i];
        if (color[v] == 1) {      /* geri kenar = döngü */
            int start = 0;
            while (path[start] != v)
                start++;
            int len = 0;
            for (int j = start; j < *depth; j++)
                cyc[len++] = path[j];
            return len;
        }
        if (color[v] == 0) {
            int len = dfs(s, v, lock_only, color, path, depth, cyc);
            if (len)
                return len;
        }
    }
    (*depth)--;
    color[u] = 2;
    return 0;
}

static int find_cycle(const scan_t *s, int lock_only, int *cyc)
{
    int color[MAX_THREADS] = {0};
    int path[MAX_THREADS];
    for (int t = 0; t < s->n; t++) {
        if (!s->in_s[t] || s->skip[t] || color[t])
            continue;
        int depth = 0;
        int len = dfs(s, t, lock_only, color, path, &depth, cyc);
        if (len)
            return len;
    }
    return 0;
}

/* from, bekleme grafiğinde target'taki bir thread'e ulaşıyor mu */
static int reaches(const scan_t *s, int from, const int *target)
{
    int seen[MAX_THREADS] = {0}, stack[MAX_THREADS], top = 0;
    stack[top++] = from;
    seen[from] = 1;
    while (top) {
        int u = stack[--top], nb[MAX_THREADS];
        int k = edges_of(s, u, 0, nb);
        for (int i = 0; i < k; i++) {
            int v = nb[i];
            if (target[v])
                return 1;
            if (!seen[v]) {
                seen[v] = 1;
                stack[top++] = v;
            }
        }
    }
    return 0;
}

/* Tarjan: takılı kümenin güçlü bağlı bileşenleri. comp[i] bileşen numarası
 * (takılı değilse -1), dönüş bileşen sayısı. */
typedef struct {
    int index[MAX_THREADS], low[MAX_THREADS], on[MAX_THREADS];
    int stack[MAX_THREADS], top, counter, ncomp;
} tarjan_t;

static void strongconnect(const scan_t *s, int v, tarjan_t *t, int *comp)
{
    t->index[v] = t->low[v] = t->counter++;
    t->stack[t->top++] = v;
    t->on[v] = 1;
    int nb[MAX_THREADS];
    int k = edges_of(s, v, 0, nb);
    for (int i = 0; i < k; i++) {
        int w = nb[i];
        if (t->index[w] < 0) {
            strongconnect(s, w, t, comp);
            if (t->low[w] < t->low[v])
                t->low[v] = t->low[w];
        } else if (t->on[w] && t->index[w] < t->low[v]) {
            t->low[v] = t->index[w];
        }
    }
    if (t->low[v] == t->index[v]) {
        int w;
        do {
            w = t->stack[--t->top];
            t->on[w] = 0;
            comp[w] = t->ncomp;
        } while (w != v);
        t->ncomp++;
    }
}

static int find_sccs(const scan_t *s, int *comp)
{
    static tarjan_t t;
    t.top = t.counter = t.ncomp = 0;
    for (int i = 0; i < s->n; i++) {
        t.index[i] = -1;
        t.on[i] = 0;
        comp[i] = -1;
    }
    for (int i = 0; i < s->n; i++)
        if (s->in_s[i] && t.index[i] < 0)
            strongconnect(s, i, &t, comp);
    return t.ncomp;
}

/* ilerleyebilenleri değişiklik kalmayana kadar işaretle. öğe/yer bekleyen için
 * karşı taraftan birinin ilerleyebilmesi yetiyor */
static void reduce(scan_t *s)
{
    for (int i = 0; i < s->n; i++) {
        thread_state_t st = s->snap[i].state;
        s->prog[i] = !(is_waiting(st) || st == TS_DONE);
    }
    int changed = 1;
    while (changed) {
        changed = 0;
        for (int i = 0; i < s->n; i++) {
            if (s->prog[i] || !is_waiting(s->snap[i].state))
                continue;
            const entry_t *e = &s->snap[i];
            int ok = 0;
            if (e->state == TS_WAIT_LOCK) {
                int h = s->holder[e->res];
                ok = (h < 0) || (h != i && s->prog[h]);
            } else if (e->state == TS_WAIT_ITEM) {
                ok = s->full_val[e->res] > 0 || s->inflight[e->res][DD_SEM_ITEM] > 0;
                for (int j = 0; j < s->n && !ok; j++)
                    if (g_app->workers[j].out_buf == e->res && s->prog[j])
                        ok = 1;
            } else { /* TS_WAIT_SLOT */
                ok = s->empty_val[e->res] > 0 || s->inflight[e->res][DD_SEM_SLOT] > 0;
                for (int j = 0; j < s->n && !ok; j++)
                    if (g_app->workers[j].in_buf == e->res && s->prog[j])
                        ok = 1;
            }
            if (ok) {
                s->prog[i] = 1;
                changed = 1;
            }
        }
    }
    for (int i = 0; i < s->n; i++)
        s->in_s[i] = is_waiting(s->snap[i].state) && !s->prog[i];
}

static void describe(const scan_t *s, int t, char *out, size_t len)
{
    const entry_t *e = &s->snap[t];
    char held[128] = "";
    for (int b = 0; b < s->nb; b++)
        if (e->held & (1u << b)) {
            size_t l = strlen(held);
            snprintf(held + l, sizeof held - l, "%s%s", l ? "," : "", bname(b));
        }
    double secs = (s->now - e->since_ns) / 1e9;
    char wait[160];
    if (e->state == TS_WAIT_LOCK) {
        int h = s->holder[e->res];
        snprintf(wait, sizeof wait, "%s kilidini BEKLİYOR (sahibi %s)", bname(e->res),
                 h >= 0 ? wname(h) : "-");
    } else if (e->state == TS_WAIT_ITEM) {
        snprintf(wait, sizeof wait, "%s tamponunda ÖĞE bekliyor (tampon boş)", bname(e->res));
    } else if (e->state == TS_WAIT_SLOT) {
        snprintf(wait, sizeof wait, "%s tamponunda BOŞ YER bekliyor (tampon dolu)", bname(e->res));
    } else {
        snprintf(wait, sizeof wait, "%s", dd_state_name(e->state));
    }
    if (held[0])
        snprintf(out, len, "%s: %s kilidini TUTUYOR, %s, %.2f s'dir", wname(t), held, wait, secs);
    else
        snprintf(out, len, "%s: kilit tutmuyor, %s, %.2f s'dir", wname(t), wait, secs);
}

static void make_sig(const scan_t *s, const int *members, int k, sig_t_ *sig)
{
    int tmp[MAX_THREADS];
    memcpy(tmp, members, sizeof(int) * (size_t)k);
    for (int i = 1; i < k; i++) {      /* insertion sort, k zaten küçük */
        int x = tmp[i], j = i - 1;
        while (j >= 0 && tmp[j] > x) {
            tmp[j + 1] = tmp[j];
            j--;
        }
        tmp[j + 1] = x;
    }
    sig->n = k;
    for (int i = 0; i < k; i++) {
        sig->idx[i] = tmp[i];
        sig->epoch[i] = s->snap[tmp[i]].epoch;
    }
}

static int sig_eq(const sig_t_ *a, const sig_t_ *b)
{
    if (a->n != b->n)
        return 0;
    for (int i = 0; i < a->n; i++)
        if (a->idx[i] != b->idx[i] || a->epoch[i] != b->epoch[i])
            return 0;
    return 1;
}

static void analyze_contention(scan_t *s)
{
    for (int b = 0; b < s->nb; b++) {
        int lw = 0, sw = 0, iw = 0;
        char names[3][256] = {"", "", ""};
        for (int i = 0; i < s->n; i++) {
            const entry_t *e = &s->snap[i];
            if (e->res != b)
                continue;
            int kind = -1;
            if (e->state == TS_WAIT_LOCK) { lw++; kind = 0; }
            else if (e->state == TS_WAIT_SLOT) { sw++; kind = 1; }
            else if (e->state == TS_WAIT_ITEM) { iw++; kind = 2; }
            if (kind >= 0) {
                size_t l = strlen(names[kind]);
                snprintf(names[kind] + l, sizeof names[kind] - l, "%s%s", l ? "," : "", wname(i));
            }
        }
        if (lw > g_stats.max_lock_waiters[b]) g_stats.max_lock_waiters[b] = lw;
        if (sw > g_stats.max_slot_waiters[b]) g_stats.max_slot_waiters[b] = sw;
        if (iw > g_stats.max_item_waiters[b]) g_stats.max_item_waiters[b] = iw;
        if (lw >= 2) {
            g_stats.lock_contention[b]++;
            g_stats.contention_samples++;
        }
        int counts[3] = {lw, sw, iw};
        const char *what[3] = {"kilidi", "tamponunda boş yer", "tamponunda öğe"};
        for (int k = 0; k < 3; k++) {
            if (counts[k] >= 2 && s->now - g_last_contention_log[b][k] >= CONTENTION_LOG_NS) {
                g_last_contention_log[b][k] = s->now;
                if (k == 0)
                    log_msg(LOG_INFO, CAT_DEADLOCK, "DEDEKTOR",
                            "Kaynak çekişmesi: %s kilidi %s tarafından tutuluyor, %d iş parçacığı bekliyor (%s)",
                            bname(b), s->holder[b] >= 0 ? wname(s->holder[b]) : "-", lw, names[0]);
                else
                    log_msg(LOG_INFO, CAT_DEADLOCK, "DEDEKTOR",
                            "Kaynak çekişmesi: %s %s için %d iş parçacığı bekliyor (%s)",
                            bname(b), what[k], counts[k], names[k]);
            }
        }
    }

    /* takılı kümedekiler kilitlenme raporunda zaten yazılıyor, onları atla */
    for (int i = 0; i < s->n; i++) {
        const entry_t *e = &s->snap[i];
        if (!is_waiting(e->state) || s->in_s[i])
            continue;
        if (s->now - e->since_ns >= LONG_BLOCK_NS && g_warned_epoch[i] != e->epoch) {
            g_warned_epoch[i] = e->epoch;
            g_stats.long_blocks++;
            char d[400];
            describe(s, i, d, sizeof d);
            log_msg(LOG_WARN, CAT_WAIT, "DEDEKTOR", "Uzun süreli bloke: %s", d);
        }
    }
}

/* cyc: gösterilen döngü, mem: kilitlenmedeki bütün thread'ler (döngüyü içeren
 * bileşen), in_cycle: bu taramada herhangi bir kilitlenmede olanlar. Kilitlenmenin
 * başladığı an (onu kapatan son bekleme) döner. */
static int64_t report_deadlock(scan_t *s, const int *cyc, int clen, const int *mem, int mlen,
                               int via_lock_only, const int *in_cycle)
{
    g_stats.deadlocks++;
    double t = elapsed_s();
    if (g_stats.first_deadlock_s < 0)
        g_stats.first_deadlock_s = t;

    /* gecikme = döngüyü kapatan son beklemeden bu yana geçen süre */
    int64_t formed = 0;
    for (int i = 0; i < mlen; i++)
        if (s->snap[mem[i]].since_ns > formed)
            formed = s->snap[mem[i]].since_ns;
    int64_t latency = s->now - formed;
    g_stats.detect_latency_ns += latency;
    if (latency > g_stats.max_detect_latency_ns)
        g_stats.max_detect_latency_ns = latency;

    char chain[512] = "";
    for (int i = 0; i <= clen; i++) {
        size_t l = strlen(chain);
        snprintf(chain + l, sizeof chain - l, "%s%s", i ? " -> " : "", wname(cyc[i % clen]));
    }

    log_msg(LOG_ALERT, CAT_DEADLOCK, "DEDEKTOR",
            "KİLİTLENME (DEADLOCK) TESPİT EDİLDİ #%llu  (t=%.3f s, tespit gecikmesi %.1f ms)",
            (unsigned long long)g_stats.deadlocks, t, latency / 1e6);
    log_msg(LOG_ALERT, CAT_DEADLOCK, "DEDEKTOR", "Döngüsel bekleme (%s): %s",
            via_lock_only ? "kilit döngüsü" : "tampon bağımlılık döngüsü", chain);
    for (int i = 0; i < mlen; i++) {
        char d[400];
        describe(s, mem[i], d, sizeof d);
        log_msg(LOG_ALERT, CAT_DEADLOCK, "DEDEKTOR", "  %s", d);
    }

    /* diğerleri: döngüde olmayıp bu döngüye bağlı olduğu için bekleyenler.
     * Başka bir döngünün üyeleri burada sayılmıyor, onlar ayrı raporlanıyor. */
    int mine[MAX_THREADS] = {0}, shown[MAX_THREADS] = {0};
    for (int j = 0; j < mlen; j++)
        mine[mem[j]] = shown[mem[j]] = 1;
    char others[1024] = "";
    int n_other = 0;
    for (int i = 0; i < s->n; i++) {
        if (!s->in_s[i] || in_cycle[i] || !reaches(s, i, mine))
            continue;
        shown[i] = 1;
        n_other++;
        const entry_t *e = &s->snap[i];
        size_t l = strlen(others);
        snprintf(others + l, sizeof others - l, "%s%s(%s %s)", l ? ", " : "", wname(i),
                 bname(e->res),
                 e->state == TS_WAIT_LOCK ? "kilidi" : e->state == TS_WAIT_ITEM ? "öğe" : "yer");
    }
    if (n_other)
        log_msg(LOG_ALERT, CAT_DEADLOCK, "DEDEKTOR",
                "Kilitlenme nedeniyle bloke olan diğer iş parçacıkları (%d): %s", n_other, others);

    char edges[1536] = "";
    for (int i = 0; i < s->n; i++) {
        if (!shown[i])
            continue;
        int nb[MAX_THREADS];
        int k = edges_of(s, i, 0, nb);
        for (int j = 0; j < k; j++) {
            size_t l = strlen(edges);
            snprintf(edges + l, sizeof edges - l, "%s%s->%s", l ? " " : "", wname(i), wname(nb[j]));
        }
    }
    log_msg(LOG_ALERT, CAT_DEADLOCK, "DEDEKTOR", "Bekleme grafiği kenarları: %s", edges);

    for (int b = 0; b < s->nb; b++) {
        int w = 0;
        for (int i = 0; i < s->n; i++)
            if (s->snap[i].state == TS_WAIT_LOCK && s->snap[i].res == b)
                w++;
        if (s->holder[b] >= 0 || w)
            log_msg(LOG_ALERT, CAT_DEADLOCK, "DEDEKTOR",
                    "  Kaynak %s kilidi: sahibi %s, bekleyen %d iş parçacığı (çekişme)", bname(b),
                    s->holder[b] >= 0 ? wname(s->holder[b]) : "yok", w);
    }

    if (!g_app->cfg.recovery) {
        log_msg(LOG_ALERT, CAT_DEADLOCK, "DEDEKTOR",
                "Kurtarma kapalı (recovery:off): ilgili iş parçacıkları süre bitene kadar bloke kalacak");
        return formed;
    }

    /* kurban: kilit tutup kilit bekleyenlerden en son beklemeye gireni
     * (en az iş kaybeden o) */
    int victim = -1;
    for (int i = 0; i < mlen; i++) {
        const entry_t *e = &s->snap[mem[i]];
        if (e->state == TS_WAIT_LOCK && e->held) {
            if (victim < 0 || e->since_ns > s->snap[victim].since_ns)
                victim = mem[i];
        }
    }
    /* kilit tutan yoksa bu bir tampon kilitlenmesi: öğelerin hepsi tamponlarda ve geri
     * alma yer açmıyor. Boş yer bekleyen bir aktarıcı elindeki öğeyi atarak yer açar. */
    int drop = 0;
    if (victim < 0) {
        for (int i = 0; i < mlen; i++) {
            const entry_t *e = &s->snap[mem[i]];
            const worker_t *w = &g_app->workers[mem[i]];
            if (e->state == TS_WAIT_SLOT && w->kind == KIND_CONSUMER && w->out_buf >= 0 &&
                (victim < 0 || e->since_ns > s->snap[victim].since_ns))
                victim = mem[i];
        }
        drop = 1;
    }
    if (victim < 0) {
        log_msg(LOG_ALERT, CAT_DEADLOCK, "DEDEKTOR",
                "Kurtarma yapılamadı: kilit bekleyen ya da boş yer bekleyen aktarıcı yok");
        return formed;
    }
    pthread_mutex_lock(&g_reg_mx);
    /* epoch değiştiyse kurban bu arada ilerlemiş, dokunma */
    if (g_reg[victim].epoch == s->snap[victim].epoch)
        g_reg[victim].abort_req = 1;
    pthread_mutex_unlock(&g_reg_mx);
    g_stats.recoveries++;
    if (drop)
        log_msg(LOG_ALERT, CAT_DEADLOCK, "DEDEKTOR",
                "Kurtarma: %s kurban seçildi; yer açmak için elindeki öğeyi atması istendi (öğe kaybı)",
                wname(victim));
    else
        log_msg(LOG_ALERT, CAT_DEADLOCK, "DEDEKTOR",
                "Kurtarma: %s kurban seçildi; tuttuğu kilidi bırakıp işlemini geri alması istendi",
                wname(victim));
    return formed;
}

/* geri alma olduysa bitiş anı o an, dedektörün fark ettiği tarama değil */
static int64_t end_time(int64_t start, int64_t now)
{
    pthread_mutex_lock(&g_reg_mx);
    int64_t aborted_at = g_last_abort_ns;
    pthread_mutex_unlock(&g_reg_mx);
    return (aborted_at > start && aborted_at < now) ? aborted_at : now;
}

/* k. aktif kilitlenmeyi kapat. Hiç aktif kalmadıysa geçen süre toplama eklenir;
 * döngüler çakışırsa aynı süre iki kez sayılmasın diye aralıkların birleşimi alınıyor */
static void end_active(int k, int64_t now, const char *why)
{
    active_t *a = &g_active[k];
    double dur = (end_time(a->start_ns, now) - a->start_ns) / 1e9;
    log_msg(LOG_NOTE, CAT_DEADLOCK, "DEDEKTOR", "Kilitlenme #%llu sona erdi (%s), süre %.1f ms",
            (unsigned long long)a->no, why, dur * 1e3);
    g_active[k] = g_active[--g_n_active];
    if (g_n_active == 0)
        g_stats.deadlocked_s += (end_time(g_dl_start_ns, now) - g_dl_start_ns) / 1e9;
}

static void end_all_active(int64_t now, const char *why)
{
    while (g_n_active)
        end_active(g_n_active - 1, now, why);
}

static int sig_in(const sig_t_ *sig, const sig_t_ *list, int n)
{
    for (int i = 0; i < n; i++)
        if (sig_eq(sig, &list[i]))
            return 1;
    return 0;
}

static void scan(void)
{
    static scan_t s;   /* stack'e koymadık, zaten tek thread kullanıyor */
    s.n = g_n;
    s.nb = g_app->cfg.n_buffers;

    pthread_mutex_lock(&g_reg_mx);
    memcpy(s.snap, g_reg, sizeof(entry_t) * (size_t)s.n);
    memcpy(s.holder, g_holder, sizeof(int) * (size_t)s.nb);
    for (int b = 0; b < s.nb; b++)
        for (int k = 0; k < 2; k++)
            s.takes[b][k] = atomic_load(&g_takes[b][k]);
    pthread_mutex_unlock(&g_reg_mx);
    s.now = now_ns();
    /* Semaforlar defterden sonra okunuyor. Bu arada semaforu geçip defteri henüz
     * güncellememiş bir thread bekliyor görünür. Sayaçlardan bunu yakalıyoruz:
     *   post sayısı + başlangıç - semafor - (defterdeki) alma sayısı
     * = post'u yarım kalan + jetonu alıp henüz yazmayan + defterden sonra alan.
     * Okuma sırası (alma, semafor, post) bu farkı ancak büyütebilir; sıfırdan
     * büyükse o tampondaki bekleyenler ilerleyebilir sayılıyor. */
    for (int b = 0; b < s.nb; b++) {
        sem_getvalue(&g_app->buffers[b].full_slots, &s.full_val[b]);
        sem_getvalue(&g_app->buffers[b].empty_slots, &s.empty_val[b]);
        /* bazı gerçeklemeler bekleyen varken negatif döndürüyor, gerçek değer 0 */
        if (s.full_val[b] < 0) s.full_val[b] = 0;
        if (s.empty_val[b] < 0) s.empty_val[b] = 0;
        int64_t init[2] = {0, g_app->buffers[b].capacity};
        int vals[2] = {s.full_val[b], s.empty_val[b]};
        for (int k = 0; k < 2; k++)
            s.inflight[b][k] = (int64_t)atomic_load(&g_posts[b][k]) + init[k] - vals[k] -
                               (int64_t)s.takes[b][k];
    }

    reduce(&s);

    analyze_contention(&s);

    int any_stuck = 0;
    for (int i = 0; i < s.n; i++)
        any_stuck |= s.in_s[i];
    if (!any_stuck) {
        g_n_prev = 0;
        g_prev_stuck.n = 0;
        end_all_active(s.now, "döngü çözüldü");
        return;
    }

    /* Her kilitlenme, takılı kümenin en az iki thread'li bir güçlü bağlı bileşenidir:
     * üyeleri birbirini karşılıklı bekliyor. Kilit kenarlarında her thread tek bir
     * kilit beklediğinden böyle bir bileşen tek bir döngüdür. Tampon kenarlarında ise
     * aynı grupta birden çok döngü olabilir; onları ayrı saymak aynı kilitlenmeyi
     * birden çok kez saymak olurdu. Gösterim ve kurban için bileşenin içinden bir
     * döngü seçiliyor, önce yalnızca kilit kenarlarıyla. */
    static struct { int len, via_lock, mlen; int m[MAX_THREADS], mem[MAX_THREADS]; } found[MAX_CYCLES];
    static sig_t_ sigs[MAX_CYCLES];
    int comp[MAX_THREADS];
    int ncomp = find_sccs(&s, comp);
    int nf = 0;
    int in_cycle[MAX_THREADS] = {0};
    for (int c = 0; c < ncomp && nf < MAX_CYCLES; c++) {
        int mlen = 0;
        for (int i = 0; i < s.n; i++)
            if (comp[i] == c)
                found[nf].mem[mlen++] = i;
        if (mlen < 2)
            continue;
        for (int i = 0; i < s.n; i++)
            s.skip[i] = (comp[i] != c);
        int via_lock = 1;
        int len = find_cycle(&s, 1, found[nf].m);
        if (!len) {
            via_lock = 0;
            len = find_cycle(&s, 0, found[nf].m);
        }
        if (!len)          /* güçlü bağlı ve 2+ üyeli bileşende olmaz */
            continue;
        found[nf].len = len;
        found[nf].via_lock = via_lock;
        found[nf].mlen = mlen;
        for (int j = 0; j < mlen; j++)
            in_cycle[found[nf].mem[j]] = 1;
        make_sig(&s, found[nf].mem, mlen, &sigs[nf]);
        nf++;
    }
    memset(s.skip, 0, sizeof s.skip);   /* raporda bütün kenarlar görünsün */

    if (nf) {
        g_prev_stuck.n = 0;
        /* raporlanmış ama artık görünmeyen kilitlenme çözülmüş demek */
        for (int k = g_n_active - 1; k >= 0; k--)
            if (!sig_in(&g_active[k].sig, sigs, nf))
                end_active(k, s.now, "döngü çözüldü");
        for (int c = 0; c < nf; c++) {
            int done = 0;
            for (int k = 0; k < g_n_active && !done; k++) {
                active_t *a = &g_active[k];
                if (!sig_eq(&sigs[c], &a->sig))
                    continue;
                done = 1;
                if (s.now - a->last_remind_ns >= REMIND_NS) {
                    a->last_remind_ns = s.now;
                    log_msg(LOG_WARN, CAT_DEADLOCK, "DEDEKTOR",
                            "Kilitlenme #%llu sürüyor (%.1f s): %d iş parçacığı döngüde",
                            (unsigned long long)a->no, (s.now - a->start_ns) / 1e9, found[c].mlen);
                }
            }
            /* yeni döngü: bir önceki taramada da aynen görüldüyse kesinleşir */
            if (done || !sig_in(&sigs[c], g_prev_cycles, g_n_prev))
                continue;
            int64_t formed = report_deadlock(&s, found[c].m, found[c].len, found[c].mem, found[c].mlen,
                                             found[c].via_lock, in_cycle);
            if (g_n_active == 0 || formed < g_dl_start_ns)
                g_dl_start_ns = formed;
            active_t *a = &g_active[g_n_active++];
            a->sig = sigs[c];
            a->no = g_stats.deadlocks;
            a->start_ns = formed;
            a->last_remind_ns = s.now;
        }
        memcpy(g_prev_cycles, sigs, sizeof(sig_t_) * (size_t)nf);
        g_n_prev = nf;
        return;
    }

    /* döngü yok ama takılan var, mesela tamponu besleyen kimse kalmamış */
    g_n_prev = 0;
    end_all_active(s.now, "döngü çözüldü");
    int members[MAX_THREADS], k = 0;
    for (int i = 0; i < s.n; i++)
        if (s.in_s[i])
            members[k++] = i;
    sig_t_ sig;
    make_sig(&s, members, k, &sig);
    int confirmed = sig_eq(&sig, &g_prev_stuck);
    g_prev_stuck = sig;
    if (!confirmed || sig_eq(&sig, &g_reported_stuck))
        return;
    g_reported_stuck = sig;
    g_stats.stuck_no_cycle++;
    log_msg(LOG_WARN, CAT_DEADLOCK, "DEDEKTOR",
            "Kalıcı bloke (döngüsel bekleme YOK, kilitlenme sayılmaz): %d iş parçacığı ilerleyemiyor", k);
    for (int i = 0; i < k; i++) {
        char d[400];
        describe(&s, members[i], d, sizeof d);
        log_msg(LOG_WARN, CAT_DEADLOCK, "DEDEKTOR", "  %s (besleyen/tüketen ilerleyemiyor ya da yok)", d);
    }
}

static void *detector_main(void *arg)
{
    (void)arg;
    int period = g_app->cfg.detect_period_ms;
    log_msg(LOG_NOTE, CAT_DEADLOCK, "DEDEKTOR",
            "Kilitlenme dedektörü başladı (bekleme grafiği analizi, periyot %d ms)", period);
    while (!atomic_load(&g_det_stop)) {
        /* 10 ms'lik parçalarla uyu, yoksa dd_stop bütün periyot boyunca bekliyor */
        for (int waited = 0; waited < period && !atomic_load(&g_det_stop); waited += 10)
            sleep_ms(period - waited < 10 ? period - waited : 10);
        if (atomic_load(&g_det_stop))
            break;
        int64_t t0 = now_ns();
        scan();
        g_stats.scans++;
        g_stats.scan_ns += now_ns() - t0;
    }
    end_all_active(now_ns(), "program sonlandı");
    log_msg(LOG_NOTE, CAT_DEADLOCK, "DEDEKTOR", "Kilitlenme dedektörü durdu (%llu tarama)",
            (unsigned long long)g_stats.scans);
    return NULL;
}

int dd_start(void)
{
    atomic_store(&g_det_stop, 0);
    if (pthread_create(&g_det_thread, NULL, detector_main, NULL) != 0)
        return -1;
    g_det_running = 1;
    return 0;
}

void dd_stop(void)
{
    if (!g_det_running)
        return;
    atomic_store(&g_det_stop, 1);
    pthread_join(g_det_thread, NULL);
    g_det_running = 0;
}

void dd_get_stats(dd_stats_t *out)
{
    *out = g_stats;
}

void dd_destroy(void)
{
}
