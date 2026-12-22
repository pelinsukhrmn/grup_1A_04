/*
 * deadlock_detector.c - deadlock tespiti
 *
 * Her thread ne yaptığını (hangi kilidi tutuyor, neyi bekliyor) deftere yazıyor.
 * Dedektör thread'i detect ms'de bir defterin kopyasını alıp kim kimi bekliyor diye
 * bakıyor, grafik kısmı wait_graph.c'de. Aynı grup üst üste iki taramada hiç
 * değişmeden (epoch aynı) duruyorsa deadlock diyoruz. recovery açıksa birini
 * kurban seçip geri aldırıyoruz.
 */
#include "deadlock_detector.h"
#include "wait_graph.h"
#include "logger.h"
#include "common/context.h"
#include "common/utils.h"

#include <pthread.h>
#include <stdatomic.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#define LONG_BLOCK_NS     1000000000LL   /* 1 s'den uzun bekleyen için uyarı ver */
#define REMIND_NS         5000000000LL   /* deadlock sürüyorsa 5 s'de bir hatırlat */
#define CONTENTION_LOG_NS 1000000000LL   /* çekişme logu saniyede en fazla 1 kere */

/* bir deadlock'ta en az 2 thread olur, o yüzden en fazla yarısı kadar grup çıkar */
#define MAX_CYCLES (MAX_THREADS / 2)

/* grubu tanımak için: üyeler ve o anki epoch'ları */
typedef struct {
    int      count;
    int      idx[MAX_THREADS];
    uint64_t epoch[MAX_THREADS];
} group_sig_t;

/* raporladığımız ve hâlâ süren deadlock */
typedef struct {
    group_sig_t sig;
    uint64_t    no;             /* kaçıncı kilitlenme */
    int64_t     start_ns;       /* son thread'in beklemeye başladığı an */
    int64_t     last_remind_ns;
} active_t;

/* taramada bulunan, birbirini bekleyen thread grubu */
typedef struct {
    int cycle_len;
    int via_lock_only;
    int member_count;
    int cycle[MAX_THREADS];     /* ekrana yazdığımız döngü */
    int members[MAX_THREADS];   /* gruptaki herkes */
} detected_group_t;

/* defter, g_reg_mx ile korunuyor */
static app_t          *g_app = NULL;
static int             g_n_threads = 0;
static wg_entry_t      g_reg[MAX_THREADS];
static int             g_holder[MAX_BUFFERS];
static pthread_mutex_t g_reg_mx = PTHREAD_MUTEX_INITIALIZER;
/* kurbanın geri aldığı an, kilitli süreyi hesaplarken lazım */
static int64_t         g_last_abort_ns = 0;

/* semaforlar kaç kere post edildi, kaç kere alındı.
 * posts sem_post'tan önce, takes aldıktan sonra artıyor */
static atomic_ullong g_posts[MAX_BUFFERS][2];
static atomic_ullong g_takes[MAX_BUFFERS][2];

/* dedektörün kendi değişkenleri */
static pthread_t  g_det_thread;
static atomic_int g_det_stop;
static int        g_det_running = 0;

/* sadece dedektör yazıyor, main join'den sonra okuyor */
static dd_stats_t  g_stats;
static group_sig_t g_prev_cycles[MAX_CYCLES];   /* önceki taramada gördüklerimiz */
static int         g_n_prev = 0;
static active_t    g_active[MAX_CYCLES];        /* şu an süren deadlock'lar */
static int         g_n_active = 0;
static int64_t     g_dl_start_ns = 0;           /* kilitli sürenin başladığı an */
static group_sig_t g_prev_stuck;
static group_sig_t g_reported_stuck;
static uint64_t    g_warned_epoch[MAX_THREADS];
static int64_t     g_last_contention_log[MAX_BUFFERS][3];

/* durumun loglardaki adı */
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

/* numaradan ada çevirmek için */
static const char *wname(int i) { return g_app->workers[i].id; }
static const char *bname(int b) { return g_app->buffers[b].name; }

/* ---- defter: bunları worker'lar çağırıyor ---- */

/* her şeyi sıfırla */
int dd_init(app_t *app)
{
    g_app = app;
    g_n_threads = app->n_workers;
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
    for (int i = 0; i < g_n_threads; i++) {
        g_reg[i].state = TS_NEW;
        g_reg[i].res = -1;
        g_reg[i].since_ns = now_ns();
    }
    atomic_store(&g_det_stop, 0);
    return 0;
}

/* şu an ne yapıyorum, neyi bekliyorum */
void dd_set_state(int tid, thread_state_t st, int res)
{
    pthread_mutex_lock(&g_reg_mx);
    wg_entry_t *e = &g_reg[tid];
    e->state = st;
    e->res = res;
    e->epoch++;
    e->since_ns = now_ns();
    pthread_mutex_unlock(&g_reg_mx);
}

/* kilidi aldım */
void dd_lock_acquired(int tid, int buf)
{
    pthread_mutex_lock(&g_reg_mx);
    wg_entry_t *e = &g_reg[tid];
    e->held |= (1u << buf);
    e->state = TS_RUNNING;
    e->res = -1;
    e->epoch++;
    e->since_ns = now_ns();
    /* kilidi aldıysak kurban olmaya gerek kalmadı */
    e->abort_req = 0;
    g_holder[buf] = tid;
    pthread_mutex_unlock(&g_reg_mx);
}

/* kilidi bırakıyorum, unlock'tan hemen önce çağrılmalı */
void dd_lock_released(int tid, int buf)
{
    pthread_mutex_lock(&g_reg_mx);
    wg_entry_t *e = &g_reg[tid];
    e->held &= ~(1u << buf);
    e->epoch++;
    if (g_holder[buf] == tid)
        g_holder[buf] = -1;
    pthread_mutex_unlock(&g_reg_mx);
}

/* kilit kimde? kimsede değilse -1 */
int dd_lock_holder(int buf)
{
    pthread_mutex_lock(&g_reg_mx);
    int h = g_holder[buf];
    pthread_mutex_unlock(&g_reg_mx);
    return h;
}

/* kurban seçildim mi? cevabı okuyunca bayrağı da siliyor */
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

/* sem_post'tan hemen önce */
void dd_sem_posting(int buf, int sem)
{
    atomic_fetch_add(&g_posts[buf][sem], 1);
}

/* beklemeden geçtiysek */
void dd_sem_taken(int buf, int sem)
{
    atomic_fetch_add(&g_takes[buf][sem], 1);
}

/* bekleme bitti. sayacı ve durumu aynı kilit içinde yazıyoruz ki dedektör arada görmesin */
void dd_wait_done(int tid, int buf, int sem, int got)
{
    pthread_mutex_lock(&g_reg_mx);
    if (got)
        atomic_fetch_add(&g_takes[buf][sem], 1);
    wg_entry_t *e = &g_reg[tid];
    e->abort_req = 0;
    e->state = TS_RUNNING;
    e->res = -1;
    e->epoch++;
    e->since_ns = now_ns();
    pthread_mutex_unlock(&g_reg_mx);
}

/* ---- grup karşılaştırma, çekişme, uzun bekleme ---- */

/* logdaki "C1: A kilidini TUTUYOR, B kilidini BEKLİYOR" satırını hazırlar */
static void describe_thread(const wg_graph_t *s, int t, char *out, size_t len)
{
    const wg_entry_t *e = &s->snap[t];
    char held[128] = "";
    for (int b = 0; b < s->n_buffers; b++) {
        if (e->held & (1u << b)) {
            size_t l = strlen(held);
            snprintf(held + l, sizeof held - l, "%s%s", l ? "," : "", bname(b));
        }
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

/* üyeleri sıralıyoruz ki iki taramayı karşılaştırabilelim */
static void make_sig(const wg_graph_t *s, const int *members, int count, group_sig_t *sig)
{
    int sorted[MAX_THREADS];
    memcpy(sorted, members, sizeof(int) * (size_t)count);
    for (int i = 1; i < count; i++) {
        int x = sorted[i], j = i - 1;
        while (j >= 0 && sorted[j] > x) {
            sorted[j + 1] = sorted[j];
            j--;
        }
        sorted[j + 1] = x;
    }
    sig->count = count;
    for (int i = 0; i < count; i++) {
        sig->idx[i] = sorted[i];
        sig->epoch[i] = s->snap[sorted[i]].epoch;
    }
}

/* üyeler ve epoch'lar aynı mı? */
static int sig_eq(const group_sig_t *a, const group_sig_t *b)
{
    if (a->count != b->count)
        return 0;
    for (int i = 0; i < a->count; i++)
        if (a->idx[i] != b->idx[i] || a->epoch[i] != b->epoch[i])
            return 0;
    return 1;
}

static int sig_in_list(const group_sig_t *sig, const group_sig_t *list, int n)
{
    for (int i = 0; i < n; i++)
        if (sig_eq(sig, &list[i]))
            return 1;
    return 0;
}

/* her tamponda kaç kişi bekliyor sayar, 2 ve üstüyse çekişme diye loglar */
static void analyze_contention(const wg_graph_t *s)
{
    for (int b = 0; b < s->n_buffers; b++) {
        int lock_waiters = 0, slot_waiters = 0, item_waiters = 0;
        char names[3][256] = {"", "", ""};

        for (int i = 0; i < s->n_threads; i++) {
            const wg_entry_t *e = &s->snap[i];
            if (e->res != b)
                continue;
            int kind = -1;
            if (e->state == TS_WAIT_LOCK)      { lock_waiters++; kind = 0; }
            else if (e->state == TS_WAIT_SLOT) { slot_waiters++; kind = 1; }
            else if (e->state == TS_WAIT_ITEM) { item_waiters++; kind = 2; }
            if (kind >= 0) {
                size_t l = strlen(names[kind]);
                snprintf(names[kind] + l, sizeof names[kind] - l, "%s%s", l ? "," : "", wname(i));
            }
        }

        if (lock_waiters > g_stats.max_lock_waiters[b]) g_stats.max_lock_waiters[b] = lock_waiters;
        if (slot_waiters > g_stats.max_slot_waiters[b]) g_stats.max_slot_waiters[b] = slot_waiters;
        if (item_waiters > g_stats.max_item_waiters[b]) g_stats.max_item_waiters[b] = item_waiters;
        if (lock_waiters >= 2) {
            g_stats.lock_contention[b]++;
            g_stats.contention_samples++;
        }

        int counts[3] = {lock_waiters, slot_waiters, item_waiters};
        const char *what[3] = {"kilidi", "tamponunda boş yer", "tamponunda öğe"};
        for (int k = 0; k < 3; k++) {
            if (counts[k] >= 2 && s->now - g_last_contention_log[b][k] >= CONTENTION_LOG_NS) {
                g_last_contention_log[b][k] = s->now;
                if (k == 0)
                    log_msg(LOG_INFO, CAT_DEADLOCK, "DEDEKTOR",
                            "Kaynak çekişmesi: %s kilidi %s tarafından tutuluyor, %d iş parçacığı bekliyor (%s)",
                            bname(b), s->holder[b] >= 0 ? wname(s->holder[b]) : "-", lock_waiters, names[0]);
                else
                    log_msg(LOG_INFO, CAT_DEADLOCK, "DEDEKTOR",
                            "Kaynak çekişmesi: %s %s için %d iş parçacığı bekliyor (%s)",
                            bname(b), what[k], counts[k], names[k]);
            }
        }
    }

    /* deadlock'ta değil ama 1 s'den uzun bekliyor, muhtemelen açlık */
    for (int i = 0; i < s->n_threads; i++) {
        const wg_entry_t *e = &s->snap[i];
        if (!wg_is_waiting(e->state) || s->is_stuck[i])
            continue;
        if (s->now - e->since_ns >= LONG_BLOCK_NS && g_warned_epoch[i] != e->epoch) {
            g_warned_epoch[i] = e->epoch;
            g_stats.long_blocks++;
            char desc[400];
            describe_thread(s, i, desc, sizeof desc);
            log_msg(LOG_WARN, CAT_WAIT, "DEDEKTOR", "Uzun süreli bloke: %s", desc);
        }
    }
}

/* ---- raporlama ve kurtarma ---- */

/* recovery açıksa gruptan bir kurban seçer */
static void trigger_recovery(const wg_graph_t *s, const int *members, int member_count)
{
    if (!g_app->cfg.recovery) {
        log_msg(LOG_ALERT, CAT_DEADLOCK, "DEDEKTOR",
                "Kurtarma kapalı (recovery:off): ilgili iş parçacıkları süre bitene kadar bloke kalacak");
        return;
    }

    /* kilit tutup başka kilit bekleyenlerden en son bekleyeni seç,
     * en az iş kaybeden o oluyor */
    int victim = -1;
    for (int i = 0; i < member_count; i++) {
        const wg_entry_t *e = &s->snap[members[i]];
        if (e->state == TS_WAIT_LOCK && e->held) {
            if (victim < 0 || e->since_ns > s->snap[victim].since_ns)
                victim = members[i];
        }
    }

    /* kilit tutan yoksa sorun tamponların dolu olması. geri almak yer açmıyor,
     * o yüzden boş yer bekleyen birine öğesini attırıyoruz */
    int drop_item = 0;
    if (victim < 0) {
        for (int i = 0; i < member_count; i++) {
            const wg_entry_t *e = &s->snap[members[i]];
            const worker_t *w = &g_app->workers[members[i]];
            if (e->state == TS_WAIT_SLOT && w->kind == KIND_CONSUMER && w->out_buf >= 0 &&
                (victim < 0 || e->since_ns > s->snap[victim].since_ns))
                victim = members[i];
        }
        drop_item = 1;
    }

    if (victim < 0) {
        log_msg(LOG_ALERT, CAT_DEADLOCK, "DEDEKTOR",
                "Kurtarma yapılamadı: kilit bekleyen ya da boş yer bekleyen aktarıcı yok");
        return;
    }

    pthread_mutex_lock(&g_reg_mx);
    /* bu arada kendi kurtulduysa dokunma */
    if (g_reg[victim].epoch == s->snap[victim].epoch)
        g_reg[victim].abort_req = 1;
    pthread_mutex_unlock(&g_reg_mx);

    g_stats.recoveries++;
    if (drop_item)
        log_msg(LOG_ALERT, CAT_DEADLOCK, "DEDEKTOR",
                "Kurtarma: %s kurban seçildi; yer açmak için elindeki öğeyi atması istendi (öğe kaybı)",
                wname(victim));
    else
        log_msg(LOG_ALERT, CAT_DEADLOCK, "DEDEKTOR",
                "Kurtarma: %s kurban seçildi; tuttuğu kilidi bırakıp işlemini geri alması istendi",
                wname(victim));
}

/* deadlock'u loglar, gerekirse kurtarmayı başlatır.
 * deadlock'un oluştuğu anı döner */
static int64_t report_deadlock(const wg_graph_t *s, const detected_group_t *g, const int *in_any_group)
{
    g_stats.deadlocks++;
    double t = elapsed_s();
    if (g_stats.first_deadlock_s < 0)
        g_stats.first_deadlock_s = t;

    /* en son kim beklemeye başladıysa deadlock o an oluştu */
    int64_t formed = 0;
    for (int i = 0; i < g->member_count; i++)
        if (s->snap[g->members[i]].since_ns > formed)
            formed = s->snap[g->members[i]].since_ns;

    int64_t latency = s->now - formed;
    g_stats.detect_latency_ns += latency;
    if (latency > g_stats.max_detect_latency_ns)
        g_stats.max_detect_latency_ns = latency;

    char chain[512] = "";
    for (int i = 0; i <= g->cycle_len; i++) {
        size_t l = strlen(chain);
        snprintf(chain + l, sizeof chain - l, "%s%s", i ? " -> " : "",
                 wname(g->cycle[i % g->cycle_len]));
    }

    log_msg(LOG_ALERT, CAT_DEADLOCK, "DEDEKTOR",
            "KİLİTLENME (DEADLOCK) TESPİT EDİLDİ #%llu  (t=%.3f s, tespit gecikmesi %.1f ms)",
            (unsigned long long)g_stats.deadlocks, t, latency / 1e6);
    log_msg(LOG_ALERT, CAT_DEADLOCK, "DEDEKTOR", "Döngüsel bekleme (%s): %s",
            g->via_lock_only ? "kilit döngüsü" : "tampon bağımlılık döngüsü", chain);

    for (int i = 0; i < g->member_count; i++) {
        char desc[400];
        describe_thread(s, g->members[i], desc, sizeof desc);
        log_msg(LOG_ALERT, CAT_DEADLOCK, "DEDEKTOR", "  %s", desc);
    }

    /* döngüde değil ama bu yüzden bekleyenler */
    int mine[MAX_THREADS] = {0}, shown[MAX_THREADS] = {0};
    for (int j = 0; j < g->member_count; j++)
        mine[g->members[j]] = shown[g->members[j]] = 1;

    char others[1024] = "";
    int n_other = 0;
    for (int i = 0; i < s->n_threads; i++) {
        if (!s->is_stuck[i] || in_any_group[i] || !wg_reaches(s, i, mine))
            continue;
        shown[i] = 1;
        n_other++;
        const wg_entry_t *e = &s->snap[i];
        size_t l = strlen(others);
        snprintf(others + l, sizeof others - l, "%s%s(%s %s)", l ? ", " : "", wname(i),
                 bname(e->res),
                 e->state == TS_WAIT_LOCK ? "kilidi" : e->state == TS_WAIT_ITEM ? "öğe" : "yer");
    }
    if (n_other)
        log_msg(LOG_ALERT, CAT_DEADLOCK, "DEDEKTOR",
                "Kilitlenme nedeniyle bloke olan diğer iş parçacıkları (%d): %s", n_other, others);

    /* grafiğin kenarları: P1->C1 gibi */
    char edges[1536] = "";
    for (int i = 0; i < s->n_threads; i++) {
        if (!shown[i])
            continue;
        int neighbors[MAX_THREADS];
        int k = wg_edges_of(s, i, 0, neighbors);
        for (int j = 0; j < k; j++) {
            size_t l = strlen(edges);
            snprintf(edges + l, sizeof edges - l, "%s%s->%s", l ? " " : "", wname(i), wname(neighbors[j]));
        }
    }
    log_msg(LOG_ALERT, CAT_DEADLOCK, "DEDEKTOR", "Bekleme grafiği kenarları: %s", edges);

    /* kilitler kimde, kaç kişi bekliyor */
    for (int b = 0; b < s->n_buffers; b++) {
        int waiters = 0;
        for (int i = 0; i < s->n_threads; i++)
            if (s->snap[i].state == TS_WAIT_LOCK && s->snap[i].res == b)
                waiters++;
        if (s->holder[b] >= 0 || waiters)
            log_msg(LOG_ALERT, CAT_DEADLOCK, "DEDEKTOR",
                    "  Kaynak %s kilidi: sahibi %s, bekleyen %d iş parçacığı (çekişme)", bname(b),
                    s->holder[b] >= 0 ? wname(s->holder[b]) : "yok", waiters);
    }

    trigger_recovery(s, g->members, g->member_count);
    return formed;
}

/* kurban geri aldıysa deadlock o an bitti sayıyoruz */
static int64_t resolve_end_time(int64_t start, int64_t now)
{
    pthread_mutex_lock(&g_reg_mx);
    int64_t aborted_at = g_last_abort_ns;
    pthread_mutex_unlock(&g_reg_mx);
    return (aborted_at > start && aborted_at < now) ? aborted_at : now;
}

/* k. deadlock bitti. başka süren yoksa kilitli süreyi toplama ekle */
static void end_active(int k, int64_t now, const char *why)
{
    active_t *a = &g_active[k];
    double dur = (resolve_end_time(a->start_ns, now) - a->start_ns) / 1e9;
    log_msg(LOG_NOTE, CAT_DEADLOCK, "DEDEKTOR", "Kilitlenme #%llu sona erdi (%s), süre %.1f ms",
            (unsigned long long)a->no, why, dur * 1e3);
    g_active[k] = g_active[--g_n_active];
    if (g_n_active == 0)
        g_stats.deadlocked_s += (resolve_end_time(g_dl_start_ns, now) - g_dl_start_ns) / 1e9;
}

static void end_all_active(int64_t now, const char *why)
{
    while (g_n_active)
        end_active(g_n_active - 1, now, why);
}

/* ---- tarama ---- */

/* defterin kopyasını al, semaforların değerini oku */
static void take_snapshot(wg_graph_t *s)
{
    s->n_threads = g_n_threads;
    s->n_buffers = g_app->cfg.n_buffers;
    for (int i = 0; i < s->n_threads; i++) {
        s->in_buf[i] = g_app->workers[i].in_buf;
        s->out_buf[i] = g_app->workers[i].out_buf;
    }

    pthread_mutex_lock(&g_reg_mx);
    memcpy(s->snap, g_reg, sizeof(wg_entry_t) * (size_t)s->n_threads);
    memcpy(s->holder, g_holder, sizeof(int) * (size_t)s->n_buffers);
    for (int b = 0; b < s->n_buffers; b++)
        for (int k = 0; k < 2; k++)
            s->takes[b][k] = atomic_load(&g_takes[b][k]);
    pthread_mutex_unlock(&g_reg_mx);
    s->now = now_ns();

    /* semaforları defter kilidinin dışında okuyoruz. bu arada bir thread semaforu
     * geçmiş ama deftere yazmamış olabilir, o zaman boşuna deadlock deriz.
     *   inflight = posts + başlangıç - semafor değeri - takes
     * 0'dan büyükse o tamponda bekleyenleri takılmış saymıyoruz */
    for (int b = 0; b < s->n_buffers; b++) {
        sem_getvalue(&g_app->buffers[b].full_slots, &s->full_val[b]);
        sem_getvalue(&g_app->buffers[b].empty_slots, &s->empty_val[b]);
        if (s->full_val[b] < 0) s->full_val[b] = 0;
        if (s->empty_val[b] < 0) s->empty_val[b] = 0;

        int64_t init[2] = {0, g_app->buffers[b].capacity};
        int vals[2] = {s->full_val[b], s->empty_val[b]};
        for (int k = 0; k < 2; k++)
            s->inflight[b][k] = (int64_t)atomic_load(&g_posts[b][k]) + init[k] - vals[k] -
                                (int64_t)s->takes[b][k];
    }
}

/* birbirini bekleyen 2+ kişilik grupları toplar */
static int collect_deadlock_groups(wg_graph_t *s, detected_group_t *groups,
                                   group_sig_t *sigs, int *in_any_group)
{
    int comp[MAX_THREADS];
    int n_comp = wg_find_sccs(s, comp);
    int n_found = 0;
    memset(in_any_group, 0, sizeof(int) * MAX_THREADS);

    for (int c = 0; c < n_comp && n_found < MAX_CYCLES; c++) {
        int mcount = 0;
        for (int i = 0; i < s->n_threads; i++)
            if (comp[i] == c)
                groups[n_found].members[mcount++] = i;
        if (mcount < 2)
            continue;

        /* sadece bu grubun içinde döngü ara, önce kilitlere bak */
        for (int i = 0; i < s->n_threads; i++)
            s->skip[i] = (comp[i] != c);

        int via_lock = 1;
        int clen = wg_find_cycle(s, 1, groups[n_found].cycle);
        if (!clen) {
            via_lock = 0;
            clen = wg_find_cycle(s, 0, groups[n_found].cycle);
        }
        if (!clen)
            continue;

        groups[n_found].cycle_len = clen;
        groups[n_found].via_lock_only = via_lock;
        groups[n_found].member_count = mcount;
        for (int j = 0; j < mcount; j++)
            in_any_group[groups[n_found].members[j]] = 1;
        make_sig(s, groups[n_found].members, mcount, &sigs[n_found]);
        n_found++;
    }

    memset(s->skip, 0, sizeof s->skip); /* loga bütün kenarlar yazılsın */
    return n_found;
}

/* bulunanları öncekilerle karşılaştır, yeni olanı raporla */
static void handle_detected_groups(const wg_graph_t *s, const detected_group_t *groups,
                                   const group_sig_t *sigs, int n_groups, const int *in_any_group)
{
    g_prev_stuck.count = 0;

    /* artık görünmeyenler çözülmüş demek */
    for (int k = g_n_active - 1; k >= 0; k--)
        if (!sig_in_list(&g_active[k].sig, sigs, n_groups))
            end_active(k, s->now, "döngü çözüldü");

    for (int c = 0; c < n_groups; c++) {
        int already_active = 0;
        for (int k = 0; k < g_n_active && !already_active; k++) {
            active_t *a = &g_active[k];
            if (!sig_eq(&sigs[c], &a->sig))
                continue;
            already_active = 1;
            if (s->now - a->last_remind_ns >= REMIND_NS) {
                a->last_remind_ns = s->now;
                log_msg(LOG_WARN, CAT_DEADLOCK, "DEDEKTOR",
                        "Kilitlenme #%llu sürüyor (%.1f s): %d iş parçacığı döngüde",
                        (unsigned long long)a->no, (s->now - a->start_ns) / 1e9,
                        groups[c].member_count);
            }
        }

        /* önceki taramada da aynısı varsa gerçekten deadlock */
        if (already_active || !sig_in_list(&sigs[c], g_prev_cycles, g_n_prev))
            continue;

        int64_t formed = report_deadlock(s, &groups[c], in_any_group);
        if (g_n_active == 0 || formed < g_dl_start_ns)
            g_dl_start_ns = formed;

        active_t *a = &g_active[g_n_active++];
        a->sig = sigs[c];
        a->no = g_stats.deadlocks;
        a->start_ns = formed;
        a->last_remind_ns = s->now;
    }

    memcpy(g_prev_cycles, sigs, sizeof(group_sig_t) * (size_t)n_groups);
    g_n_prev = n_groups;
}

/* takılmış ama döngü yok, örn. tampona üreten kimse yok. deadlock saymıyoruz */
static void handle_stuck_without_cycle(const wg_graph_t *s)
{
    g_n_prev = 0;
    end_all_active(s->now, "döngü çözüldü");

    int members[MAX_THREADS], count = 0;
    for (int i = 0; i < s->n_threads; i++)
        if (s->is_stuck[i])
            members[count++] = i;

    group_sig_t sig;
    make_sig(s, members, count, &sig);
    int confirmed = sig_eq(&sig, &g_prev_stuck);
    g_prev_stuck = sig;
    if (!confirmed || sig_eq(&sig, &g_reported_stuck))
        return;

    g_reported_stuck = sig;
    g_stats.stuck_no_cycle++;
    log_msg(LOG_WARN, CAT_DEADLOCK, "DEDEKTOR",
            "Kalıcı bloke (döngüsel bekleme YOK, kilitlenme sayılmaz): %d iş parçacığı ilerleyemiyor",
            count);
    for (int i = 0; i < count; i++) {
        char desc[400];
        describe_thread(s, members[i], desc, sizeof desc);
        log_msg(LOG_WARN, CAT_DEADLOCK, "DEDEKTOR", "  %s (besleyen/tüketen ilerleyemiyor ya da yok)",
                desc);
    }
}

/* tek tarama */
static void scan(void)
{
    /* bunlar büyük, stack'te durmasın diye static */
    static wg_graph_t s;
    static detected_group_t groups[MAX_CYCLES];
    static group_sig_t sigs[MAX_CYCLES];

    take_snapshot(&s);
    wg_reduce(&s);
    analyze_contention(&s);

    int any_stuck = 0;
    for (int i = 0; i < s.n_threads; i++)
        any_stuck |= s.is_stuck[i];

    if (!any_stuck) {
        g_n_prev = 0;
        g_prev_stuck.count = 0;
        end_all_active(s.now, "döngü çözüldü");
        return;
    }

    int in_any_group[MAX_THREADS];
    int n_groups = collect_deadlock_groups(&s, groups, sigs, in_any_group);
    if (n_groups > 0)
        handle_detected_groups(&s, groups, sigs, n_groups, in_any_group);
    else
        handle_stuck_without_cycle(&s);
}

/* dedektör thread'i */
static void *detector_main(void *arg)
{
    (void)arg;
    int period = g_app->cfg.detect_period_ms;
    log_msg(LOG_NOTE, CAT_DEADLOCK, "DEDEKTOR",
            "Kilitlenme dedektörü başladı (bekleme grafiği analizi, periyot %d ms)", period);

    while (!atomic_load(&g_det_stop)) {
        /* 10'ar ms uyuyoruz, yoksa dururken bütün periyodu beklemek gerekiyor */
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

/* dedektörü başlat */
int dd_start(void)
{
    atomic_store(&g_det_stop, 0);
    if (pthread_create(&g_det_thread, NULL, detector_main, NULL) != 0)
        return -1;
    g_det_running = 1;
    return 0;
}

/* dedektörü durdur ve bitmesini bekle */
void dd_stop(void)
{
    if (!g_det_running)
        return;
    atomic_store(&g_det_stop, 1);
    pthread_join(g_det_thread, NULL);
    g_det_running = 0;
}

/* dd_stop'tan sonra çağırın */
void dd_get_stats(dd_stats_t *out)
{
    *out = g_stats;
}

/* şu an temizlenecek bir şey yok */
void dd_destroy(void)
{
}
