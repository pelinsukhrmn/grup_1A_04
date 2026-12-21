/*
 * deadlock_detector.c - Kilitlenme tespit modülü gerçekleştirimi
 *
 * ALGORİTMA (her taramada):
 *
 *  1) ANLIK GÖRÜNTÜ: registry kilidi altında tüm iş parçacıklarının durumu
 *     (ne yapıyor, hangi kaynağı bekliyor, hangi kilitleri tutuyor, epoch)
 *     kopyalanır. Kilit hemen bırakılır; analiz kopya üzerinde yapılır, böylece
 *     dedektör çalışan iş parçacıklarını yavaşlatmaz. Tampon semaforlarının
 *     değerleri sem_getvalue ile (kilitsiz) okunur.
 *
 *  2) GRAF İNDİRGEME (ilerleyebilirlik analizi):
 *       - Beklemeyen (çalışan / uyuyan) iş parçacığı ilerleyebilir.
 *       - Kilit bekleyen T: kilit boşsa ya da sahibi ilerleyebiliyorsa ilerler.
 *       - Öğe bekleyen T: semafor > 0 ise ya da tamponu besleyenlerden
 *         EN AZ BİRİ ilerleyebiliyorsa ilerler.
 *       - Boş yer bekleyen T: semafor > 0 ise ya da tamponu tüketenlerden
 *         en az biri ilerleyebiliyorsa ilerler.
 *     Değişiklik kalmayana kadar tekrarlanır (sabit nokta). İşaretlenmemiş
 *     bekleyen iş parçacıkları "takılı" kümeyi (S) oluşturur.
 *
 *  3) DÖNGÜ ARAMA: S üzerinde bekleme grafiğinde (wait-for graph) DFS ile
 *     döngü aranır. Önce yalnızca kilit kenarlarıyla (klasik döngüsel
 *     bekleme), bulunamazsa tampon (VEYA) kenarlarıyla birlikte.
 *       - Döngü varsa: KİLİTLENME.
 *       - Döngü yoksa ama S boş değilse: döngüsüz kalıcı bloke (ör. tamponu
 *         besleyen hiç kimse yok). Bu kilitlenme sayılmaz, uyarı verilir.
 *
 *  4) DOĞRULAMA: Döngü üyeleri ve epoch değerleri ardışık iki taramada
 *     aynıysa kilitlenme doğrulanmış kabul edilir. Epoch, iş parçacığının
 *     her durum değişikliğinde artar; aynı kalması iş parçacığının o arada
 *     hiç ilerlemediğini kanıtlar. Bu, anlık görüntünün tutarsız bir ana
 *     denk gelmesinden doğan yanlış alarmları engeller.
 *
 * Dedektör hiçbir tampon kilidini ALMAZ; yalnızca registry kilidini kısa
 * süre tutar. Bu yüzden kendisi asla bir kilitlenmeye katılamaz.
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

#define LONG_BLOCK_NS   1000000000LL   /* 1 s: uzun süreli bloke uyarı eşiği */
#define REMIND_NS       5000000000LL   /* 5 s: süren kilitlenme hatırlatması */
#define CONTENTION_LOG_NS 1000000000LL /* çekişme logu en fazla saniyede bir */

/* Registry'deki bir iş parçacığı kaydı */
typedef struct {
    thread_state_t state;
    int res;            /* beklenen tampon numarası (-1: yok) */
    uint32_t held;      /* tutulan tampon kilitleri (bit maskesi) */
    uint64_t epoch;     /* her durum değişikliğinde artar */
    int64_t since_ns;   /* mevcut duruma geçiş anı */
    int abort_req;      /* dedektörün kurtarma isteği */
} entry_t;

static app_t *g_app = NULL;
static int g_n = 0;
static entry_t g_reg[MAX_THREADS];
static int g_holder[MAX_BUFFERS];          /* kilit sahibi (hızlı erişim) */
static pthread_mutex_t g_reg_mx = PTHREAD_MUTEX_INITIALIZER;
/* Son kurtarma (kurbanın işlemini geri aldığı) anı: kilitlenmenin ne zaman
 * gerçekten çözüldüğünü bilmek için (registry kilidi ile korunur). */
static int64_t g_last_abort_ns = 0;

static pthread_t g_det_thread;
static atomic_int g_det_stop;
static int g_det_running = 0;

/* Aşağıdakiler yalnızca dedektör iş parçacığı tarafından yazılır;
 * ana iş parçacığı onları dd_stop (join) sonrasında okur. */
static dd_stats_t g_stats;

typedef struct {
    int n;
    int idx[MAX_THREADS];
    uint64_t epoch[MAX_THREADS];
} sig_t_;

static sig_t_ g_prev_cycle, g_reported_cycle;     /* kilitlenme döngüsü imzaları */
static sig_t_ g_prev_stuck, g_reported_stuck;     /* döngüsüz takılı küme imzaları */
static int g_dl_active = 0;
static int64_t g_dl_start_ns = 0;
static int64_t g_dl_last_remind_ns = 0;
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

/* ================================================================== */
/* REGISTRY (iş parçacıklarının çağırdığı kısım)                       */
/* ================================================================== */

int dd_init(app_t *app)
{
    g_app = app;
    g_n = app->n_workers;
    memset(g_reg, 0, sizeof g_reg);
    memset(&g_stats, 0, sizeof g_stats);
    g_stats.first_deadlock_s = -1.0;
    for (int b = 0; b < MAX_BUFFERS; b++)
        g_holder[b] = -1;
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
    /* Kilidi normal yoldan aldıysak bekleyen bir kurtarma isteği artık geçersizdir */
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

/* ================================================================== */
/* ANALİZ                                                              */
/* ================================================================== */

/* Bir taramanın çalışma verisi */
typedef struct {
    int n, nb;
    entry_t snap[MAX_THREADS];
    int holder[MAX_BUFFERS];
    int full_val[MAX_BUFFERS];   /* full_slots semafor değeri (öğe sayısı) */
    int empty_val[MAX_BUFFERS];  /* empty_slots semafor değeri (boş yer)  */
    int prog[MAX_THREADS];       /* 1: ilerleyebilir */
    int in_s[MAX_THREADS];       /* 1: takılı kümede */
    int64_t now;
} scan_t;

static const char *wname(int i) { return g_app->workers[i].id; }
static const char *bname(int b) { return g_app->buffers[b].name; }

/* T iş parçacığının bekleme grafiğindeki komşuları (yalnızca S içindekiler).
 * lock_only=1 ise yalnızca kilit kenarları. Komşu sayısını döndürür. */
static int edges_of(const scan_t *s, int t, int lock_only, int *out)
{
    int k = 0;
    const entry_t *e = &s->snap[t];
    if (e->state == TS_WAIT_LOCK) {
        int h = s->holder[e->res];
        if (h >= 0 && h != t && s->in_s[h])
            out[k++] = h;
    } else if (!lock_only && e->state == TS_WAIT_ITEM) {
        /* Öğe bekleyen, tamponu besleyen herkese bağımlıdır */
        for (int j = 0; j < s->n; j++)
            if (j != t && s->in_s[j] && g_app->workers[j].out_buf == e->res)
                out[k++] = j;
    } else if (!lock_only && e->state == TS_WAIT_SLOT) {
        /* Boş yer bekleyen, tampondan tüketen herkese bağımlıdır */
        for (int j = 0; j < s->n; j++)
            if (j != t && s->in_s[j] && g_app->workers[j].in_buf == e->res)
                out[k++] = j;
    }
    return k;
}

/* DFS ile döngü arama. Bulunursa döngüdeki düğümleri 'cyc' içine yazar,
 * uzunluğu döndürür; yoksa 0. */
static int dfs(const scan_t *s, int u, int lock_only, int *color, int *path, int *depth, int *cyc)
{
    color[u] = 1;                 /* gri: yığında */
    path[(*depth)++] = u;
    int nb[MAX_THREADS];
    int k = edges_of(s, u, lock_only, nb);
    for (int i = 0; i < k; i++) {
        int v = nb[i];
        if (color[v] == 1) {      /* geri kenar: döngü bulundu */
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
    color[u] = 2;                 /* siyah: tamamlandı */
    return 0;
}

static int find_cycle(const scan_t *s, int lock_only, int *cyc)
{
    int color[MAX_THREADS] = {0};
    int path[MAX_THREADS];
    for (int t = 0; t < s->n; t++) {
        if (!s->in_s[t] || color[t])
            continue;
        int depth = 0;
        int len = dfs(s, t, lock_only, color, path, &depth, cyc);
        if (len)
            return len;
    }
    return 0;
}

/* Graf indirgeme: ilerleyebilen iş parçacıklarını sabit noktaya kadar işaretle */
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
                ok = s->full_val[e->res] > 0;
                for (int j = 0; j < s->n && !ok; j++)
                    if (g_app->workers[j].out_buf == e->res && s->prog[j])
                        ok = 1;
            } else { /* TS_WAIT_SLOT */
                ok = s->empty_val[e->res] > 0;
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

/* Bir iş parçacığının durumunu insan okuyabilir biçimde yazar. */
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
    /* İmza, düğümlerin sıralı listesi ve epoch'larıdır */
    int tmp[MAX_THREADS];
    memcpy(tmp, members, sizeof(int) * (size_t)k);
    for (int i = 1; i < k; i++) {      /* küçük diziler için ekleme sıralaması */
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

/* Kaynak çekişmesi ve uzun süreli bloke analizleri */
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

    /* Uzun süre bloke kalan iş parçacıkları (takılı kümede olmayanlar; onlar
     * kilitlenme raporunda ayrıca gösterilir). Her bekleme için bir kez. */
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

/* Doğrulanmış yeni kilitlenmeyi raporlar ve gerekiyorsa kurtarma başlatır */
static void report_deadlock(scan_t *s, const int *cyc, int clen, int via_lock_only)
{
    g_stats.deadlocks++;
    double t = elapsed_s();
    if (g_stats.first_deadlock_s < 0)
        g_stats.first_deadlock_s = t;

    /* Tespit gecikmesi: döngüyü tamamlayan son beklemenin başladığı andan bu yana */
    int64_t formed = 0;
    for (int i = 0; i < clen; i++)
        if (s->snap[cyc[i]].since_ns > formed)
            formed = s->snap[cyc[i]].since_ns;
    int64_t latency = s->now - formed;
    g_stats.detect_latency_ns += latency;
    if (latency > g_stats.max_detect_latency_ns)
        g_stats.max_detect_latency_ns = latency;
    g_dl_active = 1;
    g_dl_start_ns = formed;
    g_dl_last_remind_ns = s->now;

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
    for (int i = 0; i < clen; i++) {
        char d[400];
        describe(s, cyc[i], d, sizeof d);
        log_msg(LOG_ALERT, CAT_DEADLOCK, "DEDEKTOR", "  %s", d);
    }

    /* Döngü yüzünden dolaylı olarak bloke olanlar */
    char others[1024] = "";
    int n_other = 0;
    for (int i = 0; i < s->n; i++) {
        int in_cycle = 0;
        for (int j = 0; j < clen; j++)
            if (cyc[j] == i)
                in_cycle = 1;
        if (!s->in_s[i] || in_cycle)
            continue;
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

    /* Bekleme grafiği (wait-for graph) kenarları */
    char edges[1536] = "";
    for (int i = 0; i < s->n; i++) {
        if (!s->in_s[i])
            continue;
        int nb[MAX_THREADS];
        int k = edges_of(s, i, 0, nb);
        for (int j = 0; j < k; j++) {
            size_t l = strlen(edges);
            snprintf(edges + l, sizeof edges - l, "%s%s->%s", l ? " " : "", wname(i), wname(nb[j]));
        }
    }
    log_msg(LOG_ALERT, CAT_DEADLOCK, "DEDEKTOR", "Bekleme grafiği kenarları: %s", edges);

    /* Kaynak tahsis özeti: her kilidin sahibi ve bekleyenleri */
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
        return;
    }

    /* KURTARMA: döngüde, bir kilidi tutup başka bir kilidi bekleyen ve en son
     * beklemeye başlamış (en az iş kaybedecek) iş parçacığı kurban seçilir. */
    int victim = -1;
    for (int i = 0; i < clen; i++) {
        const entry_t *e = &s->snap[cyc[i]];
        if (e->state == TS_WAIT_LOCK && e->held) {
            if (victim < 0 || e->since_ns > s->snap[victim].since_ns)
                victim = cyc[i];
        }
    }
    if (victim < 0) {
        log_msg(LOG_ALERT, CAT_DEADLOCK, "DEDEKTOR",
                "Kurtarma yapılamadı: döngüde geri alınabilir kilit bekleyişi yok");
        return;
    }
    pthread_mutex_lock(&g_reg_mx);
    /* Kurban hâlâ aynı beklemede mi? (epoch değişmediyse evet) */
    if (g_reg[victim].epoch == s->snap[victim].epoch)
        g_reg[victim].abort_req = 1;
    pthread_mutex_unlock(&g_reg_mx);
    g_stats.recoveries++;
    log_msg(LOG_ALERT, CAT_DEADLOCK, "DEDEKTOR",
            "Kurtarma: %s kurban seçildi; tuttuğu kilidi bırakıp işlemini geri alması istendi",
            wname(victim));
}

static void end_deadlock_if_active(int64_t now, const char *why)
{
    if (!g_dl_active)
        return;
    /* Kurban işlemini geri aldıysa kilitlenme o anda çözülmüştür; dedektörün
     * bunu fark ettiği tarama anı değil, geri alma anı esas alınır. */
    pthread_mutex_lock(&g_reg_mx);
    int64_t aborted_at = g_last_abort_ns;
    pthread_mutex_unlock(&g_reg_mx);
    if (aborted_at > g_dl_start_ns && aborted_at < now)
        now = aborted_at;
    double dur = (now - g_dl_start_ns) / 1e9;
    g_stats.deadlocked_s += dur;
    g_dl_active = 0;
    log_msg(LOG_NOTE, CAT_DEADLOCK, "DEDEKTOR", "Kilitlenme sona erdi (%s), süre %.1f ms", why,
            dur * 1e3);
}

static void scan(void)
{
    static scan_t s;   /* yalnızca dedektör iş parçacığı kullanır */
    s.n = g_n;
    s.nb = g_app->cfg.n_buffers;

    /* 1) Anlık görüntü */
    pthread_mutex_lock(&g_reg_mx);
    memcpy(s.snap, g_reg, sizeof(entry_t) * (size_t)s.n);
    memcpy(s.holder, g_holder, sizeof(int) * (size_t)s.nb);
    pthread_mutex_unlock(&g_reg_mx);
    s.now = now_ns();
    for (int b = 0; b < s.nb; b++) {
        sem_getvalue(&g_app->buffers[b].full_slots, &s.full_val[b]);
        sem_getvalue(&g_app->buffers[b].empty_slots, &s.empty_val[b]);
    }

    /* 2) Graf indirgeme */
    reduce(&s);

    /* Çekişme ve uzun bloke analizi */
    analyze_contention(&s);

    int any_stuck = 0;
    for (int i = 0; i < s.n; i++)
        any_stuck |= s.in_s[i];
    if (!any_stuck) {
        g_prev_cycle.n = 0;
        g_prev_stuck.n = 0;
        end_deadlock_if_active(s.now, "döngü çözüldü");
        return;
    }

    /* 3) Döngü arama: önce kilit döngüsü, sonra tampon bağımlılıkları dahil */
    int cyc[MAX_THREADS];
    int via_lock = 1;
    int clen = find_cycle(&s, 1, cyc);
    if (!clen) {
        via_lock = 0;
        clen = find_cycle(&s, 0, cyc);
    }

    if (clen) {
        g_prev_stuck.n = 0;
        sig_t_ sig;
        make_sig(&s, cyc, clen, &sig);
        /* Raporlanmış kilitlenmeden farklı bir döngü görüldüyse eskisi çözülmüş
         * demektir; yenisi doğrulanmayı beklerken eskisinin süresi sayılmaz. */
        if (g_dl_active && !sig_eq(&sig, &g_reported_cycle))
            end_deadlock_if_active(s.now, "döngü çözüldü");
        int confirmed = sig_eq(&sig, &g_prev_cycle);
        g_prev_cycle = sig;
        if (!confirmed)
            return;                           /* bir sonraki taramada doğrulanacak */
        if (sig_eq(&sig, &g_reported_cycle)) {
            /* Zaten raporlanmış, süren kilitlenme */
            if (s.now - g_dl_last_remind_ns >= REMIND_NS) {
                g_dl_last_remind_ns = s.now;
                log_msg(LOG_WARN, CAT_DEADLOCK, "DEDEKTOR",
                        "Kilitlenme #%llu sürüyor (%.1f s): %d iş parçacığı döngüde",
                        (unsigned long long)g_stats.deadlocks, (s.now - g_dl_start_ns) / 1e9, clen);
            }
            return;
        }
        end_deadlock_if_active(s.now, "yeni döngü oluştu");
        g_reported_cycle = sig;
        report_deadlock(&s, cyc, clen, via_lock);
        return;
    }

    /* Döngü yok ama takılı iş parçacıkları var */
    g_prev_cycle.n = 0;
    end_deadlock_if_active(s.now, "döngü çözüldü");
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
        /* Periyodu küçük parçalarla bekle ki durdurma isteği hemen fark edilsin */
        for (int waited = 0; waited < period && !atomic_load(&g_det_stop); waited += 10)
            sleep_ms(period - waited < 10 ? period - waited : 10);
        if (atomic_load(&g_det_stop))
            break;
        int64_t t0 = now_ns();
        scan();
        g_stats.scans++;
        g_stats.scan_ns += now_ns() - t0;
    }
    end_deadlock_if_active(now_ns(), "program sonlandı");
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
    /* Statik nesneler kullanıldığı için serbest bırakılacak bellek yok */
}
