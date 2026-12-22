/*
 * metrics.c - Performans metriklerinin hesaplanması ve raporlanması
 *
 * Tüm fonksiyonlar thread'ler pthread_join ile toplandıktan sonra çağrılır,
 * bu yüzden burada ek bir kilit gerekmez.
 */
#include "metrics.h"
#include "deadlock_detector.h"
#include "common/context.h"
#include "common/utils.h"

#include <stdio.h>
#include <string.h>

/* "%93.2'si" gibi yüzdelerde sondaki rakamın okunuşuna göre Türkçe iyelik eki seçer */
static const char *pct_suffix(double pct)
{
    static const char *ek[10] = {"ı", "i", "si", "ü", "ü", "i", "sı", "si", "i", "u"};
    char buf[32];
    snprintf(buf, sizeof buf, "%.1f", pct);
    char last = buf[strlen(buf) - 1];
    return (last >= '0' && last <= '9') ? ek[last - '0'] : "i";
}

/* Tüm iş parçacıklarının sayaçlarını tek yapıda toplamak için ara özet */
typedef struct {
    uint64_t produced;
    uint64_t consumed;
    uint64_t forwarded;
    uint64_t sink_consumed;     /* sadece çıkış tamponu olmayan son tüketiciler */
    uint64_t aborted;
    uint64_t dropped;
    uint64_t lost;

    /* üreticilerin boş yer beklemeleri */
    uint64_t p_slot_ops;
    uint64_t p_slot_waits;
    int64_t  p_slot_ns;

    /* tüketicilerin öğe beklemeleri */
    uint64_t c_item_ops;
    uint64_t c_item_waits;
    int64_t  c_item_ns;

    /* aktarıcı tüketicilerin çıkış tamponunda boş yer beklemeleri */
    uint64_t f_slot_ops;
    uint64_t f_slot_waits;
    int64_t  f_slot_ns;

    /* mutex kilit beklemeleri ve çekişme */
    uint64_t lock_ops;
    uint64_t lock_cont;
    int64_t  lock_ns;

    /* öğelerin tamponda geçirdiği toplam süre */
    int64_t  age_ns;
    uint64_t age_n;

    /* bloke olma yüzdeleri ve en uzun tekil bekleme */
    double   blocked_pct_sum;
    double   blocked_pct_max;
    double   p_blocked_pct;
    double   c_blocked_pct;
    int      n_threads;
    int      n_p;
    int      n_c;
    int64_t  max_block_ns;
} agg_t;

/* Bir thread'in tüm bekleme türlerinde harcadığı toplam süre (nanosaniye) */
static int64_t blocked_ns(const thread_stats_t *s)
{
    return s->slot_wait_ns + s->item_wait_ns + s->lock_wait_ns;
}

/* Yüzde hesabı (payda 0 ise 0 döner) */
static double pct(int64_t part, int64_t whole)
{
    return whole > 0 ? 100.0 * (double)part / (double)whole : 0.0;
}

/* Nanosaniye toplamını işlem sayısına bölüp milisaniye ortalamasını verir */
static double avg_ms(int64_t ns, uint64_t n)
{
    return n ? (double)ns / (double)n / 1e6 : 0.0;
}

/* Bütün worker'ların kendi istatistiklerini tek bir agg_t özetinde birleştirir */
static void aggregate(const app_t *app, agg_t *a)
{
    memset(a, 0, sizeof *a);
    for (int i = 0; i < app->n_workers; i++) {
        const worker_t *w = &app->workers[i];
        const thread_stats_t *s = &w->st;

        a->produced += s->produced;
        a->consumed += s->consumed;
        a->forwarded += s->forwarded;
        a->aborted += s->aborted;
        a->dropped += s->dropped;
        a->lost += s->lost_at_stop;
        if (w->kind == KIND_CONSUMER && w->out_buf < 0)
            a->sink_consumed += s->consumed;

        if (w->kind == KIND_PRODUCER) {
            a->p_slot_ops += s->slot_ops;
            a->p_slot_waits += s->slot_waits;
            a->p_slot_ns += s->slot_wait_ns;
        } else {
            a->c_item_ops += s->item_ops;
            a->c_item_waits += s->item_waits;
            a->c_item_ns += s->item_wait_ns;
            a->f_slot_ops += s->slot_ops;
            a->f_slot_waits += s->slot_waits;
            a->f_slot_ns += s->slot_wait_ns;
        }

        a->lock_ops += s->lock_ops;
        a->lock_cont += s->lock_contended;
        a->lock_ns += s->lock_wait_ns;
        a->age_ns += s->item_age_ns;
        a->age_n += s->item_age_n;

        double bp = pct(blocked_ns(s), s->run_ns);
        a->blocked_pct_sum += bp;
        if (bp > a->blocked_pct_max)
            a->blocked_pct_max = bp;
        if (w->kind == KIND_PRODUCER) {
            a->p_blocked_pct += bp;
            a->n_p++;
        } else {
            a->c_blocked_pct += bp;
            a->n_c++;
        }
        if (s->max_block_ns > a->max_block_ns)
            a->max_block_ns = s->max_block_ns;
        a->n_threads++;
    }
}

/* Tamponun çalışma boyunca zaman ağırlıklı ortalama doluluğunu hesaplar */
static double avg_occupancy(const buffer_t *b, int64_t end_ns)
{
    int64_t integral = b->occ_integral + (int64_t)b->count * (end_ns - b->last_change_ns);
    int64_t span = end_ns - b->created_ns;
    return span > 0 ? (double)integral / (double)span : 0.0;
}

/* 1. bölüm: üretim, tüketim, son tüketim ve aktarım verimleri */
static void print_throughput(FILE *out, const agg_t *a, double wall_s)
{
    fprintf(out, "\n--- 1) VERİM (THROUGHPUT) ---\n");
    fprintf(out, "Üretilen öğe        : %llu  (%.2f öğe/s)\n",
            (unsigned long long)a->produced, a->produced / wall_s);
    fprintf(out, "Tüketilen öğe       : %llu  (%.2f öğe/s)  [tüm tampon çıkarmaları]\n",
            (unsigned long long)a->consumed, a->consumed / wall_s);
    fprintf(out, "  - son tüketim     : %llu  (%.2f öğe/s)  [sistemden çıkan]\n",
            (unsigned long long)a->sink_consumed, a->sink_consumed / wall_s);
    fprintf(out, "  - aktarım         : %llu  (%.2f öğe/s)  [işlenip başka tampona üretilen]\n",
            (unsigned long long)a->forwarded, a->forwarded / wall_s);
    fprintf(out, "Süre sonunda yerleştirilemeyen öğe: %llu\n", (unsigned long long)a->lost);
}

/* 2. bölüm: boş yer, öğe, kilit ve öğe tamponda kalma süreleri */
static void print_waits(FILE *out, const agg_t *a)
{
    fprintf(out, "\n--- 2) ORTALAMA BEKLEME SÜRELERİ ---\n");
    fprintf(out, "Üretici, boş yer (tampon dolu)  : %.3f ms/işlem  | %llu/%llu işlemde bekledi (%.1f%%), bekleyenlerde ort. %.3f ms\n",
            avg_ms(a->p_slot_ns, a->p_slot_ops),
            (unsigned long long)a->p_slot_waits, (unsigned long long)a->p_slot_ops,
            pct((int64_t)a->p_slot_waits, (int64_t)a->p_slot_ops),
            avg_ms(a->p_slot_ns, a->p_slot_waits));
    fprintf(out, "Tüketici, öğe (tampon boş)      : %.3f ms/işlem  | %llu/%llu işlemde bekledi (%.1f%%), bekleyenlerde ort. %.3f ms\n",
            avg_ms(a->c_item_ns, a->c_item_ops),
            (unsigned long long)a->c_item_waits, (unsigned long long)a->c_item_ops,
            pct((int64_t)a->c_item_waits, (int64_t)a->c_item_ops),
            avg_ms(a->c_item_ns, a->c_item_waits));
    if (a->f_slot_ops)
        fprintf(out, "Aktarıcı, çıkışta boş yer       : %.3f ms/işlem  | %llu/%llu işlemde bekledi\n",
                avg_ms(a->f_slot_ns, a->f_slot_ops),
                (unsigned long long)a->f_slot_waits, (unsigned long long)a->f_slot_ops);
    fprintf(out, "Mutex kilidi                    : %.4f ms/işlem  | %llu/%llu alımda kilit meşguldü (%.2f%%)\n",
            avg_ms(a->lock_ns, a->lock_ops),
            (unsigned long long)a->lock_cont, (unsigned long long)a->lock_ops,
            pct((int64_t)a->lock_cont, (int64_t)a->lock_ops));
    fprintf(out, "Öğenin tamponda bekleme süresi  : %.3f ms (ortalama, %llu öğe)\n",
            avg_ms(a->age_ns, a->age_n), (unsigned long long)a->age_n);
}

/* 3. ve 4. bölümler: CPU kullanımı ile thread bazlı bloke olma tablosu */
static void print_cpu_and_threads(FILE *out, const app_t *app, const agg_t *a, double wall_s)
{
    fprintf(out, "\n--- 3) CPU KULLANIMI ---\n");
    fprintf(out, "Proses CPU zamanı   : %.3f s\n", app->cpu_s);
    fprintf(out, "CPU kullanımı       : %.2f%% (tek çekirdeğe göre), %.3f%% (%d mantıksal çekirdeğin toplamına göre)\n",
            pct((int64_t)(app->cpu_s * 1e9), (int64_t)(wall_s * 1e9)),
            pct((int64_t)(app->cpu_s * 1e9), (int64_t)(wall_s * 1e9 * app->n_cpus)), app->n_cpus);

    fprintf(out, "\n--- 4) İŞ PARÇACIĞI BLOKE OLMA SÜRELERİ ---\n");
    fprintf(out, "Ortalama bloke oranı: %.2f%% (üreticiler %.2f%%, tüketiciler %.2f%%), en yüksek %.2f%%\n",
            a->n_threads ? a->blocked_pct_sum / a->n_threads : 0.0,
            a->n_p ? a->p_blocked_pct / a->n_p : 0.0,
            a->n_c ? a->c_blocked_pct / a->n_c : 0.0, a->blocked_pct_max);
    fprintf(out, "Tek seferde en uzun bloke: %.3f ms\n", a->max_block_ns / 1e6);
    fprintf(out, "%-6s %-9s %-10s %5s %8s %8s %8s %6s %9s %9s %9s %8s %10s\n", "ID", "TÜR", "BAĞLANTI",
            "MS", "ÜRETİM", "TÜKETİM", "AKTARIM", "GERİ", "BOŞYERBEK", "ÖĞEBEK", "KİLİTBEK", "BLOKE%", "MAKSBLOKE");

    for (int i = 0; i < app->n_workers; i++) {
        const worker_t *w = &app->workers[i];
        const thread_stats_t *s = &w->st;
        char link[32];
        if (w->kind == KIND_PRODUCER)
            snprintf(link, sizeof link, "->%s", app->buffers[w->out_buf].name);
        else if (w->out_buf >= 0)
            snprintf(link, sizeof link, "%s->%s", app->buffers[w->in_buf].name,
                     app->buffers[w->out_buf].name);
        else
            snprintf(link, sizeof link, "%s->", app->buffers[w->in_buf].name);

        const char *role = (w->kind == KIND_PRODUCER) ? "üretici"
                         : (w->out_buf >= 0 ? "aktarıcı" : "tüketici");
        fprintf(out, "%-6s %-9s %-10s %5d %8llu %8llu %8llu %6llu %8.2fs %8.2fs %8.3fs %7.2f%% %8.2fms\n",
                w->id, role, link, w->interval_ms,
                (unsigned long long)s->produced, (unsigned long long)s->consumed,
                (unsigned long long)s->forwarded, (unsigned long long)s->aborted,
                s->slot_wait_ns / 1e9, s->item_wait_ns / 1e9, s->lock_wait_ns / 1e9,
                pct(blocked_ns(s), s->run_ns), s->max_block_ns / 1e6);
    }
}

/* 5. bölüm: dedektörün tespit ettiği kilitlenme, gecikme ve kurtarma istatistikleri */
static void print_deadlock_stats(FILE *out, const agg_t *a, const dd_stats_t *d, double wall_s)
{
    fprintf(out, "\n--- 5) KİLİTLENME (DEADLOCK) ---\n");
    fprintf(out, "Tespit edilen kilitlenme : %llu\n", (unsigned long long)d->deadlocks);
    fprintf(out, "Kilitlenme sıklığı       : %.2f /dakika\n", d->deadlocks / (wall_s / 60.0));
    if (d->deadlocks) {
        fprintf(out, "İlk kilitlenme anı       : %.3f s\n", d->first_deadlock_s);
        fprintf(out, "Ortalama tespit gecikmesi: %.1f ms (en fazla %.1f ms)\n",
                d->detect_latency_ns / 1e6 / (double)d->deadlocks, d->max_detect_latency_ns / 1e6);
        double dl_pct = 100.0 * d->deadlocked_s / wall_s;
        fprintf(out, "Kilitli geçen süre       : %.3f s (çalışma süresinin %%%.1f'%s)\n",
                d->deadlocked_s, dl_pct, pct_suffix(dl_pct));
    }
    fprintf(out, "Kurtarma (kurban seçimi) : %llu, geri alınan işlem: %llu\n",
            (unsigned long long)d->recoveries, (unsigned long long)a->aborted);
    if (a->dropped)
        fprintf(out, "Atılan öğe (kurtarma)    : %llu (tampon kilitlenmesini çözmek için)\n",
                (unsigned long long)a->dropped);
    fprintf(out, "Döngüsüz kalıcı bloke    : %llu\n", (unsigned long long)d->stuck_no_cycle);
    fprintf(out, "Uzun süreli bloke uyarısı: %llu (>= 1 s)\n", (unsigned long long)d->long_blocks);
    fprintf(out, "Dedektör taraması        : %llu (ortalama %.1f µs/tarama)\n",
            (unsigned long long)d->scans, d->scans ? d->scan_ns / 1e3 / (double)d->scans : 0.0);
}

/* 6. bölüm: tampon dolulukları ve kaynak çekişmesi özeti */
static void print_buffers(FILE *out, const app_t *app, const dd_stats_t *d, int64_t end_ns)
{
    fprintf(out, "\n--- 6) TAMPONLAR VE KAYNAK ÇEKİŞMESİ ---\n");
    fprintf(out, "%-6s %5s %9s %9s %6s %6s %8s %9s %9s %11s %11s %11s\n", "TAMPON", "KAP", "EKLEME",
            "ÇIKARMA", "SON", "MAKS", "ORTDOL", "DOLUBEK", "BOŞBEK", "MAKSKİLİTB", "MAKSYERB", "MAKSÖĞEB");
    for (int b = 0; b < app->cfg.n_buffers; b++) {
        const buffer_t *buf = &app->buffers[b];
        uint64_t full_w = 0, empty_w = 0;
        for (int i = 0; i < app->n_workers; i++) {
            if (app->workers[i].out_buf == b)
                full_w += app->workers[i].st.slot_waits;
            if (app->workers[i].in_buf == b)
                empty_w += app->workers[i].st.item_waits;
        }
        fprintf(out, "%-6s %5d %9llu %9llu %6d %6d %8.2f %9llu %9llu %11d %11d %11d\n", buf->name,
                buf->capacity, (unsigned long long)buf->total_in, (unsigned long long)buf->total_out,
                buf->count, buf->max_count, avg_occupancy(buf, end_ns),
                (unsigned long long)full_w, (unsigned long long)empty_w,
                d->max_lock_waiters[b], d->max_slot_waiters[b], d->max_item_waiters[b]);
    }
    fprintf(out, "(DOLUBEK/BOŞBEK: tampon dolu/boş bulunduğu için beklenen işlem sayısı;\n"
                 " MAKS*B: dedektör taramalarında aynı anda görülen en fazla bekleyen)\n");
}

/* Tüm deney raporunu verilen akışa (stdout veya metrics dosyası) yazar */
void metrics_report(app_t *app, FILE *out)
{
    agg_t a;
    aggregate(app, &a);
    dd_stats_t d;
    dd_get_stats(&d);
    double wall_s = app->wall_s > 0 ? app->wall_s : 1e-9;
    int64_t end_ns = now_ns();

    fprintf(out, "\n==================== DENEY SONUÇLARI: %s ====================\n", app->run_name);
    fprintf(out, "Yapılandırma        : %s\n", app->config_path);
    fprintf(out, "Kilit modu          : %s, kurtarma %s\n", lock_mode_name(app->cfg.mode),
            app->cfg.recovery ? "açık" : "kapalı");
    fprintf(out, "Ölçülen süre        : %.3f s (yapılandırılan %d s)\n", app->wall_s, app->cfg.duration_s);
    fprintf(out, "İş parçacıkları     : %d üretici, %d tüketici (+1 dedektör, +1 ana)\n",
            config_count_kind(&app->cfg, KIND_PRODUCER), config_count_kind(&app->cfg, KIND_CONSUMER));

    print_throughput(out, &a, wall_s);
    print_waits(out, &a);
    print_cpu_and_threads(out, app, &a, wall_s);
    print_deadlock_stats(out, &a, &d, wall_s);
    print_buffers(out, app, &d, end_ns);

    fprintf(out, "\n--- 7) TUTARLILIK (THREAD GÜVENLİĞİ) KONTROLÜ ---\n%s: %s\n",
            app->consistency_ok ? "BAŞARILI" : "BAŞARISIZ", app->consistency_msg);
    fprintf(out, "======================================================================\n");
}

/* İş parçacığı bazlı ayrıntılı ölçümleri CSV dosyasına yazar */
int metrics_write_csv(app_t *app, const char *path)
{
    FILE *f = fopen(path, "w");
    if (!f)
        return -1;
    fprintf(f, "id,tur,giris,cikis,ms,uretilen,tuketilen,aktarilan,geri_alinan,"
               "bosyer_islem,bosyer_bekleme,bosyer_bekleme_s,oge_islem,oge_bekleme,oge_bekleme_s,"
               "kilit_islem,kilit_mesgul,kilit_bekleme_s,toplam_bloke_s,calisma_s,bloke_yuzde,maks_bloke_ms,"
               "ort_oge_tamponda_ms\n");
    for (int i = 0; i < app->n_workers; i++) {
        const worker_t *w = &app->workers[i];
        const thread_stats_t *s = &w->st;
        const char *role = (w->kind == KIND_PRODUCER) ? "uretici"
                         : (w->out_buf >= 0 ? "aktarici" : "tuketici");
        fprintf(f, "%s,%s,%s,%s,%d,%llu,%llu,%llu,%llu,%llu,%llu,%.6f,%llu,%llu,%.6f,%llu,%llu,%.6f,%.6f,%.6f,%.4f,%.3f,%.4f\n",
                w->id, role,
                w->in_buf >= 0 ? app->buffers[w->in_buf].name : "",
                w->out_buf >= 0 ? app->buffers[w->out_buf].name : "", w->interval_ms,
                (unsigned long long)s->produced, (unsigned long long)s->consumed,
                (unsigned long long)s->forwarded, (unsigned long long)s->aborted,
                (unsigned long long)s->slot_ops, (unsigned long long)s->slot_waits, s->slot_wait_ns / 1e9,
                (unsigned long long)s->item_ops, (unsigned long long)s->item_waits, s->item_wait_ns / 1e9,
                (unsigned long long)s->lock_ops, (unsigned long long)s->lock_contended,
                s->lock_wait_ns / 1e9, blocked_ns(s) / 1e9, s->run_ns / 1e9,
                pct(blocked_ns(s), s->run_ns), s->max_block_ns / 1e6, avg_ms(s->item_age_ns, s->item_age_n));
    }
    fclose(f);
    return 0;
}

/* Deney özetini summary.csv dosyasının sonuna tek satır olarak ekler */
int metrics_append_summary(app_t *app, const char *path)
{
    FILE *probe = fopen(path, "r");
    int need_header = (probe == NULL);
    if (probe)
        fclose(probe);

    FILE *f = fopen(path, "a");
    if (!f)
        return -1;

    agg_t a;
    aggregate(app, &a);
    dd_stats_t d;
    dd_get_stats(&d);
    double wall_s = app->wall_s > 0 ? app->wall_s : 1e-9;

    if (need_header) {
        fprintf(f, "deney,mod,kurtarma_acik,sure_s,uretici,tuketici,uretilen,tuketilen,son_tuketim,aktarilan,"
                   "uretim_verim,tuketim_verim,son_tuketim_verim,ort_bosyer_bekleme_ms,ort_oge_bekleme_ms,"
                   "ort_kilit_bekleme_ms,kilit_mesgul_yuzde,ort_oge_tamponda_ms,ort_bloke_yuzde,"
                   "uretici_bloke_yuzde,tuketici_bloke_yuzde,cpu_s,cpu_yuzde_tek_cekirdek,deadlock,"
                   "deadlock_dakika,kurtarma_sayisi,geri_alinan,ort_tespit_ms,kilitli_sure_s,tutarli\n");
    }

    fprintf(f, "%s,%s,%d,%.3f,%d,%d,",
            app->run_name, lock_mode_name(app->cfg.mode), app->cfg.recovery, app->wall_s,
            config_count_kind(&app->cfg, KIND_PRODUCER), config_count_kind(&app->cfg, KIND_CONSUMER));
    fprintf(f, "%llu,%llu,%llu,%llu,%.3f,%.3f,%.3f,",
            (unsigned long long)a.produced, (unsigned long long)a.consumed,
            (unsigned long long)a.sink_consumed, (unsigned long long)a.forwarded,
            a.produced / wall_s, a.consumed / wall_s, a.sink_consumed / wall_s);
    fprintf(f, "%.4f,%.4f,%.5f,%.3f,%.4f,",
            avg_ms(a.p_slot_ns, a.p_slot_ops), avg_ms(a.c_item_ns, a.c_item_ops),
            avg_ms(a.lock_ns, a.lock_ops), pct((int64_t)a.lock_cont, (int64_t)a.lock_ops),
            avg_ms(a.age_ns, a.age_n));
    fprintf(f, "%.3f,%.3f,%.3f,%.3f,%.3f,",
            a.n_threads ? a.blocked_pct_sum / a.n_threads : 0.0,
            a.n_p ? a.p_blocked_pct / a.n_p : 0.0,
            a.n_c ? a.c_blocked_pct / a.n_c : 0.0,
            app->cpu_s, 100.0 * app->cpu_s / wall_s);
    fprintf(f, "%llu,%.3f,%llu,%llu,%.2f,%.3f,%d\n",
            (unsigned long long)d.deadlocks, d.deadlocks / (wall_s / 60.0),
            (unsigned long long)d.recoveries, (unsigned long long)a.aborted,
            d.deadlocks ? d.detect_latency_ns / 1e6 / (double)d.deadlocks : 0.0,
            d.deadlocked_s, app->consistency_ok);

    fclose(f);
    return 0;
}
