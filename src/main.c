/*
 * main.c - Üretici-Tüketici Sistemi ve Kilitlenme Analizörü
 *
 * Program akışı:
 *   1) Komut satırını ve yapılandırma dosyasını oku, doğrula.
 *   2) Logger'ı, tamponları ve kilitlenme dedektörü defterini hazırla.
 *   3) Her üretici/tüketici için bir POSIX iş parçacığı (pthread) oluştur.
 *   4) Dedektör iş parçacığını başlat.
 *   5) Ana iş parçacığı t saniye boyunca bekler, periyodik durum satırı basar.
 *   6) Süre dolunca durdurma bayrağını kaldır, dedektörü durdur, tüm iş
 *      parçacıklarını pthread_join ile bekle (temiz sonlandırma).
 *   7) Tutarlılık kontrolü yap, metrikleri hesapla, sonuçları dosyaya yaz.
 *
 * Kullanım: ./producer_consumer <yapilandirma.conf> [-q|-v] [-l log] [-o dizin] [-n ad] [--check]
 */
#include "buffer.h"
#include "config_parser.h"
#include "consumer.h"
#include "deadlock_detector.h"
#include "logger.h"
#include "metrics.h"
#include "producer.h"
#include "common/context.h"
#include "common/utils.h"

#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

/* Uygulama durumu büyük olduğu için yığın (stack) yerine statik bellekte tutulur. */
static app_t g_app;

/* Ctrl+C ile erken durdurma. Sinyal işleyicide yalnızca sig_atomic_t
 * yazmak güvenlidir; asıl durdurma ana döngüde yapılır. */
static volatile sig_atomic_t g_sigint = 0;
static void on_sigint(int sig)
{
    (void)sig;
    g_sigint = 1;
}

static void usage(const char *prog)
{
    fprintf(stderr,
            "Kullanım: %s <yapilandirma.conf> [seçenekler]\n"
            "  -q          terminale yalnızca özet, uyarı ve kilitlenme olaylarını bas\n"
            "  -v          kilit/semafor olayları dahil her şeyi terminale bas\n"
            "  -l DOSYA    ayrıntılı log dosyası (varsayılan: logs/<ad>.log)\n"
            "  -L SEVİYE   dosyaya yazılacak en düşük seviye: sync (varsayılan), info, note, off\n"
            "  -o DİZİN    sonuç dizini (varsayılan: results)\n"
            "  -n AD       sonuç dosyalarının adı (varsayılan: yapılandırma dosyasının adı)\n"
            "  --check     yalnızca yapılandırmayı doğrula ve çık\n",
            prog);
}

/* Çalışma sonunda tampon sayaçlarının birbiriyle tutarlı olduğunu denetler.
 * Bir yarış durumu (race condition) olsaydı, örneğin iki üretici aynı yere
 * yazsaydı ya da sayaç kaybolsaydı, bu eşitlikler bozulurdu. */
static void consistency_check(app_t *app)
{
    app->consistency_ok = 1;
    char *m = app->consistency_msg;
    size_t len = sizeof app->consistency_msg;
    m[0] = '\0';
    for (int b = 0; b < app->cfg.n_buffers; b++) {
        buffer_t *buf = &app->buffers[b];
        uint64_t ins = 0, rem = 0;
        for (int i = 0; i < app->n_workers; i++) {
            worker_t *w = &app->workers[i];
            if (w->out_buf == b)
                ins += w->st.produced + w->st.forwarded;
            if (w->in_buf == b)
                rem += w->st.consumed;
        }
        int full = -1, empty = -1;
        sem_getvalue(&buf->full_slots, &full);
        sem_getvalue(&buf->empty_slots, &empty);
        int ok = (ins == buf->total_in) && (rem == buf->total_out) &&
                 (buf->total_in - buf->total_out == (uint64_t)buf->count) &&
                 (full == buf->count) && (empty == buf->capacity - buf->count);
        size_t l = strlen(m);
        snprintf(m + l, len - l,
                 "%s%s: ekleme %llu=%llu, çıkarma %llu=%llu, kalan %d, sem(dolu=%d,boş=%d) %s",
                 l ? " | " : "", buf->name, (unsigned long long)ins,
                 (unsigned long long)buf->total_in, (unsigned long long)rem,
                 (unsigned long long)buf->total_out, buf->count, full, empty, ok ? "OK" : "HATA");
        if (!ok)
            app->consistency_ok = 0;
    }
}

int main(int argc, char **argv)
{
    utils_mark_start();

    const char *conf_path = NULL;
    const char *log_path = NULL;
    const char *out_dir = "results";
    const char *run_name = NULL;
    log_level_t console_level = LOG_INFO;
    log_level_t file_level = LOG_SYNC;   /* varsayılan: dosyaya her şey */
    int check_only = 0;

    for (int i = 1; i < argc; i++) {
        if (strcmp(argv[i], "-q") == 0)
            console_level = LOG_NOTE;
        else if (strcmp(argv[i], "-v") == 0)
            console_level = LOG_SYNC;
        else if (strcmp(argv[i], "-l") == 0 && i + 1 < argc)
            log_path = argv[++i];
        else if (strcmp(argv[i], "-L") == 0 && i + 1 < argc) {
            /* Dosya log seviyesi: loglamanın ölçümler üzerindeki etkisini
             * ölçebilmek için ayarlanabilir */
            const char *lv = argv[++i];
            if (strcmp(lv, "sync") == 0) file_level = LOG_SYNC;
            else if (strcmp(lv, "info") == 0) file_level = LOG_INFO;
            else if (strcmp(lv, "note") == 0) file_level = LOG_NOTE;
            else if (strcmp(lv, "off") == 0) file_level = LOG_OFF;
            else {
                fprintf(stderr, "Geçersiz -L değeri: %s (sync|info|note|off)\n", lv);
                return 2;
            }
        }
        else if (strcmp(argv[i], "-o") == 0 && i + 1 < argc)
            out_dir = argv[++i];
        else if (strcmp(argv[i], "-n") == 0 && i + 1 < argc)
            run_name = argv[++i];
        else if (strcmp(argv[i], "--check") == 0)
            check_only = 1;
        else if (strcmp(argv[i], "-h") == 0 || strcmp(argv[i], "--help") == 0) {
            usage(argv[0]);
            return 0;
        } else if (argv[i][0] == '-') {
            fprintf(stderr, "Bilinmeyen seçenek: %s\n", argv[i]);
            usage(argv[0]);
            return 2;
        } else if (!conf_path)
            conf_path = argv[i];
        else {
            usage(argv[0]);
            return 2;
        }
    }
    if (!conf_path) {
        usage(argv[0]);
        return 2;
    }

    /* ---- 1) Yapılandırma ---- */
    app_t *app = &g_app;
    char err[512];
    if (config_load(conf_path, &app->cfg, err, sizeof err) != 0) {
        fprintf(stderr, "HATA: yapılandırma geçersiz (%s): %s\n", conf_path, err);
        return 1;
    }
    snprintf(app->config_path, sizeof app->config_path, "%s", conf_path);
    if (run_name)
        snprintf(app->run_name, sizeof app->run_name, "%s", run_name);
    else
        path_basename_noext(conf_path, app->run_name, sizeof app->run_name);
    config_print(&app->cfg);
    if (check_only) {
        printf("Yapılandırma geçerli (%d uyarı).\n", app->cfg.n_warnings);
        return 0;
    }

    /* ---- 2) Logger, tamponlar, dedektör ---- */
    char default_log[512];
    if (!log_path) {
        ensure_dir("logs");
        snprintf(default_log, sizeof default_log, "logs/%.120s.log", app->run_name);
        log_path = default_log;
    }
    if (log_init(log_path, console_level, file_level) != 0) {
        fprintf(stderr, "HATA: log dosyası açılamadı: %s\n", log_path);
        return 1;
    }
    if (ensure_dir(out_dir) != 0) {
        fprintf(stderr, "HATA: sonuç dizini oluşturulamadı: %s\n", out_dir);
        return 1;
    }

    for (int b = 0; b < app->cfg.n_buffers; b++) {
        if (buffer_init(&app->buffers[b], b, app->cfg.buffers[b].name, app->cfg.buffers[b].capacity) != 0) {
            fprintf(stderr, "HATA: %s tamponu oluşturulamadı\n", app->cfg.buffers[b].name);
            return 1;
        }
    }

    app->n_workers = app->cfg.n_threads;
    uint32_t seed = (uint32_t)now_ns();
    for (int i = 0; i < app->n_workers; i++) {
        thread_conf_t *tc = &app->cfg.threads[i];
        worker_t *w = &app->workers[i];
        memset(w, 0, sizeof *w);
        w->idx = i;
        snprintf(w->id, sizeof w->id, "%s", tc->id);
        w->kind = tc->kind;
        w->in_buf = tc->input_buf;
        w->out_buf = tc->output_buf;
        w->interval_ms = tc->interval_ms;
        w->rng = seed ^ (0x9E3779B9u * (uint32_t)(i + 1));
        w->app = app;
    }
    atomic_store(&app->stop, 0);
    atomic_store(&app->live_produced, 0);
    atomic_store(&app->live_consumed, 0);
    dd_init(app);

    signal(SIGINT, on_sigint);
    log_msg(LOG_NOTE, CAT_SYSTEM, "MAIN", "Başlatılıyor: %s, %d s, log: %s", conf_path,
            app->cfg.duration_s, log_path);

    /* ---- 3) İş parçacıklarını oluştur ---- */
    double cpu0 = process_cpu_s();
    int64_t t0 = now_ns();
    int created = 0;
    for (int i = 0; i < app->n_workers; i++) {
        worker_t *w = &app->workers[i];
        void *(*fn)(void *) = (w->kind == KIND_PRODUCER) ? producer_thread : consumer_thread;
        int rc = pthread_create(&w->thread, NULL, fn, w);
        if (rc != 0) {
            log_msg(LOG_ALERT, CAT_SYSTEM, "MAIN", "pthread_create başarısız (%s): %s", w->id, strerror(rc));
            atomic_store(&app->stop, 1);
            break;
        }
        created++;
    }

    /* ---- 4) Dedektör ---- */
    if (dd_start() != 0)
        log_msg(LOG_ALERT, CAT_SYSTEM, "MAIN", "Dedektör iş parçacığı başlatılamadı");

    /* ---- 5) Çalışma süresi boyunca bekle ---- */
    int64_t end = t0 + (int64_t)app->cfg.duration_s * 1000000000LL;
    int64_t next_status = t0 + 5000000000LL;
    while (!atomic_load(&app->stop) && now_ns() < end && !g_sigint) {
        sleep_ms(50);
        if (now_ns() >= next_status) {
            next_status += 5000000000LL;
            char occ[256] = "";
            for (int b = 0; b < app->cfg.n_buffers; b++) {
                size_t l = strlen(occ);
                snprintf(occ + l, sizeof occ - l, " %s=%d/%d", app->buffers[b].name,
                         buffer_approx_count(&app->buffers[b]), app->buffers[b].capacity);
            }
            log_msg(LOG_NOTE, CAT_METRIC, "MAIN", "Durum: üretilen=%llu tüketilen=%llu doluluk:%s",
                    (unsigned long long)atomic_load(&app->live_produced),
                    (unsigned long long)atomic_load(&app->live_consumed), occ);
        }
    }
    if (g_sigint)
        log_msg(LOG_WARN, CAT_SYSTEM, "MAIN", "Ctrl+C alındı, erken sonlandırılıyor");

    /* ---- 6) Temiz sonlandırma ---- */
    log_msg(LOG_NOTE, CAT_SYSTEM, "MAIN", "Süre doldu, iş parçacıklarına durma sinyali veriliyor");
    atomic_store(&app->stop, 1);
    /* Dedektör önce durdurulur: sonlanan iş parçacıklarını yanlışlıkla
     * "bloke" olarak raporlamasın. */
    dd_stop();
    for (int i = 0; i < created; i++)
        pthread_join(app->workers[i].thread, NULL);
    app->wall_s = (now_ns() - t0) / 1e9;
    app->cpu_s = process_cpu_s() - cpu0;
    app->n_cpus = cpu_count();
    log_msg(LOG_NOTE, CAT_SYSTEM, "MAIN", "Tüm iş parçacıkları sonlandı (%d/%d join edildi)", created,
            app->n_workers);

    /* ---- 7) Tutarlılık ve sonuçlar ---- */
    consistency_check(app);

    char path[700];
    metrics_report(app, stdout);
    snprintf(path, sizeof path, "%.400s/%.120s_metrics.txt", out_dir, app->run_name);
    FILE *mf = fopen(path, "w");
    if (mf) {
        metrics_report(app, mf);
        fclose(mf);
        printf("Sonuç raporu : %s\n", path);
    }
    snprintf(path, sizeof path, "%.400s/%.120s_threads.csv", out_dir, app->run_name);
    if (metrics_write_csv(app, path) == 0)
        printf("İş parçacığı CSV: %s\n", path);
    snprintf(path, sizeof path, "%.400s/summary.csv", out_dir);
    if (metrics_append_summary(app, path) == 0)
        printf("Özet satırı eklendi: %s\n", path);
    printf("Ayrıntılı log: %s (%llu satır)\n", log_path, log_line_count());

    for (int b = 0; b < app->cfg.n_buffers; b++)
        buffer_destroy(&app->buffers[b]);
    dd_destroy();
    log_close();
    return app->consistency_ok ? 0 : 3;
}
