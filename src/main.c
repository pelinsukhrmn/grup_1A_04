/*
 * main.c - config'i okur, thread'leri ve dedektörü başlatır, t saniye bekler,
 * sonra hepsini join edip metrikleri yazar.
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

/* stack'e sığmayacak kadar büyük */
static app_t g_app;

/* handler'da sadece bayrak set ediyoruz, durdurma ana döngüde */
static volatile sig_atomic_t g_sigint = 0;
static void on_sigint(int sig)
{
    (void)sig;
    g_sigint = 1;
}

/* -h yazınca çıkan yardım */
static void usage(const char *prog)
{
    fprintf(stderr,
            "Kullanım: %s <yapilandirma.conf> [seçenekler]\n"
            "  -q          terminale yalnızca özet, uyarı ve kilitlenme olaylarını bas\n"
            "  -v          semafor ayrıntıları dahil her şeyi terminale bas\n"
            "  -l DOSYA    ayrıntılı log dosyası (varsayılan: logs/<ad>.log)\n"
            "  -L SEVİYE   dosyaya yazılacak en düşük seviye: sync (varsayılan), info, note, off\n"
            "  -o DİZİN    sonuç dizini (varsayılan: results)\n"
            "  -n AD       sonuç dosyalarının adı (varsayılan: yapılandırma dosyasının adı)\n"
            "  --check     yalnızca yapılandırmayı doğrula ve çık\n",
            prog);
}

/* thread'lerin saydığı ile tamponun saydığı aynı mı bakıyoruz.
 * race olsaydı (iki üretici aynı yere yazsa, bir sayaç kaybolsa) bu
 * eşitliklerden biri tutmazdı */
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

/* komut satırından gelenler */
typedef struct {
    const char *conf_path;
    const char *log_path;
    const char *out_dir;
    const char *run_name;
    log_level_t console_level;  /* terminale en az bu seviye */
    log_level_t file_level;     /* dosyaya en az bu seviye */
    int check_only;             /* --check: sadece config'e bak */
} options_t;

/* seçenekleri okur, yanlış bir şey yazılmışsa 2 döner */
static int parse_args(int argc, char **argv, options_t *o)
{
    for (int i = 1; i < argc; i++) {
        if (strcmp(argv[i], "-q") == 0)
            o->console_level = LOG_NOTE;
        else if (strcmp(argv[i], "-v") == 0)
            o->console_level = LOG_SYNC;
        else if (strcmp(argv[i], "-l") == 0 && i + 1 < argc)
            o->log_path = argv[++i];
        else if (strcmp(argv[i], "-L") == 0 && i + 1 < argc) {
            /* logun ölçümlere etkisine bakmak için eklendi (deney 2 logsuz) */
            const char *lv = argv[++i];
            if (strcmp(lv, "sync") == 0) o->file_level = LOG_SYNC;
            else if (strcmp(lv, "info") == 0) o->file_level = LOG_INFO;
            else if (strcmp(lv, "note") == 0) o->file_level = LOG_NOTE;
            else if (strcmp(lv, "off") == 0) o->file_level = LOG_OFF;
            else {
                fprintf(stderr, "Geçersiz -L değeri: %s (sync|info|note|off)\n", lv);
                return 2;
            }
        }
        else if (strcmp(argv[i], "-o") == 0 && i + 1 < argc)
            o->out_dir = argv[++i];
        else if (strcmp(argv[i], "-n") == 0 && i + 1 < argc)
            o->run_name = argv[++i];
        else if (strcmp(argv[i], "--check") == 0)
            o->check_only = 1;
        else if (strcmp(argv[i], "-h") == 0 || strcmp(argv[i], "--help") == 0) {
            usage(argv[0]);
            exit(0);
        } else if (argv[i][0] == '-') {
            fprintf(stderr, "Bilinmeyen seçenek: %s\n", argv[i]);
            usage(argv[0]);
            return 2;
        } else if (!o->conf_path)
            o->conf_path = argv[i];
        else {
            usage(argv[0]);
            return 2;
        }
    }
    if (!o->conf_path) {
        usage(argv[0]);
        return 2;
    }
    return 0;
}

/* config'teki tamponları kurar */
static int setup_buffers(app_t *app)
{
    for (int b = 0; b < app->cfg.n_buffers; b++) {
        if (buffer_init(&app->buffers[b], b, app->cfg.buffers[b].name, app->cfg.buffers[b].capacity) != 0) {
            fprintf(stderr, "HATA: %s tamponu oluşturulamadı\n", app->cfg.buffers[b].name);
            /* biri olmadıysa öncekileri de kapat */
            while (--b >= 0)
                buffer_destroy(&app->buffers[b]);
            return -1;
        }
    }
    return 0;
}

/* config'teki her P/C için worker_t doldurur, thread'ler daha başlamadı */
static void setup_workers(app_t *app)
{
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
}

/* thread'leri başlatır, kaç tane başladığını döner */
static int start_workers(app_t *app)
{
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
    return created;
}

/* süre dolana ya da Ctrl+C gelene kadar bekler, 5 s'de bir durum yazar */
static void wait_for_duration(app_t *app, int64_t t0)
{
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
}

/* sonuçları ekrana ve results/ altına yazar */
static void write_results(app_t *app, const char *out_dir, const char *log_path)
{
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
}

int main(int argc, char **argv)
{
    utils_mark_start();

    /* 1) seçenekler ve config */
    options_t opt = {
        .out_dir = "results",
        .console_level = LOG_INFO,
        .file_level = LOG_SYNC,
    };
    int rc = parse_args(argc, argv, &opt);
    if (rc != 0)
        return rc;

    app_t *app = &g_app;
    char err[512];
    if (config_load(opt.conf_path, &app->cfg, err, sizeof err) != 0) {
        fprintf(stderr, "HATA: yapılandırma geçersiz (%s): %s\n", opt.conf_path, err);
        return 1;
    }
    snprintf(app->config_path, sizeof app->config_path, "%s", opt.conf_path);
    if (opt.run_name)
        snprintf(app->run_name, sizeof app->run_name, "%s", opt.run_name);
    else
        path_basename_noext(opt.conf_path, app->run_name, sizeof app->run_name);
    config_print(&app->cfg);
    if (opt.check_only) {
        printf("Yapılandırma geçerli (%d uyarı).\n", app->cfg.n_warnings);
        return 0;
    }

    /* 2) log dosyası ve sonuç klasörü */
    char default_log[512];
    if (!opt.log_path) {
        ensure_dir("logs");
        snprintf(default_log, sizeof default_log, "logs/%.120s.log", app->run_name);
        opt.log_path = default_log;
    }
    if (log_init(opt.log_path, opt.console_level, opt.file_level) != 0) {
        fprintf(stderr, "HATA: log dosyası açılamadı: %s\n", opt.log_path);
        return 1;
    }
    if (ensure_dir(opt.out_dir) != 0) {
        fprintf(stderr, "HATA: sonuç dizini oluşturulamadı: %s\n", opt.out_dir);
        log_close();
        return 1;
    }

    /* 3) tamponlar, worker'lar, dedektör */
    if (setup_buffers(app) != 0) {
        log_close();
        return 1;
    }
    setup_workers(app);
    atomic_store(&app->stop, 0);
    atomic_store(&app->live_produced, 0);
    atomic_store(&app->live_consumed, 0);
    dd_init(app);

    signal(SIGINT, on_sigint);
    log_msg(LOG_NOTE, CAT_SYSTEM, "MAIN", "Başlatılıyor: %s, %d s, log: %s", opt.conf_path,
            app->cfg.duration_s, opt.log_path);

    /* 4) başlat ve bekle */
    double cpu0 = process_cpu_s();
    int64_t t0 = now_ns();
    int created = start_workers(app);
    if (dd_start() != 0)
        log_msg(LOG_ALERT, CAT_SYSTEM, "MAIN", "Dedektör iş parçacığı başlatılamadı");
    wait_for_duration(app, t0);

    /* 5) durdur, hepsini join et */
    log_msg(LOG_NOTE, CAT_SYSTEM, "MAIN", "Süre doldu, iş parçacıklarına durma sinyali veriliyor");
    atomic_store(&app->stop, 1);
    /* dedektörü önce durdur, yoksa kapanan thread'leri bloke diye raporluyor */
    dd_stop();
    for (int i = 0; i < created; i++)
        pthread_join(app->workers[i].thread, NULL);
    app->wall_s = (now_ns() - t0) / 1e9;
    app->cpu_s = process_cpu_s() - cpu0;
    app->n_cpus = cpu_count();
    log_msg(LOG_NOTE, CAT_SYSTEM, "MAIN", "Tüm iş parçacıkları sonlandı (%d/%d join edildi)", created,
            app->n_workers);

    /* 6) kontrol, sonuçlar, temizlik */
    consistency_check(app);
    write_results(app, opt.out_dir, opt.log_path);
    for (int b = 0; b < app->cfg.n_buffers; b++)
        buffer_destroy(&app->buffers[b]);
    dd_destroy();
    log_close();
    return app->consistency_ok ? 0 : 3;
}
