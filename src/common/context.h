/*
 * context.h - Uygulama genel durumu ve iş parçacığı bağlamı
 *
 * Tüm modüllerin ortak kullandığı iki yapı burada tanımlanır:
 *   worker_t : bir üretici ya da tüketici iş parçacığının kimliği, bağlantıları
 *              ve kendi istatistikleri
 *   app_t    : yapılandırma, tamponlar, iş parçacıkları ve durdurma bayrağı
 */
#ifndef CONTEXT_H
#define CONTEXT_H

#include <pthread.h>
#include <stdatomic.h>
#include <stdint.h>

#include "../config_parser.h"
#include "../buffer.h"
#include "../metrics.h"

/* Senkronizasyon fonksiyonlarının ortak dönüş kodları */
#define SYNC_OK     0
#define SYNC_STOP  -1   /* çalışma süresi doldu, iş parçacığı çıkmalı */
#define SYNC_ABORT -2   /* kilitlenme kurtarması: işlem geri alınmalı */

typedef struct worker {
    int idx;                    /* registry ve dizilerdeki sıra numarası */
    char id[MAX_NAME];          /* "P1", "C3" */
    thread_kind_t kind;
    int in_buf;                 /* tüketici girişi (-1: yok) */
    int out_buf;                /* üretici / aktarıcı çıkışı (-1: yok) */
    int interval_ms;            /* üretim aralığı / işlem süresi */
    pthread_t thread;
    uint32_t rng;               /* iş parçacığına özel rastgele sayı durumu */
    struct app *app;
    thread_stats_t st;          /* yalnızca bu iş parçacığı yazar */
} worker_t;

typedef struct app {
    config_t cfg;
    char config_path[512];
    char run_name[128];         /* sonuç dosyalarının adı (örn. experiment1) */
    buffer_t buffers[MAX_BUFFERS];
    worker_t workers[MAX_THREADS];
    int n_workers;

    /* Durdurma bayrağı: ana iş parçacığı süre dolunca 1 yapar.
     * Atomik tanımlanır çünkü tüm iş parçacıkları kilit almadan okur. */
    atomic_int stop;

    /* Canlı durum satırı için atomik sayaçlar (ana iş parçacığı okur) */
    atomic_ullong live_produced;
    atomic_ullong live_consumed;

    /* Sonuç ölçümleri (ana iş parçacığı doldurur) */
    double wall_s;              /* gerçek çalışma süresi */
    double cpu_s;               /* proses CPU zamanı */
    int n_cpus;
    int consistency_ok;         /* tampon sayaçları tutarlı mı */
    char consistency_msg[512];
} app_t;

#endif /* CONTEXT_H */
