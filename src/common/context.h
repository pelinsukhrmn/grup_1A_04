/*
 * context.h - worker_t (tek thread) ve app_t (tüm program durumu)
 */
#ifndef CONTEXT_H
#define CONTEXT_H

#include <pthread.h>
#include <stdatomic.h>
#include <stdint.h>

#include "../config_parser.h"
#include "../buffer.h"
#include "../metrics.h"

/* sync_* dönüş kodları */
#define SYNC_OK     0
#define SYNC_STOP  -1   /* süre bitti, çık */
#define SYNC_ABORT -2   /* kurban seçildik, geri al */

typedef struct worker {
    int idx;
    char id[MAX_NAME];
    thread_kind_t kind;
    int in_buf;                 /* -1: yok */
    int out_buf;
    int interval_ms;
    pthread_t thread;
    uint32_t rng;
    struct app *app;
    thread_stats_t st;          /* yalnızca bu iş parçacığı yazar */
} worker_t;

typedef struct app {
    config_t cfg;
    char config_path[512];
    char run_name[128];         /* experiment1 gibi */
    buffer_t buffers[MAX_BUFFERS];
    worker_t workers[MAX_THREADS];
    int n_workers;

    /* herkes kilitsiz okuyor, o yüzden atomik */
    atomic_int stop;

    /* 5 sn'lik durum satırı için */
    atomic_ullong live_produced;
    atomic_ullong live_consumed;

    double wall_s;
    double cpu_s;
    int n_cpus;
    int consistency_ok;
    char consistency_msg[512];
} app_t;

#endif /* CONTEXT_H */
