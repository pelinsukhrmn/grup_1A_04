/*
 * metrics.h - verim, bekleme süreleri, CPU, bloke süreleri, kilitlenme sayıları
 * Her thread sadece kendi thread_stats_t'sine yazıyor, main de bunları join'den
 * sonra okuyor. Böylece ölçerken kilide ya da atomiğe gerek kalmıyor.
 */
#ifndef METRICS_H
#define METRICS_H

#include <stdint.h>
#include <stdio.h>

struct app;

typedef struct {
    uint64_t produced;
    uint64_t consumed;
    uint64_t forwarded;       /* aktarıcının çıkışa koyduğu */
    uint64_t aborted;         /* kurtarmada geri alınan */
    uint64_t dropped;         /* tampon kilitlenmesinde kurtarma için atılan öğe */
    uint64_t lost_at_stop;

    uint64_t slot_ops;
    uint64_t slot_waits;      /* tampon dolu olduğu için beklenenler */
    int64_t  slot_wait_ns;

    uint64_t item_ops;
    uint64_t item_waits;
    int64_t  item_wait_ns;

    uint64_t lock_ops;
    uint64_t lock_contended;  /* trylock tutmayanlar */
    int64_t  lock_wait_ns;

    int64_t  max_block_ns;

    int64_t  item_age_ns;     /* öğelerin tamponda geçirdiği toplam süre */
    uint64_t item_age_n;

    int64_t  run_ns;
} thread_stats_t;

void metrics_report(struct app *app, FILE *out);

int metrics_write_csv(struct app *app, const char *path);

/* summary.csv'ye deney başına bir satır ekler */
int metrics_append_summary(struct app *app, const char *path);

#endif /* METRICS_H */
