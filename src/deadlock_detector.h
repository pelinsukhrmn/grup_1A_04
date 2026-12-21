/*
 * deadlock_detector.h - kilitlenme dedektörü
 * Thread'ler durum değiştirdikçe registry'ye yazıyor (kim neyi tutuyor, neyi bekliyor).
 * Dedektör thread'i bunun kopyasından wait-for graph kurup döngü arıyor, zaman
 * aşımına bakmıyor. recovery açıksa döngüden bir kurban seçip geri aldırıyor.
 */
#ifndef DEADLOCK_DETECTOR_H
#define DEADLOCK_DETECTOR_H

#include <stdint.h>
#include "config_parser.h"

struct app;

typedef enum {
    TS_NEW = 0,      /* henüz başlamadı */
    TS_RUNNING,
    TS_SLEEPING,     /* interval / işlem süresi kadar uyuyor */
    TS_WAIT_LOCK,    /* res = beklenen tampon */
    TS_WAIT_ITEM,    /* tampon boş, full_slots'ta bekliyor */
    TS_WAIT_SLOT,    /* tampon dolu, empty_slots'ta bekliyor */
    TS_DONE
} thread_state_t;

typedef struct {
    uint64_t scans;
    uint64_t deadlocks;          /* doğrulanmış olanlar */
    uint64_t recoveries;
    uint64_t stuck_no_cycle;
    uint64_t contention_samples; /* bir kilitte >=2 bekleyen görülen tarama */
    uint64_t long_blocks;        /* >= 1 s bloke */
    double   first_deadlock_s;   /* -1: hiç olmadı */
    int64_t  detect_latency_ns;  /* toplam, oluşumdan tespite */
    int64_t  max_detect_latency_ns;
    int64_t  scan_ns;
    double   deadlocked_s;       /* yaklaşık */

    /* çekişme: tarama anlarında görülen bekleyen sayıları */
    uint64_t lock_contention[MAX_BUFFERS];
    int      max_lock_waiters[MAX_BUFFERS];
    int      max_slot_waiters[MAX_BUFFERS];
    int      max_item_waiters[MAX_BUFFERS];
} dd_stats_t;

int dd_init(struct app *app);

/* worker'lar çağırıyor */
void dd_set_state(int tid, thread_state_t st, int res);
void dd_lock_acquired(int tid, int buf);
void dd_lock_released(int tid, int buf);
int  dd_lock_holder(int buf);          /* kilidi tutan iş parçacığı, yoksa -1 */
int  dd_take_abort(int tid);           /* istek varsa 1 döner, temizler */

/* Semafor jetonu muhasebesi. sem: DD_SEM_ITEM (dolu_yer) ya da DD_SEM_SLOT (bos_yer).
 * Dedektör bunlarla "semaforu geçmiş ama defteri henüz güncellememiş" thread'leri
 * fark ediyor; yoksa böyle bir thread anlık görüntüde bekliyor görünebilir. */
#define DD_SEM_ITEM 0
#define DD_SEM_SLOT 1
void dd_sem_posting(int buf, int sem);                  /* sem_post'tan hemen önce */
void dd_sem_taken(int buf, int sem);                    /* beklemeden (trywait) alındı */
void dd_wait_done(int tid, int buf, int sem, int got);  /* bekleme bitti, got: jeton alındı */

int  dd_start(void);
void dd_stop(void);
void dd_get_stats(dd_stats_t *out);
void dd_destroy(void);

const char *dd_state_name(thread_state_t st);

#endif /* DEADLOCK_DETECTOR_H */
