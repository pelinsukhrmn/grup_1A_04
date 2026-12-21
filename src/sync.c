/*
 * sync.c - İzlenen senkronizasyon işlemlerinin gerçekleştirimi
 */
#include "sync.h"
#include "deadlock_detector.h"
#include "logger.h"
#include "common/utils.h"

#include <errno.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

/* Zaman aşımlı bekleme denemelerinin aralığı. Uyanma bu süreden önce de
 * olur (kilit bırakılınca / semafor artınca hemen); bu değer yalnızca
 * durdurma ve kurtarma isteklerinin ne kadar hızlı fark edileceğini belirler. */
#define LOCK_POLL_MS 20
#define SEM_POLL_MS  50

static int stopping(worker_t *w)
{
    return atomic_load(&w->app->stop);
}

/* Bekleme süresini istatistiğe işler ve en uzun bloke süresini günceller. */
static void note_block(worker_t *w, int64_t waited)
{
    if (waited > w->st.max_block_ns)
        w->st.max_block_ns = waited;
}

/* ------------------------------------------------------------------ */
/* MUTEX                                                               */
/* ------------------------------------------------------------------ */

int sync_lock(worker_t *w, buffer_t *b, int abortable)
{
    w->st.lock_ops++;

    /* Önce beklemeden dene: kilit boşsa hemen alınır ve "bekleme" yaşanmaz.
     * trylock başarısızsa kilit başka bir iş parçacığındadır = ÇEKİŞME. */
    if (pthread_mutex_trylock(&b->mutex) != 0) {
        w->st.lock_contended++;
        if (log_enabled(LOG_SYNC)) {
            int h = dd_lock_holder(b->idx);
            log_msg(LOG_SYNC, CAT_WAIT, w->id, "%s, %s kilidini bekliyor (sahibi: %s)",
                    w->id, b->name, h >= 0 ? w->app->workers[h].id : "-");
        }
        dd_set_state(w->idx, TS_WAIT_LOCK, b->idx);
        int64_t t0 = now_ns();
        for (;;) {
            struct timespec ts;
            abs_timeout_ms(&ts, LOCK_POLL_MS);
            int r = pthread_mutex_timedlock(&b->mutex, &ts);
            if (r == 0)
                break;
            if (r != ETIMEDOUT && r != EINTR) {
                log_msg(LOG_ALERT, CAT_LOCK, w->id, "pthread_mutex_timedlock hatası: %s",
                        strerror(r));
                abort();
            }
            /* Hâlâ bekliyoruz: çıkış ya da kurtarma isteği var mı? */
            if (stopping(w) || (abortable && dd_take_abort(w->idx))) {
                int64_t waited = now_ns() - t0;
                w->st.lock_wait_ns += waited;
                note_block(w, waited);
                dd_set_state(w->idx, TS_RUNNING, -1);
                if (stopping(w))
                    return SYNC_STOP;
                log_msg(LOG_WARN, CAT_LOCK, w->id,
                        "%s, %s kilidini beklemeyi bıraktı (kurtarma: işlem geri alınacak)",
                        w->id, b->name);
                return SYNC_ABORT;
            }
        }
        int64_t waited = now_ns() - t0;
        w->st.lock_wait_ns += waited;
        note_block(w, waited);
    }
    /* Kilit alındı: önce deftere yaz, sonra logla (log sırası gerçek sırayla uyumlu) */
    dd_lock_acquired(w->idx, b->idx);
    log_msg(LOG_SYNC, CAT_LOCK, w->id, "%s, %s kilidini aldı", w->id, b->name);
    return SYNC_OK;
}

void sync_unlock(worker_t *w, buffer_t *b)
{
    /* Bırakma, gerçek unlock'tan ÖNCE loglanır; aksi halde bir sonraki
     * sahibin "aldı" satırı bu "bıraktı" satırından önce görünebilirdi. */
    dd_lock_released(w->idx, b->idx);
    log_msg(LOG_SYNC, CAT_LOCK, w->id, "%s, %s kilidini bıraktı", w->id, b->name);
    pthread_mutex_unlock(&b->mutex);
}

/* ------------------------------------------------------------------ */
/* SEMAFOR                                                             */
/* ------------------------------------------------------------------ */

/* Ortak semafor bekleme döngüsü.
 *   st       : beklerken deftere yazılacak durum (WAIT_ITEM / WAIT_SLOT)
 *   waits    : bekleme sayacı, wait_ns: toplam bekleme süresi (istatistik)
 */
static int sem_wait_tracked(worker_t *w, buffer_t *b, sem_t *sem, const char *sem_name,
                            thread_state_t st, uint64_t *waits, int64_t *wait_ns)
{
    /* Beklemeden dene: değer > 0 ise hemen azaltılır */
    if (sem_trywait(sem) == 0) {
        log_msg(LOG_SYNC, CAT_SEM, w->id, "%s, sem_wait(%s.%s) -> hemen geçti",
                w->id, b->name, sem_name);
        return SYNC_OK;
    }

    /* Semafor 0: tampon dolu (boş yer yok) ya da boş (öğe yok) */
    (*waits)++;
    if (st == TS_WAIT_SLOT)
        log_msg(LOG_INFO, CAT_BUFFER, w->id, "%s tamponu DOLU (%d/%d), %s boş yer bekliyor",
                b->name, b->capacity, b->capacity, w->id);
    else
        log_msg(LOG_INFO, CAT_BUFFER, w->id, "%s tamponu BOŞ (0/%d), %s öğe bekliyor",
                b->name, b->capacity, w->id);

    dd_set_state(w->idx, st, b->idx);
    int64_t t0 = now_ns();
    int result = SYNC_OK;
    for (;;) {
        struct timespec ts;
        abs_timeout_ms(&ts, SEM_POLL_MS);
        if (sem_timedwait(sem, &ts) == 0)
            break;
        if (errno != ETIMEDOUT && errno != EINTR) {
            log_msg(LOG_ALERT, CAT_SEM, w->id, "sem_timedwait hatası: %s", strerror(errno));
            abort();
        }
        if (stopping(w)) {
            result = SYNC_STOP;
            break;
        }
    }
    int64_t waited = now_ns() - t0;
    *wait_ns += waited;
    note_block(w, waited);
    dd_set_state(w->idx, TS_RUNNING, -1);
    if (result == SYNC_OK)
        log_msg(LOG_SYNC, CAT_SEM, w->id, "%s, sem_wait(%s.%s) -> %.3f ms bekledikten sonra geçti",
                w->id, b->name, sem_name, waited / 1e6);
    return result;
}

int sync_wait_slot(worker_t *w, buffer_t *b)
{
    w->st.slot_ops++;
    return sem_wait_tracked(w, b, &b->empty_slots, "bos_yer", TS_WAIT_SLOT,
                            &w->st.slot_waits, &w->st.slot_wait_ns);
}

int sync_wait_item(worker_t *w, buffer_t *b)
{
    w->st.item_ops++;
    return sem_wait_tracked(w, b, &b->full_slots, "dolu_yer", TS_WAIT_ITEM,
                            &w->st.item_waits, &w->st.item_wait_ns);
}

void sync_post_slot(worker_t *w, buffer_t *b)
{
    log_msg(LOG_SYNC, CAT_SEM, w->id, "%s, sem_post(%s.bos_yer)", w->id, b->name);
    sem_post(&b->empty_slots);
}

void sync_post_item(worker_t *w, buffer_t *b)
{
    log_msg(LOG_SYNC, CAT_SEM, w->id, "%s, sem_post(%s.dolu_yer)", w->id, b->name);
    sem_post(&b->full_slots);
}

void sync_sleep(worker_t *w, int ms)
{
    if (ms <= 0)
        return;
    dd_set_state(w->idx, TS_SLEEPING, -1);
    sleep_ms(ms);
    dd_set_state(w->idx, TS_RUNNING, -1);
}
