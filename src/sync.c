/*
 * sync.c - mutex ve semafor fonksiyonları, üstüne log ve süre ölçümü ekli
 */
#include "sync.h"
#include "deadlock_detector.h"
#include "logger.h"
#include "common/utils.h"

#include <errno.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

/* kilit boşalınca zaten hemen uyanıyor, bu süreler sadece stop/abort
 * isteğini ne kadar geç fark edeceğimizi belirliyor */
#define LOCK_POLL_MS 20
#define SEM_POLL_MS  50

/* süre bitti mi? */
static int stopping(worker_t *w)
{
    return atomic_load(&w->app->stop);
}

/* en uzun beklemeyi tut */
static void note_block(worker_t *w, int64_t waited)
{
    if (waited > w->st.max_block_ns)
        w->st.max_block_ns = waited;
}

/* kilidi al, doluysa bekle.
 * SYNC_OK: aldık, SYNC_STOP: süre bitti, SYNC_ABORT: kurban seçildik */
int sync_lock(worker_t *w, buffer_t *b, int abortable)
{
    w->st.lock_ops++;

    /* trylock tutmazsa kilit başkasında, bunu çekişme olarak sayıyoruz */
    if (pthread_mutex_trylock(&b->mutex) != 0) {
        w->st.lock_contended++;
        if (log_enabled(LOG_INFO)) {
            int h = dd_lock_holder(b->idx);
            log_msg(LOG_INFO, CAT_WAIT, w->id, "%s, %s kilidini bekliyor (sahibi: %s)",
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
            /* süre bitti mi, dedektör bizi kurban seçti mi? */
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
    dd_lock_acquired(w->idx, b->idx);
    log_msg(LOG_INFO, CAT_LOCK, w->id, "%s, %s kilidini aldı", w->id, b->name);
    return SYNC_OK;
}

/* önce defterden siliyoruz ki dedektör kilidi hâlâ bizde sanmasın */
void sync_unlock(worker_t *w, buffer_t *b)
{
    /* unlock'tan önce logluyoruz, yoksa sonraki sahibin "aldı" satırı
     * bizim "bıraktı" satırımızdan önce düşebiliyor */
    dd_lock_released(w->idx, b->idx);
    log_msg(LOG_INFO, CAT_LOCK, w->id, "%s, %s kilidini bıraktı", w->id, b->name);
    pthread_mutex_unlock(&b->mutex);
}

/* wait_slot ve wait_item ikisi de bunu kullanıyor */
static int sem_wait_tracked(worker_t *w, buffer_t *b, sem_t *sem, const char *sem_name,
                            thread_state_t st, uint64_t *waits, int64_t *wait_ns)
{
    int which = (st == TS_WAIT_SLOT) ? DD_SEM_SLOT : DD_SEM_ITEM;
    /* müsaitse hiç bekleme */
    if (sem_trywait(sem) == 0) {
        dd_sem_taken(b->idx, which);
        log_msg(LOG_SYNC, CAT_SEM, w->id, "%s, sem_wait(%s.%s) -> hemen geçti",
                w->id, b->name, sem_name);
        return SYNC_OK;
    }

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
        /* dedektör bizi kurban seçmiş olabilir */
        if (st == TS_WAIT_SLOT && dd_take_abort(w->idx)) {
            result = SYNC_ABORT;
            break;
        }
    }
    int64_t waited = now_ns() - t0;
    *wait_ns += waited;
    note_block(w, waited);
    /* dedektör arada yakalamasın diye ikisini birlikte yazıyoruz */
    dd_wait_done(w->idx, b->idx, which, result == SYNC_OK);
    if (result == SYNC_OK)
        log_msg(LOG_SYNC, CAT_SEM, w->id, "%s, sem_wait(%s.%s) -> %.3f ms bekledikten sonra geçti",
                w->id, b->name, sem_name, waited / 1e6);
    return result;
}

/* boş yer bekle */
int sync_wait_slot(worker_t *w, buffer_t *b)
{
    w->st.slot_ops++;
    return sem_wait_tracked(w, b, &b->empty_slots, "bos_yer", TS_WAIT_SLOT,
                            &w->st.slot_waits, &w->st.slot_wait_ns);
}

/* öğe bekle */
int sync_wait_item(worker_t *w, buffer_t *b)
{
    w->st.item_ops++;
    return sem_wait_tracked(w, b, &b->full_slots, "dolu_yer", TS_WAIT_ITEM,
                            &w->st.item_waits, &w->st.item_wait_ns);
}

/* bir yer boşaldı */
void sync_post_slot(worker_t *w, buffer_t *b)
{
    log_msg(LOG_SYNC, CAT_SEM, w->id, "%s, sem_post(%s.bos_yer)", w->id, b->name);
    dd_sem_posting(b->idx, DD_SEM_SLOT);
    sem_post(&b->empty_slots);
}

/* bir öğe eklendi */
void sync_post_item(worker_t *w, buffer_t *b)
{
    log_msg(LOG_SYNC, CAT_SEM, w->id, "%s, sem_post(%s.dolu_yer)", w->id, b->name);
    dd_sem_posting(b->idx, DD_SEM_ITEM);
    sem_post(&b->full_slots);
}

/* uyurken durumu da yazıyoruz ki dedektör bekliyor sanmasın */
void sync_sleep(worker_t *w, int ms)
{
    if (ms <= 0)
        return;
    dd_set_state(w->idx, TS_SLEEPING, -1);
    sleep_ms(ms);
    dd_set_state(w->idx, TS_RUNNING, -1);
}
