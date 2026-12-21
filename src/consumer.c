/*
 * consumer.c - Tüketici (ve aktarıcı tüketici) iş parçacığı gerçekleştirimi
 */
#include "consumer.h"
#include "buffer.h"
#include "sync.h"
#include "deadlock_detector.h"
#include "logger.h"
#include "common/context.h"
#include "common/utils.h"

/* Aktarıcı tüketicinin veriyi "işlemesi": basit, deterministik bir dönüşüm. */
static int process_value(int v)
{
    return (v * 2 + 1) % 100000;
}

/* ------------------------------------------------------------------ */
/* GÜVENLİ YOL: aynı anda en fazla bir tampon kilidi                    */
/* ------------------------------------------------------------------ */
static int consume_safe(worker_t *w, buffer_t *in, buffer_t *out)
{
    item_t it;
    int r = buffer_remove(w, in, &it);     /* tampon boşsa burada bekler */
    if (r != SYNC_OK)
        return r;
    w->st.consumed++;
    atomic_fetch_add(&w->app->live_consumed, 1);
    log_msg(LOG_INFO, CAT_CONSUME, w->id, "%s, %d değerini tüketti (%s tamponundan)", w->id, it.value,
            in->name);

    /* Hesaplamayı simüle et: işlem süresi kadar uyu. Bu sırada HİÇBİR kilit
     * tutulmaz; diğer iş parçacıkları tampona serbestçe erişebilir. */
    sync_sleep(w, w->interval_ms);

    if (out) {
        int old = it.value;
        it.value = process_value(it.value);
        it.hops++;
        r = buffer_insert(w, out, &it);    /* çıkış doluysa burada bekler */
        if (r != SYNC_OK) {
            w->st.lost_at_stop++;
            return r;
        }
        w->st.forwarded++;
        log_msg(LOG_INFO, CAT_CONSUME, w->id, "%s, %d değerini işleyip %d olarak %s tamponuna üretti",
                w->id, old, it.value, out->name);
    }
    return SYNC_OK;
}

/* ------------------------------------------------------------------ */
/* İÇ İÇE KİLİTLİ YOL (ordered / nested)                               */
/* ------------------------------------------------------------------ */
/*
 * Adımlar:
 *   1) Girişte bir öğe ve çıkışta bir boş yer AYIR (semaforlar). Bu aşamada
 *      hiçbir mutex tutulmaz.
 *   2) Birinci kilidi al. İşlem süresini bu kilidi tutarken harca
 *      ("kritik bölgede uzun iş" - kötü ama gerçekçi bir desen; deney 3'te
 *      kilitlenme penceresini genişletir).
 *   3) İkinci kilidi al  <-- nested modda A->B ve B->A aktarıcıları burada
 *      birbirinin tuttuğu kilidi bekler: DÖNGÜSEL BEKLEME.
 *   4) Öğeyi taşı, kilitleri ters sırada bırak, semaforlara sinyal ver.
 *
 * Kurtarma (recovery) isteği gelirse 3. adımdaki bekleme SYNC_ABORT ile
 * biter: tutulan kilit bırakılır, ayrılan öğe ve yer iade edilir. Hiçbir
 * veri değiştirilmediği için geri alma (rollback) güvenlidir.
 */
static int consume_nested(worker_t *w, buffer_t *in, buffer_t *out, int ordered)
{
    int r = sync_wait_item(w, in);
    if (r != SYNC_OK)
        return r;
    r = sync_wait_slot(w, out);
    if (r != SYNC_OK) {
        sync_post_item(w, in);
        return r;
    }

    buffer_t *first = in, *second = out;
    if (ordered && out->idx < in->idx) {
        /* Global sıra: her zaman küçük numaralı tamponun kilidi önce */
        first = out;
        second = in;
    }

    r = sync_lock(w, first, 1);
    if (r != SYNC_OK) {
        sync_post_item(w, in);
        sync_post_slot(w, out);
        return r;
    }

    /* İşlem süresi: birinci kilit tutulurken */
    sync_sleep(w, w->interval_ms);

    r = sync_lock(w, second, 1);
    if (r != SYNC_OK) {
        /* GERİ ALMA: tutulan kilidi bırak, ayrılan kaynakları iade et */
        sync_unlock(w, first);
        sync_post_item(w, in);
        sync_post_slot(w, out);
        return r;
    }

    /* Her iki kilit de tutuluyor: öğeyi atomik olarak taşı */
    item_t it;
    buffer_take_locked(in, &it);
    w->st.item_age_ns += now_ns() - it.t_insert_ns;
    w->st.item_age_n++;
    w->st.consumed++;
    atomic_fetch_add(&w->app->live_consumed, 1);
    int old = it.value;
    it.value = process_value(it.value);
    it.hops++;
    buffer_put_locked(out, &it);
    w->st.forwarded++;
    log_msg(LOG_INFO, CAT_CONSUME, w->id,
            "%s, %d değerini %s tamponundan tüketti, işleyip %d olarak %s tamponuna üretti (iki kilit tutularak)",
            w->id, old, in->name, it.value, out->name);

    /* Kilitler alınış sırasının TERSİNDE bırakılır */
    sync_unlock(w, second);
    sync_unlock(w, first);
    sync_post_slot(w, in);
    sync_post_item(w, out);
    return SYNC_OK;
}

void *consumer_thread(void *arg)
{
    worker_t *w = (worker_t *)arg;
    app_t *app = w->app;
    buffer_t *in = &app->buffers[w->in_buf];
    buffer_t *out = (w->out_buf >= 0) ? &app->buffers[w->out_buf] : NULL;
    lock_mode_t mode = app->cfg.mode;
    int nested_path = (out != NULL && mode != LOCK_MODE_SAFE);
    int64_t t_start = now_ns();

    dd_set_state(w->idx, TS_RUNNING, -1);
    if (out)
        log_msg(LOG_NOTE, CAT_SYSTEM, w->id,
                "Tüketici %s başladı: %s -> %s aktarır, işlem %d ms, yol: %s", w->id, in->name,
                out->name, w->interval_ms, nested_path ? lock_mode_name(mode) : "safe");
    else
        log_msg(LOG_NOTE, CAT_SYSTEM, w->id, "Tüketici %s başladı: %s tüketir, işlem %d ms",
                w->id, in->name, w->interval_ms);

    while (!atomic_load(&app->stop)) {
        int r;
        if (nested_path)
            r = consume_nested(w, in, out, mode == LOCK_MODE_ORDERED);
        else
            r = consume_safe(w, in, out);

        if (r == SYNC_STOP)
            break;
        if (r == SYNC_ABORT) {
            /* Kurban seçildik: işlem geri alındı. Aynı kilitlenmeye hemen
             * yeniden girmemek için rastgele bir süre geri çekil (backoff).
             * Rastgelelik, iki iş parçacığının sürekli aynı anda yeniden
             * denemesini (livelock) önler. */
            w->st.aborted++;
            int backoff = 1 + (int)(rng_next(&w->rng) % (unsigned)(2 * w->interval_ms + 10));
            log_msg(LOG_WARN, CAT_DEADLOCK, w->id,
                    "%s işlemini geri aldı (kilit bırakıldı, öğe/yer iade edildi), %d ms geri çekiliyor",
                    w->id, backoff);
            sync_sleep(w, backoff);
        }
    }

    w->st.run_ns = now_ns() - t_start;
    dd_set_state(w->idx, TS_DONE, -1);
    log_msg(LOG_NOTE, CAT_SYSTEM, w->id, "Tüketici %s sonlandı (%llu öğe tüketildi)", w->id,
            (unsigned long long)w->st.consumed);
    return NULL;
}
