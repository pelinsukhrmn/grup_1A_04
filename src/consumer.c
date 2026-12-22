/*
 * consumer.c - tüketici ve aktarıcı thread
 */
#include "consumer.h"
#include "buffer.h"
#include "sync.h"
#include "deadlock_detector.h"
#include "logger.h"
#include "common/context.h"
#include "common/utils.h"

/* aktarıcının "işlemesi", içeriği önemli değil */
static int process_value(int v)
{
    return (v * 2 + 1) % 100000;
}

/* safe: al, kilidi bırak, işle, çıkış varsa ona ekle.
 * hiç iki kilit birden tutmadığı için burada deadlock olmuyor */
static int consume_safe(worker_t *w, buffer_t *in, buffer_t *out)
{
    item_t it;
    int r = buffer_remove(w, in, &it);
    if (r != SYNC_OK)
        return r;
    w->st.consumed++;
    atomic_fetch_add(&w->app->live_consumed, 1);
    log_msg(LOG_INFO, CAT_CONSUME, w->id, "%s, %d değerini tüketti (%s tamponundan)", w->id, it.value,
            in->name);

    /* burada hiç kilit tutmuyoruz */
    sync_sleep(w, w->interval_ms);

    if (out) {
        int old = it.value;
        it.value = process_value(it.value);
        it.hops++;
        r = buffer_insert(w, out, &it);
        if (r == SYNC_ABORT) {
            /* kurban seçildik: öğeyi atıp baştan devam */
            w->st.dropped++;
            log_msg(LOG_WARN, CAT_DEADLOCK, w->id,
                    "%s, %s tamponunda yer açılmadığı için %d değerini attı (kurtarma)",
                    w->id, out->name, it.value);
            return SYNC_OK;
        }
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

/* kurban seçilince buraya geliyoruz: ayırdığımız öğeyi girişten çıkarıp atıyoruz,
 * tamponda bir yer açılıyor */
static int drop_reserved_item(worker_t *w, buffer_t *in, buffer_t *out)
{
    if (sync_lock(w, in, 0) != SYNC_OK) {
        sync_post_item(w, in);
        return SYNC_STOP;
    }
    item_t it;
    buffer_take_locked(in, &it);
    sync_unlock(w, in);
    sync_post_slot(w, in);
    w->st.consumed++;
    w->st.dropped++;
    atomic_fetch_add(&w->app->live_consumed, 1);
    log_msg(LOG_WARN, CAT_DEADLOCK, w->id,
            "%s, %s tamponunda yer açılmadığı için %d değerini %s tamponundan çıkarıp attı (kurtarma)",
            w->id, out->name, it.value, in->name);
    return SYNC_OK;
}

/* ordered / nested: iki kilit birlikte tutuluyor.
 * Semaforlar kilitsiz ayrılıyor, sonra ilk kilit alınıp işlem süresi kilit
 * tutulurken harcanıyor (deney 3'te kilitlenme penceresini bilerek açıyor).
 * Nested'da A->B ve B->A aktarıcıları ikinci kilitte birbirini bekliyor.
 * Abort gelirse henüz veriye dokunmadığımız için geri almak güvenli. */
static int consume_nested(worker_t *w, buffer_t *in, buffer_t *out, int ordered)
{
    /* 1) girişten öğe, çıkıştan yer ayır. henüz kilit yok */
    int r = sync_wait_item(w, in);
    if (r != SYNC_OK)
        return r;
    r = sync_wait_slot(w, out);
    if (r == SYNC_ABORT)
        return drop_reserved_item(w, in, out);
    if (r != SYNC_OK) {
        sync_post_item(w, in);
        return r;
    }

    /* 2) hangi kilit önce? nested: giriş sonra çıkış, ordered: tampon sırası */
    buffer_t *first = in, *second = out;
    if (ordered && out->idx < in->idx) {
        /* küçük numaralı tampon her zaman önce */
        first = out;
        second = in;
    }

    /* 3) ilk kilidi al, uyu, sonra ikinciyi iste */
    r = sync_lock(w, first, 1);
    if (r != SYNC_OK) {
        sync_post_item(w, in);
        sync_post_slot(w, out);
        return r;
    }

    sync_sleep(w, w->interval_ms);

    r = sync_lock(w, second, 1);
    if (r != SYNC_OK) {
        /* olmadı, aldığımız her şeyi geri ver */
        sync_unlock(w, first);
        sync_post_item(w, in);
        sync_post_slot(w, out);
        return r;
    }

    /* 4) iki kilit de bizde, öğeyi taşı */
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

    /* 5) kilitleri bırak, bekleyenlere haber ver */
    sync_unlock(w, second);
    sync_unlock(w, first);
    sync_post_slot(w, in);
    sync_post_item(w, out);
    return SYNC_OK;
}

/* tüketici thread'i, süre bitene kadar döner */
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
            /* sabit süre beklersek iki thread hep aynı anda tekrar deneyip
             * yine kilitleniyor, o yüzden rastgele backoff */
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
