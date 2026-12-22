/*
 * producer.c - üretici thread
 */
#include "producer.h"
#include "buffer.h"
#include "sync.h"
#include "deadlock_detector.h"
#include "logger.h"
#include "common/context.h"
#include "common/utils.h"

/* üretici thread'i: üret, ekle, uyu, süre bitene kadar tekrarla */
void *producer_thread(void *arg)
{
    worker_t *w = (worker_t *)arg;
    app_t *app = w->app;
    buffer_t *out = &app->buffers[w->out_buf];
    int64_t t_start = now_ns();
    uint32_t seq = 0;

    dd_set_state(w->idx, TS_RUNNING, -1);
    log_msg(LOG_NOTE, CAT_SYSTEM, w->id, "Üretici %s başladı: %s tamponuna her %d ms'de bir üretir",
            w->id, out->name, w->interval_ms);

    while (!atomic_load(&app->stop)) {
        /* rng her thread'e ayrı, kilit gerekmiyor */
        item_t it;
        it.value = (int)(rng_next(&w->rng) % 1000);
        it.origin = w->idx;
        it.seq = ++seq;
        it.hops = 0;
        it.t_insert_ns = 0;
        log_msg(LOG_INFO, CAT_PRODUCE, w->id, "%s, %d değerini üretti (#%u)", w->id, it.value, it.seq);

        /* doluysa burada bekliyoruz */
        if (buffer_insert(w, out, &it) != SYNC_OK) {
            /* süre bitti, öğe tampona giremedi */
            w->st.lost_at_stop++;
            break;
        }
        w->st.produced++;
        atomic_fetch_add(&app->live_produced, 1);

        sync_sleep(w, w->interval_ms);
    }

    w->st.run_ns = now_ns() - t_start;
    dd_set_state(w->idx, TS_DONE, -1);
    log_msg(LOG_NOTE, CAT_SYSTEM, w->id, "Üretici %s sonlandı (%llu öğe üretildi)", w->id,
            (unsigned long long)w->st.produced);
    return NULL;
}
