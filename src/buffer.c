/*
 * buffer.c - sınırlı tampon
 */
#include "buffer.h"
#include "sync.h"
#include "logger.h"
#include "common/utils.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

/* mutex ve semaforları kurar. başta hepsi boş: empty_slots = kapasite,
 * full_slots = 0. sorun olursa -1 */
int buffer_init(buffer_t *b, int idx, const char *name, int capacity)
{
    memset(b, 0, sizeof *b);
    b->idx = idx;
    snprintf(b->name, sizeof b->name, "%s", name);
    b->capacity = capacity;
    b->slots = calloc((size_t)capacity, sizeof(item_t));
    if (!b->slots)
        return -1;
    if (pthread_mutex_init(&b->mutex, NULL) != 0)
        goto fail_slots;
    if (sem_init(&b->empty_slots, 0, (unsigned)capacity) != 0)
        goto fail_mutex;
    if (sem_init(&b->full_slots, 0, 0) != 0)
        goto fail_empty;
    b->created_ns = b->last_change_ns = now_ns();
    return 0;

    /* bir yerde hata olduysa o ana kadar açtıklarımızı kapat */
fail_empty:
    sem_destroy(&b->empty_slots);
fail_mutex:
    pthread_mutex_destroy(&b->mutex);
fail_slots:
    free(b->slots);
    b->slots = NULL;
    return -1;
}

/* semaforları, mutex'i ve belleği bırak */
void buffer_destroy(buffer_t *b)
{
    sem_destroy(&b->empty_slots);
    sem_destroy(&b->full_slots);
    pthread_mutex_destroy(&b->mutex);
    free(b->slots);
    b->slots = NULL;
}

/* ortalama doluluk için count*süre topluyoruz, mutex tutulurken çağır */
static void account_occupancy(buffer_t *b)
{
    int64_t now = now_ns();
    b->occ_integral += (int64_t)b->count * (now - b->last_change_ns);
    b->last_change_ns = now;
}

/* sona (tail) ekler, mutex'i alıp öyle çağırın */
void buffer_put_locked(buffer_t *b, const item_t *it)
{
    /* semaforlar doğruysa buraya hiç girmemeli, girerse race var demek */
    if (b->count >= b->capacity) {
        log_msg(LOG_ALERT, CAT_BUFFER, "SISTEM",
                "TUTARLILIK HATASI: %s dolu tampona ekleme (count=%d)", b->name, b->count);
        log_close();
        abort();
    }
    account_occupancy(b);
    b->slots[b->tail] = *it;
    b->slots[b->tail].t_insert_ns = now_ns();
    b->tail = (b->tail + 1) % b->capacity;
    b->count++;
    b->total_in++;
    if (b->count > b->max_count)
        b->max_count = b->count;
}

/* baştan (head) alır, mutex'i alıp öyle çağırın */
void buffer_take_locked(buffer_t *b, item_t *it)
{
    if (b->count <= 0) {
        log_msg(LOG_ALERT, CAT_BUFFER, "SISTEM",
                "TUTARLILIK HATASI: %s boş tampondan alma (count=%d)", b->name, b->count);
        log_close();
        abort();
    }
    account_occupancy(b);
    *it = b->slots[b->head];
    b->head = (b->head + 1) % b->capacity;
    b->count--;
    b->total_out++;
}

/* ekle, doluysa yer açılana kadar bekle */
int buffer_insert(worker_t *w, buffer_t *b, item_t *it)
{
    /* önce yer ayır, mutex'i tutarken beklersek tüketici giremez */
    int r = sync_wait_slot(w, b);
    if (r != SYNC_OK)
        return r;

    r = sync_lock(w, b, 0);
    if (r != SYNC_OK) {
        sync_post_slot(w, b);   /* yeri geri ver */
        return r;
    }
    buffer_put_locked(b, it);
    /* log'u kilit içinde yazıyoruz ki dosyadaki sıra tampondakiyle aynı olsun */
    log_msg(LOG_INFO, CAT_BUFFER, w->id, "%s, %d değerini %s tamponuna ekledi (doluluk %d/%d)",
            w->id, it->value, b->name, b->count, b->capacity);
    sync_unlock(w, b);

    /* bekleyen tüketici varsa uyansın */
    sync_post_item(w, b);
    return SYNC_OK;
}

/* al, boşsa öğe gelene kadar bekle */
int buffer_remove(worker_t *w, buffer_t *b, item_t *it)
{
    /* insert ile aynı mantık: önce semafor sonra mutex */
    int r = sync_wait_item(w, b);
    if (r != SYNC_OK)
        return r;

    r = sync_lock(w, b, 0);
    if (r != SYNC_OK) {
        sync_post_item(w, b);
        return r;
    }
    buffer_take_locked(b, it);
    log_msg(LOG_INFO, CAT_BUFFER, w->id, "%s, %d değerini %s tamponundan aldı (doluluk %d/%d)",
            w->id, it->value, b->name, b->count, b->capacity);
    sync_unlock(w, b);

    /* bekleyen üretici varsa uyansın */
    sync_post_slot(w, b);

    w->st.item_age_ns += now_ns() - it->t_insert_ns;
    w->st.item_age_n++;
    return SYNC_OK;
}

/* kilit almıyor, sadece durum satırında kullanıyoruz */
int buffer_approx_count(buffer_t *b)
{
    int v = 0;
    sem_getvalue(&b->full_slots, &v);
    return v < 0 ? 0 : v;
}
