/*
 * buffer.c - Sınırlı tampon gerçekleştirimi
 */
#include "buffer.h"
#include "sync.h"
#include "logger.h"
#include "common/utils.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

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
        return -1;
    /* pshared = 0: semafor aynı prosesin iş parçacıkları arasında paylaşılır */
    if (sem_init(&b->empty_slots, 0, (unsigned)capacity) != 0)
        return -1;
    if (sem_init(&b->full_slots, 0, 0) != 0)
        return -1;
    b->created_ns = b->last_change_ns = now_ns();
    return 0;
}

void buffer_destroy(buffer_t *b)
{
    sem_destroy(&b->empty_slots);
    sem_destroy(&b->full_slots);
    pthread_mutex_destroy(&b->mutex);
    free(b->slots);
    b->slots = NULL;
}

/* Doluluk-zaman integralini günceller (mutex tutulurken çağrılır).
 * Ortalama doluluk = integral / toplam süre. */
static void account_occupancy(buffer_t *b)
{
    int64_t now = now_ns();
    b->occ_integral += (int64_t)b->count * (now - b->last_change_ns);
    b->last_change_ns = now;
}

void buffer_put_locked(buffer_t *b, const item_t *it)
{
    /* Tutarlılık denetimi: semafor doğru kullanıldıysa burada tampon asla
     * dolu olamaz. Dolu ise senkronizasyon hatası (race condition) vardır. */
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

int buffer_insert(worker_t *w, buffer_t *b, item_t *it)
{
    /* 1) Boş yer ayır: tampon doluysa burada beklenir (mutex TUTULMUYOR) */
    int r = sync_wait_slot(w, b);
    if (r != SYNC_OK)
        return r;

    /* 2) Kritik bölge: dairesel diziye yazma. abortable=0 çünkü bu yolda
     *    başka kilit tutulmaz, kurtarmaya gerek yoktur. */
    r = sync_lock(w, b, 0);
    if (r != SYNC_OK) {
        sync_post_slot(w, b);   /* ayırdığımız yeri iade et */
        return r;
    }
    buffer_put_locked(b, it);
    /* Log kritik bölge İÇİNDE yazılır: böylece log dosyasındaki ekleme/alma
     * sırası tampondaki gerçek sırayla birebir aynı olur. */
    log_msg(LOG_INFO, CAT_BUFFER, w->id, "%s, %d değerini %s tamponuna ekledi (doluluk %d/%d)",
            w->id, it->value, b->name, b->count, b->capacity);
    sync_unlock(w, b);

    /* 3) Tüketicilere "bir öğe var" sinyali */
    sync_post_item(w, b);
    return SYNC_OK;
}

int buffer_remove(worker_t *w, buffer_t *b, item_t *it)
{
    /* 1) Öğe ayır: tampon boşsa burada beklenir */
    int r = sync_wait_item(w, b);
    if (r != SYNC_OK)
        return r;

    /* 2) Kritik bölge: dairesel diziden okuma */
    r = sync_lock(w, b, 0);
    if (r != SYNC_OK) {
        sync_post_item(w, b);   /* ayırdığımız öğeyi iade et */
        return r;
    }
    buffer_take_locked(b, it);
    log_msg(LOG_INFO, CAT_BUFFER, w->id, "%s, %d değerini %s tamponundan aldı (doluluk %d/%d)",
            w->id, it->value, b->name, b->count, b->capacity);
    sync_unlock(w, b);

    /* 3) Üreticilere "bir yer boşaldı" sinyali */
    sync_post_slot(w, b);

    /* Öğenin kuyrukta (tamponda) beklediği süre */
    w->st.item_age_ns += now_ns() - it->t_insert_ns;
    w->st.item_age_n++;
    return SYNC_OK;
}

int buffer_approx_count(buffer_t *b)
{
    int v = 0;
    sem_getvalue(&b->full_slots, &v);
    return v < 0 ? 0 : v;
}
