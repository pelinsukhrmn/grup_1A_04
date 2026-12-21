/*
 * buffer.h - sınırlı tampon
 * Klasik çözüm: empty_slots (boş yer) ve full_slots (öğe sayısı) semaforları
 * ne zaman girilebileceğini, mutex de diziye aynı anda tek kişinin dokunmasını sağlıyor.
 */
#ifndef BUFFER_H
#define BUFFER_H

#include <pthread.h>
#include <semaphore.h>
#include <stdint.h>

struct worker;

/* value dışındakiler sadece ölçüm için */
typedef struct {
    int      value;
    int      origin;        /* ilk üreten worker */
    uint32_t seq;
    int      hops;          /* kaç kez aktarıldı */
    int64_t  t_insert_ns;
} item_t;

typedef struct buffer {
    int idx;                /* config'teki sıra, ordered modda kilit sırası da bu */
    char name[16];
    int capacity;

    /* dairesel dizi, mutex olmadan dokunma */
    item_t *slots;
    int head;
    int tail;
    int count;

    pthread_mutex_t mutex;
    sem_t empty_slots;
    sem_t full_slots;

    /* istatistikler de mutex altında */
    uint64_t total_in;
    uint64_t total_out;
    int max_count;
    int64_t occ_integral;   /* doluluk x süre */
    int64_t last_change_ns;
    int64_t created_ns;
} buffer_t;

/* 0: başarılı */
int buffer_init(buffer_t *b, int idx, const char *name, int capacity);
void buffer_destroy(buffer_t *b);

/* Güvenli mod. Sıra: semafor bekle -> mutex al -> yaz/oku -> mutex bırak -> sinyal.
 * Ters sırada (mutex tutarken semafor beklemek) kilitlenme oluyor.
 * SYNC_OK ya da program bitiyorsa SYNC_STOP döner. */
int buffer_insert(struct worker *w, buffer_t *b, item_t *it);
int buffer_remove(struct worker *w, buffer_t *b, item_t *it);

/* Bunlar için mutex zaten alınmış olmalı (nested/ordered aktarımlar).
 * Dolu tampona ekleme ya da boştan alma olursa program abort ediyor. */
void buffer_put_locked(buffer_t *b, const item_t *it);
void buffer_take_locked(buffer_t *b, item_t *it);

/* kilitsiz, yaklaşık; sadece durum satırı için */
int buffer_approx_count(buffer_t *b);

#endif /* BUFFER_H */
