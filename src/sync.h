/*
 * sync.h - mutex/semafor sarmalayıcıları
 * Her çağrı loglanıyor, bekleme süresi ölçülüyor ve dedektörün registry'si güncelleniyor.
 * timedlock/timedwait ile kısa aralıklarla beklememizin sebebi tespit değil: düz
 * pthread_mutex_lock'ta takılan bir thread'e "süre bitti" ya da "geri al" diyemiyoruz.
 */
#ifndef SYNC_H
#define SYNC_H

#include "common/context.h"

/* abortable=1 ise dedektör kurban seçince SYNC_ABORT döner */
int  sync_lock(worker_t *w, buffer_t *b, int abortable);
void sync_unlock(worker_t *w, buffer_t *b);

int  sync_wait_slot(worker_t *w, buffer_t *b);
int  sync_wait_item(worker_t *w, buffer_t *b);

void sync_post_slot(worker_t *w, buffer_t *b);
void sync_post_item(worker_t *w, buffer_t *b);

/* dedektör uyuduğumuzu bilsin diye durumu da yazıyor */
void sync_sleep(worker_t *w, int ms);

#endif /* SYNC_H */
