/*
 * sync.h - İzlenen (instrumented) senkronizasyon işlemleri
 *
 * pthread_mutex_lock / sem_wait doğrudan çağrılmaz; bu sarmalayıcılar
 * kullanılır. Her sarmalayıcı dört iş yapar:
 *   1) Asıl senkronizasyon işlemini yapar (mutex / semafor).
 *   2) Olayı loglar ("C1, A kilidini aldı", "P2, A tamponu dolu, bekliyor").
 *   3) Bekleme süresini ölçer ve iş parçacığının istatistiklerine ekler.
 *   4) Kilitlenme dedektörünün kayıt defterini günceller (kim neyi tutuyor /
 *      bekliyor).
 *
 * Bekleme işlemleri zaman aşımlı sürümlerle (pthread_mutex_timedlock,
 * sem_timedwait) kısa aralıklarla tekrarlanır. Bunun nedeni kilitlenme
 * tespiti DEĞİLDİR (tespit graf analiziyle yapılır); amaç, bloke olmuş bir
 * iş parçacığının çalışma süresi bittiğinde ya da kurtarma için kurban
 * seçildiğinde bunu fark edip temiz şekilde çıkabilmesidir. Klasik
 * pthread_mutex_lock ile bloke olan bir iş parçacığına bunu bildirmenin
 * yolu yoktur.
 */
#ifndef SYNC_H
#define SYNC_H

#include "common/context.h"

/* Tampon mutex'ini alır.
 *   abortable = 1 ise kurtarma (abort) isteği gelince SYNC_ABORT döner.
 * Dönüş: SYNC_OK, SYNC_STOP veya SYNC_ABORT */
int  sync_lock(worker_t *w, buffer_t *b, int abortable);
void sync_unlock(worker_t *w, buffer_t *b);

/* empty_slots semaforunu bekler (boş yer ayır). Tampon doluysa bekler. */
int  sync_wait_slot(worker_t *w, buffer_t *b);
/* full_slots semaforunu bekler (öğe ayır). Tampon boşsa bekler. */
int  sync_wait_item(worker_t *w, buffer_t *b);

/* Semafor sinyalleri (sem_post) */
void sync_post_slot(worker_t *w, buffer_t *b);  /* bir yer boşaldı */
void sync_post_item(worker_t *w, buffer_t *b);  /* bir öğe eklendi */

/* Durum kaydı yaparak uyur (üretim aralığı / işlem süresi). */
void sync_sleep(worker_t *w, int ms);

#endif /* SYNC_H */
