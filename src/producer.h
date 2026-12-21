/*
 * producer.h - Üretici iş parçacığı
 *
 * Üretici belirli aralıklarla (yapılandırmadaki Px:ms değeri) bir tamsayı
 * üretir ve bağlı olduğu tampona (Px>A) ekler. Tampon doluysa boş yer
 * açılana kadar bekler.
 */
#ifndef PRODUCER_H
#define PRODUCER_H

/* pthread_create'e verilen giriş fonksiyonu. arg: worker_t* */
void *producer_thread(void *arg);

#endif /* PRODUCER_H */
