/*
 * consumer.h - Tüketici iş parçacığı
 *
 * Tüketici bağlı olduğu tampondan (A>Cx) bir öğe alır ve hesaplamayı
 * simüle etmek için yapılandırmadaki süre (Cx:ms) kadar bekler. Tampon
 * boşsa öğe gelene kadar bekler.
 *
 * Çıkış tamponu tanımlıysa (B>Cx>A) tüketici aynı zamanda bir AKTARICIDIR:
 * aldığı değeri işler ve çıkış tamponuna ekler.
 *
 * Aktarım, yapılandırmadaki kilit moduna göre üç şekilde yapılır:
 *   safe    : giriş tamponundan al (kilit al/bırak) -> işle -> çıkışa ekle
 *             (kilit al/bırak). Aynı anda tek kilit tutulur: kilitlenme yok.
 *   ordered : iki kilit birlikte tutulur, ama her zaman tampon sırasına göre
 *             (örn. önce A, sonra B). Döngüsel bekleme oluşamaz.
 *   nested  : önce GİRİŞ, sonra ÇIKIŞ kilidi alınır. A>C1>B ile B>C2>A
 *             birlikte çalışırsa kilitler zıt sırada alınır -> kilitlenme.
 */
#ifndef CONSUMER_H
#define CONSUMER_H

void *consumer_thread(void *arg);

#endif /* CONSUMER_H */
