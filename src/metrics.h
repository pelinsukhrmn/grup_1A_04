/*
 * metrics.h - Performans metrikleri
 *
 * Ölçülen metrikler (proje belgesi Bölüm 2.c):
 *   - Verim (throughput): saniyedeki üretim / tüketim / aktarım sayısı
 *   - Ortalama bekleme süreleri:
 *       * tampon dolu olduğu için boş yer bekleme (üretici tarafı)
 *       * tampon boş olduğu için öğe bekleme (tüketici tarafı)
 *       * mutex kilidini bekleme
 *       * bir öğenin tamponda kaldığı süre (kuyrukta bekleme)
 *   - CPU kullanımı (proses CPU zamanı / duvar saati süresi)
 *   - İş parçacığı bloke olma süreleri (toplam ve çalışma süresine oranı)
 *   - Kilitlenme sıklığı (dedektörden gelen sayılar)
 *
 * TASARIM KARARI: Her iş parçacığı kendi istatistik yapısına (thread_stats_t)
 * yalnızca KENDİSİ yazar. Ana iş parçacığı bu yapıları ancak tüm iş
 * parçacıkları pthread_join ile bittikten sonra okur. Böylece ölçüm sırasında
 * hiçbir kilit ya da atomik işlem gerekmez ve ölçüm, ölçülen sistemi
 * bozmaz. pthread_join, okumadan önce yazmaların görünür olmasını garanti eder.
 */
#ifndef METRICS_H
#define METRICS_H

#include <stdint.h>
#include <stdio.h>

struct app;

typedef struct {
    uint64_t produced;        /* üretici: üretilen öğe sayısı */
    uint64_t consumed;        /* tüketici: tampondan alınan öğe sayısı */
    uint64_t forwarded;       /* aktarıcı tüketici: çıkış tamponuna eklenen */
    uint64_t aborted;         /* kilitlenme kurtarmasıyla geri alınan işlem */
    uint64_t lost_at_stop;    /* süre bitince yerleştirilemeyen öğe */

    uint64_t slot_ops;        /* boş yer isteme (ekleme) işlemi sayısı */
    uint64_t slot_waits;      /* bunlardan tampon dolu olduğu için beklenenler */
    int64_t  slot_wait_ns;    /* boş yer için toplam bekleme */

    uint64_t item_ops;        /* öğe isteme (çıkarma) işlemi sayısı */
    uint64_t item_waits;      /* bunlardan tampon boş olduğu için beklenenler */
    int64_t  item_wait_ns;    /* öğe için toplam bekleme */

    uint64_t lock_ops;        /* mutex alma sayısı */
    uint64_t lock_contended;  /* kilit meşgul bulunduğu için beklenenler */
    int64_t  lock_wait_ns;    /* kilit için toplam bekleme */

    int64_t  max_block_ns;    /* tek seferde en uzun bloke kalma süresi */

    int64_t  item_age_ns;     /* alınan öğelerin tamponda geçirdiği toplam süre */
    uint64_t item_age_n;

    int64_t  run_ns;          /* iş parçacığının toplam yaşam süresi */
} thread_stats_t;

/* Tüm sonuçları biçimli metin olarak 'out' akışına yazar. */
void metrics_report(struct app *app, FILE *out);

/* İş parçacığı bazlı ayrıntıları CSV olarak yazar (grafik/analiz için). */
int metrics_write_csv(struct app *app, const char *path);

/* Tek satırlık özet (makine tarafından okunabilir), deneyleri karşılaştırmak için. */
int metrics_append_summary(struct app *app, const char *path);

#endif /* METRICS_H */
