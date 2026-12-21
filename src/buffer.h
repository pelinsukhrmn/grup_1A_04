/*
 * buffer.h - Sınırlı tampon (bounded buffer)
 *
 * Klasik "üç senkronizasyon nesneli" sınırlı tampon çözümü kullanılır:
 *
 *   empty_slots (sayan semafor) : tampondaki BOŞ yer sayısı. Başlangıç = kapasite.
 *                                 Üretici eklemeden önce sem_wait yapar;
 *                                 0 ise (tampon DOLU) üretici burada bekler.
 *   full_slots  (sayan semafor) : tampondaki DOLU yer (öğe) sayısı. Başlangıç = 0.
 *                                 Tüketici almadan önce sem_wait yapar;
 *                                 0 ise (tampon BOŞ) tüketici burada bekler.
 *   mutex                       : dairesel diziye (head/tail/count) aynı anda
 *                                 yalnızca bir iş parçacığının erişmesini sağlar
 *                                 (karşılıklı dışlama / mutual exclusion).
 *
 * Semaforlar "ne zaman" erişilebileceğini (koşul senkronizasyonu), mutex ise
 * "kimin" erişebileceğini (karşılıklı dışlama) kontrol eder.
 */
#ifndef BUFFER_H
#define BUFFER_H

#include <pthread.h>
#include <semaphore.h>
#include <stdint.h>

struct worker;

/* Tampon içinde taşınan öğe. Değer bir tamsayıdır; diğer alanlar
 * metrik ve izlenebilirlik içindir. */
typedef struct {
    int      value;         /* üretilen tamsayı */
    int      origin;        /* öğeyi ilk üreten iş parçacığının indeksi */
    uint32_t seq;           /* üreticinin sıra numarası */
    int      hops;          /* kaç kez bir tampondan diğerine aktarıldı */
    int64_t  t_insert_ns;   /* tampona son eklenme anı (kuyrukta bekleme ölçümü) */
} item_t;

typedef struct buffer {
    int idx;                /* tampon numarası (tanım sırası = global kilit sırası) */
    char name[16];
    int capacity;

    /* Dairesel dizi: yalnızca mutex tutulurken erişilir */
    item_t *slots;
    int head;               /* bir sonraki alınacak öğenin konumu */
    int tail;               /* bir sonraki eklenecek konum */
    int count;              /* mevcut öğe sayısı */

    pthread_mutex_t mutex;
    sem_t empty_slots;
    sem_t full_slots;

    /* İstatistikler: yalnızca mutex tutulurken güncellenir */
    uint64_t total_in;      /* toplam ekleme */
    uint64_t total_out;     /* toplam çıkarma */
    int max_count;          /* gözlenen en yüksek doluluk */
    int64_t occ_integral;   /* doluluk x süre integrali (ortalama doluluk için) */
    int64_t last_change_ns;
    int64_t created_ns;
} buffer_t;

/* Tamponu ve senkronizasyon nesnelerini oluşturur. Başarıda 0 döner. */
int buffer_init(buffer_t *b, int idx, const char *name, int capacity);
void buffer_destroy(buffer_t *b);

/*
 * YÜKSEK SEVİYE İŞLEMLER (güvenli mod)
 * Sıra her zaman: semafor bekle -> mutex al -> diziye eriş -> mutex bırak -> semafor sinyal.
 * Semaforu mutex'i tutarken beklemek kilitlenmeye yol açar (üretici mutex'i
 * tutarak boş yer beklerse, tüketici mutex'i alamaz ve yer asla açılmaz).
 *
 * Dönüş: SYNC_OK (0) ya da program sonlanıyorsa SYNC_STOP.
 */
int buffer_insert(struct worker *w, buffer_t *b, item_t *it);
int buffer_remove(struct worker *w, buffer_t *b, item_t *it);

/*
 * DÜŞÜK SEVİYE İŞLEMLER: çağıran, mutex'i ZATEN tutuyor olmalıdır.
 * İç içe kilitli (nested/ordered) aktarımlar bunları kullanır.
 * Tutarlılık ihlali (dolu tampona ekleme, boş tampondan alma) bir yarış
 * durumu (race condition) belirtisidir; program anlaşılır bir mesajla durur.
 */
void buffer_put_locked(buffer_t *b, const item_t *it);
void buffer_take_locked(buffer_t *b, item_t *it);

/* Kilit almadan yaklaşık doluluk (semafor değerinden). Yalnızca
 * izleme/durum satırı içindir, karar vermek için kullanılmaz. */
int buffer_approx_count(buffer_t *b);

#endif /* BUFFER_H */
