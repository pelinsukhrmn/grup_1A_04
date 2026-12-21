/*
 * deadlock_detector.h - Kilitlenme (deadlock) tespit modülü
 *
 * İKİ PARÇADAN OLUŞUR:
 *
 * 1) İş parçacığı kayıt defteri (registry)
 *    Her iş parçacığı durum değiştirdiğinde (uyuyor, kilit bekliyor, öğe
 *    bekliyor, kilidi aldı, kilidi bıraktı ...) bunu deftere yazar. Defter
 *    tek bir mutex (registry kilidi) ile korunur. Bu, gerçek kaynak
 *    ilişkilerinin (kim hangi kilidi TUTUYOR, kim neyi BEKLİYOR) tek kaynağıdır.
 *
 * 2) Dedektör iş parçacığı
 *    Periyodik olarak defterin anlık görüntüsünü (snapshot) alır ve bir
 *    bekleme grafiği (wait-for graph) kurar:
 *      - Kilit bekleyen T, kilidin sahibi H'ye bir kenar verir:  T -> H
 *        (tek örnekli kaynak, VE-modeli)
 *      - Tamponda öğe bekleyen T, o tamponu besleyebilecek TÜM iş
 *        parçacıklarına kenar verir; bunlardan biri ilerlerse T kurtulur
 *        (VEYA-modeli). Boş yer bekleyen T için de tamponu tüketenler.
 *    Ardından "graf indirgeme" ile ilerleyebilecek iş parçacıkları işaretlenir;
 *    hiç ilerleyemeyen ve içinde DÖNGÜ bulunan küme kilitlenmedir.
 *    Zaman aşımına dayanmaz: karar tamamen bekleme/tutma ilişkilerinden çıkar.
 *    Anlık görüntünün yanlış pozitif vermesini önlemek için aynı kilitlenme
 *    kümesinin, üyelerin bekleme sayaçları (epoch) değişmeden iki ardışık
 *    taramada görülmesi gerekir.
 *
 * Ek olarak: kaynak çekişmesi (bir kilidi bekleyen çok sayıda iş parçacığı)
 * ve uzun süre bloke kalan iş parçacıkları raporlanır. Kurtarma açıksa
 * döngüden bir kurban seçilir ve işlemini geri alması istenir.
 */
#ifndef DEADLOCK_DETECTOR_H
#define DEADLOCK_DETECTOR_H

#include <stdint.h>
#include "config_parser.h"

struct app;

typedef enum {
    TS_NEW = 0,      /* henüz başlamadı */
    TS_RUNNING,      /* çalışıyor (CPU'da veya hazır) */
    TS_SLEEPING,     /* sleep ile üretim aralığı / işlem süresi bekliyor */
    TS_WAIT_LOCK,    /* bir tampon mutex'ini bekliyor (res = tampon) */
    TS_WAIT_ITEM,    /* tampon boş, öğe bekliyor (full_slots semaforu) */
    TS_WAIT_SLOT,    /* tampon dolu, boş yer bekliyor (empty_slots semaforu) */
    TS_DONE          /* sonlandı */
} thread_state_t;

/* Dedektörün sonuç istatistikleri */
typedef struct {
    uint64_t scans;              /* yapılan tarama sayısı */
    uint64_t deadlocks;          /* doğrulanmış (ayrı) kilitlenme sayısı */
    uint64_t recoveries;         /* kurtarma için kurban seçimi sayısı */
    uint64_t stuck_no_cycle;     /* döngüsüz kalıcı bloke raporu */
    uint64_t contention_samples; /* bir kilitte >=2 bekleyen görülen tarama */
    uint64_t long_blocks;        /* uzun süre (>= 1 s) bloke uyarısı */
    double   first_deadlock_s;   /* ilk kilitlenmenin tespit anı (-1: yok) */
    int64_t  detect_latency_ns;  /* toplam tespit gecikmesi (oluşum -> tespit) */
    int64_t  max_detect_latency_ns;
    int64_t  scan_ns;            /* taramalara harcanan toplam süre */
    double   deadlocked_s;       /* sistemin kilitli kaldığı toplam süre (yaklaşık) */

    /* Kaynak çekişmesi (tarama anlarında gözlenen bekleyen sayıları) */
    uint64_t lock_contention[MAX_BUFFERS];  /* kilitte >=2 bekleyen görülen tarama sayısı */
    int      max_lock_waiters[MAX_BUFFERS]; /* bir kilitte görülen en fazla bekleyen */
    int      max_slot_waiters[MAX_BUFFERS]; /* boş yer bekleyen en fazla iş parçacığı */
    int      max_item_waiters[MAX_BUFFERS]; /* öğe bekleyen en fazla iş parçacığı */
} dd_stats_t;

/* Defteri uygulamanın iş parçacığı sayısına göre hazırlar. */
int dd_init(struct app *app);

/* --- İş parçacıklarının çağırdığı kayıt fonksiyonları --- */
void dd_set_state(int tid, thread_state_t st, int res);
void dd_lock_acquired(int tid, int buf);
void dd_lock_released(int tid, int buf);
int  dd_lock_holder(int buf);          /* kilidi tutan iş parçacığı, yoksa -1 */
int  dd_take_abort(int tid);           /* kurtarma isteği varsa 1 döner ve temizler */

/* --- Dedektör iş parçacığı --- */
int  dd_start(void);
void dd_stop(void);
void dd_get_stats(dd_stats_t *out);
void dd_destroy(void);

const char *dd_state_name(thread_state_t st);

#endif /* DEADLOCK_DETECTOR_H */
