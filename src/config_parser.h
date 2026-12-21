/*
 * config_parser.h - Yapılandırma dosyası ayrıştırıcısı
 *
 * Proje belgesinde (Bölüm 2.a) verilen biçim birebir desteklenir:
 *
 *   A[22]        -> A tamponunun kapasitesi 22
 *   B[12]        -> B tamponunun kapasitesi 12
 *   t:20         -> çalışma süresi 20 saniye
 *   P1>A         -> üretici P1, A tamponuna üretir
 *   A>C1         -> tüketici C1, A tamponundan tüketir
 *   B>C3>A       -> tüketici C3, B'den tüketir, işler ve A'ya üretir
 *   P1:2         -> P1 her 2 ms'de bir üretir
 *   C1:2         -> C1 her tüketimden sonra 2 ms işlem süresi harcar
 *
 * "//" veya "#" ile başlayan kısımlar yorum kabul edilir.
 *
 * Belgede tanımlanmayan, İSTEĞE BAĞLI ek anahtarlar (varsayım; yazılmazsa
 * varsayılan değerler kullanılır ve belgedeki biçim aynen çalışır):
 *
 *   mode:safe     -> (varsayılan) aktarım yapan tüketici aynı anda en fazla
 *                    bir tampon kilidi tutar; kilitlenme oluşamaz.
 *   mode:ordered  -> iki kilit birlikte tutulur ama her zaman sabit bir
 *                    global sırayla (tampon tanım sırası) alınır; döngüsel
 *                    bekleme oluşamaz (kilitlenme önleme).
 *   mode:nested   -> iki kilit, giriş tamponu önce olacak şekilde iç içe
 *                    alınır. A>Cx>B ve B>Cy>A birlikte varsa kilitler ZIT
 *                    SIRADA alınır ve kilitlenme oluşur (Deney 3).
 *   recovery:on   -> kilitlenme tespit edilince bir kurban iş parçacığı
 *                    seçilip işlemi geri alınır (varsayılan: off).
 *   detect:100    -> kilitlenme dedektörünün tarama periyodu (ms).
 */
#ifndef CONFIG_PARSER_H
#define CONFIG_PARSER_H

#include <stddef.h>

#define MAX_BUFFERS 16
#define MAX_THREADS 128
#define MAX_NAME 16

typedef enum { KIND_PRODUCER = 0, KIND_CONSUMER = 1 } thread_kind_t;

typedef enum {
    LOCK_MODE_SAFE = 0,
    LOCK_MODE_ORDERED = 1,
    LOCK_MODE_NESTED = 2
} lock_mode_t;

/* Bir tamponun yapılandırması */
typedef struct {
    char name[MAX_NAME];
    int capacity;
} buffer_conf_t;

/* Bir iş parçacığının yapılandırması */
typedef struct {
    char id[MAX_NAME];      /* "P1", "C3" ... */
    thread_kind_t kind;     /* üretici mi tüketici mi */
    int input_buf;          /* tüketicinin okuduğu tampon (yoksa -1) */
    int output_buf;         /* üreticinin / aktarıcı tüketicinin yazdığı tampon (yoksa -1) */
    int interval_ms;        /* üretim aralığı ya da tüketim (işlem) süresi */
    int has_link;           /* bağlantı satırı görüldü mü */
    int has_interval;       /* zamanlama satırı görüldü mü */
    int line_link;          /* hata mesajları için satır numaraları */
    int line_interval;
} thread_conf_t;

/* Tüm yapılandırma */
typedef struct {
    buffer_conf_t buffers[MAX_BUFFERS];
    int n_buffers;
    thread_conf_t threads[MAX_THREADS];
    int n_threads;
    int duration_s;         /* t değeri */
    lock_mode_t mode;
    int recovery;           /* 1: kilitlenmede kurtarma uygula */
    int detect_period_ms;   /* dedektör tarama periyodu */
    int n_warnings;         /* ayrıştırma sırasında üretilen uyarı sayısı */
} config_t;

/* Dosyayı okur ve doğrular.
 * Başarıda 0 döner. Hata varsa -1 döner ve 'err' içine satır numarası ile
 * anlaşılır bir hata mesajı yazılır. Uyarılar stderr'e basılır. */
int config_load(const char *path, config_t *cfg, char *err, size_t errlen);

/* Yapılandırmanın özetini terminale basar. */
void config_print(const config_t *cfg);

/* Yardımcılar */
const char *lock_mode_name(lock_mode_t m);
int config_count_kind(const config_t *cfg, thread_kind_t kind);

#endif /* CONFIG_PARSER_H */
