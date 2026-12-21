/*
 * logger.h - İş parçacığı güvenli loglama modülü
 *
 * Her log satırı şu bilgileri içerir:
 *   [duvar saati] [+programın başından beri geçen süre] [iş parçacığı kimliği] [kategori] mesaj
 *
 * Örnek:
 *   [2026-12-21 14:03:22.123] [+   1.204s] [P1   ] [KILIT ] P1, A kilidini aldı
 *
 * Tüm olaylar log dosyasına yazılır. Terminale hangi olayların basılacağı
 * seviye (level) ile belirlenir; çünkü yüksek yükte saniyede on binlerce
 * kilit olayı oluşur ve hepsini terminale basmak programı yavaşlatır.
 */
#ifndef LOGGER_H
#define LOGGER_H

/* Log seviyeleri: küçükten büyüğe önem sırası */
typedef enum {
    LOG_SYNC = 0,   /* Mutex/semafor işlemleri (kilit aldı/bıraktı, sem bekleme) */
    LOG_INFO = 1,   /* Üretim, tüketim, tampon dolu/boş olayları */
    LOG_NOTE = 2,   /* Önemli durum bilgisi (başlangıç, bitiş, çekişme özeti) */
    LOG_WARN = 3,   /* Uyarılar (uzun süreli bloke, yapılandırma uyarısı) */
    LOG_ALERT = 4,  /* Kilitlenme (deadlock) tespiti */
    LOG_OFF = 5     /* Hiçbir şey basma */
} log_level_t;

/* Log kategorileri (satırdaki etiket) */
typedef enum {
    CAT_SYSTEM,     /* Sistem/yaşam döngüsü */
    CAT_PRODUCE,    /* Üretim */
    CAT_CONSUME,    /* Tüketim / aktarım */
    CAT_BUFFER,     /* Tampon dolu / boş */
    CAT_LOCK,       /* Mutex kilit işlemleri */
    CAT_SEM,        /* Semafor işlemleri */
    CAT_WAIT,       /* İş parçacığı bekleme durumları */
    CAT_DEADLOCK,   /* Kilitlenme tespit modülü */
    CAT_METRIC      /* Metrik / sonuç */
} log_cat_t;

/* Logger'ı başlatır.
 *   file_path     : tüm olayların yazılacağı dosya (NULL ise dosyaya yazılmaz)
 *   console_level : bu seviye ve üstü terminale de basılır
 *   file_level    : bu seviye ve üstü dosyaya yazılır
 * Başarıda 0, dosya açılamazsa -1 döner. */
int log_init(const char *file_path, log_level_t console_level, log_level_t file_level);

/* printf biçiminde log yazar. 'who' iş parçacığının mantıksal kimliğidir
 * (P1, C3, MAIN, DEDEKTOR ...). */
void log_msg(log_level_t level, log_cat_t cat, const char *who, const char *fmt, ...)
#if defined(__GNUC__)
    __attribute__((format(printf, 4, 5)))
#endif
    ;

/* Belirtilen seviyenin şu an herhangi bir hedefe yazılıp yazılmayacağı.
 * Gereksiz biçimlendirme maliyetinden kaçınmak için kullanılır. */
int log_enabled(log_level_t level);

/* Toplam yazılan satır sayısı (rapor için). */
unsigned long long log_line_count(void);

/* Dosyayı kapatır, tamponları boşaltır. */
void log_close(void);

#endif /* LOGGER_H */
