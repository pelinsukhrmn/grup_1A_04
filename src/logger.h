/*
 * logger.h - loglama
 * Satır biçimi: [saat] [+geçen süre] [thread] [kategori] mesaj
 *   [2026-12-21 14:03:22.123] [+   1.204s] [P1   ] [KILIT ] P1, A kilidini aldı
 * Dosyaya her şey yazılıyor, terminale seviyeye göre; yoksa yüksek yükte terminal programı yavaşlatıyor.
 */
#ifndef LOGGER_H
#define LOGGER_H

/* küçükten büyüğe */
typedef enum {
    LOG_SYNC = 0,   /* sem_wait / sem_post ayrıntıları */
    LOG_INFO = 1,   /* üretim, tüketim, kilit aldı/bıraktı, dolu/boş */
    LOG_NOTE = 2,
    LOG_WARN = 3,
    LOG_ALERT = 4,  /* deadlock */
    LOG_OFF = 5
} log_level_t;

/* satırdaki etiket */
typedef enum {
    CAT_SYSTEM,
    CAT_PRODUCE,
    CAT_CONSUME,
    CAT_BUFFER,
    CAT_LOCK,
    CAT_SEM,
    CAT_WAIT,
    CAT_DEADLOCK,
    CAT_METRIC
} log_cat_t;

/* file_path NULL ise dosyaya yazmaz. Dosya açılamazsa -1 */
int log_init(const char *file_path, log_level_t console_level, log_level_t file_level);

/* who: P1, C3, MAIN, DEDEKTOR gibi */
void log_msg(log_level_t level, log_cat_t cat, const char *who, const char *fmt, ...)
#if defined(__GNUC__)
    __attribute__((format(printf, 4, 5)))
#endif
    ;

/* nasılsa yazılmayacak mesajı boşuna hazırlamamak için */
int log_enabled(log_level_t level);

unsigned long long log_line_count(void);

void log_close(void);

#endif /* LOGGER_H */
