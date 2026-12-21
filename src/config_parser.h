/*
 * config_parser.h - config dosyası okuyucu
 * Ödevdeki biçim: A[22] (tampon), t:20 (süre), P1>A, A>C1, B>C3>A (bağlantılar),
 * P1:2 / C1:2 (ms). "//" ve "#" yorum.
 * Bizim eklediğimiz isteğe bağlı anahtarlar: mode:safe|ordered|nested,
 * recovery:on|off, detect:<ms>. Yazılmazsa safe, off, 100 ms.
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

typedef struct {
    char name[MAX_NAME];
    int capacity;
} buffer_conf_t;

typedef struct {
    char id[MAX_NAME];      /* "P1", "C3" ... */
    thread_kind_t kind;
    int input_buf;          /* -1: yok */
    int output_buf;         /* -1: yok */
    int interval_ms;        /* üretim aralığı / işlem süresi */
    int has_link;
    int has_interval;
    int line_link;          /* hata mesajında satır no göstermek için */
    int line_interval;
} thread_conf_t;

typedef struct {
    buffer_conf_t buffers[MAX_BUFFERS];
    int n_buffers;
    thread_conf_t threads[MAX_THREADS];
    int n_threads;
    int duration_s;         /* t */
    lock_mode_t mode;
    int recovery;
    int detect_period_ms;
    int n_warnings;
} config_t;

/* hata varsa -1 döner, err'e satır numarasıyla mesaj yazar.
 * uyarılar stderr'e gidiyor */
int config_load(const char *path, config_t *cfg, char *err, size_t errlen);

void config_print(const config_t *cfg);

const char *lock_mode_name(lock_mode_t m);
int config_count_kind(const config_t *cfg, thread_kind_t kind);

#endif /* CONFIG_PARSER_H */
