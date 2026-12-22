/*
 * utils.c - Zaman ölçümü, uyku, rastgele sayı ve dosya yolu yardımcıları
 */
#include "utils.h"

#include <errno.h>
#include <string.h>
#include <ctype.h>
#include <stdio.h>
#include <stdlib.h>
#include <unistd.h>
#include <sys/stat.h>
#include <sys/types.h>

/* program başlangıç anı (main başında bir kez set edilir, sonra hep okunur) */
static int64_t g_start_ns = 0;

/* Sistem saati değişikliklerinden etkilenmeyen monotonik saat (nanosaniye) */
int64_t now_ns(void)
{
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (int64_t)ts.tv_sec * 1000000000LL + ts.tv_nsec;
}

/* Programın başlangıç zamanını kaydeder; elapsed_s() buna göre hesaplanır */
void utils_mark_start(void)
{
    g_start_ns = now_ns();
}

/* Program başladığından beri geçen süreyi saniye cinsinden döndürür */
double elapsed_s(void)
{
    return (double)(now_ns() - g_start_ns) / 1e9;
}

/* Log satırları için "YYYY-AA-GG SS:DD:SS.mmm" biçiminde duvar saati üretir */
void wallclock_str(char *out, size_t len)
{
    struct timespec ts;
    struct tm tmv;
    clock_gettime(CLOCK_REALTIME, &ts);
    time_t sec = ts.tv_sec;
#ifdef _WIN32
    /* MinGW'de localtime_r olmadığı için localtime_s kullanılır */
    localtime_s(&tmv, &sec);
#else
    /* düz localtime thread-safe değildir */
    localtime_r(&sec, &tmv);
#endif
    char base[32];
    strftime(base, sizeof base, "%Y-%m-%d %H:%M:%S", &tmv);
    snprintf(out, len, "%s.%03ld", base, (long)(ts.tv_nsec / 1000000L));
}

/* Verilen milisaniye kadar uyur; sinyal (EINTR) gelirse kalan süreyi tamamlar */
void sleep_ms(int ms)
{
    if (ms <= 0)
        return;
    struct timespec req, rem;
    req.tv_sec = ms / 1000;
    req.tv_nsec = (long)(ms % 1000) * 1000000L;
    while (nanosleep(&req, &rem) == -1 && errno == EINTR)
        req = rem;
}

/* pthread_mutex_timedlock ve sem_timedwait için şimdiden ms ileri mutlak zaman */
void abs_timeout_ms(struct timespec *ts, int ms)
{
    clock_gettime(CLOCK_REALTIME, ts);
    ts->tv_sec += ms / 1000;
    ts->tv_nsec += (long)(ms % 1000) * 1000000L;
    if (ts->tv_nsec >= 1000000000L) {
        ts->tv_sec += 1;
        ts->tv_nsec -= 1000000000L;
    }
}

/* Thread-safe rastgele sayı üreteci (Marsaglia xorshift32).
 * rand() paylaşılan global durum kullandığı için her thread kendi state'ini tutar. */
uint32_t rng_next(uint32_t *state)
{
    /* xorshift32 durumu 0 olursa hep 0 üretir, o yüzden 0 gelirse sabit tohum ver */
    uint32_t x = *state ? *state : 0x9E3779B9u;
    x ^= x << 13;
    x ^= x >> 17;
    x ^= x << 5;
    *state = x;
    return x;
}

/* Metnin başındaki ve sonundaki boşluk karakterlerini yerinde temizler */
char *str_trim(char *s)
{
    while (*s && isspace((unsigned char)*s))
        s++;
    if (*s == '\0')
        return s;
    char *end = s + strlen(s) - 1;
    while (end > s && isspace((unsigned char)*end))
        *end-- = '\0';
    return s;
}

/* Dizin yoksa oluşturur; zaten varsa da başarılı (0) döner */
int ensure_dir(const char *path)
{
#ifdef _WIN32
    int r = mkdir(path);
#else
    int r = mkdir(path, 0755);
#endif
    if (r == 0 || errno == EEXIST)
        return 0;
    return -1;
}

/* Prosesin tüm thread'lerinin harcadığı toplam CPU süresi (user + kernel, saniye).
 * Uyuyan veya bloke olan thread'ler bu süreye eklenmez. */
double process_cpu_s(void)
{
    struct timespec ts;
    if (clock_gettime(CLOCK_PROCESS_CPUTIME_ID, &ts) != 0)
        return 0.0;
    return (double)ts.tv_sec + (double)ts.tv_nsec / 1e9;
}

/* Sistemdeki çevrimiçi mantıksal çekirdek sayısını döndürür */
int cpu_count(void)
{
#ifdef _WIN32
    const char *s = getenv("NUMBER_OF_PROCESSORS");
    int n = s ? atoi(s) : 1;
    return n > 0 ? n : 1;
#else
    long n = sysconf(_SC_NPROCESSORS_ONLN);
    return n > 0 ? (int)n : 1;
#endif
}

/* Dosya yolundan uzantısız dosya adını çıkarır ("config/experiment1.conf" -> "experiment1") */
void path_basename_noext(const char *path, char *out, size_t len)
{
    const char *base = path;
    for (const char *p = path; *p; p++)
        if (*p == '/' || *p == '\\')
            base = p + 1;
    snprintf(out, len, "%s", base);
    char *dot = strrchr(out, '.');
    if (dot && dot != out)
        *dot = '\0';
}
