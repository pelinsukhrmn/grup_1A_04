/*
 * utils.c - zaman, uyku, rastgele sayı gibi ortak fonksiyonlar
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

/* programın başladığı an, main'de bir kere yazılıyor */
static int64_t g_start_ns = 0;

/* nanosaniye. MONOTONIC çünkü sistem saati değişirse süreler bozulmasın */
int64_t now_ns(void)
{
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (int64_t)ts.tv_sec * 1000000000LL + ts.tv_nsec;
}

/* main'in başında çağrılıyor, elapsed_s buna göre hesaplıyor */
void utils_mark_start(void)
{
    g_start_ns = now_ns();
}

/* program başlayalı kaç saniye oldu */
double elapsed_s(void)
{
    return (double)(now_ns() - g_start_ns) / 1e9;
}

/* loglardaki saat, örn. 2026-12-21 14:03:22.123 */
void wallclock_str(char *out, size_t len)
{
    struct timespec ts;
    struct tm tmv;
    clock_gettime(CLOCK_REALTIME, &ts);
    time_t sec = ts.tv_sec;
#ifdef _WIN32
    /* MinGW'de localtime_r yok */
    localtime_s(&tmv, &sec);
#else
    /* localtime thread-safe değil, o yüzden _r'li olanı */
    localtime_r(&sec, &tmv);
#endif
    char base[32];
    strftime(base, sizeof base, "%Y-%m-%d %H:%M:%S", &tmv);
    snprintf(out, len, "%s.%03ld", base, (long)(ts.tv_nsec / 1000000L));
}

/* ms kadar uyur, sinyal gelip bölerse kalanını da uyur */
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

/* timedlock ve timedwait süre değil saat istiyor, şu an + ms hesaplıyoruz */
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

/* xorshift32. rand() thread-safe olmadığı için her thread kendi state'ini tutuyor */
uint32_t rng_next(uint32_t *state)
{
    /* state 0 olursa hep 0 üretiyor, o yüzden sabit bir sayı veriyoruz */
    uint32_t x = *state ? *state : 0x9E3779B9u;
    x ^= x << 13;
    x ^= x >> 17;
    x ^= x << 5;
    *state = x;
    return x;
}

/* baştaki ve sondaki boşlukları siler */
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

/* klasör yoksa açar, zaten varsa sorun değil */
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

/* bütün thread'lerin toplam CPU süresi (saniye), uyurken geçen süre sayılmıyor */
double process_cpu_s(void)
{
    struct timespec ts;
    if (clock_gettime(CLOCK_PROCESS_CPUTIME_ID, &ts) != 0)
        return 0.0;
    return (double)ts.tv_sec + (double)ts.tv_nsec / 1e9;
}

/* mantıksal çekirdek sayısı */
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

/* config/experiment1.conf -> experiment1 */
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
