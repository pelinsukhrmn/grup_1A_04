/*
 * utils.h - zaman, uyku, rastgele sayı, string ve dizin yardımcıları
 */
#ifndef UTILS_H
#define UTILS_H

#include <stdint.h>
#include <stddef.h>
#include <time.h>

/* monotonik, tüm süre ölçümleri bununla */
int64_t now_ns(void);

double elapsed_s(void);

/* main'de ilk iş çağrılmalı */
void utils_mark_start(void);

/* "2026-12-21 14:03:22.123" */
void wallclock_str(char *out, size_t len);

void sleep_ms(int ms);

/* timedwait/timedlock mutlak zaman istiyor (CLOCK_REALTIME) */
void abs_timeout_ms(struct timespec *ts, int ms);

/* xorshift32, state her thread'de ayrı (rand() thread-safe değil) */
uint32_t rng_next(uint32_t *state);

char *str_trim(char *s);

int ensure_dir(const char *path);

/* tüm thread'lerin toplam CPU zamanı, saniye */
double process_cpu_s(void);

int cpu_count(void);

/* "config/experiment1.conf" -> "experiment1" */
void path_basename_noext(const char *path, char *out, size_t len);

#endif /* UTILS_H */
