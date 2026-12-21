/*
 * utils.h - Ortak yardımcı fonksiyonlar
 *
 * Bu modül projenin her yerinde kullanılan küçük yardımcıları toplar:
 *   - Monotonik zaman ölçümü (performans metrikleri için)
 *   - Duvar saati zaman damgası (log satırları için)
 *   - Milisaniye hassasiyetli uyku (sleep) sarmalayıcısı
 *   - pthread zaman aşımlı fonksiyonları için mutlak zaman (timespec) hesaplama
 *   - İş parçacığına özel, kilit gerektirmeyen rastgele sayı üreteci
 *   - Metin (string) yardımcıları ve dizin oluşturma
 */
#ifndef UTILS_H
#define UTILS_H

#include <stdint.h>
#include <stddef.h>
#include <time.h>

/* Monotonik saat: sistem saati değiştirilse bile geri gitmez.
 * Süre ölçümlerinde (bekleme, bloke olma, verim) her zaman bu kullanılır. */
int64_t now_ns(void);

/* Programın başlangıcından bu yana geçen süre (saniye, ondalıklı). */
double elapsed_s(void);

/* Program başlangıç anını kaydeder; main() içinde ilk iş olarak çağrılır. */
void utils_mark_start(void);

/* Duvar saati zaman damgası: "2026-12-21 14:03:22.123" biçiminde yazar. */
void wallclock_str(char *out, size_t len);

/* Belirtilen milisaniye kadar uyur. Sinyal ile kesilirse kalan süreyi
 * tamamlar. 0 ms verilirse hiç beklemeden döner. */
void sleep_ms(int ms);

/* Şu andan itibaren 'ms' milisaniye sonrasını gösteren mutlak zamanı
 * (CLOCK_REALTIME) hesaplar. sem_timedwait ve pthread_mutex_timedlock
 * mutlak zaman ister; bu yüzden gereklidir. */
void abs_timeout_ms(struct timespec *ts, int ms);

/* xorshift32 tabanlı rastgele sayı üreteci. Durum (state) her iş parçacığına
 * özeldir; böylece rand() gibi ortak durum paylaşan ve iş parçacığı güvenli
 * olmayan fonksiyonlara ihtiyaç kalmaz. */
uint32_t rng_next(uint32_t *state);

/* Baştaki ve sondaki boşlukları siler (yerinde değiştirir). */
char *str_trim(char *s);

/* Dizin yoksa oluşturur (varsa hata vermez). Başarıda 0 döner. */
int ensure_dir(const char *path);

/* Prosesin şimdiye kadar harcadığı toplam CPU zamanı (tüm iş parçacıkları, s). */
double process_cpu_s(void);

/* Çevrimiçi mantıksal işlemci sayısı. */
int cpu_count(void);

/* Bir dosya yolunun uzantısız dosya adını çıkarır:
 * "config/experiment1.conf" -> "experiment1" */
void path_basename_noext(const char *path, char *out, size_t len);

#endif /* UTILS_H */
