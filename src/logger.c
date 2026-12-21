/*
 * logger.c - İş parçacığı güvenli loglama
 *
 * NEDEN AYRI BİR MUTEX?
 * Birden fazla iş parçacığı aynı anda fprintf çağırırsa satırlar birbirine
 * karışabilir. Bu yüzden logger kendi mutex'ine (g_log_mutex) sahiptir.
 * Bu mutex bir "yaprak kilit"tir: onu tutarken başka hiçbir kilit alınmaz.
 * Böylece logger hiçbir zaman bir kilitlenme döngüsünün parçası olamaz.
 * (Tampon kilidini tutan bir iş parçacığı log yazabilir: sıra her zaman
 *  tampon kilidi -> log kilidi şeklindedir, tersi asla olmaz.)
 */
#include "logger.h"
#include "common/utils.h"

#include <pthread.h>
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>

static pthread_mutex_t g_log_mutex = PTHREAD_MUTEX_INITIALIZER;
static FILE *g_log_file = NULL;
static log_level_t g_console_level = LOG_INFO;
static log_level_t g_file_level = LOG_SYNC;
static unsigned long long g_lines = 0;

/* Dosya çıktısı için büyük bir tampon: her satırda diske yazmak yerine
 * 1 MB biriktirip yazmak, log maliyetinin ölçümleri bozmasını azaltır. */
static char *g_file_buf = NULL;

static const char *cat_name(log_cat_t c)
{
    switch (c) {
    case CAT_SYSTEM:   return "SISTEM";
    case CAT_PRODUCE:  return "URETIM";
    case CAT_CONSUME:  return "TUKETIM";
    case CAT_BUFFER:   return "TAMPON";
    case CAT_LOCK:     return "KILIT";
    case CAT_SEM:      return "SEMAFOR";
    case CAT_WAIT:     return "BEKLEME";
    case CAT_DEADLOCK: return "DEADLOCK";
    case CAT_METRIC:   return "METRIK";
    }
    return "?";
}

int log_init(const char *file_path, log_level_t console_level, log_level_t file_level)
{
    g_console_level = console_level;
    g_file_level = file_level;
    if (file_path) {
        g_log_file = fopen(file_path, "w");
        if (!g_log_file)
            return -1;
        g_file_buf = malloc(1 << 20);
        if (g_file_buf)
            setvbuf(g_log_file, g_file_buf, _IOFBF, 1 << 20);
    }
    return 0;
}

int log_enabled(log_level_t level)
{
    return level >= g_console_level || (g_log_file && level >= g_file_level);
}

void log_msg(log_level_t level, log_cat_t cat, const char *who, const char *fmt, ...)
{
    int to_console = level >= g_console_level;
    int to_file = g_log_file && level >= g_file_level;
    if (!to_console && !to_file)
        return;

    /* Mesaj gövdesi kilit DIŞINDA biçimlendirilir: kritik bölgeyi kısa
     * tutmak, diğer iş parçacıklarının log kilidinde bekleme süresini azaltır. */
    char body[768];
    va_list ap;
    va_start(ap, fmt);
    vsnprintf(body, sizeof body, fmt, ap);
    va_end(ap);

    char wall[40];
    wallclock_str(wall, sizeof wall);
    double rel = elapsed_s();

    const char *prefix = "";
    if (level == LOG_ALERT)
        prefix = "!!! ";
    else if (level == LOG_WARN)
        prefix = "UYARI: ";

    /* ---- KRİTİK BÖLGE BAŞI: ortak FILE* nesnelerine erişim ---- */
    pthread_mutex_lock(&g_log_mutex);
    if (to_console) {
        /* Tüm terminal çıktısı tek akışa (stdout) yazılır: stdout ve stderr
         * aynı dosyaya yönlendirildiğinde farklı tamponlama yüzünden
         * satırların birbirine karışması böylece önlenir. */
        fprintf(stdout, "[%s] [+%8.3fs] [%-8s] [%-8s] %s%s\n",
                wall, rel, who, cat_name(cat), prefix, body);
        if (level >= LOG_WARN)
            fflush(stdout);
    }
    if (to_file)
        fprintf(g_log_file, "[%s] [+%8.3fs] [%-8s] [%-8s] %s%s\n",
                wall, rel, who, cat_name(cat), prefix, body);
    g_lines++;
    pthread_mutex_unlock(&g_log_mutex);
    /* ---- KRİTİK BÖLGE SONU ---- */
}

unsigned long long log_line_count(void)
{
    pthread_mutex_lock(&g_log_mutex);
    unsigned long long n = g_lines;
    pthread_mutex_unlock(&g_log_mutex);
    return n;
}

void log_close(void)
{
    pthread_mutex_lock(&g_log_mutex);
    fflush(stdout);
    if (g_log_file) {
        fclose(g_log_file);
        g_log_file = NULL;
    }
    free(g_file_buf);
    g_file_buf = NULL;
    pthread_mutex_unlock(&g_log_mutex);
}
