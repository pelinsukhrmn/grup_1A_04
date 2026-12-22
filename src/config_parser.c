/*
 * config_parser.c - Yapılandırma dosyası okuyucu ve doğrulayıcı
 *
 * Dosya iki aşamada işlenir:
 *   1) Her satır türüne göre okunur (tampon tanımı, bağlantı, süre veya ayar).
 *      Tampon adları bu aşamada metin olarak saklanır, bu yüzden satır sırası önemli değildir.
 *   2) Tüm dosya okunduktan sonra tampon adları indekse çevrilir ve eksik/tutarsız
 *      tanımlar (eksik süre, tanımsız tampon, 3'ten az thread vb.) denetlenir.
 */
#include "config_parser.h"
#include "common/utils.h"

#include <ctype.h>
#include <errno.h>
#include <limits.h>
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

/* İlk aşamada bağlantılardaki tampon adlarını geçici tutmak için */
typedef struct {
    char in_name[MAX_NAME];
    char out_name[MAX_NAME];
} pending_link_t;

/* Kilit modu enum değerini yazdırılabilir metne çevirir */
const char *lock_mode_name(lock_mode_t m)
{
    switch (m) {
    case LOCK_MODE_SAFE:    return "safe";
    case LOCK_MODE_ORDERED: return "ordered";
    case LOCK_MODE_NESTED:  return "nested";
    }
    return "?";
}

/* Yapılandırmadaki üretici veya tüketici sayısını sayar */
int config_count_kind(const config_t *cfg, thread_kind_t kind)
{
    int n = 0;
    for (int i = 0; i < cfg->n_threads; i++)
        if (cfg->threads[i].kind == kind)
            n++;
    return n;
}

/* Hata mesajını satır numarasıyla birlikte err tamponuna yazar ve -1 döner */
static int fail(char *err, size_t len, int line, const char *fmt, ...)
{
    char msg[256];
    va_list ap;
    va_start(ap, fmt);
    vsnprintf(msg, sizeof msg, fmt, ap);
    va_end(ap);
    if (line > 0)
        snprintf(err, len, "satır %d: %s", line, msg);
    else
        snprintf(err, len, "%s", msg);
    return -1;
}

/* Kritik olmayan durumlar için stderr'e uyarı basar ve sayacı artırır */
static void warn(config_t *cfg, int line, const char *fmt, ...)
{
    char msg[256];
    va_list ap;
    va_start(ap, fmt);
    vsnprintf(msg, sizeof msg, fmt, ap);
    va_end(ap);
    if (line > 0)
        fprintf(stderr, "Yapılandırma uyarısı (satır %d): %s\n", line, msg);
    else
        fprintf(stderr, "Yapılandırma uyarısı: %s\n", msg);
    cfg->n_warnings++;
}

/* Güvenli tamsayı ayrıştırma; atoi bozuk girdide sessizce 0 verdiği için strtol kullanıyoruz */
static int parse_int(const char *s, int *out)
{
    if (*s == '\0')
        return -1;
    char *end;
    errno = 0;
    long v = strtol(s, &end, 10);
    if (errno != 0 || *end != '\0' || v < INT_MIN || v > INT_MAX)
        return -1;
    *out = (int)v;
    return 0;
}

/* "P12" veya "C3" gibi verilen ön ekle başlayıp rakamlarla devam eden kimlik mi? */
static int is_thread_id(const char *s, char prefix)
{
    if (s[0] != prefix || s[1] == '\0')
        return 0;
    for (const char *p = s + 1; *p; p++)
        if (!isdigit((unsigned char)*p))
            return 0;
    return 1;
}

static int is_any_thread_id(const char *s)
{
    return is_thread_id(s, 'P') || is_thread_id(s, 'C');
}

/* Geçerli tampon adı kontrolü (A, B, KUYRUK1 gibi; P3/C2 gibi thread kimlikleri kabul edilmez) */
static int is_buffer_name(const char *s)
{
    if (!isalpha((unsigned char)s[0]) || is_any_thread_id(s))
        return 0;
    for (const char *p = s; *p; p++)
        if (!isalnum((unsigned char)*p) && *p != '_')
            return 0;
    return strlen(s) < MAX_NAME;
}

/* Tampon adından dizi indeksini bulur, yoksa -1 döner */
static int find_buffer(const config_t *cfg, const char *name)
{
    for (int i = 0; i < cfg->n_buffers; i++)
        if (strcmp(cfg->buffers[i].name, name) == 0)
            return i;
    return -1;
}

/* Kimliğe göre iş parçacığını bulur; daha önce görülmediyse yeni kayıt oluşturur */
static int get_thread(config_t *cfg, pending_link_t *links, const char *id,
                      char *err, size_t len, int line)
{
    for (int i = 0; i < cfg->n_threads; i++)
        if (strcmp(cfg->threads[i].id, id) == 0)
            return i;
    if (cfg->n_threads >= MAX_THREADS)
        return fail(err, len, line, "en fazla %d iş parçacığı desteklenir", MAX_THREADS);
    if (strlen(id) >= MAX_NAME)
        return fail(err, len, line, "iş parçacığı kimliği çok uzun: '%s'", id);

    int i = cfg->n_threads++;
    thread_conf_t *t = &cfg->threads[i];
    memset(t, 0, sizeof *t);
    snprintf(t->id, sizeof t->id, "%s", id);
    t->kind = (id[0] == 'P') ? KIND_PRODUCER : KIND_CONSUMER;
    t->input_buf = -1;
    t->output_buf = -1;
    links[i].in_name[0] = '\0';
    links[i].out_name[0] = '\0';
    return i;
}

/* Satırdaki tüm boşlukları siler ("P1 > A" -> "P1>A") */
static void remove_spaces(char *s)
{
    char *w = s;
    for (char *r = s; *r; r++)
        if (!isspace((unsigned char)*r))
            *w++ = *r;
    *w = '\0';
}

/* Tampon tanım satırını ayrıştırır: "A[22]" */
static int parse_buffer_def(config_t *cfg, char *raw, char *lb, int ln, char *err, size_t len)
{
    char *rb = strchr(lb, ']');
    if (!rb || rb[1] != '\0')
        return fail(err, len, ln, "tampon tanımı 'A[10]' biçiminde olmalı");
    *lb = '\0';
    *rb = '\0';

    if (!is_buffer_name(raw))
        return fail(err, len, ln, "'%s' geçerli bir tampon adı değil", raw);
    int cap;
    if (parse_int(lb + 1, &cap) != 0 || cap <= 0)
        return fail(err, len, ln, "%s tamponunun boyutu pozitif tamsayı olmalı ('%s')",
                    raw, lb + 1);
    if (find_buffer(cfg, raw) >= 0)
        return fail(err, len, ln, "%s tamponu iki kez tanımlandı", raw);
    if (cfg->n_buffers >= MAX_BUFFERS)
        return fail(err, len, ln, "en fazla %d tampon desteklenir", MAX_BUFFERS);

    buffer_conf_t *b = &cfg->buffers[cfg->n_buffers++];
    snprintf(b->name, sizeof b->name, "%.15s", raw);
    b->capacity = cap;
    return 0;
}

/* Bağlantı satırını ayrıştırır: P1>A, A>C1 veya B>C3>A */
static int parse_link(config_t *cfg, pending_link_t *links, char *line, int ln,
                      char *err, size_t len)
{
    char *parts[4];
    int n = 0;
    char *p = line;
    while (n < 4) {
        parts[n++] = p;
        char *gt = strchr(p, '>');
        if (!gt)
            break;
        *gt = '\0';
        p = gt + 1;
    }
    for (int i = 0; i < n; i++)
        if (parts[i][0] == '\0')
            return fail(err, len, ln, "bağlantı satırında boş bileşen var");

    if (n == 2 && is_thread_id(parts[0], 'P')) {
        /* P1>A: üretici çıktısı */
        if (!is_buffer_name(parts[1]))
            return fail(err, len, ln, "'%s' geçerli bir tampon adı değil", parts[1]);
        int t = get_thread(cfg, links, parts[0], err, len, ln);
        if (t < 0)
            return -1;
        if (cfg->threads[t].has_link)
            return fail(err, len, ln, "%s için bağlantı zaten tanımlandı (satır %d)",
                        parts[0], cfg->threads[t].line_link);
        snprintf(links[t].out_name, MAX_NAME, "%s", parts[1]);
        cfg->threads[t].has_link = 1;
        cfg->threads[t].line_link = ln;
        return 0;
    }

    if ((n == 2 || n == 3) && is_thread_id(parts[1], 'C')) {
        /* A>C1 veya B>C3>A: tüketici girdisi ve varsa aktarım çıktısı */
        if (!is_buffer_name(parts[0]))
            return fail(err, len, ln, "'%s' geçerli bir tampon adı değil", parts[0]);
        if (n == 3 && !is_buffer_name(parts[2]))
            return fail(err, len, ln, "'%s' geçerli bir tampon adı değil", parts[2]);
        if (n == 3 && strcmp(parts[0], parts[2]) == 0)
            return fail(err, len, ln, "%s aynı tampondan tüketip aynı tampona üretemez",
                        parts[1]);
        int t = get_thread(cfg, links, parts[1], err, len, ln);
        if (t < 0)
            return -1;
        if (cfg->threads[t].has_link)
            return fail(err, len, ln, "%s için bağlantı zaten tanımlandı (satır %d)",
                        parts[1], cfg->threads[t].line_link);
        snprintf(links[t].in_name, MAX_NAME, "%s", parts[0]);
        if (n == 3)
            snprintf(links[t].out_name, MAX_NAME, "%s", parts[2]);
        cfg->threads[t].has_link = 1;
        cfg->threads[t].line_link = ln;
        return 0;
    }

    if (n >= 2 && is_thread_id(parts[1], 'P'))
        return fail(err, len, ln, "üretici (%s) bir tampondan tüketemez", parts[1]);
    if (n == 3 && is_thread_id(parts[0], 'P'))
        return fail(err, len, ln, "üretici yalnızca 'Px>TAMPON' biçiminde tanımlanır");
    return fail(err, len, ln, "tanınmayan bağlantı biçimi (beklenen: P1>A, A>C1 veya B>C3>A)");
}

/* anahtar:değer satırlarını ayrıştırır (t, mode, recovery, detect ve Px/Cx süreleri) */
static int parse_key_value(config_t *cfg, pending_link_t *links, char *key, char *val,
                           int ln, int *seen_t, char *err, size_t len)
{
    if (strcmp(key, "t") == 0) {
        int t;
        if (parse_int(val, &t) != 0 || t <= 0)
            return fail(err, len, ln, "çalışma süresi (t) pozitif tamsayı olmalı ('%s')", val);
        if (*seen_t)
            warn(cfg, ln, "t değeri birden fazla kez verildi, son değer (%d) kullanılıyor", t);
        cfg->duration_s = t;
        *seen_t = 1;
        return 0;
    }

    if (strcmp(key, "mode") == 0) {
        if (strcmp(val, "safe") == 0)
            cfg->mode = LOCK_MODE_SAFE;
        else if (strcmp(val, "ordered") == 0)
            cfg->mode = LOCK_MODE_ORDERED;
        else if (strcmp(val, "nested") == 0)
            cfg->mode = LOCK_MODE_NESTED;
        else
            return fail(err, len, ln, "mode değeri safe, ordered veya nested olmalı ('%s')", val);
        return 0;
    }

    if (strcmp(key, "recovery") == 0) {
        if (strcmp(val, "on") == 0 || strcmp(val, "1") == 0)
            cfg->recovery = 1;
        else if (strcmp(val, "off") == 0 || strcmp(val, "0") == 0)
            cfg->recovery = 0;
        else
            return fail(err, len, ln, "recovery değeri on veya off olmalı ('%s')", val);
        return 0;
    }

    if (strcmp(key, "detect") == 0) {
        int d;
        if (parse_int(val, &d) != 0 || d < 10 || d > 10000)
            return fail(err, len, ln, "detect periyodu 10..10000 ms aralığında olmalı");
        cfg->detect_period_ms = d;
        return 0;
    }

    if (is_any_thread_id(key)) {
        int ms;
        if (parse_int(val, &ms) != 0 || ms < 0)
            return fail(err, len, ln, "%s için süre negatif olmayan bir tamsayı (ms) olmalı ('%s')",
                        key, val);
        int t = get_thread(cfg, links, key, err, len, ln);
        if (t < 0)
            return -1;
        if (cfg->threads[t].has_interval)
            return fail(err, len, ln, "%s için süre zaten tanımlandı (satır %d)",
                        key, cfg->threads[t].line_interval);
        cfg->threads[t].interval_ms = ms;
        cfg->threads[t].has_interval = 1;
        cfg->threads[t].line_interval = ln;
        return 0;
    }

    return fail(err, len, ln, "bilinmeyen anahtar '%s'", key);
}

/* Tek bir satırdaki yorum ve boşlukları temizler, biçimine göre ilgili ayrıştırıcıya yollar */
static int parse_line(config_t *cfg, pending_link_t *links, char *raw, int ln,
                      int *seen_t, char *err, size_t len)
{
    char *c = strstr(raw, "//");
    if (c)
        *c = '\0';
    c = strchr(raw, '#');
    if (c)
        *c = '\0';
    remove_spaces(raw);
    if (raw[0] == '\0')
        return 0;

    char *lb = strchr(raw, '[');
    if (lb)
        return parse_buffer_def(cfg, raw, lb, ln, err, len);

    if (strchr(raw, '>'))
        return parse_link(cfg, links, raw, ln, err, len);

    char *colon = strchr(raw, ':');
    if (!colon)
        return fail(err, len, ln, "tanınmayan satır: '%s'", raw);
    *colon = '\0';
    return parse_key_value(cfg, links, raw, colon + 1, ln, seen_t, err, len);
}

/* İkinci aşama: tampon adlarını çözer, eksik bağlantı/süre ve kullanım uyarılarını denetler */
static int validate(config_t *cfg, const pending_link_t *links, int seen_t, char *err, size_t len)
{
    if (cfg->n_buffers == 0)
        return fail(err, len, 0, "hiç tampon tanımlanmamış (örn. A[10])");
    if (!seen_t)
        return fail(err, len, 0, "çalışma süresi (t:SANIYE) tanımlanmamış");
    if (cfg->n_threads < 3)
        return fail(err, len, 0, "en az 3 iş parçacığı gerekir (bulunan: %d)", cfg->n_threads);

    for (int i = 0; i < cfg->n_threads; i++) {
        thread_conf_t *t = &cfg->threads[i];
        if (!t->has_link)
            return fail(err, len, t->line_interval,
                        "%s için bağlantı satırı yok (örn. %s)", t->id,
                        t->kind == KIND_PRODUCER ? "P1>A" : "A>C1");
        if (!t->has_interval)
            return fail(err, len, t->line_link,
                        "%s için zamanlama satırı yok (örn. %s:10)", t->id, t->id);
        if (links[i].in_name[0]) {
            t->input_buf = find_buffer(cfg, links[i].in_name);
            if (t->input_buf < 0)
                return fail(err, len, t->line_link, "%s tamponu tanımlanmamış", links[i].in_name);
        }
        if (links[i].out_name[0]) {
            t->output_buf = find_buffer(cfg, links[i].out_name);
            if (t->output_buf < 0)
                return fail(err, len, t->line_link, "%s tamponu tanımlanmamış", links[i].out_name);
        }
        if (t->kind == KIND_PRODUCER && t->interval_ms == 0)
            warn(cfg, t->line_interval,
                 "%s için 0 ms aralık: üretici beklemeden sürekli üretir", t->id);
    }

    if (config_count_kind(cfg, KIND_PRODUCER) == 0)
        warn(cfg, 0, "hiç üretici yok; sistemde veri ancak tüketici-aktarıcılarla oluşabilir");
    if (config_count_kind(cfg, KIND_CONSUMER) == 0)
        warn(cfg, 0, "hiç tüketici yok; tamponlar dolunca üreticiler kalıcı olarak bekler");

    /* besleyeni ya da tüketeni olmayan tampon kilitlenme değil ama thread'ler
     * sonsuza kadar bekler, kullanıcıyı uyaralım */
    for (int b = 0; b < cfg->n_buffers; b++) {
        int suppliers = 0, takers = 0;
        for (int i = 0; i < cfg->n_threads; i++) {
            if (cfg->threads[i].output_buf == b)
                suppliers++;
            if (cfg->threads[i].input_buf == b)
                takers++;
        }
        if (suppliers == 0 && takers == 0)
            warn(cfg, 0, "%s tamponu hiçbir iş parçacığı tarafından kullanılmıyor",
                 cfg->buffers[b].name);
        else if (suppliers == 0)
            warn(cfg, 0, "%s tamponunu besleyen yok; tüketicileri sürekli bekleyecek",
                 cfg->buffers[b].name);
        else if (takers == 0)
            warn(cfg, 0, "%s tamponundan tüketen yok; dolunca besleyiciler bekleyecek",
                 cfg->buffers[b].name);
    }
    return 0;
}

/* Yapılandırma dosyasını baştan sona okuyup cfg yapısını doldurur */
int config_load(const char *path, config_t *cfg, char *err, size_t errlen)
{
    memset(cfg, 0, sizeof *cfg);
    cfg->mode = LOCK_MODE_SAFE;
    cfg->recovery = 0;
    cfg->detect_period_ms = 100;

    FILE *f = fopen(path, "r");
    if (!f)
        return fail(err, errlen, 0, "'%s' dosyası açılamadı: %s", path, strerror(errno));

    pending_link_t links[MAX_THREADS];
    memset(links, 0, sizeof links);

    char line[512];
    int ln = 0, seen_t = 0, rc = 0;
    while (fgets(line, sizeof line, f)) {
        ln++;
        size_t l = strlen(line);
        if (l == sizeof line - 1 && line[l - 1] != '\n') {
            /* okuma tamponu doldu; satır gerçekten devam ediyor mu kontrol et */
            int next = fgetc(f);
            if (next != EOF && next != '\n') {
                rc = fail(err, errlen, ln, "satır çok uzun (en fazla %d karakter)",
                          (int)sizeof line - 1);
                break;
            }
        }
        /* Windows editörlerinin başa eklediği UTF-8 BOM varsa atla */
        char *s = line;
        if (ln == 1 && (unsigned char)s[0] == 0xEF && (unsigned char)s[1] == 0xBB &&
            (unsigned char)s[2] == 0xBF)
            s += 3;
        if (parse_line(cfg, links, s, ln, &seen_t, err, errlen) != 0) {
            rc = -1;
            break;
        }
    }
    fclose(f);
    if (rc != 0)
        return -1;
    return validate(cfg, links, seen_t, err, errlen);
}

/* Yüklenen yapılandırmayı çalışma başında özet tablo olarak ekrana basar */
void config_print(const config_t *cfg)
{
    printf("---------------- YAPILANDIRMA ----------------\n");
    printf("Çalışma süresi : %d s\n", cfg->duration_s);
    printf("Kilit modu     : %s%s\n", lock_mode_name(cfg->mode),
           cfg->mode == LOCK_MODE_NESTED ? " (kilitlenmeye açık!)" : "");
    printf("Kurtarma       : %s\n", cfg->recovery ? "açık" : "kapalı");
    printf("Dedektör       : her %d ms\n", cfg->detect_period_ms);
    printf("Tamponlar      :");
    for (int i = 0; i < cfg->n_buffers; i++)
        printf(" %s[%d]", cfg->buffers[i].name, cfg->buffers[i].capacity);
    printf("\nİş parçacıkları (%d üretici, %d tüketici):\n",
           config_count_kind(cfg, KIND_PRODUCER), config_count_kind(cfg, KIND_CONSUMER));
    for (int i = 0; i < cfg->n_threads; i++) {
        const thread_conf_t *t = &cfg->threads[i];
        if (t->kind == KIND_PRODUCER)
            printf("  %-5s üretici  -> %-3s her %d ms\n", t->id,
                   cfg->buffers[t->output_buf].name, t->interval_ms);
        else if (t->output_buf >= 0)
            printf("  %-5s tüketici %s -> %s işlem %d ms (aktarıcı)\n", t->id,
                   cfg->buffers[t->input_buf].name, cfg->buffers[t->output_buf].name,
                   t->interval_ms);
        else
            printf("  %-5s tüketici %s ->     işlem %d ms\n", t->id,
                   cfg->buffers[t->input_buf].name, t->interval_ms);
    }
    printf("----------------------------------------------\n");
}
