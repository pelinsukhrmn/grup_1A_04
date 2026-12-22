/*
 * wait_graph.h - bekleme grafiği fonksiyonları
 * wg_reduce takılanları buluyor, wg_find_sccs bunları gruplara ayırıyor,
 * wg_find_cycle de gruptaki döngüyü veriyor.
 */
#ifndef WAIT_GRAPH_H
#define WAIT_GRAPH_H

#include <stdint.h>
#include "config_parser.h"
#include "deadlock_detector.h"

/* defterde bir thread'in satırı */
typedef struct {
    thread_state_t state;
    int            res;         /* beklediği tampon, beklemiyorsa -1 */
    uint32_t       held;        /* tuttuğu kilitler, her bit bir tampon */
    uint64_t       epoch;       /* durum her değişince artıyor, ilerliyor mu buradan anlıyoruz */
    int64_t        since_ns;    /* bu duruma ne zaman geçti */
    int            abort_req;   /* kurban seçildiyse 1 */
} wg_entry_t;

/* bir taramanın kopyası ve hesaplarda kullanılan diziler */
typedef struct {
    int        n_threads;
    int        n_buffers;
    wg_entry_t snap[MAX_THREADS];
    int        in_buf[MAX_THREADS];         /* giriş tamponu, yoksa -1 */
    int        out_buf[MAX_THREADS];        /* çıkış tamponu, yoksa -1 */
    int        holder[MAX_BUFFERS];         /* kilit kimde, boşsa -1 */
    int        full_val[MAX_BUFFERS];
    int        empty_val[MAX_BUFFERS];
    int        can_progress[MAX_THREADS];   /* ilerleyebilenler */
    int        is_stuck[MAX_THREADS];       /* takılanlar */
    int        skip[MAX_THREADS];           /* aramada atlanacaklar */
    uint64_t   takes[MAX_BUFFERS][2];
    /* semaforu geçmiş ama deftere yazmamış olabilecek thread sayısı */
    int64_t    inflight[MAX_BUFFERS][2];
    int64_t    now;
} wg_graph_t;

/* bir şey bekliyor mu? */
static inline int wg_is_waiting(thread_state_t s)
{
    return s == TS_WAIT_LOCK || s == TS_WAIT_ITEM || s == TS_WAIT_SLOT;
}

/* tid'nin beklediği kişileri out'a yazar, lock_only=1 ise sadece kilitler */
int wg_edges_of(const wg_graph_t *g, int tid, int lock_only, int *out);

/* takılanları bulup is_stuck'a yazar */
void wg_reduce(wg_graph_t *g);

/* ilk döngüyü cycle'a yazar, uzunluğunu döner */
int wg_find_cycle(const wg_graph_t *g, int lock_only, int *cycle);

/* from, target'takilerden birine ulaşıyor mu? */
int wg_reaches(const wg_graph_t *g, int from, const int *target);

/* grupları bulur, comp[i] grup numarası (takılı değilse -1), grup sayısını döner */
int wg_find_sccs(const wg_graph_t *g, int *comp);

#endif /* WAIT_GRAPH_H */
