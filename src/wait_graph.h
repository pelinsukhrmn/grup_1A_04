/*
 * wait_graph.h - Bekleme grafiği (wait-for graph) analiz algoritmaları
 *
 * Kilitlenme dedektörünün aldığı anlık görüntü üzerinde:
 *   - İndirgeme (reduction): ilerleyebilecek thread'leri eler, takılı kümeyi çıkarır
 *   - Tarjan SCC: takılı kümedeki birbirini karşılıklı bekleyen grupları bulur
 *   - DFS döngü arama ve ulaşılabilirlik (dolaylı bloke olanları bulmak için)
 */
#ifndef WAIT_GRAPH_H
#define WAIT_GRAPH_H

#include <stdint.h>
#include "config_parser.h"
#include "deadlock_detector.h"

/* Kayıt defterinde tek bir worker thread'in anlık durumu */
typedef struct {
    thread_state_t state;
    int            res;         /* beklenen tampon indeksi, beklemiyorsa -1 */
    uint32_t       held;        /* tutulan tampon kilitlerinin bit maskesi */
    uint64_t       epoch;       /* her durum değişiminde artar (ilerleme kontrolü için) */
    int64_t        since_ns;    /* mevcut duruma geçiş anı */
    int            abort_req;   /* dedektör kurban seçtiyse 1 */
} wg_entry_t;

/* Tek bir tarama anının kopyası ve bekleme grafiği çalışma tamponları */
typedef struct {
    int        n_threads;
    int        n_buffers;
    wg_entry_t snap[MAX_THREADS];
    int        in_buf[MAX_THREADS];         /* her worker'ın giriş tamponu (-1: yok) */
    int        out_buf[MAX_THREADS];        /* her worker'ın çıkış tamponu (-1: yok) */
    int        holder[MAX_BUFFERS];         /* tampon kilidinin anlık sahibi (-1: boşta) */
    int        full_val[MAX_BUFFERS];
    int        empty_val[MAX_BUFFERS];
    int        can_progress[MAX_THREADS];   /* indirgemede ilerleyebilir bulunanlar */
    int        is_stuck[MAX_THREADS];       /* bekleyen ama ilerleyemeyenler */
    int        skip[MAX_THREADS];           /* alt graf aramalarında atlananlar */
    uint64_t   takes[MAX_BUFFERS][2];
    /* semaforu geçmiş ama defteri henüz güncellememiş thread sayısı için üst sınır */
    int64_t    inflight[MAX_BUFFERS][2];
    int64_t    now;
} wg_graph_t;

/* Thread bir kilit ya da tampon semaforunda bekliyor mu? */
static inline int wg_is_waiting(thread_state_t s)
{
    return s == TS_WAIT_LOCK || s == TS_WAIT_ITEM || s == TS_WAIT_SLOT;
}

/* Bir thread'in takılı küme içindeki bekleme kenarlarını out dizisine yazar.
 * lock_only=1 ise yalnızca kilit kenarları, 0 ise tampon bekleme kenarları da eklenir. */
int wg_edges_of(const wg_graph_t *g, int tid, int lock_only, int *out);

/* İndirgeme: ilerleyebilecek thread'leri işaretler, geriye kalanları is_stuck yapar */
void wg_reduce(wg_graph_t *g);

/* Aktif (skip edilmemiş) takılı düğümler üzerinde ilk döngüyü bulup cycle'a yazar */
int wg_find_cycle(const wg_graph_t *g, int lock_only, int *cycle);

/* from düğümü bekleme grafiğinde target kümesindeki herhangi bir düğüme ulaşıyor mu? */
int wg_reaches(const wg_graph_t *g, int from, const int *target);

/* Tarjan algoritmasıyla takılı kümenin güçlü bağlı bileşenlerini bulur.
 * comp[i] bileşen numarası (takılı değilse -1), dönüş değeri toplam bileşen sayısı. */
int wg_find_sccs(const wg_graph_t *g, int *comp);

#endif /* WAIT_GRAPH_H */
