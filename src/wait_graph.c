/*
 * wait_graph.c - Bekleme grafiği indirgeme, DFS döngü bulma ve Tarjan SCC
 *
 * Bu modül yalnızca verilen wg_graph_t anlık görüntüsü üzerinde çalışır;
 * hiçbir mutex tutmaz ve paylaşım durumuna doğrudan dokunmaz.
 */
#include "wait_graph.h"

/* Bir thread'in takılı küme içindeki bekleme kenarlarını out dizisine yazar.
 * Kilit kenarı tekil (VE), tampon kenarları ise o tamponu besleyen/tüketen herkese (VEYA) gider. */
int wg_edges_of(const wg_graph_t *g, int tid, int lock_only, int *out)
{
    int k = 0;
    const wg_entry_t *e = &g->snap[tid];
    if (e->state == TS_WAIT_LOCK) {
        int h = g->holder[e->res];
        if (h >= 0 && h != tid && g->is_stuck[h] && !g->skip[h])
            out[k++] = h;
    } else if (!lock_only && e->state == TS_WAIT_ITEM) {
        /* öğe bekleyen thread, ilgili tampona yazan herkesi bekliyor kabul edilir */
        for (int j = 0; j < g->n_threads; j++)
            if (j != tid && g->is_stuck[j] && !g->skip[j] && g->out_buf[j] == e->res)
                out[k++] = j;
    } else if (!lock_only && e->state == TS_WAIT_SLOT) {
        /* boş yer bekleyen thread, ilgili tampondan tüketen herkesi bekliyor kabul edilir */
        for (int j = 0; j < g->n_threads; j++)
            if (j != tid && g->is_stuck[j] && !g->skip[j] && g->in_buf[j] == e->res)
                out[k++] = j;
    }
    return k;
}

/* İndirgeme (reduction): ilerleyebilecek thread'leri değişiklik kalmayana kadar işaretler.
 * Kilit bekleyen yalnızca sahibi ilerleyebilirse, tampon bekleyen ise karşı taraftan en az
 * bir thread ilerleyebilirse (veya semafor/inflight jeton varsa) kurtulabilir. */
void wg_reduce(wg_graph_t *g)
{
    for (int i = 0; i < g->n_threads; i++) {
        thread_state_t st = g->snap[i].state;
        g->can_progress[i] = !(wg_is_waiting(st) || st == TS_DONE);
    }

    int changed = 1;
    while (changed) {
        changed = 0;
        for (int i = 0; i < g->n_threads; i++) {
            if (g->can_progress[i] || !wg_is_waiting(g->snap[i].state))
                continue;
            const wg_entry_t *e = &g->snap[i];
            int ok = 0;
            if (e->state == TS_WAIT_LOCK) {
                int h = g->holder[e->res];
                ok = (h < 0) || (h != i && g->can_progress[h]);
            } else if (e->state == TS_WAIT_ITEM) {
                ok = g->full_val[e->res] > 0 || g->inflight[e->res][DD_SEM_ITEM] > 0;
                for (int j = 0; j < g->n_threads && !ok; j++)
                    if (g->out_buf[j] == e->res && g->can_progress[j])
                        ok = 1;
            } else { /* TS_WAIT_SLOT */
                ok = g->empty_val[e->res] > 0 || g->inflight[e->res][DD_SEM_SLOT] > 0;
                for (int j = 0; j < g->n_threads && !ok; j++)
                    if (g->in_buf[j] == e->res && g->can_progress[j])
                        ok = 1;
            }
            if (ok) {
                g->can_progress[i] = 1;
                changed = 1;
            }
        }
    }

    for (int i = 0; i < g->n_threads; i++)
        g->is_stuck[i] = wg_is_waiting(g->snap[i].state) && !g->can_progress[i];
}

/* Üç renkli DFS ile geri kenar (döngü) arar; bulursa cycle dizisine yazıp uzunluğu döner */
static int dfs_cycle(const wg_graph_t *g, int u, int lock_only, int *color,
                     int *path, int *depth, int *cycle)
{
    color[u] = 1;               /* gri: aktif arama yolunda */
    path[(*depth)++] = u;

    int neighbors[MAX_THREADS];
    int k = wg_edges_of(g, u, lock_only, neighbors);
    for (int i = 0; i < k; i++) {
        int v = neighbors[i];
        if (color[v] == 1) {
            int start = 0;
            while (path[start] != v)
                start++;
            int len = 0;
            for (int j = start; j < *depth; j++)
                cycle[len++] = path[j];
            return len;
        }
        if (color[v] == 0) {
            int len = dfs_cycle(g, v, lock_only, color, path, depth, cycle);
            if (len)
                return len;
        }
    }

    (*depth)--;
    color[u] = 2;               /* siyah: bu düğümden döngü çıkmadı */
    return 0;
}

/* Aktif (skip edilmemiş) takılı düğümler üzerinde ilk döngüyü bulur */
int wg_find_cycle(const wg_graph_t *g, int lock_only, int *cycle)
{
    int color[MAX_THREADS] = {0};
    int path[MAX_THREADS];
    for (int t = 0; t < g->n_threads; t++) {
        if (!g->is_stuck[t] || g->skip[t] || color[t])
            continue;
        int depth = 0;
        int len = dfs_cycle(g, t, lock_only, color, path, &depth, cycle);
        if (len)
            return len;
    }
    return 0;
}

/* from thread'i bekleme grafiğinde target kümesindeki herhangi bir thread'e ulaşıyor mu? */
int wg_reaches(const wg_graph_t *g, int from, const int *target)
{
    int seen[MAX_THREADS] = {0};
    int stack[MAX_THREADS];
    int top = 0;
    stack[top++] = from;
    seen[from] = 1;

    while (top) {
        int u = stack[--top];
        int neighbors[MAX_THREADS];
        int k = wg_edges_of(g, u, 0, neighbors);
        for (int i = 0; i < k; i++) {
            int v = neighbors[i];
            if (target[v])
                return 1;
            if (!seen[v]) {
                seen[v] = 1;
                stack[top++] = v;
            }
        }
    }
    return 0;
}

/* Tarjan güçlü bağlı bileşen (SCC) durumu */
typedef struct {
    int index[MAX_THREADS];
    int low[MAX_THREADS];
    int on_stack[MAX_THREADS];
    int stack[MAX_THREADS];
    int top;
    int counter;
    int n_comp;
} tarjan_t;

/* Tarjan özyinelemeli ziyaret adımı */
static void tarjan_visit(const wg_graph_t *g, int v, tarjan_t *t, int *comp)
{
    t->index[v] = t->low[v] = t->counter++;
    t->stack[t->top++] = v;
    t->on_stack[v] = 1;

    int neighbors[MAX_THREADS];
    int k = wg_edges_of(g, v, 0, neighbors);
    for (int i = 0; i < k; i++) {
        int w = neighbors[i];
        if (t->index[w] < 0) {
            tarjan_visit(g, w, t, comp);
            if (t->low[w] < t->low[v])
                t->low[v] = t->low[w];
        } else if (t->on_stack[w] && t->index[w] < t->low[v]) {
            t->low[v] = t->index[w];
        }
    }

    if (t->low[v] == t->index[v]) {
        int w;
        do {
            w = t->stack[--t->top];
            t->on_stack[w] = 0;
            comp[w] = t->n_comp;
        } while (w != v);
        t->n_comp++;
    }
}

/* Takılı kümenin güçlü bağlı bileşenlerini bulur; comp[i] bileşen no (takılı değilse -1) */
int wg_find_sccs(const wg_graph_t *g, int *comp)
{
    tarjan_t t;
    t.top = t.counter = t.n_comp = 0;
    for (int i = 0; i < g->n_threads; i++) {
        t.index[i] = -1;
        t.on_stack[i] = 0;
        comp[i] = -1;
    }
    for (int i = 0; i < g->n_threads; i++)
        if (g->is_stuck[i] && t.index[i] < 0)
            tarjan_visit(g, i, &t, comp);
    return t.n_comp;
}
