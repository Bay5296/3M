#include "deadlock.h"
#include "common/utils.h"
#include "logger.h"

#include <stdio.h>
#include <string.h>

#define DEADLOCK_POLL_INTERVAL_MS 25
#define LONG_BLOCK_THRESHOLD_MS 200.0

// WFG üzerinde 3-renkli DFS (0: beyaz, 1: gri, 2: siyah) ile döngü arar
static bool detect_wfg_cycle(const DeadlockMonitor *dm, int *cycle_out, int *cycle_len) {
    int color[MAX_THREADS];
    int parent[MAX_THREADS];
    int n = dm->thread_count;

    for (int i = 0; i < n; i++) {
        color[i] = 0;
        parent[i] = -1;
    }

    for (int start = 0; start < n; start++) {
        if (!dm->threads[start].registered || color[start] != 0) {
            continue;
        }

        int curr = start;
        while (curr >= 0 && curr < n && dm->threads[curr].registered) {
            if (color[curr] == 2) {
                break;
            }
            if (color[curr] == 1) {
                // Aktif yoldaki gri düğüme dönüş döngüsel bekleme anlamına gelir
                int rev[MAX_THREADS];
                int len = 0;
                int node = parent[curr];
                rev[len++] = curr;

                while (node != -1 && node != curr && len < MAX_THREADS) {
                    rev[len++] = node;
                    node = parent[node];
                }

                for (int k = 0; k < len; k++) {
                    cycle_out[k] = rev[len - 1 - k];
                }
                *cycle_len = len;
                return true;
            }

            color[curr] = 1;
            int wait_res = dm->threads[curr].waiting_res;
            if (wait_res < 0 || wait_res >= dm->resource_count) {
                break;
            }
            int owner = dm->resources[wait_res].owner_tid;
            if (owner < 0 || owner >= n || owner == curr) {
                break;
            }

            parent[owner] = curr;
            curr = owner;
        }

        for (int i = 0; i < n; i++) {
            if (color[i] == 1) {
                color[i] = 2;
            }
        }
    }

    *cycle_len = 0;
    return false;
}

static void log_deadlock_cycle(const DeadlockMonitor *dm, uint64_t dl_id,
                               const int *cycle, int cycle_len, int victim_tid) {
    char chain_buf[512];
    size_t pos = 0;
    chain_buf[0] = '\0';

    for (int i = 0; i < cycle_len; i++) {
        int tid = cycle[i];
        int wres = dm->threads[tid].waiting_res;
        const char *wname = (wres >= 0 && wres < dm->resource_count)
                                ? dm->resources[wres].name
                                : "?";

        char held_buf[64];
        size_t hpos = 0;
        held_buf[0] = '\0';
        for (int r = 0; r < dm->resource_count; r++) {
            if (dm->threads[tid].held_res[r]) {
                int w = snprintf(held_buf + hpos, sizeof(held_buf) - hpos, "%s%s",
                                 (hpos > 0) ? "," : "", dm->resources[r].name);
                if (w > 0) {
                    hpos += (size_t)w;
                }
            }
        }
        if (hpos == 0) {
            snprintf(held_buf, sizeof(held_buf), "yok");
        }

        int written = snprintf(chain_buf + pos, sizeof(chain_buf) - pos,
                               "%s%s [tuttuğu:%s, beklediği:%s]",
                               (i > 0) ? " -> " : "",
                               dm->threads[tid].id, held_buf, wname);
        if (written > 0 && pos + (size_t)written < sizeof(chain_buf)) {
            pos += (size_t)written;
        }
    }

    if (cycle_len > 0) {
        snprintf(chain_buf + pos, sizeof(chain_buf) - pos, " -> %s",
                 dm->threads[cycle[0]].id);
    }

    logger_log(LOG_DEADLOCK,
               "Kilitlenme #%llu tespit edildi! Döngüsel Bekleme: %s | Kurban seçilen: %s",
               (unsigned long long)dl_id, chain_buf, dm->threads[victim_tid].id);
}

static void *deadlock_monitor_worker(void *arg) {
    DeadlockMonitor *dm = (DeadlockMonitor *)arg;

    while (!atomic_load_explicit(&dm->monitor_stop, memory_order_acquire)) {
        if (dm->sim_stop_flag != NULL &&
            atomic_load_explicit(dm->sim_stop_flag, memory_order_acquire)) {
            break;
        }

        ResourceWakeupFn wakeup_fn = NULL;
        void *wakeup_ctx = NULL;

        pthread_mutex_lock(&dm->graph_mutex);

        dm->check_count++;
        uint64_t now_ns = utils_now_ns();

        for (int i = 0; i < dm->thread_count; i++) {
            ThreadGraphNode *tn = &dm->threads[i];
            if (!tn->registered || tn->block_reason == BLOCK_NONE || tn->wait_start_ns == 0) {
                continue;
            }
            double wait_ms = utils_ns_to_ms(now_ns - tn->wait_start_ns);
            if (wait_ms >= LONG_BLOCK_THRESHOLD_MS && !tn->long_block_logged) {
                tn->long_block_logged = true;
                tn->blocked_events++;
            }
        }

        int cycle[MAX_THREADS];
        int cycle_len = 0;
        if (detect_wfg_cycle(dm, cycle, &cycle_len) && cycle_len > 1) {
            // Kurban zaten uyanma sürecindeyse aynı döngüyü tekrar sayma
            bool already_recovering = false;
            for (int i = 0; i < cycle_len; i++) {
                if (atomic_load_explicit(&dm->victim_flags[cycle[i]],
                                         memory_order_acquire)) {
                    already_recovering = true;
                    break;
                }
            }

            if (!already_recovering) {
                dm->deadlock_count++;
                dm->recovery_count++;

                int victim_idx = (int)(dm->deadlock_count % (uint64_t)cycle_len);
                int victim_tid = cycle[victim_idx];

                log_deadlock_cycle(dm, dm->deadlock_count, cycle, cycle_len, victim_tid);

                atomic_store_explicit(&dm->victim_flags[victim_tid], true,
                                      memory_order_release);

                int wait_res = dm->threads[victim_tid].waiting_res;
                if (wait_res >= 0 && wait_res < dm->resource_count) {
                    wakeup_fn = dm->resources[wait_res].wakeup_fn;
                    wakeup_ctx = dm->resources[wait_res].wakeup_ctx;
                }
            }
        }

        pthread_mutex_unlock(&dm->graph_mutex);

        // graph_mutex ve internal_mutex çakışmasın diye uyandırmayı kilit dışında çağır
        if (wakeup_fn != NULL) {
            wakeup_fn(wakeup_ctx);
        }

        utils_sleep_ms_interruptible(DEADLOCK_POLL_INTERVAL_MS, dm->sim_stop_flag);
    }

    return NULL;
}

int deadlock_init(DeadlockMonitor *dm, const atomic_bool *sim_stop_flag) {
    if (dm == NULL) {
        return -1;
    }

    memset(dm, 0, sizeof(*dm));
    if (pthread_mutex_init(&dm->graph_mutex, NULL) != 0) {
        return -1;
    }

    for (int i = 0; i < MAX_BUFFERS; i++) {
        dm->resources[i].owner_tid = -1;
    }
    for (int i = 0; i < MAX_THREADS; i++) {
        dm->threads[i].waiting_res = -1;
        dm->threads[i].block_buf_idx = -1;
        atomic_init(&dm->victim_flags[i], false);
    }

    atomic_init(&dm->monitor_stop, false);
    dm->sim_stop_flag = sim_stop_flag;
    return 0;
}

void deadlock_register_resource(DeadlockMonitor *dm, int res_idx, const char *name,
                                ResourceWakeupFn wakeup_fn, void *wakeup_ctx) {
    if (dm == NULL || res_idx < 0 || res_idx >= MAX_BUFFERS) {
        return;
    }

    pthread_mutex_lock(&dm->graph_mutex);
    TrackedResource *r = &dm->resources[res_idx];
    snprintf(r->name, sizeof(r->name), "%s", name != NULL ? name : "?");
    r->owner_tid = -1;
    r->wakeup_fn = wakeup_fn;
    r->wakeup_ctx = wakeup_ctx;
    if (res_idx + 1 > dm->resource_count) {
        dm->resource_count = res_idx + 1;
    }
    pthread_mutex_unlock(&dm->graph_mutex);
}

void deadlock_register_thread(DeadlockMonitor *dm, int tid, const char *id) {
    if (dm == NULL || tid < 0 || tid >= MAX_THREADS) {
        return;
    }

    pthread_mutex_lock(&dm->graph_mutex);
    ThreadGraphNode *tn = &dm->threads[tid];
    snprintf(tn->id, sizeof(tn->id), "%s", id != NULL ? id : "?");
    tn->registered = true;
    tn->waiting_res = -1;
    tn->block_reason = BLOCK_NONE;
    tn->block_buf_idx = -1;
    if (tid + 1 > dm->thread_count) {
        dm->thread_count = tid + 1;
    }
    pthread_mutex_unlock(&dm->graph_mutex);
}

int deadlock_start(DeadlockMonitor *dm) {
    if (dm == NULL) {
        return -1;
    }
    atomic_store_explicit(&dm->monitor_stop, false, memory_order_release);
    if (pthread_create(&dm->monitor_thread, NULL, deadlock_monitor_worker, dm) != 0) {
        return -1;
    }
    dm->monitor_started = true;
    return 0;
}

void deadlock_stop(DeadlockMonitor *dm) {
    if (dm == NULL || !dm->monitor_started) {
        return;
    }
    atomic_store_explicit(&dm->monitor_stop, true, memory_order_release);
    pthread_join(dm->monitor_thread, NULL);
    dm->monitor_started = false;
}

void deadlock_destroy(DeadlockMonitor *dm) {
    if (dm == NULL) {
        return;
    }
    deadlock_stop(dm);
    pthread_mutex_destroy(&dm->graph_mutex);
}

void deadlock_request_lock(DeadlockMonitor *dm, int tid, int res_idx) {
    if (dm == NULL || tid < 0 || tid >= MAX_THREADS ||
        res_idx < 0 || res_idx >= MAX_BUFFERS) {
        return;
    }

    pthread_mutex_lock(&dm->graph_mutex);
    ThreadGraphNode *tn = &dm->threads[tid];
    TrackedResource *res = &dm->resources[res_idx];

    tn->waiting_res = res_idx;
    tn->block_reason = BLOCK_LOCK;
    tn->block_buf_idx = res_idx;
    tn->wait_start_ns = utils_now_ns();
    tn->long_block_logged = false;

    if (res->owner_tid != -1 && res->owner_tid != tid) {
        res->contention_count++;
    }
    pthread_mutex_unlock(&dm->graph_mutex);
}

void deadlock_acquire_lock(DeadlockMonitor *dm, int tid, int res_idx) {
    if (dm == NULL || tid < 0 || tid >= MAX_THREADS ||
        res_idx < 0 || res_idx >= MAX_BUFFERS) {
        return;
    }

    pthread_mutex_lock(&dm->graph_mutex);
    ThreadGraphNode *tn = &dm->threads[tid];
    TrackedResource *res = &dm->resources[res_idx];

    tn->waiting_res = -1;
    tn->held_res[res_idx] = true;
    tn->block_reason = BLOCK_NONE;
    tn->block_buf_idx = -1;
    tn->wait_start_ns = 0;
    tn->long_block_logged = false;

    res->owner_tid = tid;
    res->acquire_count++;
    pthread_mutex_unlock(&dm->graph_mutex);
}

void deadlock_cancel_request(DeadlockMonitor *dm, int tid) {
    if (dm == NULL || tid < 0 || tid >= MAX_THREADS) {
        return;
    }

    pthread_mutex_lock(&dm->graph_mutex);
    ThreadGraphNode *tn = &dm->threads[tid];
    tn->waiting_res = -1;
    tn->block_reason = BLOCK_NONE;
    tn->block_buf_idx = -1;
    tn->wait_start_ns = 0;
    tn->long_block_logged = false;
    pthread_mutex_unlock(&dm->graph_mutex);
}

void deadlock_release_lock(DeadlockMonitor *dm, int tid, int res_idx) {
    if (dm == NULL || tid < 0 || tid >= MAX_THREADS ||
        res_idx < 0 || res_idx >= MAX_BUFFERS) {
        return;
    }

    pthread_mutex_lock(&dm->graph_mutex);
    dm->threads[tid].held_res[res_idx] = false;
    if (dm->resources[res_idx].owner_tid == tid) {
        dm->resources[res_idx].owner_tid = -1;
    }
    pthread_mutex_unlock(&dm->graph_mutex);
}

void deadlock_mark_buffer_wait(DeadlockMonitor *dm, int tid, int buf_idx,
                               BlockReason reason) {
    if (dm == NULL || tid < 0 || tid >= MAX_THREADS) {
        return;
    }

    pthread_mutex_lock(&dm->graph_mutex);
    ThreadGraphNode *tn = &dm->threads[tid];
    tn->block_reason = reason;
    tn->block_buf_idx = buf_idx;
    tn->wait_start_ns = utils_now_ns();
    tn->long_block_logged = false;
    pthread_mutex_unlock(&dm->graph_mutex);
}

void deadlock_clear_buffer_wait(DeadlockMonitor *dm, int tid) {
    if (dm == NULL || tid < 0 || tid >= MAX_THREADS) {
        return;
    }

    pthread_mutex_lock(&dm->graph_mutex);
    ThreadGraphNode *tn = &dm->threads[tid];
    tn->block_reason = BLOCK_NONE;
    tn->block_buf_idx = -1;
    tn->wait_start_ns = 0;
    tn->long_block_logged = false;
    pthread_mutex_unlock(&dm->graph_mutex);
}

bool deadlock_consume_victim(DeadlockMonitor *dm, int tid) {
    if (dm == NULL || tid < 0 || tid >= MAX_THREADS) {
        return false;
    }
    return atomic_exchange_explicit(&dm->victim_flags[tid], false, memory_order_acq_rel);
}

void deadlock_get_stats(DeadlockMonitor *dm, DeadlockStats *out_stats) {
    if (dm == NULL || out_stats == NULL) {
        return;
    }

    memset(out_stats, 0, sizeof(*out_stats));
    pthread_mutex_lock(&dm->graph_mutex);

    out_stats->deadlock_count = dm->deadlock_count;
    out_stats->recovery_count = dm->recovery_count;
    out_stats->check_count = dm->check_count;

    for (int r = 0; r < dm->resource_count; r++) {
        out_stats->resource_contention[r] = dm->resources[r].contention_count;
        out_stats->resource_acquires[r] = dm->resources[r].acquire_count;
        out_stats->total_contention += dm->resources[r].contention_count;
    }

    for (int t = 0; t < dm->thread_count; t++) {
        out_stats->total_blocked_events += dm->threads[t].blocked_events;
    }

    pthread_mutex_unlock(&dm->graph_mutex);
}
