#include "producer.h"
#include "common/utils.h"
#include "logger.h"

#include <string.h>

#define BLOCK_MEASURE_THRESHOLD_NS 5000000ULL

void *producer_thread_func(void *arg) {
    WorkerArgs *w = (WorkerArgs *)arg;
    const ThreadConfig *tcfg = w->cfg;
    BoundedBuffer *dst = &w->buffers[tcfg->output_buf_idx];
    WorkerStats *st = w->stats;

    memset(st, 0, sizeof(*st));

    int seq = 1;
    const int id_base = (w->tid + 1) * 100000;

    logger_log(LOG_INFO, "Üretici %s başlatıldı (hedef: %s, aralık: %d ms)",
               tcfg->id, dst->name, tcfg->interval_ms);

    while (!atomic_load_explicit(w->stop_flag, memory_order_acquire)) {
        utils_sleep_ms_interruptible(tcfg->interval_ms, w->stop_flag);
        if (atomic_load_explicit(w->stop_flag, memory_order_acquire)) {
            break;
        }

        int item = id_base + seq;
        uint64_t wait_ns = 0;
        st->wait_attempts++;

        if (buffer_push(dst, w->deadlock_mon, w->tid, tcfg->id, item,
                        w->stop_flag, &wait_ns) != 0) {
            st->total_wait_ns += wait_ns;
            if (wait_ns >= BLOCK_MEASURE_THRESHOLD_NS) {
                st->total_block_ns += wait_ns;
            }
            if (wait_ns > st->max_wait_ns) {
                st->max_wait_ns = wait_ns;
            }
            break;
        }

        seq++;
        st->produced_count++;
        st->operation_count++;
        st->total_wait_ns += wait_ns;
        if (wait_ns >= BLOCK_MEASURE_THRESHOLD_NS) {
            st->total_block_ns += wait_ns;
        }
        if (wait_ns > st->max_wait_ns) {
            st->max_wait_ns = wait_ns;
        }
    }

    logger_log(LOG_INFO, "Üretici %s temiz biçimde sonlandı (üretilen: %llu)",
               tcfg->id, (unsigned long long)st->produced_count);
    return NULL;
}
