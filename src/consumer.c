#include "consumer.h"
#include "common/utils.h"
#include "logger.h"

#include <string.h>

#define BLOCK_MEASURE_THRESHOLD_NS 5000000ULL

void *consumer_thread_func(void *arg) {
    WorkerArgs *w = (WorkerArgs *)arg;
    const ThreadConfig *tcfg = w->cfg;
    BoundedBuffer *src = &w->buffers[tcfg->input_buf_idx];
    BoundedBuffer *dst = (tcfg->role == THREAD_PIPELINE && tcfg->output_buf_idx >= 0)
                             ? &w->buffers[tcfg->output_buf_idx]
                             : NULL;
    WorkerStats *st = w->stats;

    memset(st, 0, sizeof(*st));

    if (dst != NULL) {
        logger_log(LOG_INFO,
                   "Ara düğüm tüketici %s başlatıldı (%s -> %s, süre: %d ms, mod: %s)",
                   tcfg->id, src->name, dst->name, tcfg->interval_ms,
                   w->deadlock_mode ? "KİLİT-TEST" : "NORMAL");
    } else {
        logger_log(LOG_INFO, "Tüketici %s başlatıldı (kaynak: %s, süre: %d ms)",
                   tcfg->id, src->name, tcfg->interval_ms);
    }

    while (!atomic_load_explicit(w->stop_flag, memory_order_acquire)) {
        if (dst != NULL && w->deadlock_mode) {
            // Kilitlenme test modu: iki kilidi birden tutmaya çalış
            uint64_t wait_ns = 0;
            int item = 0;
            st->wait_attempts++;
            int rc = buffer_transfer_deadlock(src, dst, w->deadlock_mon, w->tid,
                                              tcfg->id, tcfg->interval_ms,
                                              w->stop_flag, &wait_ns, &item);
            st->total_wait_ns += wait_ns;
            if (wait_ns >= BLOCK_MEASURE_THRESHOLD_NS) {
                st->total_block_ns += wait_ns;
            }
            if (wait_ns > st->max_wait_ns) {
                st->max_wait_ns = wait_ns;
            }

            if (rc < 0) {
                break;
            }
            if (rc > 0) {
                st->abort_retries++;
                continue;
            }

            st->consumed_count++;
            st->produced_count++;
            st->operation_count++;
            continue;
        }

        uint64_t wait_in_ns = 0;
        int item = 0;
        st->wait_attempts++;
        if (buffer_pop(src, w->deadlock_mon, w->tid, tcfg->id, &item,
                       w->stop_flag, &wait_in_ns) != 0) {
            st->total_wait_ns += wait_in_ns;
            if (wait_in_ns >= BLOCK_MEASURE_THRESHOLD_NS) {
                st->total_block_ns += wait_in_ns;
            }
            if (wait_in_ns > st->max_wait_ns) {
                st->max_wait_ns = wait_in_ns;
            }
            break;
        }

        st->consumed_count++;
        st->total_wait_ns += wait_in_ns;
        if (wait_in_ns >= BLOCK_MEASURE_THRESHOLD_NS) {
            st->total_block_ns += wait_in_ns;
        }
        if (wait_in_ns > st->max_wait_ns) {
            st->max_wait_ns = wait_in_ns;
        }

        utils_sleep_ms_interruptible(tcfg->interval_ms, w->stop_flag);
        if (atomic_load_explicit(w->stop_flag, memory_order_acquire)) {
            break;
        }

        if (dst != NULL) {
            uint64_t wait_out_ns = 0;
            st->wait_attempts++;
            if (buffer_push(dst, w->deadlock_mon, w->tid, tcfg->id, item,
                            w->stop_flag, &wait_out_ns) != 0) {
                st->total_wait_ns += wait_out_ns;
                if (wait_out_ns >= BLOCK_MEASURE_THRESHOLD_NS) {
                    st->total_block_ns += wait_out_ns;
                }
                if (wait_out_ns > st->max_wait_ns) {
                    st->max_wait_ns = wait_out_ns;
                }
                break;
            }
            st->produced_count++;
            st->total_wait_ns += wait_out_ns;
            if (wait_out_ns >= BLOCK_MEASURE_THRESHOLD_NS) {
                st->total_block_ns += wait_out_ns;
            }
            if (wait_out_ns > st->max_wait_ns) {
                st->max_wait_ns = wait_out_ns;
            }
        }

        st->operation_count++;
    }

    logger_log(LOG_INFO,
               "Tüketici %s temiz biçimde sonlandı (tüketilen: %llu, üretilen: %llu)",
               tcfg->id, (unsigned long long)st->consumed_count,
               (unsigned long long)st->produced_count);
    return NULL;
}
