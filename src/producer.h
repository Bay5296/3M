#ifndef OS_SIM_PRODUCER_H
#define OS_SIM_PRODUCER_H

#include "buffer.h"
#include "config.h"
#include "deadlock.h"

#include <stdatomic.h>
#include <stdbool.h>
#include <stdint.h>

// Her thread kendi istatistiğini yazar; main join sonrası okuduğu için kilit gerekmez
typedef struct {
    uint64_t produced_count;
    uint64_t consumed_count;
    uint64_t operation_count;
    uint64_t wait_attempts;
    uint64_t total_wait_ns;
    uint64_t total_block_ns;
    uint64_t max_wait_ns;
    uint64_t abort_retries;
} WorkerStats;

typedef struct {
    int tid;
    const ThreadConfig *cfg;
    BoundedBuffer *buffers;
    int buffer_count;
    DeadlockMonitor *deadlock_mon;
    const atomic_bool *stop_flag;
    bool deadlock_mode;
    WorkerStats *stats;
} WorkerArgs;

void *producer_thread_func(void *arg);

#endif
