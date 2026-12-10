#ifndef OS_SIM_DEADLOCK_H
#define OS_SIM_DEADLOCK_H

#include "config.h"

#include <pthread.h>
#include <stdatomic.h>
#include <stdbool.h>
#include <stdint.h>

typedef enum {
    BLOCK_NONE = 0,
    BLOCK_LOCK,
    BLOCK_BUFFER_FULL,
    BLOCK_BUFFER_EMPTY
} BlockReason;

typedef void (*ResourceWakeupFn)(void *ctx);

typedef struct {
    char name[MAX_NAME_LEN];
    int owner_tid;
    uint64_t acquire_count;
    uint64_t contention_count;
    ResourceWakeupFn wakeup_fn;
    void *wakeup_ctx;
} TrackedResource;

typedef struct {
    char id[MAX_NAME_LEN];
    bool registered;
    int waiting_res;
    bool held_res[MAX_BUFFERS];
    BlockReason block_reason;
    int block_buf_idx;
    uint64_t wait_start_ns;
    bool long_block_logged;
    uint64_t blocked_events;
} ThreadGraphNode;

typedef struct {
    uint64_t deadlock_count;
    uint64_t recovery_count;
    uint64_t check_count;
    uint64_t total_contention;
    uint64_t resource_contention[MAX_BUFFERS];
    uint64_t resource_acquires[MAX_BUFFERS];
    uint64_t total_blocked_events;
} DeadlockStats;

typedef struct {
    pthread_mutex_t graph_mutex;
    TrackedResource resources[MAX_BUFFERS];
    int resource_count;
    ThreadGraphNode threads[MAX_THREADS];
    int thread_count;
    atomic_bool victim_flags[MAX_THREADS];

    uint64_t deadlock_count;
    uint64_t recovery_count;
    uint64_t check_count;

    pthread_t monitor_thread;
    bool monitor_started;
    atomic_bool monitor_stop;
    const atomic_bool *sim_stop_flag;
} DeadlockMonitor;

int deadlock_init(DeadlockMonitor *dm, const atomic_bool *sim_stop_flag);
void deadlock_register_resource(DeadlockMonitor *dm, int res_idx, const char *name,
                                ResourceWakeupFn wakeup_fn, void *wakeup_ctx);
void deadlock_register_thread(DeadlockMonitor *dm, int tid, const char *id);
int deadlock_start(DeadlockMonitor *dm);
void deadlock_stop(DeadlockMonitor *dm);
void deadlock_destroy(DeadlockMonitor *dm);

void deadlock_request_lock(DeadlockMonitor *dm, int tid, int res_idx);
void deadlock_acquire_lock(DeadlockMonitor *dm, int tid, int res_idx);
void deadlock_cancel_request(DeadlockMonitor *dm, int tid);
void deadlock_release_lock(DeadlockMonitor *dm, int tid, int res_idx);

void deadlock_mark_buffer_wait(DeadlockMonitor *dm, int tid, int buf_idx,
                               BlockReason reason);
void deadlock_clear_buffer_wait(DeadlockMonitor *dm, int tid);
bool deadlock_consume_victim(DeadlockMonitor *dm, int tid);
void deadlock_get_stats(DeadlockMonitor *dm, DeadlockStats *out_stats);

#endif
