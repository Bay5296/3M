#ifndef OS_SIM_BUFFER_H
#define OS_SIM_BUFFER_H

#include "config.h"
#include "deadlock.h"

#include <pthread.h>
#include <semaphore.h>
#include <stdatomic.h>
#include <stdbool.h>
#include <stdint.h>

typedef enum {
    LOCK_ACQUIRED = 0,
    LOCK_VICTIM_ABORT,
    LOCK_SHUTDOWN
} LockStatus;

// Kurban seçildiğinde veya kapanışta bloke thread'i uyandırabilmek için condvar tabanlı kilit
typedef struct {
    pthread_mutex_t internal_mutex;
    pthread_cond_t cond;
    bool locked;
    int owner_tid;
} InterruptibleLock;

typedef struct {
    char name[MAX_NAME_LEN];
    int index;
    int *items;
    int capacity;
    int head;
    int tail;
    int count;

    InterruptibleLock lock;
    sem_t empty_slots;
    sem_t full_slots;

    atomic_uint_fast64_t total_produced;
    atomic_uint_fast64_t total_consumed;
} BoundedBuffer;

int buffer_init(BoundedBuffer *buf, int index, const char *name, int capacity,
                DeadlockMonitor *dm);
void buffer_destroy(BoundedBuffer *buf);
void buffer_wakeup_all(BoundedBuffer *buf, int max_waiters);

int buffer_push(BoundedBuffer *buf, DeadlockMonitor *dm, int tid,
                const char *tid_name, int item, const atomic_bool *stop_flag,
                uint64_t *wait_ns_out);

int buffer_pop(BoundedBuffer *buf, DeadlockMonitor *dm, int tid,
               const char *tid_name, int *item_out, const atomic_bool *stop_flag,
               uint64_t *wait_ns_out);

int buffer_transfer_deadlock(BoundedBuffer *src, BoundedBuffer *dst,
                             DeadlockMonitor *dm, int tid, const char *tid_name,
                             int process_ms, const atomic_bool *stop_flag,
                             uint64_t *wait_ns_out, int *item_out);

#endif
