#include "buffer.h"
#include "common/utils.h"
#include "logger.h"

#include <errno.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

static int interruptible_lock_init(InterruptibleLock *lk) {
    if (pthread_mutex_init(&lk->internal_mutex, NULL) != 0) {
        return -1;
    }
    if (pthread_cond_init(&lk->cond, NULL) != 0) {
        pthread_mutex_destroy(&lk->internal_mutex);
        return -1;
    }
    lk->locked = false;
    lk->owner_tid = -1;
    return 0;
}

static void interruptible_lock_destroy(InterruptibleLock *lk) {
    pthread_cond_destroy(&lk->cond);
    pthread_mutex_destroy(&lk->internal_mutex);
}

// Lost wakeup olmaması için broadcast işlemini internal_mutex altında yap
static void interruptible_lock_wakeup(void *ctx) {
    InterruptibleLock *lk = (InterruptibleLock *)ctx;
    if (lk == NULL) {
        return;
    }
    pthread_mutex_lock(&lk->internal_mutex);
    pthread_cond_broadcast(&lk->cond);
    pthread_mutex_unlock(&lk->internal_mutex);
}

static LockStatus interruptible_lock_acquire(InterruptibleLock *lk,
                                             DeadlockMonitor *dm, int tid,
                                             int res_idx, const char *res_name,
                                             const char *tid_name,
                                             const atomic_bool *stop_flag,
                                             uint64_t *wait_ns_out) {
    uint64_t t0 = utils_now_ns();
    deadlock_request_lock(dm, tid, res_idx);

    pthread_mutex_lock(&lk->internal_mutex);
    while (lk->locked) {
        if (stop_flag != NULL && atomic_load_explicit(stop_flag, memory_order_acquire)) {
            pthread_mutex_unlock(&lk->internal_mutex);
            deadlock_cancel_request(dm, tid);
            if (wait_ns_out != NULL) {
                *wait_ns_out += (utils_now_ns() - t0);
            }
            return LOCK_SHUTDOWN;
        }
        if (deadlock_consume_victim(dm, tid)) {
            pthread_mutex_unlock(&lk->internal_mutex);
            deadlock_cancel_request(dm, tid);
            if (wait_ns_out != NULL) {
                *wait_ns_out += (utils_now_ns() - t0);
            }
            return LOCK_VICTIM_ABORT;
        }
        pthread_cond_wait(&lk->cond, &lk->internal_mutex);
    }

    if (stop_flag != NULL && atomic_load_explicit(stop_flag, memory_order_acquire)) {
        pthread_mutex_unlock(&lk->internal_mutex);
        deadlock_cancel_request(dm, tid);
        if (wait_ns_out != NULL) {
            *wait_ns_out += (utils_now_ns() - t0);
        }
        return LOCK_SHUTDOWN;
    }
    if (deadlock_consume_victim(dm, tid)) {
        pthread_mutex_unlock(&lk->internal_mutex);
        deadlock_cancel_request(dm, tid);
        if (wait_ns_out != NULL) {
            *wait_ns_out += (utils_now_ns() - t0);
        }
        return LOCK_VICTIM_ABORT;
    }

    lk->locked = true;
    lk->owner_tid = tid;
    pthread_mutex_unlock(&lk->internal_mutex);

    deadlock_acquire_lock(dm, tid, res_idx);
    if (wait_ns_out != NULL) {
        *wait_ns_out += (utils_now_ns() - t0);
    }

    logger_log(LOG_LOCK, "İş parçacığı %s, %s kilidini aldı", tid_name, res_name);
    return LOCK_ACQUIRED;
}

static void interruptible_lock_release(InterruptibleLock *lk, DeadlockMonitor *dm,
                                       int tid, int res_idx, const char *res_name,
                                       const char *tid_name) {
    // Kilidi bırakmadan önce WFG'den sahipliği düşür
    deadlock_release_lock(dm, tid, res_idx);

    pthread_mutex_lock(&lk->internal_mutex);
    lk->locked = false;
    lk->owner_tid = -1;
    pthread_cond_broadcast(&lk->cond);
    pthread_mutex_unlock(&lk->internal_mutex);

    logger_log(LOG_LOCK, "İş parçacığı %s, %s kilidini bıraktı", tid_name, res_name);
}

static int sem_wait_safe(sem_t *sem, const atomic_bool *stop_flag) {
    while (sem_wait(sem) == -1) {
        if (errno == EINTR) {
            if (stop_flag != NULL &&
                atomic_load_explicit(stop_flag, memory_order_acquire)) {
                return -1;
            }
            continue;
        }
        return -1;
    }
    if (stop_flag != NULL && atomic_load_explicit(stop_flag, memory_order_acquire)) {
        return -1;
    }
    return 0;
}

int buffer_init(BoundedBuffer *buf, int index, const char *name, int capacity,
                DeadlockMonitor *dm) {
    if (buf == NULL || name == NULL || capacity <= 0) {
        return -1;
    }

    memset(buf, 0, sizeof(*buf));
    snprintf(buf->name, sizeof(buf->name), "%s", name);
    buf->index = index;
    buf->capacity = capacity;

    buf->items = calloc((size_t)capacity, sizeof(int));
    if (buf->items == NULL) {
        return -1;
    }

    if (interruptible_lock_init(&buf->lock) != 0) {
        free(buf->items);
        buf->items = NULL;
        return -1;
    }

    if (sem_init(&buf->empty_slots, 0, (unsigned int)capacity) != 0) {
        interruptible_lock_destroy(&buf->lock);
        free(buf->items);
        buf->items = NULL;
        return -1;
    }

    if (sem_init(&buf->full_slots, 0, 0) != 0) {
        sem_destroy(&buf->empty_slots);
        interruptible_lock_destroy(&buf->lock);
        free(buf->items);
        buf->items = NULL;
        return -1;
    }

    atomic_init(&buf->total_produced, 0);
    atomic_init(&buf->total_consumed, 0);

    if (dm != NULL) {
        deadlock_register_resource(dm, index, buf->name,
                                   interruptible_lock_wakeup, &buf->lock);
    }

    return 0;
}

void buffer_destroy(BoundedBuffer *buf) {
    if (buf == NULL) {
        return;
    }
    sem_destroy(&buf->full_slots);
    sem_destroy(&buf->empty_slots);
    interruptible_lock_destroy(&buf->lock);
    free(buf->items);
    buf->items = NULL;
}

void buffer_wakeup_all(BoundedBuffer *buf, int max_waiters) {
    if (buf == NULL) {
        return;
    }
    int n = (max_waiters > 0) ? max_waiters : MAX_THREADS;
    for (int i = 0; i < n; i++) {
        sem_post(&buf->empty_slots);
        sem_post(&buf->full_slots);
    }
    interruptible_lock_wakeup(&buf->lock);
}

int buffer_push(BoundedBuffer *buf, DeadlockMonitor *dm, int tid,
                const char *tid_name, int item, const atomic_bool *stop_flag,
                uint64_t *wait_ns_out) {
    if (buf == NULL) {
        return -1;
    }

    // Önce semaforla boş yuva bekle, sonra tampon kilidini al (deadlock riskini önler)
    uint64_t sem_start = utils_now_ns();
    deadlock_mark_buffer_wait(dm, tid, buf->index, BLOCK_BUFFER_FULL);
    if (sem_wait_safe(&buf->empty_slots, stop_flag) != 0) {
        deadlock_clear_buffer_wait(dm, tid);
        if (wait_ns_out != NULL) {
            *wait_ns_out += (utils_now_ns() - sem_start);
        }
        return -1;
    }
    deadlock_clear_buffer_wait(dm, tid);
    if (wait_ns_out != NULL) {
        *wait_ns_out += (utils_now_ns() - sem_start);
    }

    LockStatus st = interruptible_lock_acquire(&buf->lock, dm, tid, buf->index,
                                               buf->name, tid_name, stop_flag,
                                               wait_ns_out);
    if (st != LOCK_ACQUIRED) {
        sem_post(&buf->empty_slots);
        return -1;
    }

    buf->items[buf->tail] = item;
    buf->tail = (buf->tail + 1) % buf->capacity;
    buf->count++;
    int cur_count = buf->count;
    atomic_fetch_add_explicit(&buf->total_produced, 1, memory_order_relaxed);

    // Üretim logu kritik bölge içinde yazılsın diye kilidi bırakmadan önce logla
    logger_log(LOG_PROD,
               "İş parçacığı %s, %s tamponuna öğe #%d ekledi (doluluk: %d/%d)",
               tid_name, buf->name, item, cur_count, buf->capacity);

    interruptible_lock_release(&buf->lock, dm, tid, buf->index, buf->name, tid_name);
    sem_post(&buf->full_slots);
    return 0;
}

int buffer_pop(BoundedBuffer *buf, DeadlockMonitor *dm, int tid,
               const char *tid_name, int *item_out, const atomic_bool *stop_flag,
               uint64_t *wait_ns_out) {
    if (buf == NULL || item_out == NULL) {
        return -1;
    }

    uint64_t sem_start = utils_now_ns();
    deadlock_mark_buffer_wait(dm, tid, buf->index, BLOCK_BUFFER_EMPTY);
    if (sem_wait_safe(&buf->full_slots, stop_flag) != 0) {
        deadlock_clear_buffer_wait(dm, tid);
        if (wait_ns_out != NULL) {
            *wait_ns_out += (utils_now_ns() - sem_start);
        }
        return -1;
    }
    deadlock_clear_buffer_wait(dm, tid);
    if (wait_ns_out != NULL) {
        *wait_ns_out += (utils_now_ns() - sem_start);
    }

    LockStatus st = interruptible_lock_acquire(&buf->lock, dm, tid, buf->index,
                                               buf->name, tid_name, stop_flag,
                                               wait_ns_out);
    if (st != LOCK_ACQUIRED) {
        sem_post(&buf->full_slots);
        return -1;
    }

    int item = buf->items[buf->head];
    buf->items[buf->head] = 0;
    buf->head = (buf->head + 1) % buf->capacity;
    buf->count--;
    int cur_count = buf->count;
    atomic_fetch_add_explicit(&buf->total_consumed, 1, memory_order_relaxed);

    *item_out = item;
    logger_log(LOG_CONS,
               "İş parçacığı %s, %s tamponundan öğe #%d tüketti (doluluk: %d/%d)",
               tid_name, buf->name, item, cur_count, buf->capacity);

    interruptible_lock_release(&buf->lock, dm, tid, buf->index, buf->name, tid_name);
    sem_post(&buf->empty_slots);
    return 0;
}

int buffer_transfer_deadlock(BoundedBuffer *src, BoundedBuffer *dst,
                             DeadlockMonitor *dm, int tid, const char *tid_name,
                             int process_ms, const atomic_bool *stop_flag,
                             uint64_t *wait_ns_out, int *item_out) {
    if (src == NULL || dst == NULL || item_out == NULL) {
        return -1;
    }

    uint64_t sem_start = utils_now_ns();
    deadlock_mark_buffer_wait(dm, tid, src->index, BLOCK_BUFFER_EMPTY);
    if (sem_wait_safe(&src->full_slots, stop_flag) != 0) {
        deadlock_clear_buffer_wait(dm, tid);
        if (wait_ns_out != NULL) {
            *wait_ns_out += (utils_now_ns() - sem_start);
        }
        return -1;
    }
    deadlock_clear_buffer_wait(dm, tid);
    if (wait_ns_out != NULL) {
        *wait_ns_out += (utils_now_ns() - sem_start);
    }

    LockStatus st1 = interruptible_lock_acquire(&src->lock, dm, tid, src->index,
                                                src->name, tid_name, stop_flag,
                                                wait_ns_out);
    if (st1 != LOCK_ACQUIRED) {
        sem_post(&src->full_slots);
        if (st1 == LOCK_VICTIM_ABORT) {
            utils_sleep_ms_interruptible(5 + (tid * 3) % 10, stop_flag);
            return 1;
        }
        return -1;
    }

    // İlk kilidi tutarken bekle ki zıt yönlü düğümlerle çakışma oluşsun
    utils_sleep_ms_interruptible(process_ms, stop_flag);
    if (stop_flag != NULL && atomic_load_explicit(stop_flag, memory_order_acquire)) {
        interruptible_lock_release(&src->lock, dm, tid, src->index, src->name, tid_name);
        sem_post(&src->full_slots);
        return -1;
    }

    // İlk kilidi bırakmadan hedef tampon kilidini iste (AB / BA deadlock oluşturur)
    LockStatus st2 = interruptible_lock_acquire(&dst->lock, dm, tid, dst->index,
                                                dst->name, tid_name, stop_flag,
                                                wait_ns_out);
    if (st2 != LOCK_ACQUIRED) {
        // Kurban seçildiyse tutulan ilk kilidi ve semafor hakkını geri bırak
        interruptible_lock_release(&src->lock, dm, tid, src->index, src->name, tid_name);
        sem_post(&src->full_slots);

        if (st2 == LOCK_VICTIM_ABORT) {
            logger_log(LOG_DEADLOCK,
                       "Kurban %s geri çekildi: %s kilidini serbest bıraktı, yeniden deneyecek",
                       tid_name, src->name);
            utils_sleep_ms_interruptible(8 + (tid * 5) % 15, stop_flag);
            return 1;
        }
        return -1;
    }

    if (sem_trywait(&dst->empty_slots) != 0) {
        interruptible_lock_release(&dst->lock, dm, tid, dst->index, dst->name, tid_name);
        interruptible_lock_release(&src->lock, dm, tid, src->index, src->name, tid_name);
        sem_post(&src->full_slots);
        utils_sleep_ms_interruptible(3, stop_flag);
        return 1;
    }

    int item = src->items[src->head];
    src->items[src->head] = 0;
    src->head = (src->head + 1) % src->capacity;
    src->count--;
    int src_count = src->count;
    atomic_fetch_add_explicit(&src->total_consumed, 1, memory_order_relaxed);

    dst->items[dst->tail] = item;
    dst->tail = (dst->tail + 1) % dst->capacity;
    dst->count++;
    int dst_count = dst->count;
    atomic_fetch_add_explicit(&dst->total_produced, 1, memory_order_relaxed);

    *item_out = item;
    logger_log(LOG_CONS,
               "İş parçacığı %s, %s tamponundan öğe #%d tüketti (doluluk: %d/%d)",
               tid_name, src->name, item, src_count, src->capacity);
    logger_log(LOG_PROD,
               "İş parçacığı %s, %s tamponuna öğe #%d ekledi (doluluk: %d/%d)",
               tid_name, dst->name, item, dst_count, dst->capacity);

    interruptible_lock_release(&dst->lock, dm, tid, dst->index, dst->name, tid_name);
    interruptible_lock_release(&src->lock, dm, tid, src->index, src->name, tid_name);

    sem_post(&src->empty_slots);
    sem_post(&dst->full_slots);
    return 0;
}
