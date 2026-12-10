#ifndef OS_SIM_CONFIG_H
#define OS_SIM_CONFIG_H

#include <stdbool.h>

#define MAX_BUFFERS 32
#define MAX_THREADS 128
#define MAX_NAME_LEN 32
#define DEFAULT_INTERVAL_MS 10
#define MIN_THREAD_COUNT 3

typedef enum {
    THREAD_PRODUCER = 0,
    THREAD_CONSUMER,
    THREAD_PIPELINE
} ThreadRole;

typedef struct {
    char name[MAX_NAME_LEN];
    int capacity;
} BufferConfig;

typedef struct {
    char id[MAX_NAME_LEN];
    ThreadRole role;
    int input_buf_idx;
    int output_buf_idx;
    int interval_ms;
    bool has_timing;
} ThreadConfig;

typedef struct {
    BufferConfig buffers[MAX_BUFFERS];
    int buffer_count;
    ThreadConfig threads[MAX_THREADS];
    int thread_count;
    int duration_sec;
    bool deadlock_mode;
} SimConfig;

int config_load(const char *filepath, SimConfig *cfg);
void config_print_summary(const SimConfig *cfg);

#endif
