#ifndef OS_SIM_UTILS_H
#define OS_SIM_UTILS_H

#include <stdatomic.h>
#include <stdbool.h>
#include <stdint.h>

typedef struct {
    double user_sec;
    double sys_sec;
} CpuTimeSnapshot;

uint64_t utils_now_ns(void);
double utils_elapsed_sec(uint64_t start_ns, uint64_t end_ns);
double utils_ns_to_ms(uint64_t ns);
void utils_sleep_ms(int ms);
void utils_sleep_ms_interruptible(int ms, const atomic_bool *stop_flag);
CpuTimeSnapshot utils_get_cpu_time(void);
void utils_strip_comment(char *str);
char *utils_trim(char *str);
int utils_ensure_dir(const char *path);
int utils_ensure_parent_dir(const char *filepath);

#endif
