#include "common/utils.h"

#include <ctype.h>
#include <errno.h>
#include <stdio.h>
#include <string.h>
#include <sys/resource.h>
#include <sys/stat.h>
#include <time.h>

uint64_t utils_now_ns(void) {
    struct timespec ts;
    if (clock_gettime(CLOCK_MONOTONIC, &ts) != 0) {
        return 0;
    }
    return (uint64_t)ts.tv_sec * 1000000000ULL + (uint64_t)ts.tv_nsec;
}

double utils_elapsed_sec(uint64_t start_ns, uint64_t end_ns) {
    if (end_ns <= start_ns) {
        return 0.0;
    }
    return (double)(end_ns - start_ns) / 1e9;
}

double utils_ns_to_ms(uint64_t ns) {
    return (double)ns / 1e6;
}

void utils_sleep_ms(int ms) {
    if (ms <= 0) {
        return;
    }

    struct timespec req;
    req.tv_sec = ms / 1000;
    req.tv_nsec = (long)(ms % 1000) * 1000000L;

    // Sinyal gelirse kalan süreden devam et
    while (nanosleep(&req, &req) == -1 && errno == EINTR) {
    }
}

void utils_sleep_ms_interruptible(int ms, const atomic_bool *stop_flag) {
    if (ms <= 0) {
        return;
    }

    // Süre bitiminde takılmamak için 5 ms'lik dilimlerle uyu
    const int slice_ms = 5;
    int remaining = ms;

    while (remaining > 0) {
        if (stop_flag != NULL && atomic_load_explicit(stop_flag, memory_order_acquire)) {
            return;
        }
        int step = (remaining > slice_ms) ? slice_ms : remaining;
        utils_sleep_ms(step);
        remaining -= step;
    }
}

CpuTimeSnapshot utils_get_cpu_time(void) {
    CpuTimeSnapshot snap = {0.0, 0.0};
    struct rusage ru;

    if (getrusage(RUSAGE_SELF, &ru) == 0) {
        snap.user_sec = (double)ru.ru_utime.tv_sec + (double)ru.ru_utime.tv_usec / 1e6;
        snap.sys_sec  = (double)ru.ru_stime.tv_sec + (double)ru.ru_stime.tv_usec / 1e6;
    }
    return snap;
}

void utils_strip_comment(char *str) {
    if (str == NULL) {
        return;
    }
    char *comment = strstr(str, "//");
    if (comment != NULL) {
        *comment = '\0';
    }
}

char *utils_trim(char *str) {
    if (str == NULL) {
        return NULL;
    }

    while (*str != '\0' && isspace((unsigned char)*str)) {
        str++;
    }

    size_t len = strlen(str);
    while (len > 0 && isspace((unsigned char)str[len - 1])) {
        str[len - 1] = '\0';
        len--;
    }

    return str;
}

int utils_ensure_dir(const char *path) {
    if (path == NULL || path[0] == '\0') {
        return -1;
    }
    if (mkdir(path, 0755) == 0 || errno == EEXIST) {
        return 0;
    }
    return -1;
}

int utils_ensure_parent_dir(const char *filepath) {
    if (filepath == NULL) {
        return -1;
    }

    char tmp[512];
    size_t len = strlen(filepath);
    if (len == 0 || len >= sizeof(tmp)) {
        return -1;
    }
    memcpy(tmp, filepath, len + 1);

    for (size_t i = 1; i < len; i++) {
        if (tmp[i] == '/') {
            tmp[i] = '\0';
            if (utils_ensure_dir(tmp) != 0) {
                return -1;
            }
            tmp[i] = '/';
        }
    }
    return 0;
}
