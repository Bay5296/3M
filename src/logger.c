#include "logger.h"
#include "common/utils.h"

#include <pthread.h>
#include <stdarg.h>
#include <stdio.h>
#include <string.h>

#define LOGGER_FILE_BUF_SIZE 65536

static pthread_mutex_t g_log_mutex = PTHREAD_MUTEX_INITIALIZER;
static FILE *g_log_fp = NULL;
static char g_file_io_buf[LOGGER_FILE_BUF_SIZE];
static LogTermMode g_term_mode = LOG_MODE_NORMAL;
static uint64_t g_start_ns = 0;
static bool g_initialized = false;

static const char *level_to_tag(LogLevel level) {
    switch (level) {
        case LOG_INFO:     return "INFO";
        case LOG_PROD:     return "PROD";
        case LOG_CONS:     return "CONS";
        case LOG_LOCK:     return "LOCK";
        case LOG_WARN:     return "WARN";
        case LOG_DEADLOCK: return "DEADLOCK";
        case LOG_ERROR:    return "ERROR";
        case LOG_STATS:    return "STATS";
        default:           return "LOG";
    }
}

static bool should_print_to_terminal(LogLevel level, LogTermMode mode) {
    if (level == LOG_DEADLOCK || level == LOG_ERROR || level == LOG_STATS) {
        return true;
    }
    if (mode == LOG_MODE_QUIET) {
        return false;
    }
    if (mode == LOG_MODE_NORMAL) {
        return (level == LOG_INFO || level == LOG_WARN);
    }
    return true;
}

int logger_init(const char *log_filepath, LogTermMode term_mode) {
    pthread_mutex_lock(&g_log_mutex);

    g_term_mode = term_mode;
    g_start_ns = utils_now_ns();

    if (g_log_fp != NULL) {
        fflush(g_log_fp);
        fclose(g_log_fp);
        g_log_fp = NULL;
    }

    if (log_filepath != NULL && log_filepath[0] != '\0') {
        utils_ensure_parent_dir(log_filepath);
        g_log_fp = fopen(log_filepath, "w");
        if (g_log_fp == NULL) {
            g_initialized = true;
            pthread_mutex_unlock(&g_log_mutex);
            return -1;
        }
        // Yüksek yükte I/O darboğazını önlemek için 64 KB tam tamponlama kullan
        setvbuf(g_log_fp, g_file_io_buf, _IOFBF, sizeof(g_file_io_buf));
    }

    g_initialized = true;
    pthread_mutex_unlock(&g_log_mutex);
    return 0;
}

void logger_log(LogLevel level, const char *fmt, ...) {
    if (fmt == NULL) {
        return;
    }

    char msg_buf[1024];
    va_list args;
    va_start(args, fmt);
    vsnprintf(msg_buf, sizeof(msg_buf), fmt, args);
    va_end(args);

    pthread_mutex_lock(&g_log_mutex);

    uint64_t now_ns = utils_now_ns();
    double elapsed = g_initialized ? utils_elapsed_sec(g_start_ns, now_ns) : 0.0;
    const char *tag = level_to_tag(level);

    if (g_log_fp != NULL) {
        fprintf(g_log_fp, "[+%09.6fs] [%-8s] %s\n", elapsed, tag, msg_buf);
        // Performans için her satırda değil sadece kritik olaylarda diske yaz
        if (level == LOG_DEADLOCK || level == LOG_ERROR) {
            fflush(g_log_fp);
        }
    }

    if (should_print_to_terminal(level, g_term_mode)) {
        FILE *out = (level == LOG_ERROR || level == LOG_WARN) ? stderr : stdout;
        fprintf(out, "[+%09.6fs] [%-8s] %s\n", elapsed, tag, msg_buf);
    }

    pthread_mutex_unlock(&g_log_mutex);
}

void logger_close(void) {
    pthread_mutex_lock(&g_log_mutex);

    if (g_log_fp != NULL) {
        fflush(g_log_fp);
        fclose(g_log_fp);
        g_log_fp = NULL;
    }
    g_initialized = false;

    pthread_mutex_unlock(&g_log_mutex);
}
