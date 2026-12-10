#ifndef OS_SIM_LOGGER_H
#define OS_SIM_LOGGER_H

#include <stdbool.h>

typedef enum {
    LOG_INFO = 0,
    LOG_PROD,
    LOG_CONS,
    LOG_LOCK,
    LOG_WARN,
    LOG_DEADLOCK,
    LOG_ERROR,
    LOG_STATS
} LogLevel;

typedef enum {
    LOG_MODE_QUIET = 0,
    LOG_MODE_NORMAL,
    LOG_MODE_VERBOSE
} LogTermMode;

int logger_init(const char *log_filepath, LogTermMode term_mode);
void logger_log(LogLevel level, const char *fmt, ...);
void logger_close(void);

#endif
