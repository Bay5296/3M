#include "config.h"
#include "common/utils.h"

#include <ctype.h>
#include <errno.h>
#include <limits.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#define MAX_CONF_LINE_LEN 256
#define MAX_CONF_LINES 512

typedef struct {
    int line_no;
    char text[MAX_CONF_LINE_LEN];
} ConfLine;

static int find_buffer_index(const SimConfig *cfg, const char *name) {
    for (int i = 0; i < cfg->buffer_count; i++) {
        if (strcmp(cfg->buffers[i].name, name) == 0) {
            return i;
        }
    }
    return -1;
}

static int find_thread_index(const SimConfig *cfg, const char *id) {
    for (int i = 0; i < cfg->thread_count; i++) {
        if (strcmp(cfg->threads[i].id, id) == 0) {
            return i;
        }
    }
    return -1;
}

static int parse_positive_int(const char *str, int *out_val) {
    if (str == NULL || str[0] == '\0') {
        return -1;
    }
    for (const char *p = str; *p != '\0'; p++) {
        if (!isdigit((unsigned char)*p)) {
            return -1;
        }
    }
    errno = 0;
    long val = strtol(str, NULL, 10);
    if (errno != 0 || val <= 0 || val > INT_MAX) {
        return -1;
    }
    *out_val = (int)val;
    return 0;
}

static bool is_valid_ident(const char *s) {
    size_t len = strlen(s);
    if (len == 0 || len >= MAX_NAME_LEN) {
        return false;
    }
    for (size_t i = 0; i < len; i++) {
        unsigned char ch = (unsigned char)s[i];
        if (!isalnum(ch) && ch != '_') {
            return false;
        }
    }
    return true;
}

static int add_buffer(SimConfig *cfg, const char *name, int capacity, int line_no) {
    if (!is_valid_ident(name)) {
        fprintf(stderr, "[HATA] Satır %d: Geçersiz tampon adı '%s'.\n", line_no, name);
        return -1;
    }
    if (find_buffer_index(cfg, name) >= 0) {
        fprintf(stderr, "[HATA] Satır %d: '%s' tamponu birden fazla kez tanımlanmış.\n",
                line_no, name);
        return -1;
    }
    if (cfg->buffer_count >= MAX_BUFFERS) {
        fprintf(stderr, "[HATA] Azami tampon sayısı (%d) aşıldı.\n", MAX_BUFFERS);
        return -1;
    }

    BufferConfig *b = &cfg->buffers[cfg->buffer_count++];
    snprintf(b->name, sizeof(b->name), "%s", name);
    b->capacity = capacity;
    return 0;
}

static int add_thread(SimConfig *cfg, const char *id, ThreadRole role,
                      int input_buf_idx, int output_buf_idx, int line_no) {
    if (!is_valid_ident(id)) {
        fprintf(stderr, "[HATA] Satır %d: Geçersiz iş parçacığı kimliği '%s'.\n",
                line_no, id);
        return -1;
    }
    if (find_thread_index(cfg, id) >= 0) {
        fprintf(stderr, "[HATA] Satır %d: '%s' iş parçacığı zaten tanımlanmış.\n",
                line_no, id);
        return -1;
    }
    if (cfg->thread_count >= MAX_THREADS) {
        fprintf(stderr, "[HATA] Azami iş parçacığı sayısı (%d) aşıldı.\n", MAX_THREADS);
        return -1;
    }

    ThreadConfig *t = &cfg->threads[cfg->thread_count++];
    snprintf(t->id, sizeof(t->id), "%s", id);
    t->role = role;
    t->input_buf_idx = input_buf_idx;
    t->output_buf_idx = output_buf_idx;
    t->interval_ms = DEFAULT_INTERVAL_MS;
    t->has_timing = false;
    return 0;
}

static int parse_connection_line(SimConfig *cfg, const char *line, int line_no) {
    char copy[MAX_CONF_LINE_LEN];
    snprintf(copy, sizeof(copy), "%s", line);

    char *parts[4] = {NULL};
    int part_count = 0;

    char *cursor = copy;
    while (part_count < 4) {
        char *sep = strchr(cursor, '>');
        if (sep != NULL) {
            *sep = '\0';
            parts[part_count++] = utils_trim(cursor);
            cursor = sep + 1;
        } else {
            parts[part_count++] = utils_trim(cursor);
            break;
        }
    }

    if (part_count == 2) {
        const char *left = parts[0];
        const char *right = parts[1];
        int left_buf = find_buffer_index(cfg, left);
        int right_buf = find_buffer_index(cfg, right);

        if (left_buf >= 0 && right_buf >= 0) {
            fprintf(stderr,
                    "[HATA] Satır %d: '%s>%s' ifadesinde her iki taraf da tampon; "
                    "arada bir iş parçacığı belirtilmeli.\n",
                    line_no, left, right);
            return -1;
        }
        if (right_buf >= 0) {
            return add_thread(cfg, left, THREAD_PRODUCER, -1, right_buf, line_no);
        }
        if (left_buf >= 0) {
            return add_thread(cfg, right, THREAD_CONSUMER, left_buf, -1, line_no);
        }

        fprintf(stderr,
                "[HATA] Satır %d: '%s' bağlantısında tanımlı tampon bulunamadı.\n",
                line_no, line);
        return -1;
    }

    if (part_count == 3) {
        const char *in_name = parts[0];
        const char *mid_id = parts[1];
        const char *out_name = parts[2];

        int in_buf = find_buffer_index(cfg, in_name);
        int out_buf = find_buffer_index(cfg, out_name);
        if (in_buf < 0 || out_buf < 0) {
            fprintf(stderr,
                    "[HATA] Satır %d: '%s' ara düğüm bağlantısında tanımsız tampon.\n",
                    line_no, line);
            return -1;
        }
        if (in_buf == out_buf) {
            fprintf(stderr,
                    "[HATA] Satır %d: Ara düğüm '%s' aynı tampondan okuyup aynı "
                    "tampona yazamaz (%s).\n",
                    line_no, mid_id, in_name);
            return -1;
        }
        return add_thread(cfg, mid_id, THREAD_PIPELINE, in_buf, out_buf, line_no);
    }

    fprintf(stderr, "[HATA] Satır %d: Geçersiz bağlantı biçimi '%s'.\n", line_no, line);
    return -1;
}

int config_load(const char *filepath, SimConfig *cfg) {
    if (filepath == NULL || cfg == NULL) {
        return -1;
    }

    memset(cfg, 0, sizeof(*cfg));
    cfg->duration_sec = -1;
    cfg->deadlock_mode = false;

    FILE *fp = fopen(filepath, "r");
    if (fp == NULL) {
        fprintf(stderr, "[HATA] Yapılandırma dosyası açılamadı: %s (%s)\n",
                filepath, strerror(errno));
        return -1;
    }

    ConfLine *lines = calloc(MAX_CONF_LINES, sizeof(ConfLine));
    if (lines == NULL) {
        fclose(fp);
        fprintf(stderr, "[HATA] Yapılandırma satırları için bellek ayrılamadı.\n");
        return -1;
    }

    int line_count = 0;
    int physical_line = 0;
    char raw[MAX_CONF_LINE_LEN];

    while (fgets(raw, sizeof(raw), fp) != NULL) {
        physical_line++;
        utils_strip_comment(raw);
        char *trimmed = utils_trim(raw);
        if (trimmed[0] == '\0') {
            continue;
        }
        if (line_count >= MAX_CONF_LINES) {
            fprintf(stderr, "[HATA] Yapılandırma dosyası %d satır sınırını aşıyor.\n",
                    MAX_CONF_LINES);
            free(lines);
            fclose(fp);
            return -1;
        }
        lines[line_count].line_no = physical_line;
        snprintf(lines[line_count].text, sizeof(lines[line_count].text), "%s", trimmed);
        line_count++;
    }
    fclose(fp);

    // Satır sırasına bağımlı kalmamak için dosyayı 3 geçişte ayrıştır
    // 1. geçiş: tampon boyutları, süre ve deadlock_mode
    for (int i = 0; i < line_count; i++) {
        const char *txt = lines[i].text;
        int ln = lines[i].line_no;

        if (strchr(txt, '[') != NULL) {
            char copy[MAX_CONF_LINE_LEN];
            snprintf(copy, sizeof(copy), "%s", txt);
            char *lbr = strchr(copy, '[');
            char *rbr = strchr(copy, ']');
            if (lbr == NULL || rbr == NULL || rbr <= lbr + 1 || *(rbr + 1) != '\0') {
                fprintf(stderr, "[HATA] Satır %d: Geçersiz tampon tanımı '%s'.\n", ln, txt);
                free(lines);
                return -1;
            }
            *lbr = '\0';
            *rbr = '\0';
            char *bname = utils_trim(copy);
            char *cap_str = utils_trim(lbr + 1);
            int cap = 0;
            if (parse_positive_int(cap_str, &cap) != 0) {
                fprintf(stderr, "[HATA] Satır %d: Geçersiz tampon boyutu '%s'.\n",
                        ln, cap_str);
                free(lines);
                return -1;
            }
            if (add_buffer(cfg, bname, cap, ln) != 0) {
                free(lines);
                return -1;
            }
        } else if (strchr(txt, ':') != NULL) {
            char copy[MAX_CONF_LINE_LEN];
            snprintf(copy, sizeof(copy), "%s", txt);
            char *colon = strchr(copy, ':');
            *colon = '\0';
            char *key = utils_trim(copy);
            char *val = utils_trim(colon + 1);

            if (strcmp(key, "t") == 0) {
                int sec = 0;
                if (parse_positive_int(val, &sec) != 0) {
                    fprintf(stderr, "[HATA] Satır %d: Geçersiz süre değeri '%s'.\n",
                            ln, val);
                    free(lines);
                    return -1;
                }
                cfg->duration_sec = sec;
            } else if (strcmp(key, "deadlock_mode") == 0) {
                if (strcmp(val, "on") == 0 || strcmp(val, "1") == 0 ||
                    strcmp(val, "true") == 0) {
                    cfg->deadlock_mode = true;
                } else if (strcmp(val, "off") == 0 || strcmp(val, "0") == 0 ||
                           strcmp(val, "false") == 0) {
                    cfg->deadlock_mode = false;
                } else {
                    fprintf(stderr,
                            "[HATA] Satır %d: deadlock_mode değeri 'on' veya 'off' "
                            "olmalıdır ('%s').\n",
                            ln, val);
                    free(lines);
                    return -1;
                }
            }
        }
    }

    // 2. geçiş: üretici, tüketici ve ara düğüm bağlantıları
    for (int i = 0; i < line_count; i++) {
        const char *txt = lines[i].text;
        int ln = lines[i].line_no;

        if (strchr(txt, '>') != NULL) {
            if (parse_connection_line(cfg, txt, ln) != 0) {
                free(lines);
                return -1;
            }
        } else if (strchr(txt, '[') == NULL && strchr(txt, ':') == NULL) {
            fprintf(stderr, "[HATA] Satır %d: Tanınmayan yapılandırma ifadesi '%s'.\n",
                    ln, txt);
            free(lines);
            return -1;
        }
    }

    // 3. geçiş: iş parçacığı zamanlamaları
    for (int i = 0; i < line_count; i++) {
        const char *txt = lines[i].text;
        int ln = lines[i].line_no;

        if (strchr(txt, ':') == NULL) {
            continue;
        }
        char copy[MAX_CONF_LINE_LEN];
        snprintf(copy, sizeof(copy), "%s", txt);
        char *colon = strchr(copy, ':');
        *colon = '\0';
        char *key = utils_trim(copy);
        char *val = utils_trim(colon + 1);

        if (strcmp(key, "t") == 0 || strcmp(key, "deadlock_mode") == 0) {
            continue;
        }

        int tidx = find_thread_index(cfg, key);
        if (tidx < 0) {
            fprintf(stderr,
                    "[HATA] Satır %d: Zamanlama satırındaki '%s' iş parçacığı "
                    "bağlantılarda tanımlı değil.\n",
                    ln, key);
            free(lines);
            return -1;
        }

        int ms = 0;
        if (parse_positive_int(val, &ms) != 0) {
            fprintf(stderr,
                    "[HATA] Satır %d: '%s' için geçersiz milisaniye değeri '%s'.\n",
                    ln, key, val);
            free(lines);
            return -1;
        }

        cfg->threads[tidx].interval_ms = ms;
        cfg->threads[tidx].has_timing = true;
    }

    free(lines);

    if (cfg->buffer_count <= 0) {
        fprintf(stderr, "[HATA] En az bir tampon tanımlanmalıdır.\n");
        return -1;
    }
    if (cfg->duration_sec <= 0) {
        fprintf(stderr, "[HATA] Çalışma süresi (t:<saniye>) belirtilmelidir.\n");
        return -1;
    }
    if (cfg->thread_count < MIN_THREAD_COUNT) {
        fprintf(stderr,
                "[HATA] Yapılandırmada en az %d iş parçacığı bulunmalıdır (mevcut: %d).\n",
                MIN_THREAD_COUNT, cfg->thread_count);
        return -1;
    }

    // PDF örneğindeki C3 gibi zamanlaması verilmeyenlere 10 ms ata
    for (int i = 0; i < cfg->thread_count; i++) {
        if (!cfg->threads[i].has_timing) {
            cfg->threads[i].interval_ms = DEFAULT_INTERVAL_MS;
            fprintf(stderr,
                    "[UYARI] İş parçacığı '%s' için zamanlama belirtilmemiş; "
                    "varsayılan %d ms atanıyor.\n",
                    cfg->threads[i].id, DEFAULT_INTERVAL_MS);
        }
    }

    return 0;
}

void config_print_summary(const SimConfig *cfg) {
    if (cfg == NULL) {
        return;
    }
    printf("Yapılandırma Özeti -> Süre: %d sn | Tampon: %d | İş Parçacığı: %d | "
           "Kilitlenme Test Modu: %s\n",
           cfg->duration_sec, cfg->buffer_count, cfg->thread_count,
           cfg->deadlock_mode ? "AÇIK" : "KAPALI");
}
