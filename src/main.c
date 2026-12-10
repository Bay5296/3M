#include "buffer.h"
#include "common/utils.h"
#include "config.h"
#include "consumer.h"
#include "deadlock.h"
#include "logger.h"
#include "producer.h"

#include <pthread.h>
#include <signal.h>
#include <stdatomic.h>
#include <stdbool.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

static volatile sig_atomic_t g_signal_stop = 0;

static void handle_signal(int sig) {
    (void)sig;
    g_signal_stop = 1;
}

static void print_usage(const char *prog) {
    printf("Kullanım: %s <yapilandirma_dosyasi> [secenekler]\n\n"
           "Seçenekler:\n"
           "  -t <saniye>    Yapılandırmadaki çalışma süresini geçersiz kılar\n"
           "  -l <dosya>     Log dosyası yolunu belirler (varsayılan: logs/<ad>.log)\n"
           "  -v             Ayrıntılı terminal çıktısı (tüm PROD/CONS/LOCK olayları)\n"
           "  -q             Sessiz terminal çıktısı (yalnızca kilitlenme, hata ve özet)\n"
           "  -d             Kilitlenme test modunu (zıt kilit sırası) zorla açar\n"
           "  -h             Bu yardım iletisini gösterir\n",
           prog);
}

static void derive_default_log_path(const char *conf_path, char *out, size_t out_sz) {
    const char *slash = strrchr(conf_path, '/');
    const char *base = (slash != NULL) ? (slash + 1) : conf_path;

    char name_buf[128];
    snprintf(name_buf, sizeof(name_buf), "%s", base);
    char *dot = strrchr(name_buf, '.');
    if (dot != NULL) {
        *dot = '\0';
    }
    if (name_buf[0] == '\0') {
        snprintf(name_buf, sizeof(name_buf), "simulation");
    }
    snprintf(out, out_sz, "logs/%s.log", name_buf);
}

static void print_performance_report(const SimConfig *cfg,
                                     const BoundedBuffer *buffers,
                                     const WorkerStats *stats,
                                     const DeadlockStats *dl_stats,
                                     double wall_sec,
                                     CpuTimeSnapshot cpu_start,
                                     CpuTimeSnapshot cpu_end) {
    uint64_t total_prod = 0;
    uint64_t total_cons = 0;
    uint64_t total_wait_attempts = 0;
    uint64_t total_wait_ns = 0;
    uint64_t total_block_ns = 0;
    uint64_t max_wait_ns = 0;
    uint64_t total_aborts = 0;

    for (int i = 0; i < cfg->thread_count; i++) {
        total_prod += stats[i].produced_count;
        total_cons += stats[i].consumed_count;
        total_wait_attempts += stats[i].wait_attempts;
        total_wait_ns += stats[i].total_wait_ns;
        total_block_ns += stats[i].total_block_ns;
        total_aborts += stats[i].abort_retries;
        if (stats[i].max_wait_ns > max_wait_ns) {
            max_wait_ns = stats[i].max_wait_ns;
        }
    }

    double safe_wall = (wall_sec > 0.0001) ? wall_sec : 0.0001;
    double prod_tp = (double)total_prod / safe_wall;
    double cons_tp = (double)total_cons / safe_wall;
    double avg_wait_ms = (total_wait_attempts > 0)
                             ? (utils_ns_to_ms(total_wait_ns) / (double)total_wait_attempts)
                             : 0.0;
    double total_block_ms = utils_ns_to_ms(total_block_ns);
    double avg_block_ms = (cfg->thread_count > 0)
                              ? (total_block_ms / (double)cfg->thread_count)
                              : 0.0;
    double dl_per_min = ((double)dl_stats->deadlock_count / safe_wall) * 60.0;

    double cpu_user = cpu_end.user_sec - cpu_start.user_sec;
    double cpu_sys = cpu_end.sys_sec - cpu_start.sys_sec;
    double cpu_total = cpu_user + cpu_sys;
    double cpu_pct = (cpu_total / safe_wall) * 100.0;

    logger_log(LOG_STATS, "==========================================================================");
    logger_log(LOG_STATS, "                    PERFORMANS VE KİLİTLENME ANALİZ ÖZETİ                 ");
    logger_log(LOG_STATS, "==========================================================================");
    logger_log(LOG_STATS, "Gerçek Çalışma Süresi       : %.3f sn (Hedef: %d sn)",
               wall_sec, cfg->duration_sec);
    logger_log(LOG_STATS, "Toplam Üretilen Öğe         : %llu (Verim: %.2f öğe/sn)",
               (unsigned long long)total_prod, prod_tp);
    logger_log(LOG_STATS, "Toplam Tüketilen Öğe        : %llu (Verim: %.2f öğe/sn)",
               (unsigned long long)total_cons, cons_tp);
    logger_log(LOG_STATS, "Ortalama Bekleme Süresi     : %.3f ms/girişim (En yüksek: %.3f ms)",
               avg_wait_ms, utils_ns_to_ms(max_wait_ns));
    logger_log(LOG_STATS, "İş Parçacığı Bloke Süresi   : Toplam %.3f ms | Ort: %.3f ms/thread | Uzun bloke (>200ms): %llu",
               total_block_ms, avg_block_ms,
               (unsigned long long)dl_stats->total_blocked_events);
    logger_log(LOG_STATS, "Kilitlenme (Deadlock)       : %llu adet (Sıklık: %.2f adet/dk) | Kurtarma: %llu | Geri çekilme: %llu",
               (unsigned long long)dl_stats->deadlock_count, dl_per_min,
               (unsigned long long)dl_stats->recovery_count,
               (unsigned long long)total_aborts);
    logger_log(LOG_STATS, "WFG Tarama / Çekişme        : %llu tarama | Toplam kaynak çekişmesi: %llu",
               (unsigned long long)dl_stats->check_count,
               (unsigned long long)dl_stats->total_contention);
    logger_log(LOG_STATS, "CPU Kullanımı               : %.3f sn (Kullanıcı: %.3f sn, Sistem: %.3f sn, Oran: %.2f%%)",
               cpu_total, cpu_user, cpu_sys, cpu_pct);

    logger_log(LOG_STATS, "--------------------------------------------------------------------------");
    logger_log(LOG_STATS, "Tampon Bazlı Durum:");
    for (int b = 0; b < cfg->buffer_count; b++) {
        uint64_t bp = atomic_load_explicit(&buffers[b].total_produced, memory_order_relaxed);
        uint64_t bc = atomic_load_explicit(&buffers[b].total_consumed, memory_order_relaxed);
        logger_log(LOG_STATS,
                   "  Tampon %-4s [kap:%2d, kalan:%2d] -> Üretim: %6llu | Tüketim: %6llu | Kilit: %6llu | Çekişme: %5llu",
                   buffers[b].name, buffers[b].capacity, buffers[b].count,
                   (unsigned long long)bp, (unsigned long long)bc,
                   (unsigned long long)dl_stats->resource_acquires[b],
                   (unsigned long long)dl_stats->resource_contention[b]);
    }

    logger_log(LOG_STATS, "--------------------------------------------------------------------------");
    logger_log(LOG_STATS, "İş Parçacığı Bazlı Metrikler:");
    logger_log(LOG_STATS, "  %-8s %-10s %8s %8s %11s %11s %8s",
               "Kimlik", "Rol", "Üretim", "Tüketim", "Ort.Bek(ms)", "Bloke(ms)", "GeriÇek");
    for (int i = 0; i < cfg->thread_count; i++) {
        const ThreadConfig *tc = &cfg->threads[i];
        const WorkerStats *ws = &stats[i];
        const char *role_str = (tc->role == THREAD_PRODUCER)
                                   ? "Üretici"
                                   : (tc->role == THREAD_PIPELINE ? "AraDüğüm" : "Tüketici");
        double t_avg_wait = (ws->wait_attempts > 0)
                                ? (utils_ns_to_ms(ws->total_wait_ns) / (double)ws->wait_attempts)
                                : 0.0;
        double t_block = utils_ns_to_ms(ws->total_block_ns);

        logger_log(LOG_STATS, "  %-8s %-10s %8llu %8llu %11.3f %11.3f %8llu",
                   tc->id, role_str,
                   (unsigned long long)ws->produced_count,
                   (unsigned long long)ws->consumed_count,
                   t_avg_wait, t_block,
                   (unsigned long long)ws->abort_retries);
    }
    logger_log(LOG_STATS, "==========================================================================");
}

int main(int argc, char *argv[]) {
    if (argc < 2) {
        print_usage(argv[0]);
        return EXIT_FAILURE;
    }

    const char *conf_path = NULL;
    const char *log_path_arg = NULL;
    int override_duration = -1;
    LogTermMode term_mode = LOG_MODE_NORMAL;
    bool force_deadlock_mode = false;

    for (int i = 1; i < argc; i++) {
        if (strcmp(argv[i], "-h") == 0 || strcmp(argv[i], "--help") == 0) {
            print_usage(argv[0]);
            return EXIT_SUCCESS;
        } else if (strcmp(argv[i], "-v") == 0 || strcmp(argv[i], "--verbose") == 0) {
            term_mode = LOG_MODE_VERBOSE;
        } else if (strcmp(argv[i], "-q") == 0 || strcmp(argv[i], "--quiet") == 0) {
            term_mode = LOG_MODE_QUIET;
        } else if (strcmp(argv[i], "-d") == 0 || strcmp(argv[i], "--deadlock-mode") == 0) {
            force_deadlock_mode = true;
        } else if (strcmp(argv[i], "-t") == 0) {
            if (i + 1 >= argc) {
                fprintf(stderr, "[HATA] -t seçeneği saniye değeri gerektirir.\n");
                return EXIT_FAILURE;
            }
            override_duration = atoi(argv[++i]);
            if (override_duration <= 0) {
                fprintf(stderr, "[HATA] Geçersiz -t süresi.\n");
                return EXIT_FAILURE;
            }
        } else if (strcmp(argv[i], "-l") == 0) {
            if (i + 1 >= argc) {
                fprintf(stderr, "[HATA] -l seçeneği dosya yolu gerektirir.\n");
                return EXIT_FAILURE;
            }
            log_path_arg = argv[++i];
        } else if (argv[i][0] == '-') {
            fprintf(stderr, "[HATA] Bilinmeyen seçenek: %s\n", argv[i]);
            print_usage(argv[0]);
            return EXIT_FAILURE;
        } else if (conf_path == NULL) {
            conf_path = argv[i];
        } else {
            fprintf(stderr, "[HATA] Fazla konum argümanı: %s\n", argv[i]);
            return EXIT_FAILURE;
        }
    }

    if (conf_path == NULL) {
        fprintf(stderr, "[HATA] Yapılandırma dosyası belirtilmedi.\n");
        print_usage(argv[0]);
        return EXIT_FAILURE;
    }

    SimConfig cfg;
    if (config_load(conf_path, &cfg) != 0) {
        return EXIT_FAILURE;
    }
    if (override_duration > 0) {
        cfg.duration_sec = override_duration;
    }
    if (force_deadlock_mode) {
        cfg.deadlock_mode = true;
    }

    char default_log_path[256];
    const char *log_path = log_path_arg;
    if (log_path == NULL) {
        derive_default_log_path(conf_path, default_log_path, sizeof(default_log_path));
        log_path = default_log_path;
    }

    if (logger_init(log_path, term_mode) != 0) {
        fprintf(stderr, "[UYARI] Log dosyası açılamadı (%s); yalnızca terminale yazılacak.\n",
                log_path);
    }

    struct sigaction sa;
    memset(&sa, 0, sizeof(sa));
    sa.sa_handler = handle_signal;
    sigemptyset(&sa.sa_mask);
    sigaction(SIGINT, &sa, NULL);
    sigaction(SIGTERM, &sa, NULL);

    atomic_bool stop_flag;
    atomic_init(&stop_flag, false);

    DeadlockMonitor dm;
    if (deadlock_init(&dm, &stop_flag) != 0) {
        fprintf(stderr, "[HATA] Kilitlenme izleyici ilklendirilemedi.\n");
        logger_close();
        return EXIT_FAILURE;
    }

    BoundedBuffer *buffers = calloc((size_t)cfg.buffer_count, sizeof(BoundedBuffer));
    WorkerArgs *wargs = calloc((size_t)cfg.thread_count, sizeof(WorkerArgs));
    WorkerStats *wstats = calloc((size_t)cfg.thread_count, sizeof(WorkerStats));
    pthread_t *pthreads = calloc((size_t)cfg.thread_count, sizeof(pthread_t));
    bool *thread_created = calloc((size_t)cfg.thread_count, sizeof(bool));

    if (!buffers || !wargs || !wstats || !pthreads || !thread_created) {
        fprintf(stderr, "[HATA] Simülasyon yapıları için bellek ayrılamadı.\n");
        free(buffers);
        free(wargs);
        free(wstats);
        free(pthreads);
        free(thread_created);
        deadlock_destroy(&dm);
        logger_close();
        return EXIT_FAILURE;
    }

    for (int b = 0; b < cfg.buffer_count; b++) {
        if (buffer_init(&buffers[b], b, cfg.buffers[b].name,
                        cfg.buffers[b].capacity, &dm) != 0) {
            fprintf(stderr, "[HATA] Tampon '%s' ilklendirilemedi.\n",
                    cfg.buffers[b].name);
            for (int k = 0; k < b; k++) {
                buffer_destroy(&buffers[k]);
            }
            free(buffers);
            free(wargs);
            free(wstats);
            free(pthreads);
            free(thread_created);
            deadlock_destroy(&dm);
            logger_close();
            return EXIT_FAILURE;
        }
    }

    logger_log(LOG_INFO,
               "Simülasyon başlatılıyor -> Yapılandırma: %s | Log: %s | Süre: %d sn | "
               "Tampon: %d | İş Parçacığı: %d | Kilitlenme Test Modu: %s",
               conf_path, log_path, cfg.duration_sec, cfg.buffer_count,
               cfg.thread_count, cfg.deadlock_mode ? "AÇIK" : "KAPALI");

    for (int i = 0; i < cfg.thread_count; i++) {
        deadlock_register_thread(&dm, i, cfg.threads[i].id);
        wargs[i].tid = i;
        wargs[i].cfg = &cfg.threads[i];
        wargs[i].buffers = buffers;
        wargs[i].buffer_count = cfg.buffer_count;
        wargs[i].deadlock_mon = &dm;
        wargs[i].stop_flag = &stop_flag;
        wargs[i].deadlock_mode = cfg.deadlock_mode;
        wargs[i].stats = &wstats[i];
    }

    uint64_t sim_start_ns = utils_now_ns();
    CpuTimeSnapshot cpu_start = utils_get_cpu_time();

    if (deadlock_start(&dm) != 0) {
        logger_log(LOG_ERROR, "Kilitlenme izleme iş parçacığı başlatılamadı.");
    }

    for (int i = 0; i < cfg.thread_count; i++) {
        void *(*entry)(void *) = (cfg.threads[i].role == THREAD_PRODUCER)
                                     ? producer_thread_func
                                     : consumer_thread_func;
        if (pthread_create(&pthreads[i], NULL, entry, &wargs[i]) == 0) {
            thread_created[i] = true;
        } else {
            logger_log(LOG_ERROR, "İş parçacığı %s oluşturulamadı.", cfg.threads[i].id);
        }
    }

    uint64_t target_end_ns = sim_start_ns + (uint64_t)cfg.duration_sec * 1000000000ULL;
    while (!g_signal_stop) {
        uint64_t now_ns = utils_now_ns();
        if (now_ns >= target_end_ns) {
            break;
        }
        uint64_t rem_ms = (target_end_ns - now_ns) / 1000000ULL;
        int sleep_chunk = (rem_ms > 50) ? 50 : (int)(rem_ms > 0 ? rem_ms : 1);
        utils_sleep_ms(sleep_chunk);
    }

    if (g_signal_stop) {
        logger_log(LOG_WARN, "Kesme sinyali alındı; temiz kapanış başlatılıyor...");
    } else {
        logger_log(LOG_INFO, "Simülasyon süresi (%d sn) doldu; temiz kapanış başlatılıyor...",
                   cfg.duration_sec);
    }

    // Semafor ve kilitte bekleyen tüm iş parçacıklarını uyandırıp temiz kapat
    atomic_store_explicit(&stop_flag, true, memory_order_release);
    for (int b = 0; b < cfg.buffer_count; b++) {
        buffer_wakeup_all(&buffers[b], cfg.thread_count + 4);
    }

    for (int i = 0; i < cfg.thread_count; i++) {
        if (thread_created[i]) {
            pthread_join(pthreads[i], NULL);
        }
    }

    deadlock_stop(&dm);

    uint64_t sim_end_ns = utils_now_ns();
    CpuTimeSnapshot cpu_end = utils_get_cpu_time();
    double wall_sec = utils_elapsed_sec(sim_start_ns, sim_end_ns);

    DeadlockStats dl_stats;
    deadlock_get_stats(&dm, &dl_stats);

    print_performance_report(&cfg, buffers, wstats, &dl_stats,
                             wall_sec, cpu_start, cpu_end);

    for (int b = 0; b < cfg.buffer_count; b++) {
        buffer_destroy(&buffers[b]);
    }
    deadlock_destroy(&dm);

    free(buffers);
    free(wargs);
    free(wstats);
    free(pthreads);
    free(thread_created);

    logger_close();
    return EXIT_SUCCESS;
}
