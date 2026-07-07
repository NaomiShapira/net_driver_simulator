#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include "driver.h"

#define CLR_HW  "\033[1;32m[HARDWARE]\033[0m"
#define CLR_DRV "\033[1;34m[DRIVER]  \033[0m"
#define CLR_SYS "\033[1;33m[SYSTEM]  \033[0m"

// Computes end - start in nanoseconds. Both timestamps must come from the
// same clock (CLOCK_MONOTONIC) — never mix clock sources in a diff.
int64_t timespec_diff_ns(const struct timespec *start, const struct timespec *end) {
    int64_t seconds = end->tv_sec - start->tv_sec;
    int64_t nanoseconds = end->tv_nsec - start->tv_nsec;
    return (seconds * 1000000000L) + nanoseconds;
}

RingBuffer g_ring_buffer;
_Atomic DriverState g_driver_state = DRIVER_STATE_ACTIVE;
atomic_uint g_packet_id_counter = 1;
atomic_uint g_total_processed_packets = 0;
_Atomic int64_t g_total_latency_ns = 0;
atomic_uint g_total_dropped_packets = 0;
_Atomic uint32_t g_latency_buckets[LATENCY_BUCKET_COUNT]; // zero-initialized by default
pthread_mutex_t g_log_lock = PTHREAD_MUTEX_INITIALIZER;

void safe_log(const char *prefix, const char *msg, uint32_t id, const char *extra) {
    pthread_mutex_lock(&g_log_lock);
    if (extra) {
        printf("%s %s #%u (%s)\n", prefix, msg, id, extra);
    } else if (id > 0) {
        printf("%s %s #%u\n", prefix, msg, id);
    } else {
        printf("%s %s\n", prefix, msg);
    }
    pthread_mutex_unlock(&g_log_lock);
}

void* hardware_thread_fn(void *arg) {
    (void)arg;
    // Hardware generates a periodic heartbeat packet every 5s if the user is idle.
    // We use ring_buffer_wait_shutdown() instead of sleep(5) so this thread wakes
    // up IMMEDIATELY when shutdown is requested, instead of blocking for up to 5s.
    while (!ring_buffer_is_shutdown(&g_ring_buffer)) {
        bool shutdown_requested = ring_buffer_wait_shutdown(&g_ring_buffer, 5000);
        if (shutdown_requested) break;

        NetworkPacket packet;
        packet.packet_id = atomic_fetch_add(&g_packet_id_counter, 1);
        packet.size = 64;
        clock_gettime(CLOCK_MONOTONIC, &packet.timestamp);
        snprintf((char*)packet.data, MAX_PACKET_SIZE, "Periodic Heartbeat Signal");

        safe_log(CLR_HW, "Generated background packet", packet.packet_id, "Firing IRQ");

        if (!ring_buffer_try_push(&g_ring_buffer, &packet)) {
            atomic_fetch_add(&g_total_dropped_packets, 1);
            safe_log(CLR_HW, "WARNING: Packet dropped due to full buffer!", packet.packet_id, NULL);
        }
    }
    return NULL;
}

void* driver_thread_fn(void *arg) {
    (void)arg;
    const int TIMEOUT_MS = 3000;
    NetworkPacket packet;

    while (!ring_buffer_is_shutdown(&g_ring_buffer)) {
        bool got_packet = ring_buffer_pop_timed(&g_ring_buffer, &packet, TIMEOUT_MS);

        if (ring_buffer_is_shutdown(&g_ring_buffer)) break;

        if (got_packet) {
            struct timespec now;
            clock_gettime(CLOCK_MONOTONIC, &now);
            int64_t latency_ns = timespec_diff_ns(&packet.timestamp, &now);

            atomic_fetch_add(&g_total_processed_packets, 1);
            atomic_fetch_add(&g_total_latency_ns, latency_ns);
            atomic_fetch_add(&g_latency_buckets[latency_bucket_index(latency_ns)], 1);

            DriverState expected_sleep = DRIVER_STATE_SLEEP;
            if (atomic_compare_exchange_strong(&g_driver_state, &expected_sleep, DRIVER_STATE_ACTIVE)) {
                safe_log(CLR_DRV, "WOKE UP from Low Power State! -> State: ACTIVE", 0, NULL);
            }

            char details[1600];
            snprintf(details, sizeof(details), "Size: %zu, Latency: %.2f us, Data: '%s'",
                     packet.size, (double)latency_ns / 1000.0, packet.data);
            safe_log(CLR_DRV, "Processed packet successfully", packet.packet_id, details);
            usleep(50000);
        } else {
            DriverState expected_active = DRIVER_STATE_ACTIVE;
            if (atomic_compare_exchange_strong(&g_driver_state, &expected_active, DRIVER_STATE_SLEEP)) {
                safe_log(CLR_DRV, "No traffic detected for 3s. Entering SLEEP mode.", 0, NULL);
            }
        }
    }
    return NULL;
}

// Human-readable label for the upper bound of a latency bucket.
static const char* latency_bucket_label(int index) {
    switch (index) {
        case 0: return "< 100us ";
        case 1: return "< 1ms   ";
        case 2: return "< 10ms  ";
        case 3: return "< 100ms ";
        case 4: return "< 1s    ";
        case 5: return "< 10s   ";
        default: return ">= 10s  ";
    }
}

// Walks the histogram to find the bucket where the cumulative count first
// reaches the requested percentile. This is an approximation (we only know
// which bucket a sample fell in, not its exact value within the bucket),
// but it is far more honest than a single running average under bursty load.
static const char* estimate_percentile_label(uint32_t *buckets, uint32_t total, double percentile) {
    if (total == 0) return "n/a";
    uint32_t target = (uint32_t)(percentile * (double)total);
    uint32_t cumulative = 0;
    for (int i = 0; i < LATENCY_BUCKET_COUNT; i++) {
        cumulative += buckets[i];
        if (cumulative >= target) return latency_bucket_label(i);
    }
    return latency_bucket_label(LATENCY_BUCKET_COUNT - 1);
}

static void print_latency_histogram(void) {
    uint32_t buckets[LATENCY_BUCKET_COUNT];
    uint32_t total = 0;
    for (int i = 0; i < LATENCY_BUCKET_COUNT; i++) {
        buckets[i] = atomic_load(&g_latency_buckets[i]);
        total += buckets[i];
    }

    printf("  Latency Distribution (%u samples):\n", total);
    if (total == 0) {
        printf("    (no packets processed yet)\n");
        return;
    }

    for (int i = 0; i < LATENCY_BUCKET_COUNT; i++) {
        double pct = 100.0 * buckets[i] / total;
        int bar_len = (int)(pct / 2.0); // 1 char per 2%
        printf("    %s | %6u | %5.1f%% | ", latency_bucket_label(i), buckets[i], pct);
        for (int b = 0; b < bar_len; b++) putchar('#');
        putchar('\n');
    }

    printf("  Approx. p50: %s | p95: %s | p99: %s\n",
           estimate_percentile_label(buckets, total, 0.50),
           estimate_percentile_label(buckets, total, 0.95),
           estimate_percentile_label(buckets, total, 0.99));
}

int main() {
    if (ring_buffer_init(&g_ring_buffer) != 0) {
        fprintf(stderr, "Fatal: Failed to init ring buffer.\n");
        return 1;
    }

    pthread_t hw_thread, drv_thread;
    pthread_create(&hw_thread, NULL, hardware_thread_fn, NULL);
    pthread_create(&drv_thread, NULL, driver_thread_fn, NULL);

    printf("%s User-Space Network Driver Simulation Engine Online.\n", CLR_SYS);
    printf("Interactive Commands:\n  gen <data>    - Simulates an immediate packet coming from hardware\n  stress <n>    - Fires n packets as fast as possible (tests drop policy under load)\n  status        - Prints live statistics of the driver state\n  quit          - Triggers safe shutdown sequence\n\n");

    char input[256];
    while (true) {
        printf("> ");
        fflush(stdout);

        if (!fgets(input, sizeof(input), stdin)) break;
        input[strcspn(input, "\n")] = 0;

        if (strcmp(input, "quit") == 0) {
            break;
        }
        else if (strncmp(input, "gen ", 4) == 0) {
            NetworkPacket packet;
            packet.packet_id = atomic_fetch_add(&g_packet_id_counter, 1);
            clock_gettime(CLOCK_MONOTONIC, &packet.timestamp);

            char *user_data = input + 4;
            packet.size = strlen(user_data) + 1;
            if (packet.size > MAX_PACKET_SIZE) packet.size = MAX_PACKET_SIZE;
            memcpy(packet.data, user_data, packet.size);

            safe_log(CLR_HW, "Manual packet insertion triggered by user", packet.packet_id, "Firing IRQ");

            if (!ring_buffer_try_push(&g_ring_buffer, &packet)) {
                atomic_fetch_add(&g_total_dropped_packets, 1);
                safe_log(CLR_HW, "WARNING: Packet dropped! Buffer Full.", packet.packet_id, NULL);
            }
        }
        else if (strncmp(input, "stress ", 7) == 0) {
            int requested = atoi(input + 7);
            if (requested <= 0) {
                printf("Usage: stress <count>   (e.g. 'stress 5000')\n");
            } else {
                const int MAX_STRESS_COUNT = 200000; // sanity ceiling
                int count = requested > MAX_STRESS_COUNT ? MAX_STRESS_COUNT : requested;
                if (count != requested) {
                    printf("Clamping to %d packets (max allowed).\n", MAX_STRESS_COUNT);
                }

                printf("%s Firing %d packets as fast as possible...\n", CLR_SYS, count);

                uint32_t local_dropped_before = atomic_load(&g_total_dropped_packets);
                uint32_t local_processed_before = atomic_load(&g_total_processed_packets);

                struct timespec stress_start, stress_end;
                clock_gettime(CLOCK_MONOTONIC, &stress_start);

                for (int i = 0; i < count; i++) {
                    NetworkPacket packet;
                    packet.packet_id = atomic_fetch_add(&g_packet_id_counter, 1);
                    packet.size = 64;
                    clock_gettime(CLOCK_MONOTONIC, &packet.timestamp);
                    snprintf((char*)packet.data, MAX_PACKET_SIZE, "Stress packet %d", i);

                    if (!ring_buffer_try_push(&g_ring_buffer, &packet)) {
                        atomic_fetch_add(&g_total_dropped_packets, 1);
                    }
                }

                clock_gettime(CLOCK_MONOTONIC, &stress_end);
                int64_t stress_duration_ns = timespec_diff_ns(&stress_start, &stress_end);

                uint32_t dropped_during = atomic_load(&g_total_dropped_packets) - local_dropped_before;
                uint32_t pushed_ok = (uint32_t)count - dropped_during;

                printf("%s Stress test finished in %.2f ms.\n", CLR_SYS, (double)stress_duration_ns / 1e6);
                printf("%s Pushed OK: %u | Dropped: %u | Push rate: %.0f packets/sec\n",
                       CLR_SYS, pushed_ok, dropped_during,
                       (double)count / ((double)stress_duration_ns / 1e9));
                printf("%s Run 'status' now (and again in a few seconds) to watch the driver drain the backlog.\n", CLR_SYS);
                (void)local_processed_before;
            }
        }
        else if (strcmp(input, "status") == 0) {
            uint32_t processed = atomic_load(&g_total_processed_packets);
            uint32_t dropped = atomic_load(&g_total_dropped_packets);
            int64_t total_lat_ns = atomic_load(&g_total_latency_ns);
            double avg_latency_us = (processed > 0) ? ((double)total_lat_ns / processed) / 1000.0 : 0.0;
            uint32_t total_seen = processed + dropped;
            double drop_rate_pct = (total_seen > 0) ? (100.0 * dropped / total_seen) : 0.0;

            pthread_mutex_lock(&g_ring_buffer.lock);
            printf("\n===================================\n");
            printf("  LIVE NETWORK DRIVER STATISTICS\n");
            printf("===================================\n");
            printf("  Power Management: [%s]\n", (atomic_load(&g_driver_state) == DRIVER_STATE_ACTIVE) ? "ACTIVE" : "SLEEP");
            printf("  Buffer Utilization: %d / %d slots\n", g_ring_buffer.count, RING_BUFFER_CAPACITY);
            printf("  Indices:           Head=%d | Tail=%d\n", g_ring_buffer.head, g_ring_buffer.tail);
            printf("-----------------------------------\n");
            printf("  Total Packets Processed: %u\n", processed);
            printf("  Total Packets Dropped:   %u\n", dropped);
            printf("  Drop Rate:               %.2f%%\n", drop_rate_pct);
            printf("  Average Handoff Latency: %.3f us  (note: mean hides bursts - see histogram below)\n", avg_latency_us);
            printf("-----------------------------------\n");
            print_latency_histogram();
            printf("===================================\n\n");
            pthread_mutex_unlock(&g_ring_buffer.lock);
        }
    }

    printf("%s Shutting down. Terminating worker threads...\n", CLR_SYS);
    ring_buffer_shutdown(&g_ring_buffer);

    pthread_join(hw_thread, NULL);
    pthread_join(drv_thread, NULL);
    ring_buffer_destroy(&g_ring_buffer);

    printf("%s Goodbye! Simulation cleanly closed.\n", CLR_SYS);
    return 0;
}
