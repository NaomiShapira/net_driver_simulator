#ifndef DRIVER_H
#define DRIVER_H

#include <stdint.h>
#include <stddef.h>
#include <time.h>
#include <pthread.h>
#include <stdbool.h>
#include <stdatomic.h>

#define MAX_PACKET_SIZE 1500
#define RING_BUFFER_CAPACITY 64

/* --- Network packet structure --- */
typedef struct {
    uint32_t packet_id;
    size_t size;
    struct timespec timestamp; // nanosecond precision, used for latency metrics
    uint8_t data[MAX_PACKET_SIZE];
} NetworkPacket;

/* --- Ring buffer (circular queue) structure --- */
typedef struct {
    NetworkPacket buffer[RING_BUFFER_CAPACITY];
    int head;   // read index (OS / consumer side)
    int tail;   // write index (driver / producer side)
    int count;  // current number of packets in the queue

    atomic_bool shutdown; // set true to wake and release all waiting threads (safe to read without the mutex)

    // Synchronization primitives owned by the ring buffer
    pthread_mutex_t lock;
    pthread_cond_t not_empty; // consumer waits here when queue is empty
    pthread_cond_t not_full;  // producer waits here when queue is full (backpressure)
} RingBuffer;

/* --- Driver power-management states --- */
typedef enum {
    DRIVER_STATE_ACTIVE,
    DRIVER_STATE_SLEEP
} DriverState;

/* --- Latency histogram ---
 * A running mean hides bursty behavior: one congested burst can drag the
 * average up and mask what steady-state latency actually looks like.
 * Fixed buckets let `status` report a real distribution (and an
 * approximate p50/p95/p99) instead of a single misleading number. */
#define LATENCY_BUCKET_COUNT 7

/* Upper bound (exclusive) of each bucket, in nanoseconds.
 * Bucket 0: < 100us   | Bucket 1: < 1ms    | Bucket 2: < 10ms
 * Bucket 3: < 100ms   | Bucket 4: < 1s     | Bucket 5: < 10s
 * Bucket 6: everything else (>= 10s) */
static const int64_t LATENCY_BUCKET_UPPER_BOUND_NS[LATENCY_BUCKET_COUNT] = {
    100000LL,          /* 100 us */
    1000000LL,         /* 1 ms   */
    10000000LL,        /* 10 ms  */
    100000000LL,       /* 100 ms */
    1000000000LL,      /* 1 s    */
    10000000000LL,     /* 10 s   */
    INT64_MAX            /* overflow bucket */
};

static inline int latency_bucket_index(int64_t latency_ns) {
    for (int i = 0; i < LATENCY_BUCKET_COUNT; i++) {
        if (latency_ns < LATENCY_BUCKET_UPPER_BOUND_NS[i]) return i;
    }
    return LATENCY_BUCKET_COUNT - 1;
}

/* --- API --- */

/* Lifecycle */
int ring_buffer_init(RingBuffer *rb);
void ring_buffer_destroy(RingBuffer *rb);
void ring_buffer_shutdown(RingBuffer *rb); // wakes all waiters, marks rb as shutting down
bool ring_buffer_is_shutdown(const RingBuffer *rb); // thread-safe check, use this instead of rb->shutdown directly
bool ring_buffer_wait_shutdown(RingBuffer *rb, int timeout_ms); // sleeps up to timeout_ms, wakes early on shutdown; returns true if shutdown occurred

/* Core operations (full struct copy in/out) */
bool ring_buffer_try_push(RingBuffer *rb, const NetworkPacket *packet);        // non-blocking (drop policy)
void ring_buffer_push_blocking(RingBuffer *rb, const NetworkPacket *packet);   // blocks until space available

bool ring_buffer_pop_timed(RingBuffer *rb, NetworkPacket *out_packet, int timeout_ms); // for power-management sleep state
void ring_buffer_pop_blocking(RingBuffer *rb, NetworkPacket *out_packet);      // for interrupt-driven mode

#endif // DRIVER_H
