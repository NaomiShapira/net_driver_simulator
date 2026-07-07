#include "driver.h"
#include <string.h>
#include <stdio.h>
#include <errno.h>

/* ------------------------------------------------------------------ */
/* Lifecycle                                                          */
/* ------------------------------------------------------------------ */

int ring_buffer_init(RingBuffer *rb) {
    if (!rb) return -1;

    memset(rb, 0, sizeof(RingBuffer));

    rb->head = 0;
    rb->tail = 0;
    rb->count = 0;
    atomic_init(&rb->shutdown, false);

    if (pthread_mutex_init(&rb->lock, NULL) != 0) {
        return -1;
    }
    if (pthread_cond_init(&rb->not_empty, NULL) != 0) {
        pthread_mutex_destroy(&rb->lock);
        return -1;
    }
    if (pthread_cond_init(&rb->not_full, NULL) != 0) {
        pthread_mutex_destroy(&rb->lock);
        pthread_cond_destroy(&rb->not_empty);
        return -1;
    }

    return 0;
}

void ring_buffer_destroy(RingBuffer *rb) {
    if (!rb) return;

    pthread_mutex_destroy(&rb->lock);
    pthread_cond_destroy(&rb->not_empty);
    pthread_cond_destroy(&rb->not_full);
}

void ring_buffer_shutdown(RingBuffer *rb) {
    if (!rb) return;

    pthread_mutex_lock(&rb->lock);
    atomic_store(&rb->shutdown, true);
    /* Wake up EVERY thread waiting on either condition so nobody
       is left blocked forever when the simulation ends. */
    pthread_cond_broadcast(&rb->not_empty);
    pthread_cond_broadcast(&rb->not_full);
    pthread_mutex_unlock(&rb->lock);
}

/* Thread-safe shutdown check. Use this everywhere instead of touching
   rb->shutdown directly — atomic_bool guarantees both atomicity and
   cross-thread visibility, which plain `volatile` does NOT guarantee
   in C (that's a common misconception: volatile only stops compiler
   reordering/caching, it is not a substitute for atomics or a mutex). */
bool ring_buffer_is_shutdown(const RingBuffer *rb) {
    if (!rb) return true;
    return atomic_load(&rb->shutdown);
}

/* Interruptible sleep: waits up to timeout_ms, but wakes immediately
   if ring_buffer_shutdown() is called from another thread. Returns
   true if it woke because of shutdown, false if the timeout elapsed
   normally. Use this instead of sleep()/usleep() in any thread that
   needs to be responsive to shutdown. */
bool ring_buffer_wait_shutdown(RingBuffer *rb, int timeout_ms) {
    if (!rb) return true;

    struct timespec ts;
    clock_gettime(CLOCK_REALTIME, &ts);
    ts.tv_sec  += timeout_ms / 1000;
    ts.tv_nsec += (timeout_ms % 1000) * 1000000L;
    if (ts.tv_nsec >= 1000000000L) {
        ts.tv_nsec -= 1000000000L;
        ts.tv_sec  += 1;
    }

    pthread_mutex_lock(&rb->lock);
    int wait_result = 0;
    while (!atomic_load(&rb->shutdown) && wait_result == 0) {
        /* not_empty is broadcast by ring_buffer_shutdown(), so we can
           safely reuse it here purely as a wake-up signal. */
        wait_result = pthread_cond_timedwait(&rb->not_empty, &rb->lock, &ts);
    }
    bool is_shutdown = atomic_load(&rb->shutdown);
    pthread_mutex_unlock(&rb->lock);

    return is_shutdown;
}

/* ------------------------------------------------------------------ */
/* Internal helpers (assume lock is already held)                     */
/* ------------------------------------------------------------------ */

static bool rb_is_full_locked(const RingBuffer *rb) {
    return rb->count == RING_BUFFER_CAPACITY;
}

static bool rb_is_empty_locked(const RingBuffer *rb) {
    return rb->count == 0;
}

static void rb_push_locked(RingBuffer *rb, const NetworkPacket *packet) {
    rb->buffer[rb->tail] = *packet;               /* full struct copy */
    rb->tail = (rb->tail + 1) % RING_BUFFER_CAPACITY;
    rb->count++;
}

static void rb_pop_locked(RingBuffer *rb, NetworkPacket *out_packet) {
    *out_packet = rb->buffer[rb->head];
    rb->head = (rb->head + 1) % RING_BUFFER_CAPACITY;
    rb->count--;
}

/* ------------------------------------------------------------------ */
/* Core operations                                                     */
/* ------------------------------------------------------------------ */

/* Non-blocking push: used by the "hardware" producer when you want a
   drop policy under overload (drop-tail: reject new packet if full). */
bool ring_buffer_try_push(RingBuffer *rb, const NetworkPacket *packet) {
    if (!rb || !packet) return false;

    pthread_mutex_lock(&rb->lock);

    if (atomic_load(&rb->shutdown)) {
        pthread_mutex_unlock(&rb->lock);
        return false;
    }

    if (rb_is_full_locked(rb)) {
        pthread_mutex_unlock(&rb->lock);
        return false; /* caller counts this as a dropped packet */
    }

    rb_push_locked(rb, packet);

    /* Wake exactly one consumer waiting for data. */
    pthread_cond_signal(&rb->not_empty);

    pthread_mutex_unlock(&rb->lock);
    return true;
}

/* Blocking push: waits until space is available (backpressure mode). */
void ring_buffer_push_blocking(RingBuffer *rb, const NetworkPacket *packet) {
    if (!rb || !packet) return;

    pthread_mutex_lock(&rb->lock);

    while (rb_is_full_locked(rb) && !atomic_load(&rb->shutdown)) {
        pthread_cond_wait(&rb->not_full, &rb->lock);
    }

    if (atomic_load(&rb->shutdown)) {
        pthread_mutex_unlock(&rb->lock);
        return;
    }

    rb_push_locked(rb, packet);
    pthread_cond_signal(&rb->not_empty);

    pthread_mutex_unlock(&rb->lock);
}

/* Blocking pop: used in interrupt-driven mode. Sleeps (no CPU spin)
   until a packet arrives or shutdown is requested. */
void ring_buffer_pop_blocking(RingBuffer *rb, NetworkPacket *out_packet) {
    if (!rb || !out_packet) return;

    pthread_mutex_lock(&rb->lock);

    while (rb_is_empty_locked(rb) && !atomic_load(&rb->shutdown)) {
        pthread_cond_wait(&rb->not_empty, &rb->lock);
    }

    if (atomic_load(&rb->shutdown) && rb_is_empty_locked(rb)) {
        pthread_mutex_unlock(&rb->lock);
        /* Nothing to return; caller must check rb->shutdown separately
           if it needs to distinguish "woken by shutdown" from "got data". */
        memset(out_packet, 0, sizeof(NetworkPacket));
        return;
    }

    rb_pop_locked(rb, out_packet);
    pthread_cond_signal(&rb->not_full);

    pthread_mutex_unlock(&rb->lock);
}

/* Timed pop: used for power-management sleep state. Returns false on
   timeout (no packet arrived within timeout_ms) so the caller can
   transition into DRIVER_STATE_SLEEP. Returns true immediately if a
   packet is available or arrives before the timeout. */
bool ring_buffer_pop_timed(RingBuffer *rb, NetworkPacket *out_packet, int timeout_ms) {
    if (!rb || !out_packet) return false;

    struct timespec ts;
    clock_gettime(CLOCK_REALTIME, &ts);
    ts.tv_sec  += timeout_ms / 1000;
    ts.tv_nsec += (timeout_ms % 1000) * 1000000L;
    if (ts.tv_nsec >= 1000000000L) {
        ts.tv_nsec -= 1000000000L;
        ts.tv_sec  += 1;
    }

    pthread_mutex_lock(&rb->lock);

    int wait_result = 0;
    while (rb_is_empty_locked(rb) && !atomic_load(&rb->shutdown) && wait_result == 0) {
        wait_result = pthread_cond_timedwait(&rb->not_empty, &rb->lock, &ts);
    }

    if (atomic_load(&rb->shutdown) && rb_is_empty_locked(rb)) {
        pthread_mutex_unlock(&rb->lock);
        return false;
    }

    if (rb_is_empty_locked(rb)) {
        /* wait_result == ETIMEDOUT: no packet arrived in time. */
        pthread_mutex_unlock(&rb->lock);
        return false;
    }

    rb_pop_locked(rb, out_packet);
    pthread_cond_signal(&rb->not_full);

    pthread_mutex_unlock(&rb->lock);
    return true;
}
