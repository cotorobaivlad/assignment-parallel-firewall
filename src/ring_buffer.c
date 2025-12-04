// SPDX-License-Identifier: BSD-3-Clause

#include "ring_buffer.h"
#include <stdlib.h>
#include <pthread.h>

int ring_buffer_init(so_ring_buffer_t *ring, size_t cap) {
    if (!ring) return -1;
    
    ring->data = malloc(cap);
    if (!ring->data) return -1;
    
    ring->cap = cap;
    ring->len = 0;
    ring->read_pos = 0;
    ring->write_pos = 0;
    ring->stop_flag = 0;
    
    pthread_mutex_init(&ring->mutex, NULL);
    pthread_cond_init(&ring->not_empty, NULL);
    pthread_cond_init(&ring->not_full, NULL);
    
    return 0;
}

ssize_t ring_buffer_enqueue(so_ring_buffer_t *ring, void *data, size_t size) {
    if (!ring || !data || size == 0) return -1;
    
    pthread_mutex_lock(&ring->mutex);
    
    while (ring->len + size > ring->cap) {
        pthread_cond_wait(&ring->not_full, &ring->mutex);
    }
    
    size_t space_at_end = ring->cap - ring->write_pos;
    if (size <= space_at_end) {
        memcpy(ring->data + ring->write_pos, data, size);
        ring->write_pos += size;
        if (ring->write_pos == ring->cap) ring->write_pos = 0;
    } else {
        memcpy(ring->data + ring->write_pos, data, space_at_end);
        memcpy(ring->data, (char*)data + space_at_end, size - space_at_end);
        ring->write_pos = size - space_at_end;
    }
    
    ring->len += size;
    
    pthread_cond_signal(&ring->not_empty);
    pthread_mutex_unlock(&ring->mutex);
    
    return size;
}

ssize_t ring_buffer_dequeue(so_ring_buffer_t *ring, void *data, size_t size) {
    if (!ring || !data) return -1;
    
    pthread_mutex_lock(&ring->mutex);
    
    while (ring->len < size) {
        if (ring->stop_flag) {
            if (ring->len == 0) {
                pthread_mutex_unlock(&ring->mutex);
                return 0;
            }
            break;
        }
        pthread_cond_wait(&ring->not_empty, &ring->mutex);
    }
    
    size_t real_size = (ring->len < size) ? ring->len : size;
    
    size_t data_at_end = ring->cap - ring->read_pos;
    if (real_size <= data_at_end) {
        memcpy(data, ring->data + ring->read_pos, real_size);
        ring->read_pos += real_size;
        if (ring->read_pos == ring->cap) ring->read_pos = 0;
    } else {
        memcpy(data, ring->data + ring->read_pos, data_at_end);
        memcpy((char*)data + data_at_end, ring->data, real_size - data_at_end);
        ring->read_pos = real_size - data_at_end;
    }
    
    ring->len -= real_size;
    
    pthread_cond_signal(&ring->not_full);
    pthread_mutex_unlock(&ring->mutex);
    
    return real_size;
}

void ring_buffer_destroy(so_ring_buffer_t *ring) {
    if (!ring) return;
    pthread_mutex_destroy(&ring->mutex);
    pthread_cond_destroy(&ring->not_empty);
    pthread_cond_destroy(&ring->not_full);
    free(ring->data);
}

void ring_buffer_stop(so_ring_buffer_t *ring) {
    if (!ring) return;
    pthread_mutex_lock(&ring->mutex);
    ring->stop_flag = 1;
    pthread_cond_broadcast(&ring->not_empty);
    pthread_mutex_unlock(&ring->mutex);
}