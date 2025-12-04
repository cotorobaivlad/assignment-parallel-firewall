// SPDX-License-Identifier: BSD-3-Clause

#include <pthread.h>
#include <fcntl.h>
#include <unistd.h>

#include "consumer.h"
#include "ring_buffer.h"
#include "packet.h"
#include "utils.h"
#include <stdlib.h>
#include <stdio.h>

#define BATCH_SIZE 64
#define LOG_LINE_SZ 256

void consumer_thread(so_consumer_ctx_t *ctx) {
    char *pkt_buffer = malloc(PKT_SZ * BATCH_SIZE);
    char *text_buffer = malloc(LOG_LINE_SZ * BATCH_SIZE);
    
    int *text_lens = malloc(sizeof(int) * BATCH_SIZE);
    
    ssize_t bytes_read;
    int num_packets;
    unsigned long start_ticket;
    
    struct so_packet_t *pkt;
    int action;
    unsigned long hash;
    unsigned long timestamp;

    while (1) {

        pthread_mutex_lock(ctx->fetch_mutex);
        
        bytes_read = ring_buffer_dequeue(ctx->producer_rb, pkt_buffer, PKT_SZ * BATCH_SIZE);
        
        if (bytes_read <= 0) {
            pthread_mutex_unlock(ctx->fetch_mutex);
            break;
        }
        
        num_packets = bytes_read / PKT_SZ;
        start_ticket = *ctx->ticket_counter;
        *ctx->ticket_counter += num_packets;
        
        pthread_mutex_unlock(ctx->fetch_mutex);

        for (int i = 0; i < num_packets; i++) {
            pkt = (struct so_packet_t *)(pkt_buffer + i * PKT_SZ);
            
            action = process_packet(pkt);
            hash = packet_hash(pkt);
            timestamp = pkt->hdr.timestamp;
            
            text_lens[i] = snprintf(text_buffer + (i * LOG_LINE_SZ), LOG_LINE_SZ, 
                                   "%s %016lx %lu\n", 
                                   RES_TO_STR(action), hash, timestamp);
        }

        pthread_mutex_lock(ctx->write_mutex);
        
        for (int i = 0; i < num_packets; i++) {
            while (*ctx->next_write_ticket != start_ticket + i) {
                pthread_cond_wait(ctx->write_cond, ctx->write_mutex);
            }
            
            write(ctx->out_fd, text_buffer + (i * LOG_LINE_SZ), text_lens[i]);
            
            (*ctx->next_write_ticket)++;
            
            pthread_cond_broadcast(ctx->write_cond);
        }
        
        pthread_mutex_unlock(ctx->write_mutex);
    }
    
    free(pkt_buffer);
    free(text_buffer);
    free(text_lens);
}

int create_consumers(pthread_t *tids,
                     int num_consumers,
                     struct so_ring_buffer_t *rb,
                     const char *out_filename)
{
    int fd;
    int i;
    so_consumer_ctx_t *ctx_array;
    
    pthread_mutex_t *fetch_mutex = malloc(sizeof(pthread_mutex_t));
    unsigned long *ticket_counter = malloc(sizeof(unsigned long));
    
    pthread_mutex_t *write_mutex = malloc(sizeof(pthread_mutex_t));
    pthread_cond_t *write_cond = malloc(sizeof(pthread_cond_t));
    unsigned long *next_write_ticket = malloc(sizeof(unsigned long));
    
    pthread_mutex_init(fetch_mutex, NULL);
    *ticket_counter = 0;
    
    pthread_mutex_init(write_mutex, NULL);
    pthread_cond_init(write_cond, NULL);
    *next_write_ticket = 0;
    
    fd = open(out_filename, O_RDWR|O_CREAT|O_TRUNC, 0666);
    DIE(fd < 0, "open output file");
    
    ctx_array = malloc(sizeof(so_consumer_ctx_t) * num_consumers);
    DIE(ctx_array == NULL, "malloc ctx");
    
    for (i = 0; i < num_consumers; i++) {
        ctx_array[i].producer_rb = rb;
        ctx_array[i].out_fd = fd;
        
        ctx_array[i].fetch_mutex = fetch_mutex;
        ctx_array[i].ticket_counter = ticket_counter;
        
        ctx_array[i].write_mutex = write_mutex;
        ctx_array[i].write_cond = write_cond;
        ctx_array[i].next_write_ticket = next_write_ticket;
        
        pthread_create(&tids[i], NULL, (void *(*)(void *))consumer_thread, &ctx_array[i]);
    }
    
    return num_consumers;
}