// SPDX-License-Identifier: BSD-3-Clause

#include <pthread.h>
#include <fcntl.h>
#include <unistd.h>
#include <stdio.h>
#include "consumer.h"
#include "ring_buffer.h"
#include "packet.h"
#include "utils.h"
FILE *fisier_log;
void *consumer_thread(so_consumer_ctx_t *ctx)
{
	/* TODO: implement consumer thread */
	char buffer_pachet[PKT_SZ];
	size_t size;
	unsigned long nr_crt;

	while (1) {
		pthread_mutex_lock(ctx->mutex_pachet);
		size = ring_buffer_dequeue(ctx->producer_rb, buffer_pachet, PKT_SZ);
		if (size <= 0) {
			pthread_mutex_unlock(ctx->mutex_pachet);
			break;
		}
		nr_crt = *ctx->nr_crt;
		(*ctx->nr_crt)++;
		pthread_mutex_unlock(ctx->mutex_pachet);
		so_packet_t *pachet = (so_packet_t *)buffer_pachet;
		int process = process_packet(pachet);
		unsigned long hash = packet_hash(pachet);
		unsigned long timestamp = pachet->hdr.timestamp;

		pthread_mutex_lock(ctx->mutex_log);
		while (nr_crt != *ctx->nr_wait)
			pthread_cond_wait(ctx->wait, ctx->mutex_log);
		fprintf(fisier_log, "%s %016lx %lu\n", RES_TO_STR(process), hash, timestamp);
		fflush(fisier_log);
		(*ctx->nr_wait)++;
		pthread_cond_broadcast(ctx->wait);
		pthread_mutex_unlock(ctx->mutex_log);
	}
	(void)ctx;
	return NULL;
}

int create_consumers(pthread_t *tids,
					 int num_consumers,
					 struct so_ring_buffer_t *rb,
					 const char *out_filename)
{
	fisier_log = fopen(out_filename, "w");
	pthread_mutex_t *mutex_pachet = malloc(sizeof(pthread_mutex_t));
	pthread_mutex_t *mutex_log = malloc(sizeof(pthread_mutex_t));
	unsigned long *in = malloc(sizeof(unsigned long));
	unsigned long *out = malloc(sizeof(unsigned long));
	pthread_cond_t *conditie = malloc(sizeof(pthread_cond_t));

	pthread_mutex_init(mutex_pachet, NULL);
	*in = 0;
	*out = 0;
	pthread_mutex_init(mutex_log, NULL);
	pthread_cond_init(conditie, NULL);
	so_consumer_ctx_t *ctx = malloc(num_consumers * sizeof(so_consumer_ctx_t));

	for (int i = 0; i < num_consumers; i++) {
		/*
		 * TODO: Launch consumer threads
		 **/
		ctx[i].producer_rb = rb;
		ctx[i].mutex_pachet = mutex_pachet;
		ctx[i].nr_crt = in;
		ctx[i].mutex_log = mutex_log;
		ctx[i].nr_wait = out;
		ctx[i].wait = conditie;
		pthread_create(&tids[i], NULL, (void *(*)(void *))consumer_thread, &ctx[i]);
	}

	return num_consumers;
}
