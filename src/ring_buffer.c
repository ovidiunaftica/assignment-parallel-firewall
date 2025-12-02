// SPDX-License-Identifier: BSD-3-Clause

#include "ring_buffer.h"
#include <stdlib.h>
#include <string.h>
int ring_buffer_init(so_ring_buffer_t *ring, size_t cap)
{
	/* TODO: implement ring_buffer_init */
	ring->data = malloc(cap);
	ring->read_pos = 0;
	ring->write_pos = 0;
	ring->len = 0;
	ring->cap = cap;
	ring->stop = 0;
	pthread_mutex_init(&ring->mutex, NULL);
	pthread_cond_init(&ring->nu_e_plin, NULL);
	pthread_cond_init(&ring->nu_e_gol, NULL);
	(void) ring;
	(void) cap;

	return 1;
}

ssize_t ring_buffer_enqueue(so_ring_buffer_t *ring, void *data, size_t size)
{
	/* TODO: implement ring_buffer_enqueue */
	pthread_mutex_lock(&ring->mutex);
	while(ring->len + size > ring->cap) {
		pthread_cond_wait(&ring->nu_e_plin, &ring->mutex);
	}
	size_t capat_buffer = ring->cap - ring->write_pos;
	if(size <= capat_buffer) {
		memcpy(ring->data + ring->write_pos, data, size);
	} else {
		memcpy(ring->data + ring->write_pos, data, capat_buffer);
		memcpy(ring->data, (char *)data + capat_buffer, size - capat_buffer);
	}
	ring->write_pos = (ring->write_pos + size) % ring->cap;
	ring->len = ring->len + size;
	pthread_cond_signal(&ring->nu_e_gol);
	pthread_mutex_unlock(&ring->mutex);
	return size;
	(void) ring;
	(void) data;
	(void) size;
}

ssize_t ring_buffer_dequeue(so_ring_buffer_t *ring, void *data, size_t size)
{
	/* TODO: Implement ring_buffer_dequeue */
	pthread_mutex_lock(&ring->mutex);
	while(ring->len < size && ring->stop == 0) {
		pthread_cond_wait(&ring->nu_e_gol, &ring->mutex);
	}
	if(ring->len < size && ring->stop!=0) {
		pthread_mutex_unlock(&ring->mutex);
		return 0;
	}
	size_t capat_buffer = ring->cap - ring->read_pos;
	if(size <= capat_buffer) {
		memcpy(data, ring->data + ring->read_pos, size);
	} else {
		memcpy(data, ring->data + ring->read_pos, capat_buffer);
		memcpy((char *)data + capat_buffer, ring->data, size-capat_buffer);
	}
	ring->read_pos = (ring->read_pos + size) % ring->cap;
	ring->len = ring->len - size;
	pthread_cond_signal(&ring->nu_e_plin);
	pthread_mutex_unlock(&ring->mutex);
	return size;
	(void) ring;
	(void) data;
	(void) size;
	return -1;
}

void ring_buffer_destroy(so_ring_buffer_t *ring)
{
	/* TODO: Implement ring_buffer_destroy */
	if(ring == NULL) {
		return;
	}
	free(ring->data);
	pthread_mutex_destroy(&ring->mutex);
	pthread_cond_destroy(&ring->nu_e_gol);
	pthread_cond_destroy(&ring->nu_e_plin);
}

void ring_buffer_stop(so_ring_buffer_t *ring)
{
	/* TODO: Implement ring_buffer_stop */
	pthread_mutex_lock(&ring->mutex);
	ring->stop = 1;
	pthread_cond_broadcast(&ring->nu_e_gol);
	pthread_mutex_unlock(&ring->mutex);
	(void) ring;
}
