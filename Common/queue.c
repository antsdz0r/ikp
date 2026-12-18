#include "queue.h"
#include <stdlib.h>

void queue_init(Queue* q)
{
    /* TODO (Dusan) */
    q->head = q->tail = NULL;
    q->count = 0;
    InitializeCriticalSection(&q->cs);
}

void queue_push(Queue* q, const Message* m)
{
    /* TODO (Dusan) */
    (void)q; (void)m;
}

bool queue_pop(Queue* q, Message* out)
{
    /* TODO (Dusan) */
    (void)q; (void)out;
    return false;
}

void queue_push_front(Queue* q, const Message* m)
{
    /* TODO (Dusan) */
    (void)q; (void)m;
}

int queue_count(Queue* q)
{
    /* TODO (Dusan) */
    (void)q;
    return 0;
}

void queue_destroy(Queue* q)
{
    /* TODO (Dusan): oslobodi sve cvorove i njihove poruke */
    DeleteCriticalSection(&q->cs);
}

void message_free(Message* m)
{
    /* TODO (Dusan) */
    (void)m;
}
