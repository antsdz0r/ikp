#include "consumer_list.h"
#include <stdlib.h>

void clist_init(ConsumerList* l)
{
    l->head = NULL;
    l->count = 0;
    InitializeCriticalSection(&l->cs);
}

ConsumerEntry* clist_add(ConsumerList* l, uint32_t id, SOCKET s)
{
    /* TODO (Dusan) */
    (void)l; (void)id; (void)s;
    return NULL;
}

ConsumerEntry* clist_find(ConsumerList* l, uint32_t id)
{
    /* TODO (Dusan) */
    (void)l; (void)id;
    return NULL;
}

void clist_remove(ConsumerList* l, uint32_t id)
{
    /* TODO (Dusan) */
    (void)l; (void)id;
}

int clist_snapshot(ConsumerList* l, ConsumerInfo* out, int max)
{
    /* TODO (Dusan) */
    (void)l; (void)out; (void)max;
    return 0;
}

void clist_lock(ConsumerList* l)   { EnterCriticalSection(&l->cs); }
void clist_unlock(ConsumerList* l) { LeaveCriticalSection(&l->cs); }

void clist_destroy(ConsumerList* l)
{
    /* TODO (Dusan): oslobodi sve zapise (i in_flight poruke) */
    DeleteCriticalSection(&l->cs);
}
