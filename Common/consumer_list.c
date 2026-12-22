#include "consumer_list.h"
#include "queue.h"          /* message_free */
#include <stdlib.h>

/*
 * Lista consumera: jednostruko povezana, novi se dodaje na kraj, pa je redosled
 * u snapshot-u redosled prijavljivanja. Sve funkcije zakljucavaju l->cs;
 * CRITICAL_SECTION je rekurzivan, pa rade i kad Broker vec drzi clist_lock.
 */

void clist_init(ConsumerList* l)
{
    l->head = NULL;
    l->count = 0;
    InitializeCriticalSection(&l->cs);
}

/* Bez zakljucavanja; pozivalac drzi l->cs. */
static ConsumerEntry* find_locked(ConsumerList* l, uint32_t id)
{
    for (ConsumerEntry* c = l->head; c != NULL; c = c->next)
        if (c->id == id) return c;
    return NULL;
}

ConsumerEntry* clist_add(ConsumerList* l, uint32_t id, SOCKET s)
{
    ConsumerEntry* e = NULL;

    EnterCriticalSection(&l->cs);
    if (find_locked(l, id) == NULL) {             /* isti ID ne sme dva puta */
        e = (ConsumerEntry*)calloc(1, sizeof(ConsumerEntry));  /* sva polja 0/false/NULL */
        if (e != NULL) {
            e->id = id;
            e->sock = s;

            if (l->head == NULL) {
                l->head = e;
            } else {
                ConsumerEntry* last = l->head;
                while (last->next != NULL) last = last->next;
                last->next = e;
            }
            l->count++;
        }
    }
    LeaveCriticalSection(&l->cs);
    return e;
}

ConsumerEntry* clist_find(ConsumerList* l, uint32_t id)
{
    EnterCriticalSection(&l->cs);
    ConsumerEntry* c = find_locked(l, id);
    LeaveCriticalSection(&l->cs);
    return c;               /* bezbedan samo dok pozivalac drzi clist_lock */
}

void clist_remove(ConsumerList* l, uint32_t id)
{
    EnterCriticalSection(&l->cs);
    ConsumerEntry** pp = &l->head;     /* pokazivac na pokazivac koji pokazuje na tekuci */
    while (*pp != NULL && (*pp)->id != id)
        pp = &(*pp)->next;

    if (*pp != NULL) {
        ConsumerEntry* c = *pp;
        *pp = c->next;                 /* izvezi ga iz liste */
        if (c->has_msg)                /* Broker je obicno vec vratio poruku u red */
            message_free(&c->in_flight);
        free(c);
        l->count--;
    }
    LeaveCriticalSection(&l->cs);
}

int clist_snapshot(ConsumerList* l, ConsumerInfo* out, int max)
{
    int n = 0;
    EnterCriticalSection(&l->cs);
    for (ConsumerEntry* c = l->head; c != NULL && n < max; c = c->next) {
        out[n].consumer_id = c->id;
        out[n].received    = c->received;
        out[n].is_waiting  = c->is_waiting ? 1u : 0u;
        n++;
    }
    LeaveCriticalSection(&l->cs);
    return n;
}

void clist_lock(ConsumerList* l)   { EnterCriticalSection(&l->cs); }
void clist_unlock(ConsumerList* l) { LeaveCriticalSection(&l->cs); }

void clist_destroy(ConsumerList* l)
{
    EnterCriticalSection(&l->cs);
    ConsumerEntry* c = l->head;
    while (c != NULL) {
        ConsumerEntry* next = c->next;
        if (c->has_msg) message_free(&c->in_flight);
        free(c);
        c = next;
    }
    l->head = NULL;
    l->count = 0;
    LeaveCriticalSection(&l->cs);
    DeleteCriticalSection(&l->cs);
}
