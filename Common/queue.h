#pragma once
/* queue.h - thread-safe FIFO red poruka.  Implementira: DUSAN.  Koristi: Broker (Luka)
 *
 * Svaka funkcija sama zakljucava/otkljucava cs, Broker ne mora.
 * Unutrasnjost strukture Dusan sme da promeni (npr. kruzni bafer umesto liste),
 * ali POTPISI funkcija ostaju isti.
 *
 * Vlasnistvo: queue_push preuzima m->data (red ga od tada drzi);
 * queue_pop predaje data pozivaocu, koji ga kasnije oslobadja message_free-om.
 */
#include "common.h"

typedef struct QueueNode {
    Message msg;
    struct QueueNode* next;
} QueueNode;

typedef struct {
    QueueNode* head;
    QueueNode* tail;
    int count;
    CRITICAL_SECTION cs;
} Queue;

void queue_init(Queue* q);
void queue_push(Queue* q, const Message* m);        /* na kraj reda */
bool queue_pop(Queue* q, Message* out);             /* sa pocetka; false ako je prazan */
void queue_push_front(Queue* q, const Message* m);  /* vracanje poruke kad consumer padne */
int  queue_count(Queue* q);
void queue_destroy(Queue* q);                       /* oslobadja i sve poruke u redu */

void message_free(Message* m);                      /* free(m->data), m->data = NULL */
