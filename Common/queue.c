#include "queue.h"
#include <stdlib.h>

/*
 * Red je jednostruko povezana lista: head = najstarija poruka (sledeca za pop),
 * tail = najnovija. Svaka funkcija sama zakljucava q->cs.
 */

void queue_init(Queue* q)
{
    q->head = q->tail = NULL;
    q->count = 0;
    InitializeCriticalSection(&q->cs);
}

static QueueNode* new_node(const Message* m)
{
    QueueNode* n = (QueueNode*)malloc(sizeof(QueueNode));
    if (n == NULL) return NULL;
    n->msg = *m;            /* kopira se struktura; data pokazivac sada drzi red */
    n->next = NULL;
    return n;
}

void queue_push(Queue* q, const Message* m)
{
    QueueNode* n = new_node(m);   /* malloc van locka, da se lock drzi sto krace */
    if (n == NULL) return;

    EnterCriticalSection(&q->cs);
    if (q->tail == NULL) q->head = n;   /* red je bio prazan */
    else                 q->tail->next = n;
    q->tail = n;
    q->count++;
    LeaveCriticalSection(&q->cs);
}

bool queue_pop(Queue* q, Message* out)
{
    EnterCriticalSection(&q->cs);
    QueueNode* n = q->head;
    if (n != NULL) {
        q->head = n->next;
        if (q->head == NULL) q->tail = NULL;   /* uzeli smo poslednju */
        q->count--;
    }
    LeaveCriticalSection(&q->cs);

    if (n == NULL) return false;
    *out = n->msg;          /* data sada drzi pozivalac */
    free(n);
    return true;
}

void queue_push_front(Queue* q, const Message* m)
{
    QueueNode* n = new_node(m);
    if (n == NULL) return;

    EnterCriticalSection(&q->cs);
    n->next = q->head;
    q->head = n;
    if (q->tail == NULL) q->tail = n;   /* red je bio prazan */
    q->count++;
    LeaveCriticalSection(&q->cs);
}

int queue_count(Queue* q)
{
    EnterCriticalSection(&q->cs);
    int n = q->count;
    LeaveCriticalSection(&q->cs);
    return n;
}

void queue_destroy(Queue* q)
{
    EnterCriticalSection(&q->cs);
    QueueNode* n = q->head;
    while (n != NULL) {
        QueueNode* next = n->next;
        message_free(&n->msg);
        free(n);
        n = next;
    }
    q->head = q->tail = NULL;
    q->count = 0;
    LeaveCriticalSection(&q->cs);
    DeleteCriticalSection(&q->cs);
}

void message_free(Message* m)
{
    if (m == NULL) return;
    free(m->data);          /* free(NULL) je bezbedan */
    m->data = NULL;
    m->len = 0;
}
