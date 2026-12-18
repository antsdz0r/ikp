#pragma once
/* consumer_list.h - thread-safe evidencija consumera.  Implementira: DUSAN.  Koristi: Broker (Luka)
 *
 * VAZNO: clist_find vraca pokazivac na zapis. Taj pokazivac je bezbedan SAMO
 * dok Broker drzi clist_lock (druga nit moze u medjuvremenu da obrise consumera).
 *
 *   clist_lock(&list);
 *   ConsumerEntry* c = clist_find(&list, id);
 *   if (c) { ...citaj/menjaj polja... }
 *   clist_unlock(&list);
 *
 * CRITICAL_SECTION je rekurzivan, pa je u redu da i same clist_* funkcije
 * zakljucavaju iznutra dok Broker vec drzi lock.
 */
#include "common.h"

typedef struct ConsumerEntry {
    uint32_t id;
    SOCKET   sock;
    uint32_t received;     /* broj potvrdjenih (ACK) poruka */
    bool     is_waiting;   /* poslao RECEIVE, ceka ASSIGN */
    bool     has_msg;      /* trenutno drzi poruku koja ceka ACK */
    Message  in_flight;    /* ta poruka (vazi samo ako has_msg) */
    struct ConsumerEntry* next;
} ConsumerEntry;

typedef struct {
    ConsumerEntry* head;
    int count;
    CRITICAL_SECTION cs;
} ConsumerList;

void           clist_init(ConsumerList* l);
ConsumerEntry* clist_add(ConsumerList* l, uint32_t id, SOCKET s);  /* NULL ako id vec postoji */
ConsumerEntry* clist_find(ConsumerList* l, uint32_t id);           /* NULL ako ne postoji */
void           clist_remove(ConsumerList* l, uint32_t id);
int            clist_snapshot(ConsumerList* l, ConsumerInfo* out, int max); /* host order; vraca broj upisanih */
void           clist_lock(ConsumerList* l);
void           clist_unlock(ConsumerList* l);
void           clist_destroy(ConsumerList* l);
