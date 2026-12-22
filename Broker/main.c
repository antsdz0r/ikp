/* Broker - implementira: LUKA */
#include "common.h"
#include "net.h"
#include "queue.h"
#include "consumer_list.h"
#include <stdio.h>
#include <stdlib.h>

#define MAX_CLIENTS 256

static Queue        g_queue;
static ConsumerList g_consumers;
static volatile LONG g_next_msg_id = 0;    /* InterlockedIncrement -> prvi ID je 1 */

static volatile LONG g_running = 1;        /* 0 = gasimo se */
static volatile LONG g_active_clients = 0; /* broj zivih klijentskih niti */

/* ---------- Evidencija svih klijentskih socketa (da ih zatvorimo pri gasenju) ---------- */

static SOCKET           g_clients[MAX_CLIENTS];
static int              g_client_count = 0;
static CRITICAL_SECTION g_clients_cs;

static bool clients_add(SOCKET s)
{
    bool ok = false;
    EnterCriticalSection(&g_clients_cs);
    if (g_client_count < MAX_CLIENTS) {
        g_clients[g_client_count++] = s;
        ok = true;
    }
    LeaveCriticalSection(&g_clients_cs);
    return ok;
}

static void clients_remove(SOCKET s)
{
    EnterCriticalSection(&g_clients_cs);
    for (int i = 0; i < g_client_count; i++) {
        if (g_clients[i] == s) {
            g_clients[i] = g_clients[--g_client_count];  /* poslednji na njegovo mesto */
            break;
        }
    }
    LeaveCriticalSection(&g_clients_cs);
}

static void clients_shutdown_all(void)
{
    /* Samo shutdown: recv u klijentskim nitima tada vrati 0 i niti same zatvore svoj socket. */
    EnterCriticalSection(&g_clients_cs);
    for (int i = 0; i < g_client_count; i++)
        shutdown(g_clients[i], SD_BOTH);
    LeaveCriticalSection(&g_clients_cs);
}

/* ---------- Kontekst koji svaka klijentska nit dobija ---------- */

typedef struct {
    SOCKET      sock;
    const char* role;   /* "Producer", "Consumer", "LB" */
    char        addr[INET_ADDRSTRLEN];
    uint16_t    port;
} ClientCtx;

static void client_finish(ClientCtx* ctx)
{
    printf("[%s] %s:%u odvezan\n", ctx->role, ctx->addr, ctx->port);
    clients_remove(ctx->sock);
    closesocket(ctx->sock);
    free(ctx);
    InterlockedDecrement(&g_active_clients);
}

/* ---------- Pomocne funkcije za odgovore ---------- */

static void send_error(SOCKET s, const char* text)
{
    send_msg(s, MSG_ERROR, 0, 0, text, (uint32_t)strlen(text));
}

static void send_queue_status(SOCKET s)
{
    uint32_t n = htonl((uint32_t)queue_count(&g_queue));
    send_msg(s, MSG_QUEUE_STATUS, 0, 0, &n, sizeof(n));
}

/* ---------- Handleri: po jedna nit za svakog povezanog klijenta ---------- */

/*
 * Redosled zakljucavanja (protiv deadlocka): uvek PRVO lista consumera, PA red.
 * queue_* funkcije same zakljucavaju red, pa je dovoljno da ih zoves dok drzis
 * clist_lock, a nikad obrnuto.
 */

static DWORD WINAPI producer_thread(LPVOID param)
{
    ClientCtx* ctx = (ClientCtx*)param;
    MsgHeader hdr;
    char* payload;

    while (recv_msg(ctx->sock, &hdr, &payload) == 1) {
        switch (hdr.type) {
        case MSG_SEND: {
            if (hdr.payload_len == 0 || payload == NULL) {
                printf("[Producer] prazna poruka, odbacena\n");
                break;
            }
            Message m;
            m.msg_id = (uint32_t)InterlockedIncrement(&g_next_msg_id);
            m.len = hdr.payload_len;
            m.data = payload;
            payload = NULL;                 /* od sada podatke drzi red, ne oslobadjamo ih */
            queue_push(&g_queue, &m);
            printf("[Producer] poruka #%u (%u B) u redu, u redu ih je %d\n",
                   m.msg_id, m.len, queue_count(&g_queue));
            break;
        }
        case MSG_QUEUE_STATUS:
            send_queue_status(ctx->sock);
            break;
        default:
            send_error(ctx->sock, "Producer sme da salje samo SEND i QUEUE_STATUS");
            break;
        }
        free(payload);                      /* free(NULL) je bezbedan */
    }

    client_finish(ctx);
    return 0;
}

static DWORD WINAPI consumer_thread(LPVOID param)
{
    ClientCtx* ctx = (ClientCtx*)param;
    MsgHeader hdr;
    char* payload;
    uint32_t my_id = 0;                     /* saznajemo ga iz prvog RECEIVE */
    bool keep_going = true;

    /*
     * Pravilo: ova nit NIKAD ne salje nista na socket consumera. Jedino LB nit
     * salje DELIVER, pa dve niti nikad ne pisu u isti socket istovremeno.
     * Greske consumera se samo ispisuju u konzoli Brokera.
     */
    while (keep_going && recv_msg(ctx->sock, &hdr, &payload) == 1) {
        free(payload);                      /* consumer nikad ne salje korisne podatke */
        payload = NULL;

        switch (hdr.type) {
        case MSG_RECEIVE: {
            if (my_id == 0 && hdr.consumer_id == 0) {
                printf("[Consumer] ID 0 nije dozvoljen, prekidam vezu\n");
                keep_going = false;
                break;
            }
            clist_lock(&g_consumers);
            if (my_id == 0) {
                if (clist_add(&g_consumers, hdr.consumer_id, ctx->sock) == NULL) {
                    clist_unlock(&g_consumers);
                    printf("[Consumer] ID %u je vec zauzet, prekidam vezu\n", hdr.consumer_id);
                    keep_going = false;
                    break;
                }
                my_id = hdr.consumer_id;
                printf("[Consumer] %s:%u je consumer %u\n", ctx->addr, ctx->port, my_id);
            }
            ConsumerEntry* c = clist_find(&g_consumers, my_id);
            if (c != NULL) {
                if (c->has_msg)
                    printf("[Consumer %u] RECEIVE pre ACK-a za #%u, ignorisano\n",
                           my_id, c->in_flight.msg_id);
                else
                    c->is_waiting = true;
            }
            clist_unlock(&g_consumers);
            break;
        }
        case MSG_ACK: {
            bool ok = false;
            clist_lock(&g_consumers);
            ConsumerEntry* c = (my_id != 0) ? clist_find(&g_consumers, my_id) : NULL;
            if (c != NULL && c->has_msg && c->in_flight.msg_id == hdr.msg_id) {
                message_free(&c->in_flight);
                c->has_msg = false;
                c->received++;
                ok = true;
            }
            clist_unlock(&g_consumers);

            if (ok) printf("[Consumer %u] ACK #%u, poruka obrisana\n", my_id, hdr.msg_id);
            else    printf("[Consumer %u] neispravan ACK #%u, ignorisano\n", my_id, hdr.msg_id);
            break;
        }
        default:
            printf("[Consumer %u] neocekivan tip poruke %u, ignorisano\n", my_id, hdr.type);
            break;
        }
    }

    /* Odjava ili pad: ako je drzao poruku bez ACK-a, ona se vraca na POCETAK reda. */
    if (my_id != 0) {
        clist_lock(&g_consumers);
        ConsumerEntry* c = clist_find(&g_consumers, my_id);
        if (c != NULL && c->has_msg) {
            printf("[Consumer %u] odvezan bez ACK-a, poruka #%u vracena u red\n",
                   my_id, c->in_flight.msg_id);
            queue_push_front(&g_queue, &c->in_flight);   /* red preuzima podatke */
            c->has_msg = false;
        }
        clist_remove(&g_consumers, my_id);
        clist_unlock(&g_consumers);
    }

    client_finish(ctx);
    return 0;
}

static void handle_consumer_status(SOCKET lb)
{
    ConsumerInfo infos[MAX_CONSUMERS];
    int n = clist_snapshot(&g_consumers, infos, MAX_CONSUMERS);

    /* payload = uint32_t count, pa n puta ConsumerInfo; sve u network order */
    uint32_t buf[1 + MAX_CONSUMERS * 3];
    buf[0] = htonl((uint32_t)n);
    for (int i = 0; i < n; i++) {
        buf[1 + i * 3 + 0] = htonl(infos[i].consumer_id);
        buf[1 + i * 3 + 1] = htonl(infos[i].received);
        buf[1 + i * 3 + 2] = htonl(infos[i].is_waiting);
    }
    send_msg(lb, MSG_CONSUMER_STATUS, 0, 0, buf,
             (uint32_t)(sizeof(uint32_t) + n * sizeof(ConsumerInfo)));
}

static void handle_assign(SOCKET lb, uint32_t target)
{
    const char* err = NULL;
    uint32_t assigned_id = 0;

    clist_lock(&g_consumers);
    ConsumerEntry* c = clist_find(&g_consumers, target);
    Message m;
    if (c == NULL)               err = "ASSIGN: taj consumer ne postoji";
    else if (!c->is_waiting)     err = "ASSIGN: taj consumer ne ceka poruku";
    else if (!queue_pop(&g_queue, &m)) err = "ASSIGN: red je prazan";
    else {
        c->in_flight = m;
        c->has_msg = true;
        c->is_waiting = false;
        assigned_id = m.msg_id;
        /*
         * IZUZETAK od pravila "nema send pod lockom", namerno:
         * consumer uvek ima najvise JEDNU poruku (RECEIVE pre ACK-a se ignorise),
         * a poruka je najvise MAX_PAYLOAD bajtova, pa mu TCP bafer nikad nije pun
         * i ovaj send ne moze da blokira. Zauzvrat consumer nit ne moze da zatvori
         * socket dok mi saljemo, pa poruka nikad ne ode pogresnom klijentu.
         * Ako send ne uspe, consumer je pao: njegova nit ce vratiti poruku u red.
         */
        send_msg(c->sock, MSG_DELIVER, m.msg_id, c->id, m.data, m.len);
    }
    clist_unlock(&g_consumers);

    /* Odgovor LB-u ide van locka. */
    if (err != NULL) {
        send_error(lb, err);
    } else {
        printf("[LB] poruka #%u dodeljena consumeru %u\n", assigned_id, target);
        send_msg(lb, MSG_ASSIGN, assigned_id, target, NULL, 0);   /* potvrda */
    }
}

static DWORD WINAPI lb_thread(LPVOID param)
{
    ClientCtx* ctx = (ClientCtx*)param;
    MsgHeader hdr;
    char* payload;

    while (recv_msg(ctx->sock, &hdr, &payload) == 1) {
        switch (hdr.type) {
        case MSG_CONSUMER_STATUS: handle_consumer_status(ctx->sock);           break;
        case MSG_ASSIGN:          handle_assign(ctx->sock, hdr.consumer_id);   break;
        case MSG_QUEUE_STATUS:    send_queue_status(ctx->sock);                break;
        default:
            send_error(ctx->sock, "LB sme da salje CONSUMER_STATUS, ASSIGN i QUEUE_STATUS");
            break;
        }
        free(payload);
    }

    client_finish(ctx);
    return 0;
}

/* ---------- Accept niti: po jedna za svaki listen socket ---------- */

typedef struct {
    SOCKET                 listen_sock;
    const char*            role;
    LPTHREAD_START_ROUTINE handler;
} Listener;

static DWORD WINAPI accept_thread(LPVOID param)
{
    Listener* l = (Listener*)param;

    while (g_running) {
        struct sockaddr_in addr;
        int addr_len = sizeof(addr);
        SOCKET s = accept(l->listen_sock, (struct sockaddr*)&addr, &addr_len);

        if (s == INVALID_SOCKET) {
            if (!g_running) break;            /* listen socket zatvoren pri gasenju */
            printf("[%s] accept greska: %d\n", l->role, WSAGetLastError());
            continue;
        }

        ClientCtx* ctx = (ClientCtx*)malloc(sizeof(ClientCtx));
        if (ctx == NULL) {
            printf("[%s] nema memorije, odbijen klijent\n", l->role);
            closesocket(s);
            continue;
        }
        if (!clients_add(s)) {
            printf("[%s] previse klijenata, odbijen\n", l->role);
            free(ctx);
            closesocket(s);
            continue;
        }
        /* Iskljuci Nagle i na strani Brokera (isto kao connect_to_broker kod klijenata):
         * odgovori su male poruke i treba da odu odmah. */
        BOOL nodelay = TRUE;
        setsockopt(s, IPPROTO_TCP, TCP_NODELAY, (const char*)&nodelay, sizeof(nodelay));

        ctx->sock = s;
        ctx->role = l->role;
        ctx->port = ntohs(addr.sin_port);
        inet_ntop(AF_INET, &addr.sin_addr, ctx->addr, sizeof(ctx->addr));
        printf("[%s] %s:%u povezan\n", ctx->role, ctx->addr, ctx->port);

        InterlockedIncrement(&g_active_clients);
        HANDLE h = CreateThread(NULL, 0, l->handler, ctx, 0, NULL);
        if (h == NULL) {
            printf("[%s] CreateThread nije uspeo: %lu\n", l->role, GetLastError());
            client_finish(ctx);
            continue;
        }
        CloseHandle(h);   /* nit radi dalje sama; pri gasenju je cekamo preko g_active_clients */
    }
    return 0;
}

static SOCKET create_listen_socket(uint16_t port)
{
    SOCKET s = socket(AF_INET, SOCK_STREAM, IPPROTO_TCP);
    if (s == INVALID_SOCKET) return INVALID_SOCKET;

    struct sockaddr_in addr;
    memset(&addr, 0, sizeof(addr));
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = INADDR_ANY;
    addr.sin_port = htons(port);

    if (bind(s, (struct sockaddr*)&addr, sizeof(addr)) == SOCKET_ERROR ||
        listen(s, SOMAXCONN) == SOCKET_ERROR) {
        printf("bind/listen na port %u nije uspeo: %d\n", port, WSAGetLastError());
        closesocket(s);
        return INVALID_SOCKET;
    }
    printf("Slusam na portu %u\n", port);
    return s;
}

int main(void)
{
    WSADATA wsa;
    if (WSAStartup(MAKEWORD(2, 2), &wsa) != 0) {
        printf("WSAStartup nije uspeo\n");
        return 1;
    }

    InitializeCriticalSection(&g_clients_cs);
    queue_init(&g_queue);
    clist_init(&g_consumers);

    Listener listeners[3] = {
        { create_listen_socket(PRODUCER_PORT), "Producer", producer_thread },
        { create_listen_socket(CONSUMER_PORT), "Consumer", consumer_thread },
        { create_listen_socket(LB_PORT),       "LB",       lb_thread       },
    };

    HANDLE accept_threads[3] = { NULL, NULL, NULL };
    bool ok = true;
    for (int i = 0; i < 3; i++) {
        if (listeners[i].listen_sock == INVALID_SOCKET) { ok = false; break; }
        accept_threads[i] = CreateThread(NULL, 0, accept_thread, &listeners[i], 0, NULL);
        if (accept_threads[i] == NULL) { ok = false; break; }
    }

    if (ok) {
        printf("Broker radi. Enter za gasenje...\n");
        getchar();
    }

    /* ---------- Uredno gasenje ---------- */
    InterlockedExchange(&g_running, 0);

    for (int i = 0; i < 3; i++)          /* accept() u nitima tada vrati gresku i nit izadje */
        if (listeners[i].listen_sock != INVALID_SOCKET)
            closesocket(listeners[i].listen_sock);

    for (int i = 0; i < 3; i++)
        if (accept_threads[i] != NULL) {
            WaitForSingleObject(accept_threads[i], INFINITE);
            CloseHandle(accept_threads[i]);
        }

    clients_shutdown_all();              /* recv() u klijentskim nitima tada vrati 0 */
    for (int waited = 0; g_active_clients > 0 && waited < 3000; waited += 50)
        Sleep(50);
    if (g_active_clients > 0)
        printf("Upozorenje: %ld klijentskih niti se nije ugasilo\n", g_active_clients);

    clist_destroy(&g_consumers);
    queue_destroy(&g_queue);
    DeleteCriticalSection(&g_clients_cs);
    WSACleanup();
    printf("Broker ugasen.\n");
    return ok ? 0 : 1;
}
