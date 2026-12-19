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
static volatile LONG g_next_msg_id = 1;    /* InterlockedIncrement(&g_next_msg_id) */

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

/* PRIVREMENO: dok Dusanov recv_msg nije gotov, samo citamo sirove bajtove
 * da bismo videli kad se klijent odveze. Vraca broj bajtova, 0 (odvezan) ili -1. */
static int temp_recv_any(SOCKET s)
{
    char buf[512];
    int n = recv(s, buf, sizeof(buf), 0);
    return n == SOCKET_ERROR ? -1 : n;
}

static void client_finish(ClientCtx* ctx)
{
    printf("[%s] %s:%u odvezan\n", ctx->role, ctx->addr, ctx->port);
    clients_remove(ctx->sock);
    closesocket(ctx->sock);
    free(ctx);
    InterlockedDecrement(&g_active_clients);
}

/* ---------- Handleri: po jedna nit za svakog povezanog klijenta ---------- */

static DWORD WINAPI producer_thread(LPVOID param)
{
    ClientCtx* ctx = (ClientCtx*)param;

    /* TODO (Luka), kad stigne net.c:
     *   MsgHeader hdr; char* payload;
     *   while (recv_msg(ctx->sock, &hdr, &payload) == 1) {
     *       switch (hdr.type) {
     *       case MSG_SEND:         dodeli msg_id, queue_push
     *       case MSG_QUEUE_STATUS: posalji queue_count
     *       default:               MSG_ERROR
     *       }
     *       free(payload);
     *   }
     */
    int n;
    while ((n = temp_recv_any(ctx->sock)) > 0)
        printf("[Producer] primljeno %d bajtova\n", n);

    client_finish(ctx);
    return 0;
}

static DWORD WINAPI consumer_thread(LPVOID param)
{
    ClientCtx* ctx = (ClientCtx*)param;

    /* TODO (Luka), kad stigne net.c:
     *   uint32_t my_id = 0;   // saznajemo ga iz prvog RECEIVE
     *   while (recv_msg(...) == 1) {
     *       MSG_RECEIVE: ako je my_id 0 -> my_id = hdr.consumer_id, clist_add
     *                    lock, is_waiting = true, unlock
     *       MSG_ACK:     lock, proveri in_flight.msg_id == hdr.msg_id,
     *                    message_free, has_msg = false, received++, unlock
     *   }
     *   Pad/odjava: lock, ako has_msg -> queue_push_front(&in_flight), clist_remove, unlock
     */
    int n;
    while ((n = temp_recv_any(ctx->sock)) > 0)
        printf("[Consumer] primljeno %d bajtova\n", n);

    client_finish(ctx);
    return 0;
}

static DWORD WINAPI lb_thread(LPVOID param)
{
    ClientCtx* ctx = (ClientCtx*)param;

    /* TODO (Luka), kad stigne net.c:
     *   MSG_CONSUMER_STATUS: clist_snapshot -> htonl sva polja -> count + niz
     *   MSG_ASSIGN(X):       lock; X postoji, is_waiting, red nije prazan?
     *                        queue_pop -> in_flight, has_msg = true, is_waiting = false
     *                        zapamti X->sock i kopiju poruke; unlock
     *                        tek onda send_msg(MSG_DELIVER) consumeru X
     *                        (nikad send dok drzis lock!)
     *   MSG_QUEUE_STATUS:    queue_count
     */
    int n;
    while ((n = temp_recv_any(ctx->sock)) > 0)
        printf("[LB] primljeno %d bajtova\n", n);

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
