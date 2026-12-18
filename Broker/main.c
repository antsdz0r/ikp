/* Broker - implementira: LUKA */
#include "common.h"
#include "net.h"
#include "queue.h"
#include "consumer_list.h"
#include <stdio.h>

static Queue        g_queue;
static ConsumerList g_consumers;
static volatile LONG g_next_msg_id = 1;   /* InterlockedIncrement(&g_next_msg_id) */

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

/* TODO (Luka): accept niti za svaki port + nit po klijentu:
 *   producer:  SEND -> dodeli msg_id, queue_push
 *   consumer:  RECEIVE -> is_waiting = 1;  ACK -> proveri msg_id, message_free, received++
 *              pad pre ACK-a -> queue_push_front(in_flight), clist_remove
 *   LB:        CONSUMER_STATUS -> clist_snapshot, htonl, posalji
 *              ASSIGN(X) -> provere, queue_pop, in_flight, is_waiting = 0, DELIVER consumeru X
 *   svi:       QUEUE_STATUS -> queue_count
 * Pravilo: nikad send/recv dok drzis lock.
 */

int main(void)
{
    WSADATA wsa;
    if (WSAStartup(MAKEWORD(2, 2), &wsa) != 0) {
        printf("WSAStartup nije uspeo\n");
        return 1;
    }

    queue_init(&g_queue);
    clist_init(&g_consumers);

    SOCKET producer_listen = create_listen_socket(PRODUCER_PORT);
    SOCKET consumer_listen = create_listen_socket(CONSUMER_PORT);
    SOCKET lb_listen       = create_listen_socket(LB_PORT);
    if (producer_listen == INVALID_SOCKET || consumer_listen == INVALID_SOCKET ||
        lb_listen == INVALID_SOCKET) {
        WSACleanup();
        return 1;
    }

    /* TODO (Luka): pokreni accept niti */

    printf("Broker radi. Enter za gasenje...\n");
    getchar();

    /* TODO (Luka): uredno gasenje niti i klijentskih socketa */
    closesocket(producer_listen);
    closesocket(consumer_listen);
    closesocket(lb_listen);
    clist_destroy(&g_consumers);
    queue_destroy(&g_queue);
    WSACleanup();
    return 0;
}
