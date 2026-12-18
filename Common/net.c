#include "net.h"
#include <stdio.h>
#include <stdlib.h>

int send_all(SOCKET s, const char* buf, int len)
{
    /* TODO (Dusan): petlja dok se ne posalje svih len bajtova */
    (void)s; (void)buf; (void)len;
    return -1;
}

int recv_all(SOCKET s, char* buf, int len)
{
    /* TODO (Dusan): petlja dok se ne primi svih len bajtova; 0 ako recv vrati 0 */
    (void)s; (void)buf; (void)len;
    return -1;
}

int send_msg(SOCKET s, MsgType type, uint32_t msg_id, uint32_t consumer_id,
             const void* payload, uint32_t payload_len)
{
    /* TODO (Dusan): napuni MsgHeader (htonl), send_all(header), send_all(payload) */
    (void)s; (void)type; (void)msg_id; (void)consumer_id; (void)payload; (void)payload_len;
    return -1;
}

int recv_msg(SOCKET s, MsgHeader* hdr, char** payload)
{
    /* TODO (Dusan): recv_all(header), ntohl, proveri MAX_PAYLOAD, malloc + recv_all(payload) */
    (void)s; (void)hdr;
    *payload = NULL;
    return -1;
}

SOCKET connect_to_broker(uint16_t port)
{
    SOCKET s = socket(AF_INET, SOCK_STREAM, IPPROTO_TCP);
    if (s == INVALID_SOCKET) {
        printf("socket() greska: %d\n", WSAGetLastError());
        return INVALID_SOCKET;
    }

    struct sockaddr_in addr;
    memset(&addr, 0, sizeof(addr));
    addr.sin_family = AF_INET;
    addr.sin_port = htons(port);
    inet_pton(AF_INET, BROKER_ADDR, &addr.sin_addr);

    if (connect(s, (struct sockaddr*)&addr, sizeof(addr)) == SOCKET_ERROR) {
        printf("connect() na port %u nije uspeo: %d\n", port, WSAGetLastError());
        closesocket(s);
        return INVALID_SOCKET;
    }
    return s;
}
