#include "net.h"
#include <stdio.h>
#include <stdlib.h>

int send_all(SOCKET s, const char* buf, int len)
{
    int sent = 0;
    while (sent < len) {
        int r = send(s, buf + sent, len - sent, 0);
        if (r == SOCKET_ERROR) return -1;
        sent += r;
    }
    return len;
}

int recv_all(SOCKET s, char* buf, int len)
{
    int received = 0;
    while (received < len) {
        int r = recv(s, buf + received, len - received, 0);
        if (r == 0) return 0;               /* druga strana zatvorila vezu */
        if (r == SOCKET_ERROR) return -1;
        received += r;
    }
    return len;
}

int send_msg(SOCKET s, MsgType type, uint32_t msg_id, uint32_t consumer_id,
             const void* payload, uint32_t payload_len)
{
    if (payload_len > MAX_PAYLOAD) return -1;
    if (payload_len > 0 && payload == NULL) return -1;

    MsgHeader hdr;
    hdr.type        = htonl((uint32_t)type);
    hdr.msg_id      = htonl(msg_id);
    hdr.consumer_id = htonl(consumer_id);
    hdr.payload_len = htonl(payload_len);

    /* header i payload u jedan bafer, pa jedno slanje */
    char buf[sizeof(MsgHeader) + MAX_PAYLOAD];
    memcpy(buf, &hdr, sizeof(hdr));
    if (payload_len > 0)
        memcpy(buf + sizeof(hdr), payload, payload_len);

    int total = (int)(sizeof(hdr) + payload_len);
    return send_all(s, buf, total) == total ? 1 : -1;
}

int recv_msg(SOCKET s, MsgHeader* hdr, char** payload)
{
    *payload = NULL;

    int r = recv_all(s, (char*)hdr, sizeof(MsgHeader));
    if (r <= 0) return r;                   /* 0 = zatvoreno, -1 = greska */

    hdr->type        = ntohl(hdr->type);
    hdr->msg_id      = ntohl(hdr->msg_id);
    hdr->consumer_id = ntohl(hdr->consumer_id);
    hdr->payload_len = ntohl(hdr->payload_len);

    if (hdr->payload_len > MAX_PAYLOAD) return -1;   /* provera PRE malloc-a */
    if (hdr->payload_len == 0) return 1;

    char* data = (char*)malloc(hdr->payload_len);
    if (data == NULL) return -1;

    r = recv_all(s, data, (int)hdr->payload_len);
    if (r <= 0) {
        free(data);
        return r;
    }
    *payload = data;                        /* od sada ga oslobadja pozivalac */
    return 1;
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

    /* Iskljuci Nagle: klijenti salju male poruke jednu za drugom (npr. ACK pa RECEIVE),
     * a sa Nagle-om druga ceka potvrdu prve (delayed ACK i do 200 ms). */
    BOOL nodelay = TRUE;
    setsockopt(s, IPPROTO_TCP, TCP_NODELAY, (const char*)&nodelay, sizeof(nodelay));
    return s;
}
