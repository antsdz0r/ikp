/* Consumer - implementira: DUSAN */
#include "common.h"
#include "net.h"
#include <stdio.h>
#include <stdlib.h>

int main(int argc, char* argv[])
{
    if (argc < 2) {
        printf("Upotreba: Consumer.exe <consumer_id>\n");
        return 1;
    }
    uint32_t my_id = (uint32_t)atoi(argv[1]);
    printf("Consumer ID = %u\n", my_id);

    WSADATA wsa;
    if (WSAStartup(MAKEWORD(2, 2), &wsa) != 0) {
        printf("WSAStartup nije uspeo\n");
        return 1;
    }

    SOCKET s = connect_to_broker(CONSUMER_PORT);
    if (s == INVALID_SOCKET) {
        WSACleanup();
        return 1;
    }
    printf("Povezan na Broker (port %d)\n", CONSUMER_PORT);

    /* TODO (Dusan): petlja
     *   send_msg(MSG_RECEIVE, consumer_id = my_id)
     *   recv_msg -> MSG_DELIVER -> ispisi poruku
     *   (opciono Sleep da simulira obradu)
     *   send_msg(MSG_ACK, msg_id)
     */
    (void)my_id;

    closesocket(s);
    WSACleanup();
    return 0;
}
