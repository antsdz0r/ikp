/* Load Balancer (administratorski proces) - implementira: DUSAN */
#include "common.h"
#include "net.h"
#include <stdio.h>
#include <stdlib.h>

int main(int argc, char* argv[])
{
    (void)argc; (void)argv;

    WSADATA wsa;
    if (WSAStartup(MAKEWORD(2, 2), &wsa) != 0) {
        printf("WSAStartup nije uspeo\n");
        return 1;
    }

    SOCKET s = connect_to_broker(LB_PORT);
    if (s == INVALID_SOCKET) {
        WSACleanup();
        return 1;
    }
    printf("Povezan na Broker (port %d)\n", LB_PORT);

    /* TODO (Dusan): petlja
     *   send_msg(MSG_CONSUMER_STATUS) -> recv_msg -> parsiraj count + ConsumerInfo[] (ntohl)
     *   od onih sa is_waiting == 1 izaberi sledeceg posle poslednjeg izabranog (Round Robin)
     *   send_msg(MSG_ASSIGN, consumer_id = izabrani)
     *   ispisi tabelu: consumer_id | received | is_waiting
     *   Sleep(50)
     */

    closesocket(s);
    WSACleanup();
    return 0;
}
