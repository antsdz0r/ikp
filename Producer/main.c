/* Producer - implementira: DUSAN */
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

    SOCKET s = connect_to_broker(PRODUCER_PORT);
    if (s == INVALID_SOCKET) {
        WSACleanup();
        return 1;
    }
    printf("Povezan na Broker (port %d)\n", PRODUCER_PORT);

    /* TODO (Dusan):
     *   rucni rezim: citaj liniju sa tastature -> send_msg(MSG_SEND)
     *   automatski rezim: posalji N poruka ("poruka 1", "poruka 2", ...)
     */

    closesocket(s);
    WSACleanup();
    return 0;
}
