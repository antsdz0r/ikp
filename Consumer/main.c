/* Consumer - implementira: DUSAN
 *
 *   Consumer.exe <consumer_id> [obrada_ms]
 *
 * Petlja: RECEIVE -> ceka DELIVER -> ispise poruku -> (obrada) -> ACK.
 * Kod sebe uvek drzi najvise jednu poruku. Ako se ugasi pre ACK-a,
 * Broker tu poruku vraca na pocetak reda.
 */
#include "common.h"
#include "net.h"
#include <stdio.h>
#include <stdlib.h>

int main(int argc, char* argv[])
{
    if (argc < 2) {
        printf("Upotreba: Consumer.exe <consumer_id> [obrada_ms]\n");
        return 1;
    }
    char* end;
    unsigned long id = strtoul(argv[1], &end, 10);
    if (*end != '\0' || id == 0 || id > 0xFFFFFFFFul) {
        printf("consumer_id mora biti ceo broj veci od 0\n");
        return 1;
    }
    uint32_t my_id = (uint32_t)id;
    int work_ms = (argc >= 3) ? atoi(argv[2]) : 0;
    printf("Consumer ID = %u, obrada = %d ms\n", my_id, work_ms);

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

    uint32_t received = 0;
    for (;;) {
        if (send_msg(s, MSG_RECEIVE, 0, my_id, NULL, 0) != 1) {
            printf("Slanje RECEIVE nije uspelo\n");
            break;
        }

        /* Na ovaj socket pise samo Broker kad salje DELIVER (dogovor iz protokola). */
        MsgHeader hdr;
        char* payload;
        int r = recv_msg(s, &hdr, &payload);
        if (r == 0) { printf("Broker je zatvorio vezu (ugasen je, ili je ID %u vec zauzet)\n", my_id); break; }
        if (r < 0)  { printf("Greska pri prijemu: %d\n", WSAGetLastError()); break; }

        if (hdr.type != MSG_DELIVER) {
            printf("Neocekivan tip poruke %u, ignorisano\n", hdr.type);
            free(payload);
            continue;
        }

        printf("[#%u] %.*s\n", hdr.msg_id, (int)hdr.payload_len, payload ? payload : "");
        free(payload);

        if (work_ms > 0) Sleep(work_ms);    /* simulacija obrade */

        if (send_msg(s, MSG_ACK, hdr.msg_id, my_id, NULL, 0) != 1) {
            printf("Slanje ACK nije uspelo\n");
            break;
        }
        received++;
    }

    printf("Consumer %u: ukupno preuzeto %u poruka\n", my_id, received);
    closesocket(s);
    WSACleanup();
    return 0;
}
