/* Producer - implementira: DUSAN
 *
 *   Producer.exe        rucni rezim: svaka uneta linija je jedna poruka
 *   Producer.exe N      automatski rezim: posalje "poruka 1" ... "poruka N" i izadje
 *
 * Komande u rucnom rezimu: /status (broj poruka u redu), /kraj
 */
#include "common.h"
#include "net.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

/* QUEUE_STATUS je jedini zahtev na koji Broker odgovara Produceru. */
static void print_queue_status(SOCKET s)
{
    if (send_msg(s, MSG_QUEUE_STATUS, 0, 0, NULL, 0) != 1) {
        printf("Slanje QUEUE_STATUS nije uspelo\n");
        return;
    }
    MsgHeader hdr;
    char* payload;
    if (recv_msg(s, &hdr, &payload) != 1) {
        printf("Broker nije odgovorio na QUEUE_STATUS\n");
        return;
    }
    if (hdr.type == MSG_QUEUE_STATUS && hdr.payload_len == sizeof(uint32_t)) {
        uint32_t n;
        memcpy(&n, payload, sizeof(n));
        printf("U redu: %u poruka\n", (unsigned)ntohl(n));
    } else if (hdr.type == MSG_ERROR) {
        printf("Broker: %.*s\n", (int)hdr.payload_len, payload ? payload : "");
    }
    free(payload);
}

static int send_text(SOCKET s, const char* text)
{
    uint32_t len = (uint32_t)strlen(text);
    if (len > MAX_PAYLOAD) {
        printf("Poruka je duza od %d bajtova, nije poslata\n", MAX_PAYLOAD);
        return 1;            /* nije greska veze, nastavljamo */
    }
    return send_msg(s, MSG_SEND, 0, 0, text, len);
}

static void manual_mode(SOCKET s)
{
    char line[MAX_PAYLOAD + 2];   /* + '\n' i '\0' */

    printf("Unesi poruku i Enter. Komande: /status, /kraj\n");
    while (printf("> "), fgets(line, sizeof(line), stdin) != NULL) {
        line[strcspn(line, "\r\n")] = '\0';

        if (line[0] == '\0') continue;
        if (strcmp(line, "/kraj") == 0) break;
        if (strcmp(line, "/status") == 0) { print_queue_status(s); continue; }

        if (send_text(s, line) != 1) {
            printf("Veza sa Brokerom je prekinuta\n");
            break;
        }
    }
}

static void auto_mode(SOCKET s, int n)
{
    char text[64];
    int sent = 0;
    for (int i = 1; i <= n; i++) {
        sprintf(text, "poruka %d", i);
        if (send_text(s, text) != 1) {
            printf("Veza sa Brokerom je prekinuta posle %d poruka\n", sent);
            return;
        }
        sent++;
    }
    printf("Poslato %d poruka\n", sent);
    print_queue_status(s);
}

int main(int argc, char* argv[])
{
    int auto_count = 0;
    if (argc >= 2) {
        auto_count = atoi(argv[1]);
        if (auto_count <= 0) {
            printf("Upotreba: Producer.exe [broj_poruka]\n");
            return 1;
        }
    }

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

    if (auto_count > 0) auto_mode(s, auto_count);
    else                manual_mode(s);

    shutdown(s, SD_SEND);    /* Broker dobije recv = 0 tek posto procita sve poslato */
    closesocket(s);
    WSACleanup();
    return 0;
}
