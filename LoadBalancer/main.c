/* Load Balancer (administratorski proces) - implementira: DUSAN
 *
 *   LoadBalancer.exe        ispisuje svaku dodelu i tabelu consumera
 *   LoadBalancer.exe -q     tiho (koristi ga StressTest)
 *
 * Petlja:
 *   QUEUE_STATUS     -> ima li poruka u redu
 *   CONSUMER_STATUS  -> ko postoji, koliko je preuzeo, ko ceka
 *   Round Robin      -> svakom ko ceka, redom posle poslednjeg izabranog, ASSIGN
 *   posle SVAKOG ASSIGN-a procita odgovor (MSG_ASSIGN ili MSG_ERROR)
 */
#include "common.h"
#include "net.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

static bool g_quiet = false;

/* Posalje zahtev bez payload-a i primi odgovor. 1 ok, <= 0 veza pukla. */
static int request(SOCKET s, MsgType type, uint32_t consumer_id, MsgHeader* hdr, char** payload)
{
    if (send_msg(s, type, 0, consumer_id, NULL, 0) != 1) return -1;
    return recv_msg(s, hdr, payload);
}

/* -1 = veza pukla */
static int get_queue_count(SOCKET s)
{
    MsgHeader hdr;
    char* p;
    if (request(s, MSG_QUEUE_STATUS, 0, &hdr, &p) != 1) return -1;

    int n = 0;
    if (hdr.type == MSG_QUEUE_STATUS && hdr.payload_len == sizeof(uint32_t)) {
        uint32_t v;
        memcpy(&v, p, sizeof(v));
        n = (int)ntohl(v);
    }
    free(p);
    return n;
}

/* Popuni out[] (host order). Vraca broj consumera, -1 = veza pukla. */
static int get_consumers(SOCKET s, ConsumerInfo* out, int max)
{
    MsgHeader hdr;
    char* p;
    if (request(s, MSG_CONSUMER_STATUS, 0, &hdr, &p) != 1) return -1;

    int n = 0;
    if (hdr.type == MSG_CONSUMER_STATUS && hdr.payload_len >= sizeof(uint32_t)) {
        uint32_t* w = (uint32_t*)p;          /* payload = count, pa count * 3 uint32_t */
        uint32_t count = ntohl(w[0]);
        uint32_t fits = (hdr.payload_len - 4) / sizeof(ConsumerInfo);
        if (count > fits) count = fits;      /* zastita od neispravne duzine */
        for (uint32_t i = 0; i < count && n < max; i++, n++) {
            out[n].consumer_id = ntohl(w[1 + i * 3 + 0]);
            out[n].received    = ntohl(w[1 + i * 3 + 1]);
            out[n].is_waiting  = ntohl(w[1 + i * 3 + 2]);
        }
    }
    free(p);
    return n;
}

static int cmp_id(const void* a, const void* b)
{
    uint32_t x = ((const ConsumerInfo*)a)->consumer_id;
    uint32_t y = ((const ConsumerInfo*)b)->consumer_id;
    return (x > y) - (x < y);
}

static void print_table(const ConsumerInfo* c, int n, int queued)
{
    printf("\n  consumer_id | received | ceka\n");
    printf("  ------------+----------+-----\n");
    for (int i = 0; i < n; i++)
        printf("  %11u | %8u | %s\n", c[i].consumer_id, c[i].received,
               c[i].is_waiting ? "da" : "ne");
    printf("  u redu: %d poruka\n\n", queued);
}

int main(int argc, char* argv[])
{
    if (argc >= 2 && strcmp(argv[1], "-q") == 0) g_quiet = true;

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

    ConsumerInfo cons[MAX_CONSUMERS];
    uint32_t last_id = 0;            /* poslednji kome je dodeljena poruka (Round Robin) */
    DWORD last_print = 0;
    bool changed = true;             /* da li tabelu treba ponovo ispisati */
    int last_n = -1;

    for (;;) {
        int queued = get_queue_count(s);
        if (queued < 0) break;

        int n = get_consumers(s, cons, MAX_CONSUMERS);
        if (n < 0) break;
        qsort(cons, n, sizeof(ConsumerInfo), cmp_id);   /* RR ide redom po ID-u */

        if (n != last_n) { changed = true; last_n = n; }   /* neko se povezao ili odvezao */
        if (!g_quiet && changed && GetTickCount() - last_print >= 1000) {
            print_table(cons, n, queued);
            last_print = GetTickCount();
            changed = false;
        }

        /* Round Robin: prvi koji ceka sa ID-em vecim od last_id, pa ukrug. */
        int start = 0;
        while (start < n && cons[start].consumer_id <= last_id) start++;

        int assigned = 0;
        for (int k = 0; k < n && queued > 0; k++) {
            ConsumerInfo* c = &cons[(start + k) % n];
            if (!c->is_waiting) continue;

            MsgHeader hdr;
            char* p;
            if (request(s, MSG_ASSIGN, c->consumer_id, &hdr, &p) != 1) goto disconnected;

            if (hdr.type == MSG_ASSIGN) {
                if (!g_quiet) printf("poruka #%u -> consumer %u\n", hdr.msg_id, c->consumer_id);
                last_id = c->consumer_id;
                queued--;
                assigned++;
                changed = true;
            } else if (hdr.type == MSG_ERROR) {
                /* npr. consumer se u medjuvremenu odvezao, ili je red ispraznio neko drugi */
                char text[MAX_PAYLOAD + 1];           /* payload nema '\0' na kraju */
                memcpy(text, p ? p : "", hdr.payload_len);
                text[hdr.payload_len] = '\0';
                if (!g_quiet) printf("ASSIGN %u odbijen: %s\n", c->consumer_id, text);
                if (strstr(text, "prazan")) queued = 0;
            }
            free(p);
        }

        /* Spava samo kad nema posla: red prazan -> 50 ms, poruke ima ali niko ne ceka -> 1 ms. */
        if (assigned == 0) Sleep(queued > 0 ? 1 : 50);
    }

disconnected:
    printf("Veza sa Brokerom je prekinuta\n");
    closesocket(s);
    WSACleanup();
    return 0;
}
