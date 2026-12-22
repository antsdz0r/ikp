/* StressTest - implementira: DUSAN
 *
 *   StressTest.exe [broj_consumera] [broj_poruka]      (podrazumevano 4 i 10000)
 *
 * Pre pokretanja mora da radi Broker (prazan red). StressTest sam pokrece
 * LoadBalancer.exe -q iz istog foldera, pa NE pokreci rucno drugi LoadBalancer.
 *
 * Tok:
 *   1. pokrene N consumer niti (ID 1001..1000+N) i jednu "padajucu" (ID 2000):
 *      ona primi jednu poruku i prekine vezu BEZ ACK-a
 *   2. pokrene LoadBalancer.exe -q
 *   3. producer posalje M poruka "stress <i>"
 *   4. ceka da sve stignu, pa proverava:
 *      - svaka poruka potvrdjena tacno jednom (nema gubitaka ni duplikata)
 *      - poruka koju je drzala padajuca nit je ponovo isporucena
 *      - red je na kraju prazan
 *      - received iz CONSUMER_STATUS Brokera == lokalno izbrojano
 *      - raspodela po consumerima (Round Robin -> priblizno jednaka)
 */
#include "common.h"
#include "net.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#define MAX_TEST_CONSUMERS 32
#define CRASH_ID           2000
#define FIRST_ID           1001

static int            g_total;          /* M */
static volatile LONG* g_seen;           /* g_seen[i] = koliko puta je "stress i" potvrdjena */
static volatile LONG  g_acked = 0;      /* ukupno potvrdjenih */
static volatile LONG  g_bad = 0;        /* neispravne poruke (pogresan format/indeks) */
static volatile LONG  g_crash_msg = 0;  /* indeks poruke koju je padajuca nit odnela */

typedef struct {
    uint32_t id;
    SOCKET   sock;
    LONG     count;                     /* koliko je ova nit potvrdila */
} TestConsumer;

/* "stress 123" -> 123, -1 ako format nije dobar */
static int parse_index(const char* p, uint32_t len)
{
    char buf[32];
    if (p == NULL || len == 0 || len >= sizeof(buf)) return -1;
    memcpy(buf, p, len);
    buf[len] = '\0';
    int idx;
    if (sscanf(buf, "stress %d", &idx) != 1 || idx < 1 || idx > g_total) return -1;
    return idx;
}

static DWORD WINAPI consumer_thread(LPVOID param)
{
    TestConsumer* tc = (TestConsumer*)param;
    MsgHeader hdr;
    char* p;

    for (;;) {
        if (send_msg(tc->sock, MSG_RECEIVE, 0, tc->id, NULL, 0) != 1) break;
        if (recv_msg(tc->sock, &hdr, &p) != 1) break;     /* main zatvara vezu na kraju */
        if (hdr.type != MSG_DELIVER) { free(p); continue; }

        int idx = parse_index(p, hdr.payload_len);
        free(p);
        if (idx < 0) InterlockedIncrement(&g_bad);
        else         InterlockedIncrement(&g_seen[idx]);

        if (send_msg(tc->sock, MSG_ACK, hdr.msg_id, tc->id, NULL, 0) != 1) break;
        InterlockedIncrement(&tc->count);
        InterlockedIncrement(&g_acked);
    }
    return 0;
}

/* Primi jednu poruku i prekine vezu bez ACK-a: Broker mora da je vrati u red. */
static DWORD WINAPI crashing_consumer(LPVOID param)
{
    (void)param;
    SOCKET s = connect_to_broker(CONSUMER_PORT);
    if (s == INVALID_SOCKET) return 1;

    MsgHeader hdr;
    char* p;
    if (send_msg(s, MSG_RECEIVE, 0, CRASH_ID, NULL, 0) == 1 && recv_msg(s, &hdr, &p) == 1) {
        if (hdr.type == MSG_DELIVER)
            InterlockedExchange(&g_crash_msg, parse_index(p, hdr.payload_len));
        free(p);
    }
    closesocket(s);                     /* "pad": nema ACK-a */
    return 0;
}

static PROCESS_INFORMATION start_load_balancer(void)
{
    PROCESS_INFORMATION pi;
    memset(&pi, 0, sizeof(pi));

    /* LoadBalancer.exe je u istom folderu kao StressTest.exe (x64\Debug) */
    char path[MAX_PATH];
    GetModuleFileNameA(NULL, path, MAX_PATH);
    char* slash = strrchr(path, '\\');
    if (slash) slash[1] = '\0'; else path[0] = '\0';

    char cmd[MAX_PATH + 32];
    sprintf(cmd, "\"%sLoadBalancer.exe\" -q", path);

    STARTUPINFOA si;
    memset(&si, 0, sizeof(si));
    si.cb = sizeof(si);
    if (!CreateProcessA(NULL, cmd, NULL, NULL, FALSE, 0, NULL, NULL, &si, &pi)) {
        printf("Ne mogu da pokrenem %s (greska %lu)\n", cmd, GetLastError());
        memset(&pi, 0, sizeof(pi));
    }
    return pi;
}

/* QUEUE_STATUS i CONSUMER_STATUS preko posebne LB veze (Broker dozvoljava vise LB veza). */
static int broker_queue_count(SOCKET lb)
{
    MsgHeader hdr;
    char* p;
    if (send_msg(lb, MSG_QUEUE_STATUS, 0, 0, NULL, 0) != 1 || recv_msg(lb, &hdr, &p) != 1) return -1;
    int n = -1;
    if (hdr.type == MSG_QUEUE_STATUS && hdr.payload_len == 4) {
        uint32_t v;
        memcpy(&v, p, 4);
        n = (int)ntohl(v);
    }
    free(p);
    return n;
}

static uint32_t broker_received(SOCKET lb, uint32_t id)
{
    MsgHeader hdr;
    char* p;
    uint32_t result = 0xFFFFFFFF;       /* nije nadjen */
    if (send_msg(lb, MSG_CONSUMER_STATUS, 0, 0, NULL, 0) != 1 || recv_msg(lb, &hdr, &p) != 1) return result;
    if (hdr.type == MSG_CONSUMER_STATUS && hdr.payload_len >= 4) {
        uint32_t* w = (uint32_t*)p;
        uint32_t count = ntohl(w[0]);
        for (uint32_t i = 0; i < count && 4 + (i + 1) * 12 <= hdr.payload_len; i++)
            if (ntohl(w[1 + i * 3]) == id) result = ntohl(w[1 + i * 3 + 1]);
    }
    free(p);
    return result;
}

int main(int argc, char* argv[])
{
    int n = (argc >= 2) ? atoi(argv[1]) : 4;
    g_total = (argc >= 3) ? atoi(argv[2]) : 10000;
    if (n < 1 || n > MAX_TEST_CONSUMERS || g_total < 1) {
        printf("Upotreba: StressTest.exe [consumera 1-%d] [poruka]\n", MAX_TEST_CONSUMERS);
        return 1;
    }
    g_seen = (volatile LONG*)calloc((size_t)g_total + 1, sizeof(LONG));
    if (g_seen == NULL) { printf("Nema memorije\n"); return 1; }

    WSADATA wsa;
    if (WSAStartup(MAKEWORD(2, 2), &wsa) != 0) { printf("WSAStartup nije uspeo\n"); return 1; }

    SOCKET lb = connect_to_broker(LB_PORT);
    if (lb == INVALID_SOCKET) { printf("Broker nije pokrenut\n"); return 1; }
    int before = broker_queue_count(lb);
    if (before != 0) {
        printf("U redu vec ima %d poruka; pokreni Broker iz pocetka pa ponovi test\n", before);
        return 1;
    }

    printf("StressTest: %d consumera, %d poruka\n", n, g_total);

    /* 1. consumeri */
    TestConsumer tc[MAX_TEST_CONSUMERS];
    HANDLE th[MAX_TEST_CONSUMERS];
    for (int i = 0; i < n; i++) {
        tc[i].id = FIRST_ID + i;
        tc[i].count = 0;
        tc[i].sock = connect_to_broker(CONSUMER_PORT);
        if (tc[i].sock == INVALID_SOCKET) return 1;
        th[i] = CreateThread(NULL, 0, consumer_thread, &tc[i], 0, NULL);
    }
    HANDLE crash = CreateThread(NULL, 0, crashing_consumer, NULL, 0, NULL);
    Sleep(300);                         /* da se svi prijave (prvi RECEIVE) pre nego sto krenu poruke */

    /* 2. Load Balancer */
    PROCESS_INFORMATION lbp = start_load_balancer();
    if (lbp.hProcess == NULL) return 1;

    /* 3. producer */
    DWORD t0 = GetTickCount();
    SOCKET prod = connect_to_broker(PRODUCER_PORT);
    if (prod == INVALID_SOCKET) return 1;
    char text[32];
    for (int i = 1; i <= g_total; i++) {
        sprintf(text, "stress %d", i);
        if (send_msg(prod, MSG_SEND, 0, 0, text, (uint32_t)strlen(text)) != 1) {
            printf("Producer: veza pukla kod poruke %d\n", i);
            break;
        }
    }
    printf("Producer: poslato %d poruka\n", g_total);

    /* 4. cekanje: prekid ako 10 s nema napretka */
    LONG last = -1;
    DWORD last_progress = GetTickCount();
    while (g_acked < g_total) {
        Sleep(500);
        LONG now = g_acked;
        if (now != last) { last = now; last_progress = GetTickCount(); }
        printf("  potvrdjeno %ld / %d\r", now, g_total);
        if (GetTickCount() - last_progress > 10000) { printf("\nNema napretka 10 s, prekidam\n"); break; }
    }
    DWORD elapsed = GetTickCount() - t0;
    printf("\n");

    WaitForSingleObject(crash, 2000);
    int queue_left = broker_queue_count(lb);

    /* ---------- provere ---------- */
    int lost = 0, dup = 0;
    for (int i = 1; i <= g_total; i++) {
        if (g_seen[i] == 0) lost++;
        if (g_seen[i] > 1)  dup++;
    }

    bool counts_match = true;
    LONG minc = tc[0].count, maxc = tc[0].count;
    printf("\n  consumer | lokalno | Broker\n");
    printf("  ---------+---------+-------\n");
    for (int i = 0; i < n; i++) {
        uint32_t b = broker_received(lb, tc[i].id);
        printf("  %8u | %7ld | %6u\n", tc[i].id, tc[i].count, b);
        if (b != (uint32_t)tc[i].count) counts_match = false;
        if (tc[i].count < minc) minc = tc[i].count;
        if (tc[i].count > maxc) maxc = tc[i].count;
    }

    LONG cm = g_crash_msg;
    bool crash_ok = (cm > 0 && g_seen[cm] == 1);

    printf("\nVreme: %lu ms (%.0f poruka/s)\n", elapsed, g_total * 1000.0 / (elapsed ? elapsed : 1));
    printf("Potvrdjeno:  %ld / %d\n", g_acked, g_total);
    printf("Izgubljeno:  %d\n", lost);
    printf("Duplikati:   %d\n", dup);
    printf("Neispravne:  %ld\n", g_bad);
    printf("U redu:      %d\n", queue_left);
    printf("Pad consumera pre ACK-a: poruka %ld %s\n", cm,
           crash_ok ? "ponovo isporucena" : "NIJE ponovo isporucena");
    printf("Broker received == lokalno: %s\n", counts_match ? "da" : "NE");
    printf("Raspodela: min %ld, max %ld (razlika %ld)\n", minc, maxc, maxc - minc);

    bool ok = lost == 0 && dup == 0 && g_bad == 0 && queue_left == 0 && crash_ok &&
              counts_match && g_acked == g_total;
    printf("\nREZULTAT: %s\n", ok ? "PROSAO" : "PAO");

    /* ---------- gasenje ---------- */
    TerminateProcess(lbp.hProcess, 0);
    CloseHandle(lbp.hProcess);
    CloseHandle(lbp.hThread);
    shutdown(prod, SD_BOTH);
    closesocket(prod);
    for (int i = 0; i < n; i++) shutdown(tc[i].sock, SD_BOTH);   /* recv u nitima vrati 0 */
    WaitForMultipleObjects(n, th, TRUE, 3000);
    for (int i = 0; i < n; i++) { closesocket(tc[i].sock); CloseHandle(th[i]); }
    CloseHandle(crash);
    closesocket(lb);
    WSACleanup();
    free((void*)g_seen);
    return ok ? 0 : 2;
}
