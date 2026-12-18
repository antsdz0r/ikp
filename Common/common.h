#pragma once
/*
 * common.h - zajednicki protokol (Korak 0).
 * Ovo je UGOVOR izmedju Brokera i klijenata.
 * Menja se SAMO uz dogovor obojice (Luka + Dusan).
 */

#ifndef WIN32_LEAN_AND_MEAN
#define WIN32_LEAN_AND_MEAN
#endif
#include <winsock2.h>
#include <ws2tcpip.h>
#include <windows.h>
#include <stdint.h>
#include <stdbool.h>

/* ---------- Mreza ---------- */
#define BROKER_ADDR     "127.0.0.1"
#define PRODUCER_PORT   27016   /* Producer -> Broker */
#define CONSUMER_PORT   27017   /* Consumer -> Broker */
#define LB_PORT         27018   /* Load Balancer -> Broker */

#define MAX_PAYLOAD     1024    /* najveca dozvoljena poruka u bajtovima */
#define MAX_CONSUMERS   64      /* najvise consumera u CONSUMER_STATUS odgovoru */

/* ---------- Tipovi poruka ---------- */
typedef enum {
    MSG_SEND = 1,        /* Producer -> Broker: nova poruka (payload = tekst)          */
    MSG_RECEIVE,         /* Consumer -> Broker: "hocu poruku" (consumer_id = moj ID)  */
    MSG_DELIVER,         /* Broker -> Consumer: sama poruka (msg_id + payload)        */
    MSG_ACK,             /* Consumer -> Broker: preuzeo sam msg_id                    */
    MSG_QUEUE_STATUS,    /* -> Broker: zahtev; odgovor: payload = uint32_t broj poruka */
    MSG_CONSUMER_STATUS, /* LB -> Broker: zahtev; odgovor: vidi format ispod          */
    MSG_ASSIGN,          /* LB -> Broker: "sledecu poruku daj consumeru consumer_id"  */
    MSG_ERROR            /* odgovor na neispravan zahtev (payload = tekst greske)     */
} MsgType;

/*
 * Header svake poruke. Na mrezi su SVA polja u network byte order (htonl),
 * posle headera ide tacno payload_len bajtova.
 */
typedef struct {
    uint32_t type;          /* MsgType */
    uint32_t msg_id;        /* dodeljuje ga Broker pri SEND; 0 kad nije bitno */
    uint32_t consumer_id;   /* ID consumera; 0 kad nije bitno */
    uint32_t payload_len;
} MsgHeader;

/*
 * Odgovor na MSG_CONSUMER_STATUS:
 *   payload = uint32_t count (network order), pa count puta ConsumerInfo
 *   (i polja ConsumerInfo su u network order).
 */
typedef struct {
    uint32_t consumer_id;
    uint32_t received;      /* koliko je poruka preuzeo (potvrdio ACK-om) */
    uint32_t is_waiting;    /* 1 = poslao RECEIVE i ceka dodelu, 0 = ne ceka */
} ConsumerInfo;

/*
 * Poruka kako je Broker cuva u memoriji (NE salje se ovakva preko mreze).
 * data je na heap-u; ko drzi Message, on je i oslobadja (message_free).
 */
typedef struct {
    uint32_t msg_id;
    uint32_t len;
    char*    data;
} Message;
