#pragma once
/* net.h - pomocne funkcije za slanje/primanje.  Implementira: DUSAN */
#include "common.h"

/* Salje tacno len bajtova (petlja oko send). Vraca len, ili -1 na gresku. */
int send_all(SOCKET s, const char* buf, int len);

/* Prima tacno len bajtova (petlja oko recv).
 * Vraca len, 0 ako je druga strana zatvorila vezu, -1 na gresku. */
int recv_all(SOCKET s, char* buf, int len);

/* Sastavi header (htonl), posalje header pa payload.
 * payload moze biti NULL ako je payload_len 0. Vraca 1 ok, -1 greska. */
int send_msg(SOCKET s, MsgType type, uint32_t msg_id, uint32_t consumer_id,
             const void* payload, uint32_t payload_len);

/* Primi header (ntohl -> hdr je posle toga u host order), pa tacno payload_len bajtova.
 * *payload se alocira (malloc) i pozivalac ga oslobadja; NULL ako je payload_len 0.
 * Vraca 1 ok, 0 veza zatvorena, -1 greska (npr. payload_len > MAX_PAYLOAD). */
int recv_msg(SOCKET s, MsgHeader* hdr, char** payload);

/* Povezivanje na Broker na datom portu. Vraca socket ili INVALID_SOCKET.
 * (gotovo u kosturu) */
SOCKET connect_to_broker(uint16_t port);
