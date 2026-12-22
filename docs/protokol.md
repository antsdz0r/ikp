# Protokol – IKP 2.d Load Balanced Message Queue

Ovo je dogovor između Brokera i klijenata. Kod koji ga opisuje je `Common/common.h`.
Menja se samo uz dogovor oba člana tima.

## Portovi

| Port  | Ko se povezuje |
|-------|----------------|
| 27016 | Producer       |
| 27017 | Consumer       |
| 27018 | Load Balancer  |

Sve ide preko TCP-a na `127.0.0.1`.

## Format poruke

Svaka poruka = **header od 16 bajtova** + **payload** (0 do 1024 bajta).
Sva četiri polja headera se šalju u *network byte order* (`htonl` pri slanju, `ntohl` pri prijemu).

```
bajt:  0        4        8        12       16
       +--------+--------+--------+--------+---------------------+
       |  type  | msg_id |consumer|payload | payload             |
       |        |        |  _id   |  _len  | (payload_len bajta) |
       +--------+--------+--------+--------+---------------------+
```

| Polje         | Značenje |
|---------------|----------|
| `type`        | tip poruke (`MsgType`, tabela ispod) |
| `msg_id`      | ID poruke; dodeljuje ga Broker pri SEND, prvi je 1. Inače 0. |
| `consumer_id` | ID consumera (mora biti različit od 0). Inače 0. |
| `payload_len` | broj bajtova posle headera; najviše `MAX_PAYLOAD` = 1024 |

Jedan `recv` može da vrati samo deo poruke, zato se header i payload uvek čitaju preko `recv_all` (petlja dok ne stigne tačno N bajtova).

## Tipovi poruka

| # | Tip | Smer | Koristi polja | Payload | Odgovor Brokera |
|---|-----|------|---------------|---------|-----------------|
| 1 | `MSG_SEND` | Producer → Broker | – | tekst poruke | **nema** |
| 2 | `MSG_RECEIVE` | Consumer → Broker | `consumer_id` | – | nema; consumer kasnije dobija `MSG_DELIVER` |
| 3 | `MSG_DELIVER` | Broker → Consumer | `msg_id`, `consumer_id` | tekst poruke | – |
| 4 | `MSG_ACK` | Consumer → Broker | `msg_id` | – | **nema** |
| 5 | `MSG_QUEUE_STATUS` | Producer ili LB → Broker | – | – | `MSG_QUEUE_STATUS`, payload = `uint32_t` broj poruka u redu |
| 6 | `MSG_CONSUMER_STATUS` | LB → Broker | – | – | `MSG_CONSUMER_STATUS`, payload ispod |
| 7 | `MSG_ASSIGN` | LB → Broker | `consumer_id` = kome dati poruku | – | `MSG_ASSIGN` (uspeh) ili `MSG_ERROR` |
| 8 | `MSG_ERROR` | Broker → Producer ili LB | – | tekst greške | – |

### Payload odgovora na `MSG_CONSUMER_STATUS`

```
uint32_t count
count puta:
    uint32_t consumer_id
    uint32_t received     // koliko je poruka potvrdio ACK-om
    uint32_t is_waiting   // 1 = poslao RECEIVE i čeka dodelu, 0 = ne čeka
```
Sva polja su u network byte order. Ukupna dužina = `4 + count * 12` bajtova.

### Odgovor na `MSG_ASSIGN`

- **Uspeh:** `MSG_ASSIGN` sa `msg_id` = dodeljena poruka, `consumer_id` = kome je data, bez payload-a.
- **Neuspeh:** `MSG_ERROR` sa tekstom: consumer ne postoji, consumer ne čeka ili je red prazan.

Load Balancer posle **svakog** ASSIGN-a mora da pročita taj odgovor.

## Tok rada po klijentu

**Producer**
```
connect(27016)
ponavljaj:  SEND("tekst")          // ne čeka odgovor
opciono:    QUEUE_STATUS  ->  čeka QUEUE_STATUS odgovor
```

**Consumer** (uvek najviše jedna poruka kod sebe)
```
connect(27017)
ponavljaj:
    RECEIVE(consumer_id = moj ID)
    čekaj DELIVER(msg_id, tekst)
    ispiši tekst
    ACK(msg_id)
```

**Load Balancer**
```
connect(27018)
ponavljaj:
    QUEUE_STATUS     ->  broj poruka u redu
    CONSUMER_STATUS  ->  lista (id, received, is_waiting), sortirana po ID-u
    za svakog consumera sa is_waiting = 1, krenuvši od prvog posle
    poslednjeg izabranog (Round Robin), dok ima poruka u redu:
        ASSIGN(consumer_id)  ->  MSG_ASSIGN ili MSG_ERROR
    ako u ovom krugu nije dodeljeno ništa:
        Sleep(50) ako je red prazan, Sleep(1) ako poruka ima ali niko ne čeka
```
LB spava samo kad nema posla. Sa pauzom posle svake dodele, 10.000 poruka bi trajalo više minuta.

## Dogovorena pravila

1. **SEND se ne potvrđuje.** Producer šalje i ne čeka odgovor.
2. **Na socket consumera piše samo Broker kad šalje DELIVER.** Posle RECEIVE consumeru može da stigne samo DELIVER. Pogrešan ACK ili nepoznata poruka od consumera Broker samo ispiše kod sebe i ne odgovara.
3. **Consumer ima najviše jednu poruku.** RECEIVE poslat pre ACK-a za prethodnu poruku Broker ignoriše. Redosled je uvek RECEIVE → DELIVER → ACK.
4. **ID consumera mora biti različit od 0 i jedinstven.** Ako nije, Broker prekida vezu.
5. **Poruka se briše tek posle ACK-a.** Ako se consumer odveže pre ACK-a, njegova poruka se vraća na **početak** reda.
