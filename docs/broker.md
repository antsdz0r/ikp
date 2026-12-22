# Broker – opis rada

Implementacija: `Broker/main.c` (Luka). Protokol je opisan u `docs/protokol.md`.

## Niti

```
                 main
                  |
     +------------+------------+
     |            |            |
 accept 27016  accept 27017  accept 27018      (3 niti, žive dok Broker radi)
     |            |            |
 producer_thread consumer_thread lb_thread     (po jedna nit za SVAKOG povezanog klijenta)
```

- `main` otvori tri listen socketa i pokrene tri **accept niti**.
- Accept nit u petlji radi `accept`. Za svakog novog klijenta napravi `ClientCtx` (socket, adresa, port) i pokrene **klijentsku nit** odgovarajućeg tipa.
- Klijentska nit u petlji radi `recv_msg`, obrađuje poruku po tipu i završava se kad se klijent odveže.

## Deljeno stanje

| Promenljiva | Šta drži | Zaštita | Ko menja |
|---|---|---|---|
| `g_queue` | FIFO red poruka koje još niko nije uzeo | `CRITICAL_SECTION` unutar `Queue` | producer (push), lb (pop), consumer (push_front pri padu) |
| `g_consumers` | zapis za svakog consumera | `clist_lock` / `clist_unlock` | consumer (dodaje, menja, briše), lb (menja pri ASSIGN) |
| `g_clients` | svi otvoreni klijentski socketi, za gašenje | `g_clients_cs` | accept nit (dodaje), klijentska nit (briše) |
| `g_next_msg_id` | brojač ID-jeva poruka | `InterlockedIncrement` | producer |
| `g_active_clients` | broj živih klijentskih niti | `Interlocked*` | accept nit (+1), klijentska nit (−1) |
| `g_running` | 1 dok radi, 0 pri gašenju | `InterlockedExchange` | main |

## Zapis o consumeru (`ConsumerEntry`)

| Polje | Značenje |
|---|---|
| `id` | ID iz prvog RECEIVE |
| `sock` | socket preko kog mu Broker šalje DELIVER |
| `received` | broj poruka koje je potvrdio ACK-om |
| `is_waiting` | poslao RECEIVE i čeka dodelu |
| `has_msg` | trenutno drži poruku koja čeka ACK |
| `in_flight` | ta poruka (važi samo kad je `has_msg` tačno) |

Pošto consumer uvek drži najviše jednu poruku, poruka koja čeka ACK je polje u njegovom zapisu, pa posebna lista nije potrebna.

## Stanja consumera

```
           prvi RECEIVE                 ASSIGN od LB-a
 (povezan) ------------> ČEKA ------------------------------> DRŽI PORUKU
              clist_add  is_waiting=1   queue_pop, DELIVER     has_msg=1
                           ^                                    |
                           |   RECEIVE                ACK       |
                           +-------- SLOBODAN <------------------+
                                     message_free, received++

 Pad u bilo kom stanju:  ako has_msg  ->  queue_push_front(in_flight);  clist_remove
```

## Obrada poruka

**Producer nit**
- `SEND`: dodeli `msg_id`, napravi `Message` čiji `data` pokazuje na primljeni payload i uradi `queue_push`. Od tog trenutka podatke drži red, pa ih nit ne oslobađa.
- `QUEUE_STATUS`: vrati `queue_count`.

**Consumer nit**
- `RECEIVE`: pri prvom upiše consumera (`clist_add`). Ako ID već postoji ili je 0, prekida vezu. Postavi `is_waiting = 1`, osim ako consumer već drži poruku; tada se RECEIVE ignoriše.
- `ACK`: ako se `msg_id` poklapa sa `in_flight`, poruka se oslobađa, `has_msg = 0`, `received++`. Ako se ne poklapa, samo se ispiše.
- Posle petlje (odjava ili pad): ako je držao poruku, vraća je na početak reda, pa briše consumera iz liste.

**LB nit**
- `CONSUMER_STATUS`: `clist_snapshot`, sva polja kroz `htonl`, šalje `count` i niz.
- `ASSIGN(X)`: pod `clist_lock` proveri da X postoji, da čeka i da red nije prazan. Ako je sve u redu: `queue_pop`, poruka ide u `in_flight`, `is_waiting = 0` i šalje se DELIVER. Zatim, van locka, odgovori LB-u sa `MSG_ASSIGN` ili `MSG_ERROR`.
- `QUEUE_STATUS`: vrati `queue_count`.

## Zaključavanje

- **Redosled:** uvek prvo `clist_lock`, pa red (red se zaključava sam unutar `queue_*`). Nikad obrnuto, pa ne može da nastane deadlock u kom dve niti čekaju jedna drugu.
- **Pravilo:** ne šalje se na mrežu dok se drži lock.
- **Jedini izuzetak:** DELIVER u ASSIGN-u se šalje pod `clist_lock`. Bezbedno je jer consumer drži najviše jednu poruku od najviše 1024 bajta, pa njegov TCP bafer nikad nije pun i `send` ne blokira. Zauzvrat, consumer nit ne može da zatvori socket usred slanja, pa poruka nikad ne ode pogrešnom klijentu (Windows može isti broj socketa da dodeli novom klijentu).
- **Socket consumera:** piše ga samo LB nit (DELIVER), consumer nit samo čita, pa dve niti nikad ne pišu u isti socket.

## Ivični slučajevi

| Slučaj | Šta Broker radi |
|---|---|
| Consumer padne pre ACK-a | poruka se vraća na početak reda, consumer se briše |
| ASSIGN za nepostojećeg consumera | `MSG_ERROR` LB-u |
| ASSIGN za consumera koji ne čeka | `MSG_ERROR` LB-u |
| ASSIGN kad je red prazan | `MSG_ERROR` LB-u |
| ACK sa pogrešnim `msg_id` | ignoriše se i ispiše |
| RECEIVE pre ACK-a | ignoriše se i ispiše |
| Dva consumera sa istim ID-jem | drugom se prekida veza |
| Prazan SEND | odbacuje se i ispiše |
| Više od 256 klijenata | novi klijent se odbija |

## Gašenje (Enter u konzoli Brokera)

1. `g_running = 0`
2. Zatvore se listen socketi, pa `accept` vrati grešku i accept niti izađu. Main ih čeka.
3. `shutdown` na svim klijentskim socketima, pa `recv` vrati 0 i klijentske niti same završe (uključujući vraćanje poruka bez ACK-a u red).
4. Main čeka do 3 sekunde da `g_active_clients` padne na 0.
5. Oslobađaju se lista consumera i red (zajedno sa porukama koje su ostale), pa `WSACleanup`.
