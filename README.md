# IKP projekat 2.d – Load Balanced Message Queue

C, WinSock2, Visual Studio 2022. Tim: Luka Antonić (Broker), Dušan Kovačević (Common, klijenti, Load Balancer, StressTest).

## Projekti

| Projekat | Šta je | Radi |
|---|---|---|
| Common | static lib: protokol (`common.h`), slanje/primanje (`net.h`), red (`queue.h`), lista consumera (`consumer_list.h`) | Dušan |
| Broker | server: red poruka, evidencija consumera, ASSIGN/ACK | Luka |
| Producer | šalje poruke (SEND) | Dušan |
| Consumer | RECEIVE → DELIVER → ACK | Dušan |
| LoadBalancer | administratorski proces: CONSUMER_STATUS → Round Robin → ASSIGN | Dušan |
| StressTest | provera ispravnosti pod opterećenjem | Dušan |

Portovi: 27016 producer, 27017 consumer, 27018 Load Balancer.

## Pravila

- `common.h` i potpisi u `.h` fajlovima su dogovor; menjaju se samo uz dogovor obojice.
- Grane: `feature/broker` (Luka), `feature/clients` (Dušan). Izmene u `Common/` idu kroz Pull Request.
- Pokretanje: Broker prvi, zatim Consumer-i (`Consumer.exe 1`, `Consumer.exe 2`, ...), LoadBalancer i Producer.
