# Stato dello sviluppo

Questo è il riferimento operativo per avanzamento, prossimo incremento e decisioni aperte. La [roadmap](progetto.md) descrive l'intero percorso; la [guida](../docs/README.md) spiega ciò che è implementato.

## Incrementi completati

| Passo | Risultato |
|---|---|
| 0 — Base | Python 3.13 con `uv`, pacchetto installabile, lockfile, test, lint e controllo delle docstring |
| 1 — Messaggio | API, RabbitMQ e worker in Compose; un codice per richiesta; pubblicazione confermata e instradata, ack manuali, persistenza, riconnessione e arresto controllato |
| 2 — Trace tra processi | SDK OpenTelemetry, Collector e Jaeger in memoria; HTTP instrumentato con FastAPI, span e propagazione AMQP manuali, tempi di consegna e log correlati |
| 3 — Dipendenza HTTP | Upstream con latenza ed errori configurabili; client HTTP condiviso, timeout, risultato validato e trace a sei span; reject senza retry sui fallimenti |

`process_check` consulta upstream e valida il risultato dimostrativo prima dell'ack. Una trace collega API, pubblicazione, consumo, handler e chiamata HTTP; i log JSON su stdout riportano gli ID applicativi e quelli del contesto di tracing valido quando disponibili. Non sono ancora configurati batch, Redis, retry applicativi, DLQ, Elasticsearch o Grafana.

## CI di base prima del passo 2

Attivo il [workflow GitHub Actions](../.github/workflows/ci.yml) per il repository `carlo-cento/python-observability-lab`: test unitari, Ruff, formattazione, docstring e build del pacchetto in un job; test di integrazione con RabbitMQ reale in un secondo job. L'ambiente usa Python 3.13 e `uv 0.13.7`, con dipendenze dal lockfile. Il broker usa la stessa configurazione Compose del laboratorio.

Il workflow è configurato per push a `main`, pull request e avvio manuale. L'8 novembre 2026 l'utente ha confermato il corretto funzionamento della pipeline su GitHub: la verifica iniziale della CI è quindi conclusa. È un anticipo della CI prevista al passo 8; il [collaudo completo dei container](sviluppo.md#collaudo-dei-servizi-in-container) resta locale. I test di tracing rientrano nei job esistenti senza richiedere Collector o Jaeger in CI.

## Passo 2 completato

Realizzata la **trace unica tra HTTP, pubblicazione AMQP, consumo e handler**. Il tratto HTTP usa l'instrumentazione ufficiale FastAPI, senza gli span ASGI `send` e `receive`; AMQP usa span manuali e propagatore W3C. Il consumer eredita il producer remoto e ripristina il contesto all'uscita, anche su errore o cancellazione.

Versioni risolte e installate: OpenTelemetry API/SDK/exporter HTTP `1.45.1`, instrumentazione FastAPI e convenzioni `0.66b1`. Collector core `0.165.0` e Jaeger `2.23.0` sono fissati anche tramite digest. Configurazione e timeout sono in [sviluppo locale](sviluppo.md#configurazione).

Provider distinti `api` e `worker`, campionamento completo, batch in background e shutdown fuori dall'event loop. L'importazione dell'API non avvia exporter o thread. Un Collector indisponibile non impedisce il lavoro applicativo; buffer e storage Jaeger restano in memoria e non garantiscono la conservazione delle trace.

Invio, ricezione, inizio e fine elaborazione sono osservabili nelle trace. La stima invio → ricezione comprende trasporto e attesa nel broker; timestamp invalidi fanno omettere la stima senza scartare il messaggio. Gli [esperimenti](../docs/esperimenti.md#leggere-la-trace-unica) spiegano tempi, controllo negativo e guasto del Collector.

Conservate le garanzie del passo 1 e il contratto HTTP. L'instrumentazione automatica di `aio-pika` rimane disattivata fino alle verifiche del passo 4; il trasporto centralizzato dei log resta al passo 7.

## Passo 3 completato

Upstream espone `GET /lookup?code=ABC123`, con risultato `{"code":"ABC123","result":"ok"}` oppure errore simulato `503`. Ritardo e stato HTTP sono configurati all'avvio tramite ambiente; `/health` resta immediato, senza simulazioni né span. Default: successo dopo 500 ms e timeout delle fasi HTTP di 2 s.

Il worker condivide un `httpx.AsyncClient` per tutta la sua vita e lo chiude dopo il drenaggio. `httpx 0.28.1` è runtime; l'instrumentazione HTTPX `0.66b1` usa il provider del worker e un trasporto dedicato. I sei span della trace attraversano tre servizi senza modificare il provider globale. Il contratto HTTP/AMQP dell'API resta invariato, con un solo codice per richiesta e prefetch uno.

Errori HTTP, di rete, timeout e risultati invalidi producono log e span di errore, poi `reject(requeue=False)`, senza retry. Una cancellazione lascia invece la consegna senza settlement. Upstream può completare con successo dopo il timeout osservato dal worker. Configurazione e prove sono in [sviluppo locale](sviluppo.md#scenario-http-di-upstream) e negli [esperimenti](../docs/esperimenti.md#forzare-errore-http-e-timeout).

## Prossimo incremento: passo 4

Obiettivo: accettare più codici per richiesta e osservare più lavori insieme.

1. Definire il contratto batch e la risposta in caso di pubblicazioni parziali o incerte, chiarendo i duplicati alla ripetizione della richiesta.
2. Pubblicare un messaggio per codice, con `request_id` condiviso e `message_id` distinto.
3. Distinguere prefetch e limite delle elaborazioni concorrenti, rendendo leggibile l'attesa prima dell'handler.
4. Passare all'instrumentazione automatica di `aio-pika`, rimuovendo span e propagazione AMQP manuali dopo il confronto delle trace e senza duplicazioni.

Cache, retry, DLQ e dashboard restano nei rispettivi passi della [roadmap](progetto.md#piano-di-realizzazione).

## Decisioni da prendere quando serviranno

| Quando | Decisione |
|---|---|
| Prima del passo 4 | Risposta in caso di pubblicazione parziale del batch, esiti incerti dopo timeout e duplicati alla ripetizione della richiesta |
| Passo 5 | Forma delle chiavi e TTL della cache, motivati dall'esercizio |
| Passo 6 | Errori da riprovare, numero di tentativi e attese; idempotenza su `message_id` come esercizio facoltativo |
| Passo 7 | Trasporto dei log: provare OTLP diretto e verificare i campi strutturati; valutare raccolta del JSON se serve |
| Solo se utile agli esercizi | Endpoint per recuperare i risultati |

## Registro dei collaudi applicativi

Il registro distingue gli esiti conservati dalla documentazione precedente dai nuovi collaudi eseguiti. Ogni voce descrive le prove nella data indicata; non garantisce lo stato dei processi Docker in un momento successivo. I [comandi di verifica](sviluppo.md#test-e-collaudo) sono mantenuti separatamente.

### 6 ottobre 2026

Riportati come superati: **33 test unitari, 5 test di integrazione e tutti gli esperimenti sui container**. Ambiente locale: Python `3.13.7` e `uv 0.8.23`; build Docker: Python `3.13.16` e `uv 0.8.23`.

### 8 novembre 2026 — seconda macchina Windows

Riportati come superati: installazione con lockfile, **33 test unitari, 5 test di integrazione**, lint, formattazione, docstring, build del pacchetto e tutte le prove di `scripts/verify_step1.py`.

| Ambiente | Versioni riportate |
|---|---|
| Locale | Python `3.13.17`, `uv 0.13.7` |
| Container | Python `3.13.16`, `uv 0.8.23` |
| Docker | Desktop `4.98.0`, Engine `29.9.2`, Compose `5.6.1` |

Avvio con i valori predefiniti, senza creare `.env`. Al termine di quel collaudo API, RabbitMQ e worker erano avviati.

### 8 novembre 2026 — nuovo collaudo e Python gestito da uv

Eseguita una nuova verifica completa dell'ambiente. Creata `.venv` con le **36 dipendenze del lockfile**, incluso il gruppo `dev`. Installato Python `3.13.17` nel profilo utente tramite `uv` e riallineata `.venv` a questo interprete: l'ambiente non dipende più dal Python presente nella cartella di un altro progetto. Non sono stati aggiunti comandi Python globali né modificate registrazioni Windows.

Superati, anche dopo il riallineamento dell'interprete:

- **33 test unitari e 5 test di integrazione** con RabbitMQ reale.
- Ruff, controllo della formattazione e pydocstyle sui sorgenti, test e script.
- Build del pacchetto: wheel e archivio sorgente in `dist/`.

Validate la configurazione Compose e la build dell'immagine. Superate tutte le prove di `scripts/verify_step1.py`: flusso HTTP fino all'ack, persistenza dopo riavvio e ricreazione di RabbitMQ con lo stesso volume, `503` entro il timeout, riconnessione senza riavviare API e worker, arresto con codice `0` e successivo riavvio.

Versioni confermate: Python locale `3.13.17`, `uv 0.13.7`, Python nei container `3.13.16`, `uv 0.8.23` nella build Docker, Docker Desktop `4.98.0`, Engine `29.9.2` e Compose `5.6.1`.

Alla verifica finale API e worker erano avviati e RabbitMQ era healthy. `/docs` sulla porta `8000` e la console sulla porta `15672` rispondevano **HTTP 200**; la coda `lab.checks.worker` aveva zero messaggi pronti, zero messaggi senza ack e un consumer. Usati i valori predefiniti senza creare `.env`; conservato il volume esistente.

### 8 novembre 2026 — predisposizione della CI GitHub Actions

Eseguite in locale su Windows, con Python `3.13.17` e `uv 0.13.7`, le verifiche usate dalla CI: `uv sync --locked`, **33 test unitari e 5 test di integrazione** con RabbitMQ reale, Ruff, formattazione, pydocstyle, build di wheel e archivio sorgente e validazione della configurazione Compose. Tutte superate. Il workflow è stato validato anche con `actionlint 1.7.12`.

Pytest ha segnalato un avviso di accesso negato alla propria cache locale nella sandbox, senza fallimenti dei test. La build ha richiesto accesso alla rete per il backend `uv_build==0.8.23`; il download è poi riuscito. Non è stato ripetuto il collaudo completo `verify_step1.py`: il suo ultimo esito rimane quello della voce precedente.

Questi sono esiti locali: alla data della verifica il workflow era predisposto nel checkout, con pubblicazione e prima esecuzione su GitHub ancora da verificare. Allineati anche roadmap e glossario, controllati i 131 collegamenti locali della documentazione e rivalidato il workflow con actionlint. I test applicativi non sono stati ripetuti durante questa revisione della documentazione.

### 8 novembre 2026 — conferma della CI su GitHub

L'utente ha confermato il corretto funzionamento della pipeline su GitHub. La pubblicazione e la verifica iniziale della CI non sono più attività pendenti prima del passo 2.

Esito riportato dall'utente, senza ispezione diretta dei log o dell'esecuzione GitHub in questa sessione. Aggiornata la documentazione; non sono stati rieseguiti test locali o collaudi dei container.

### 8 novembre 2026 — completamento del passo 2

Risolte e installate le dipendenze dal lockfile con `uv sync --locked`. Eseguite localmente le verifiche con Python `3.13.17` e `uv 0.13.7`; immagini applicative costruite con Python `3.13.16` e `uv 0.8.23`. Preservate le modifiche documentali già presenti sulla conferma della CI.

Superati:

- **56 test unitari e 7 test di integrazione** con RabbitMQ reale. I nuovi test usano exporter in memoria e provider separati, verificano parent remoto, contesto assente/invalido, isolamento fra callback sovrapposti, errori, cancellazione, timestamp e log. Verificata la costruzione dell'app senza avvio di exporter o thread.
- Ruff, controllo della formattazione e pydocstyle Google su sorgenti, test e script; build di wheel e archivio sorgente in `dist/`.
- Validazione Compose, lettura dei digest ufficiali e build delle immagini; controllo dei collegamenti e delle ancore locali della documentazione.
- `verify_step2.py`: quattro span nella stessa trace, parent e servizi corretti tramite API Jaeger v3, log dell'ack correlato, backlog con worker fermo almeno cinque secondi. Nell'ultimo collaudo invio → ricezione era circa **6,7 secondi**, inclusi ripartenza del consumer e trasporto.
- Controllo negativo nei container: iniezione temporaneamente rimossa, due trace separate; riga ripristinata e API ricostruita, nuovamente verificata la trace unita. La propagazione è attiva nel codice finale.
- Guasto del Collector: pubblicazione e ack riusciti, API e worker arrestati con codice `0`; dopo il ripristino è tornata visibile una trace completa. Il collaudo finale è stato ripetuto dopo aver reso statica la risorsa SDK per evitare i thread dei detector all'importazione.
- Regressioni di `verify_step1.py`: flusso HTTP fino all'ack, persistenza dopo riavvio e ricreazione di RabbitMQ con lo stesso volume, `503` entro il timeout, riconnessione degli stessi processi e arresto regolare.

Alla verifica finale erano attivi **API, worker, RabbitMQ, Collector e Jaeger**, con RabbitMQ healthy. API `/docs`, console RabbitMQ e UI Jaeger rispondevano HTTP `200`; la coda aveva zero messaggi pronti, zero senza ack e un consumer. Conservato il volume esistente e usati i default, senza creare `.env`.

Questi sono esiti locali della nuova implementazione; non è stata ispezionata una nuova esecuzione GitHub Actions in questa sessione. Lo storage Jaeger rimane in memoria. Il prossimo incremento è il passo 3, senza anticipare batch, cache o retry.

### 8 novembre 2026 — correzione dell'attributo AMQP

Corretto il rilievo P3 della review: producer e consumer emettono `messaging.system=rabbitmq`, secondo le convenzioni OpenTelemetry `0.66b1`, al posto di `messaging.system.name`. Aggiornata la [guida alla messaggistica](../docs/messaggistica.md#elaborazione-e-ack-manuale).

Rieseguiti e superati `uv sync --locked`, **56 test unitari e 7 di integrazione** con RabbitMQ reale, Ruff e controllo della formattazione sui due file modificati. Una verifica con exporter in memoria ha confrontato gli attributi di entrambi gli span con la costante delle convenzioni installate, confermando anche l'assenza della vecchia chiave. Usata la cache uv nel workspace e disattivata la cache pytest per evitare i limiti di accesso della sandbox.

Non sono stati rieseguiti build o collaudi dei container: i relativi esiti restano quelli della voce precedente.

### 8 novembre 2026 — correzione dello shutdown del tracing

Corretto il rilievo P2 della review: lo shutdown del provider usa un thread daemon dedicato, mentre l'executor di asyncio attende soltanto un `join` limitato a cinque secondi. Alla scadenza viene registrato `tracing_shutdown_timeout`; il processo può uscire perdendo le trace residue. Gli errori dello shutdown completato continuano a essere propagati al chiamante. P3 resta corretto, con `messaging.system=rabbitmq` in producer e consumer.

Il nuovo test in sottoprocesso ha riprodotto il difetto prima della correzione, superando il limite esterno di dodici secondi con export bloccato. Dopo la correzione il processo esce al termine dell'attesa di cinque secondi; un secondo test verifica la propagazione di un errore di chiusura. Rieseguiti e superati `uv sync --locked`, **58 test unitari e 7 di integrazione** con RabbitMQ reale, Ruff, formattazione e pydocstyle Google su sorgenti, test e script. Usata la cache uv nel workspace e disattivata la cache pytest.

Aggiornate guida di architettura, configurazione e sintesi del README. Non sono stati ripetuti build, collaudi dei container o verifiche GitHub Actions: i relativi esiti restano quelli già registrati per il completamento del passo 2.

### 11 novembre 2026 — verifiche per il commit del passo 2

Riallineato l'ambiente con `uv sync --locked`: confermate le 54 dipendenze del lockfile, con Python `3.13.17` e `uv 0.13.7`. Superati **58 test unitari**, Ruff, controllo della formattazione e pydocstyle Google su sorgenti, test e script. Disattivata la cache pytest per evitare i limiti di accesso della sandbox.

Superate anche la validazione della configurazione Compose e la build di wheel e archivio sorgente in `dist/`. La build ha richiesto accesso alla rete per scaricare il backend fissato `uv_build==0.8.23`, assente nella cache disponibile. Allineata al passo 2 la frase introduttiva del glossario e aggiornata la sintesi del README distinguendo le verifiche odierne dagli esiti precedenti.

Non rieseguiti i **7 test di integrazione** né i collaudi dei container: Docker non era avviato e il daemon non era raggiungibile. I relativi esiti restano quelli dell'8 novembre; l'ultimo collaudo completo dei container precede le correzioni della review. Non è stata verificata una nuova esecuzione GitHub Actions.

### 11 novembre 2026 — allineamento della documentazione

Confrontati README, roadmap, istruzioni di sviluppo e guida con sorgenti, test, lockfile, Compose, Dockerfile, configurazione del Collector e workflow CI del commit `0b91d62`. Confermati i passi 0–2 completati e il passo 3 come prossimo incremento. Precisati il diverso uso di `.env` nei processi locali e in Compose, le variabili della topologia non inoltrate ai container e le impostazioni lette dagli script di collaudo. Aggiornate la mappa delle funzioni del worker e la descrizione del ciclo di vita del tracing; chiarito che gli indirizzi degli esperimenti usano i default. Modificati soltanto documenti.

Rieseguiti e superati `uv sync --locked`, **58 test unitari**, Ruff, controllo della formattazione e pydocstyle Google su sorgenti, test e script, con Python `3.13.17` e `uv 0.13.7`. Usata la cache uv nel workspace e disattivata la cache pytest. Superate la validazione Compose e la verifica dei **140 collegamenti locali**, inclusi **52 riferimenti ad ancore**, nei 10 file Markdown versionati.

Il daemon Docker non è raggiungibile: non sono stati rieseguiti test di integrazione o collaudi dei container. Non sono state ripetute build del pacchetto o delle immagini, né verifiche su GitHub Actions. Per ciascuna di queste prove restano validi soltanto gli esiti e i limiti già registrati nelle voci precedenti.

### 11 novembre 2026 — correzione del test di riconsegna in CI

Il log GitHub Actions fornito dall'utente riporta **6 test di integrazione superati, 1 fallito e 1 errore di teardown**. Il test `test_unacked_delivery_returns_after_connection_loss` leggeva la coda subito dopo la chiusura della prima connessione: `basic.get` può rispondere `QueueEmpty` prima della riaccodatura, anche con `timeout=5`. Il messaggio rimasto in coda impediva poi la cancellazione con il vincolo predefinito `if_empty=True`.

La prova ora attende la riconsegna con un consumer e timeout esplicito, conservando le verifiche su `message_id` e `redelivered` e l'ack finale. La fixture elimina le proprie risorse uniche anche in presenza di messaggi o consumer residui. Le [istruzioni di integrazione](sviluppo.md#integrazione-con-rabbitmq) spiegano la differenza tra timeout dell'operazione e attesa di un messaggio.

Rieseguiti e superati `uv sync --locked`, **58 test unitari e 7 test di integrazione con RabbitMQ reale**, Ruff, formattazione e pydocstyle Google su sorgenti, test e script. Ambiente locale Windows con Python `3.13.17` e `uv 0.13.7`; usata la cache uv nel workspace e disattivata la cache pytest. Avviati Docker Desktop e RabbitMQ con attesa del healthcheck, conservando il volume del laboratorio. Validata anche la configurazione Compose.

Il test di riconsegna corretto è stato inoltre eseguito in **20 processi pytest consecutivi**, tutti con esito positivo, per verificare la stabilità rispetto al timing.

Non sono stati ripetuti build o collaudi completi dei container. La correzione è verificata localmente; una nuova esecuzione GitHub Actions resta da verificare dopo il push.

### 13 novembre 2026 — predisposizione su macOS e collaudo dei container

Creata `.venv` con `uv sync --locked`, includendo il pacchetto editable e gli strumenti di sviluppo. Installate **53 distribuzioni** per questa piattaforma, senza modificare il lockfile; `uv pip check` conferma la compatibilità delle dipendenze. L'interprete locale è Python **3.13.7**, gestito da `uv` nel profilo utente e indipendente da altri progetti.

Ambiente verificato: `uv 0.8.23`, Docker Engine `29.8.2`, Compose `5.5.1`; Python nei container `3.13.16`. Avviato Docker Desktop e ricostruita l'immagine applicativa del passo 2, sostituendo i precedenti container applicativi fermi del passo 1 e conservando il volume RabbitMQ.

Superati:

- **58 test unitari e 7 test di integrazione** con RabbitMQ reale.
- Ruff, controllo della formattazione e pydocstyle Google su sorgenti, test e script.
- Build di wheel e archivio sorgente in `dist/`, validazione Compose e build dell'immagine Docker.
- Tutte le prove di `verify_step1.py`: richiesta fino all'ack, persistenza dopo riavvio e ricreazione del broker, `503` entro il timeout, riconnessione senza riavviare API e worker, arresto con codice `0` e riavvio.
- Tutte le prove ordinarie di `verify_step2.py`: quattro span nella stessa trace, parent e servizi corretti, log correlati, backlog con worker fermo, funzionamento e arresto regolare con Collector spento, ripristino della trace completa. La latenza invio → ricezione nel backlog era circa **6,3 secondi**.

Alla verifica finale **API, worker, RabbitMQ, Collector e Jaeger erano attivi**, con RabbitMQ healthy. API `/docs`, console RabbitMQ e UI Jaeger rispondevano **HTTP 200**; la coda `lab.checks.worker` aveva zero messaggi pronti, zero senza ack e un consumer. Servizi lasciati avviati, volume conservato e configurazione predefinita, senza creare `.env`.

Usata una cache uv temporanea esterna al repository. I controlli hanno richiesto esecuzione fuori dalla sandbox, che bloccava `uv` su macOS e l'accesso al socket Docker. Non ripetuti il controllo negativo manuale con modifica dell'iniezione né la verifica della CI su GitHub; per queste prove restano gli esiti già registrati.

### 13 novembre 2026 — implementazione e collaudo del passo 3

Aggiunti upstream FastAPI, contratto `CheckResult`, client HTTP condiviso nel worker e instrumentazione HTTPX `0.66b1`. Aggiornato il lockfile con `uv 0.8.23` e installate le dipendenze con `uv sync --locked`, senza aggiornare le versioni già fissate. Preservate le modifiche documentali locali sul precedente collaudo macOS riportato sopra.

Superati:

- **90 test unitari e 9 test di integrazione** con RabbitMQ reale. Le nuove prove coprono configurazione dall'ambiente, contratto upstream, healthcheck, successo, errori HTTP/di rete, timeout, risposta invalida, redirect, cancellazione, riuso e chiusura del client e pulizia su avvio fallito.
- Trace in memoria a sei span con tre provider e parent HTTP remoto; il trasporto ASGI isola il contesto del server per verificare l'estrazione dagli header. Il controllo negativo automatico verifica la separazione in due span API e quattro span worker/upstream senza propagazione AMQP, anche con risposta upstream 503.
- Ruff, controllo della formattazione e pydocstyle Google su sorgenti, test e script; build di wheel e archivio sorgente in `dist/`, validazione Compose e build Docker con dipendenze runtime.
- Tutte le prove di `verify_step1.py`: flusso fino all'ack, persistenza dopo riavvio e ricreazione del broker, errore a broker spento, riconnessione degli stessi processi e shutdown regolare.
- Tutte le prove ordinarie di `verify_step2.py`, aggiornato a sei span: parent e servizi, log correlati, backlog di circa **6,4 secondi**, funzionamento con Collector spento, uscita con codice zero di API/worker/upstream e recupero della trace completa.
- `verify_step3.py`: successo dopo 500 ms, risposta 503 dopo 500 ms, `ReadTimeout` con ritardo upstream di 3500 ms e successivo recupero. Verificati una sola chiamata, settlement del messaggio atteso, errore correlato a trace e span, durata della simulazione e ripristino dello scenario iniziale.

Ambiente locale invariato: Python `3.13.7`, `uv 0.8.23`; build Docker con Python `3.13.16`. Alla verifica finale i sei servizi erano avviati, con RabbitMQ e upstream healthy. La coda era vuota dopo i collaudi e aveva un consumer. Conservato il volume RabbitMQ, ripristinati successo e ritardo di 500 ms, senza creare `.env`.

Per installazione, build e collaudi usata una cache uv temporanea esterna al repository; `uv` e Docker hanno richiesto esecuzione fuori sandbox. Non verificata una nuova esecuzione GitHub Actions. Il controllo negativo manuale nei container non è stato ripetuto: la nuova catena negativa è coperta dai test automatici; l'ultimo esito manuale resta quello del passo 2. Il prossimo incremento è il passo 4.

### 14 novembre 2026 — revisione della documentazione del passo 3

Corrette le indicazioni su avvio dei servizi, risultato upstream nei log e nelle trace, codici HTTP, client condiviso e collaudi esclusi dalla CI. Precisate le docstring dell'API e di `verify_step2.py`: il worker può iniziare prima della risposta `202` e il collaudo interrompe anche upstream. Modificati soltanto documenti e docstring.

Superati pydocstyle Google, Ruff e controllo della formattazione sui due file Python modificati, oltre al controllo del diff. Verificati i **155 collegamenti locali**, inclusi **62 riferimenti ad ancore**, nei 10 file Markdown. Il confronto degli alberi sintattici conferma che la logica Python è invariata; il conteggio statico dei test conferma 90 casi predefiniti e 9 di integrazione, senza eseguirli.

`uv sync --locked --offline` si interrompe nella sandbox macOS con un errore interno di `system-configuration`. Eseguiti i controlli con `uv run --locked --no-sync --offline`, usando l'ambiente già installato e le versioni fissate di pydocstyle `6.3.0` e Ruff `0.16.10`. Usata una cache temporanea esterna al repository.

Non rieseguiti test applicativi, build, collaudi dei container o verifiche su GitHub Actions. Per queste prove restano gli esiti e i limiti registrati nelle voci precedenti.

### 14 novembre 2026 — verifiche prima del commit del passo 3

Rieseguiti e superati `uv sync --locked --offline`, **90 test unitari e 9 test di integrazione con RabbitMQ reale**, Ruff, controllo della formattazione e pydocstyle Google su sorgenti, test e script. Superate anche build di wheel e archivio sorgente, validazione Compose e controllo del diff. Ambiente locale: Python `3.13.7`, `uv 0.8.23`.

La sincronizzazione richiede esecuzione fuori sandbox per evitare l'errore interno macOS già documentato. Dopo la sincronizzazione, i controlli usano `uv run --locked --no-sync --offline`; test di integrazione e build sono eseguiti fuori sandbox. Usata una cache uv temporanea esterna al repository e disattivata la cache pytest.

I sei servizi risultavano avviati, con RabbitMQ e upstream healthy. Non ripetuti build Docker, collaudi completi dei container o verifiche su GitHub Actions: per queste prove restano gli esiti e i limiti delle voci precedenti.
