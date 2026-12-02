# Stato dello sviluppo

Questo è il riferimento operativo per avanzamento, esiti dei collaudi e decisioni aperte. La [roadmap](progetto.md) descrive il percorso e la [guida](../docs/README.md) spiega ciò che è implementato.

## Incrementi implementati

| Passo | Risultato |
|---|---|
| 0 — Base | Python 3.13 con `uv`, pacchetto installabile, lockfile, test, lint e controllo delle docstring |
| 1 — Messaggio | API, RabbitMQ e worker in Compose; un codice per richiesta; pubblicazione confermata e instradata, ack manuali, persistenza, riconnessione e arresto controllato |
| 2 — Trace tra processi | SDK OpenTelemetry, Collector e Jaeger in memoria; HTTP instrumentato con FastAPI, span e propagazione AMQP manuali, tempi di consegna e log correlati |
| 3 — Dipendenza HTTP | Upstream con latenza ed errori configurabili; client HTTP condiviso, timeout, risultato validato e trace a sei span; reject senza retry sui fallimenti |
| 4 — Più lavori insieme | Batch da 1 a 20 codici, esiti parziali/certi/incerti, prefetch distinto dal semaforo degli handler e instrumentazione automatica aio-pika senza duplicazioni |
| 5 — Cache | Risultati validati in Redis con TTL per codice, span per comando e fallback HTTP in caso di guasto della cache |
| 6 — Guasti e riconsegna | Retry con attesa nel worker, policy RabbitMQ per la DLQ e trace per tentativo e consegna |
| 7 — Log correlati | Log OTLP da API, worker e upstream. Elasticsearch conserva i log e le trace di Jaeger. Verificati il grafico del volume dei log e il clic da Grafana Explore alla trace in Jaeger |
| 8 — Riproducibilità | Superati i collaudi Compose da checkout pulito, tutti e tre i job su GitHub Actions e il clic Grafana → Jaeger nel browser |
| 9 — Metriche | Istogrammi di durata e contatori di esiti e retry dal worker a Prometheus, con dashboard Grafana e collaudo Compose esteso |

`process_check` usa la cache oppure consulta upstream. L'ack segue un risultato valido. Una richiesta batch produce rami distinti nella stessa trace e i log JSON riportano gli ID applicativi e di tracing quando disponibili. Prefetch 4 e concorrenza 2 separano consegne senza settlement e handler attivi.

## CI di base prima del passo 2

La CI di base è stata introdotta con due job. Il primo eseguiva test unitari, Ruff, formattazione, docstring e build. Il secondo eseguiva i test di integrazione con RabbitMQ, a cui si è aggiunto Redis al passo 5. Python 3.13 e `uv 0.13.7` installano le dipendenze dal lockfile. [Workflow attuale](sviluppo.md#ci-su-github)

L'8 novembre 2026 l'utente ha confermato il funzionamento della CI di base su GitHub. I test di tracing dei primi due job usano exporter in memoria. Il [passo 8](#passo-8--riproducibilità) aggiunge un job con lo stack di telemetria completo.

## Passo 2 completato

Al completamento del passo 2 è stata realizzata la **trace unica tra HTTP, pubblicazione AMQP, consumo e handler**. Il tratto HTTP usa l'instrumentazione ufficiale FastAPI, senza gli span ASGI `send` e `receive`; AMQP usava span manuali e propagatore W3C, sostituiti al passo 4. Il consumer eredita il producer remoto e ripristina il contesto all'uscita, anche su errore o cancellazione.

Al passo 2 le versioni erano OpenTelemetry API/SDK/exporter HTTP `1.45.1`, instrumentazione FastAPI e convenzioni `0.66b1`, Collector core `0.165.0` e Jaeger `2.23.0`. Le immagini erano fissate anche tramite digest. [Configurazione e timeout attuali](sviluppo.md#configurazione)

Il passo 2 ha introdotto provider distinti per `api` e `worker`, campionamento completo, batch in background e shutdown fuori dall'event loop. L'importazione dell'API lascia l'avvio dell'exporter al lifespan. Il lavoro applicativo proseguiva con il Collector indisponibile. Buffer e storage Jaeger erano in memoria.

Invio, ricezione, inizio e fine elaborazione sono osservabili nelle trace. La stima invio → ricezione comprende trasporto e attesa nel broker; timestamp invalidi fanno omettere la stima senza scartare il messaggio. Gli [esperimenti](../docs/esperimenti.md#leggere-la-trace-unica) spiegano tempi, controllo negativo e guasto del Collector.

Il passo 2 ha mantenuto le garanzie del passo 1 e il contratto HTTP singolo. L'instrumentazione automatica di `aio-pika` è arrivata al passo 4 e il trasporto centralizzato dei log al passo 7.

## Passo 3 completato

Upstream espone `GET /lookup?code=ABC123`, con risultato `{"code":"ABC123","result":"ok"}` oppure errore simulato `503`. Ritardo e stato HTTP sono configurati all'avvio tramite ambiente; `/health` resta immediato, senza simulazioni né span. Default: successo dopo 500 ms e timeout delle fasi HTTP di 2 s.

Il worker condivide un `httpx.AsyncClient` per tutta la sua vita e lo chiude dopo il drenaggio. `httpx 0.28.1` è runtime; l'instrumentazione HTTPX `0.66b1` usa il provider del worker e un trasporto dedicato. I sei span della trace attraversano tre servizi senza modificare il provider globale. Al termine del passo 3 il contratto era ancora singolo, con prefetch uno; il passo 4 estende HTTP mantenendo invariato il messaggio AMQP.

Al passo 3 gli errori HTTP, di rete, i timeout e i risultati invalidi producevano log e span di errore, poi `reject(requeue=False)` al primo fallimento. Una cancellazione lasciava la consegna senza settlement. Upstream può completare con successo dopo il timeout osservato dal worker. [Scenari HTTP](sviluppo.md#scenario-http-di-upstream)

## Passo 4 completato

`POST /checks` accetta soltanto `{"codes":["A","B","A"]}`, da 1 a 20 posizioni validate prima di pubblicare. Mantiene ordine e duplicati, con request ID condiviso e message ID distinti assegnati in anticipo. Il 202 richiede tutte le pubblicazioni confermate e instradate; al primo problema il 503 riporta successi, fallimento o incertezza e posizioni non tentate. Non annulla né riprova i messaggi: ripetere una richiesta può duplicare lavoro.

Il worker configura prefetch e semaforo indipendenti, con default 4 e 2. Registra la ricezione prima dell'attesa dello slot e misura l'attesa locale con orologio monotono; rilascia lo slot prima del settlement. Lo shutdown drena anche i callback in attesa e cancella i residui senza confermare le consegne interrotte.

L'instrumentazione aio-pika `0.66b1` sostituisce span e propagazione AMQP manuali. Il consumer automatico è arricchito con tempi ed errori; il provider globale resta invariato. N messaggi riusciti producono 1 + 5N span. I wrapper sono globali al processo e vivono nel ciclo di vita del servizio; i test con provider distinti separano pubblicazione e consumo. Un adattatore del propagatore tollera header non testuali e ripristina la configurazione all'uscita.

Il [collaudo del passo 4](sviluppo.md#collaudo-dei-servizi-in-container) confronta quattro configurazioni su un batch di sei messaggi. La [guida](../docs/esperimenti.md#confrontare-prefetch-e-concorrenza) spiega attese, sovrapposizione e modifica temporanea bloccante. Esiti effettivi e limiti sono nel registro sotto.

## Passo 5 completato

Redis `8.10.3-alpine` gira in memoria. Il worker condivide un client asincrono `redis==8.1.0` con un timeout di 250 ms per comando. Usa chiavi `lab:checks:v1:<codice-normalizzato>` e conserva il JSON validato per 30 secondi dalla scrittura. Un hit evita HTTP. Un guasto in lettura lascia proseguire via HTTP e salta la scrittura; un guasto in scrittura lascia riuscito un recupero HTTP valido.

Gli span `CLIENT` di Redis sono figli diretti di `process_check`. Gli esiti della cache sono attributi dello span applicativo. I log di errore dei comandi identificano lo span Redis. Vedi [esperimenti sulla cache](../docs/esperimenti.md#osservare-hit-miss-e-scadenza).

Compose avvia Redis con l'intero laboratorio. L'avvio mirato di API, worker e tracing è disponibile quando Redis è indisponibile. Vedi [avvio dei servizi](sviluppo.md#avvio-dei-servizi).

## Passo 6 completato

Il worker usa fino a tre tentativi per consegna con attese predefinite di 250 e 500 ms. Durante l'attesa la consegna occupa prefetch e libera lo slot. La riconsegna riparte dal tentativo 1 con lo stesso `message_id` e un nuovo consumer nella trace. [Politica di retry](../docs/messaggistica.md#riconsegna-ed-errori)

Compose prepara `lab.checks.worker.dlq` e applica la policy alla coda classica esistente. La DLQ raccoglie gli esiti terminali con body, identificativi e `x-death`. Il simulatore upstream può restituire `503` sulle prime richieste valide per rendere ripetibile il recupero. [Esperimenti](../docs/esperimenti.md#osservare-recupero-e-riconsegna)

## Passo 7 completato

API, worker e upstream esportano via OTLP gli eventi prodotti con `log_event` e continuano a scrivere JSON su stdout. Collector Contrib `0.165.0` salva i log in Elasticsearch `8.19.26`. Jaeger `2.23.0` usa lo stesso Elasticsearch come storage delle trace. Grafana `13.3.2` interroga `lab-application-logs` e ricava l'indirizzo Jaeger da `TraceId`. Compose fissa le quattro immagini per digest. [Architettura](../docs/architettura.md#esportazione-e-consultazione-della-telemetria) · [Immagini Compose](../compose.yaml)

## Passo 8 — riproducibilità

Il workflow aggiunge un job che costruisce l'immagine applicativa, avvia lo stack e segue una richiesta fino al log di ack in Grafana e alla trace in Jaeger. Il tag dell'immagine usa il nome del progetto Compose, così uno stack dedicato può ricostruire la propria immagine. La procedura da checkout pulito include i sette collaudi dei passi precedenti. [CI e collaudo](sviluppo.md#test-e-collaudo)

I collaudi in container sono passati da checkout pulito. Il 30 novembre 2026 l'utente ha confermato il successo di tutti e tre i job su GitHub Actions. Lo stesso giorno il clic da Grafana Explore ha aperto in Jaeger la trace corrispondente sullo stack del checkout pulito, completando il passo 8. [Esiti della CI](#30-novembre-2026--conferma-della-ci-del-passo-8) · [Collaudo nel browser](#30-novembre-2026--collaudo-nel-browser-del-passo-8) · [Roadmap](progetto.md#piano-di-realizzazione)

## Passo 9 — metriche del worker

Il worker invia via OTLP tre istogrammi e due contatori. Prometheus raccoglie le serie dal Collector e Grafana mostra tempi, esiti e retry su finestre di un minuto. Il job Compose usa la prova breve aggiornata. [Esperimenti in Grafana](../docs/esperimenti.md#confrontare-le-attese-in-grafana) · [Risultati del 2 dicembre](#2-dicembre-2026--esperimenti-sulle-metriche-del-worker) · [Collaudo del passo 9](#30-novembre-2026--collaudo-del-passo-9)

## Decisioni prese

Il 29 novembre 2026 abbiamo escluso dalla roadmap l'endpoint per recuperare i risultati. Un servizio dedicato riproporrebbe gli esercizi già disponibili su attese in coda, retry e riconsegna.

Il 29 novembre 2026 abbiamo escluso dalla roadmap l'adozione di `structlog`. Il worker raggruppa già gli identificativi che riusa nei log, e il passo 7 copre i log strutturati e la correlazione con le trace. La libreria accorcerebbe alcune chiamate, con un guadagno di leggibilità limitato rispetto al lavoro di integrazione con l'output JSON e l'export OTLP.

Il 30 novembre 2026 abbiamo escluso dalla roadmap l'idempotenza del worker basata su `message_id`. Il worker esegue una consultazione. Se RabbitMQ riconsegna un messaggio, la consultazione può ripetersi e mostrare la semantica *at-least-once*. [Riconsegna ed errori](../docs/messaggistica.md#riconsegna-ed-errori)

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

La prova ora attende la riconsegna con un consumer e timeout esplicito, conservando le verifiche su `message_id` e `redelivered` e l'ack finale. La fixture elimina le proprie risorse uniche anche in presenza di messaggi o consumer residui. Le [istruzioni di integrazione](sviluppo.md#integrazione-con-rabbitmq-e-redis) spiegano la differenza tra timeout dell'operazione e attesa di un messaggio.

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

### 15 novembre 2026 — installazione e avvio su Windows

Sincronizzato l'ambiente con `uv sync --locked`, includendo il gruppo `dev`: confermate **55 distribuzioni installate**, senza modificare il lockfile. Installata l'instrumentazione HTTPX mancante nell'ambiente precedente. `uv pip check` conferma la compatibilità delle dipendenze sia nella `.venv` locale sia nell'immagine applicativa, che contiene 46 distribuzioni runtime. Ambiente locale: Python `3.13.17`, gestito da `uv` nel profilo utente, e `uv 0.13.7`; Python nei container `3.13.16`.

Avviato Docker Desktop, validata la configurazione Compose e ricostruita l'immagine del passo 3. Eseguito `docker compose up --build -d --wait --wait-timeout 120`, conservando il volume RabbitMQ e usando i default senza creare `.env`.

Superati **90 test unitari e 9 test di integrazione con RabbitMQ reale**. Una richiesta di prova ha ricevuto `202`, raggiunto l'ack dello specifico messaggio e prodotto una trace unica di sei span in Jaeger; verificate le relazioni tra span, i servizi e i log correlati tramite le funzioni di collaudo esistenti.

Alla verifica finale i sei servizi erano avviati, con RabbitMQ e upstream healthy. API `/docs`, upstream `/health`, console RabbitMQ e UI Jaeger rispondevano **HTTP 200**. La coda `lab.checks.worker` aveva zero messaggi pronti, zero senza ack e un consumer. Servizi lasciati avviati.

Usata una cache uv temporanea esterna al repository e disattivata la cache pytest. Download delle dipendenze, avvio e accesso a Docker e verifiche sulle porte locali hanno richiesto esecuzione fuori sandbox. Non ripetuti i collaudi completi `verify_step1.py`, `verify_step2.py` e `verify_step3.py`, i controlli di qualità, la build del pacchetto o le verifiche GitHub Actions: per queste prove restano gli esiti precedenti.

### 15 novembre 2026 — verifica di allineamento della documentazione

Confrontati README, roadmap, istruzioni di sviluppo e guida con sorgenti, test, manifest e lockfile, Compose, Dockerfile, configurazione del Collector e workflow CI. Confermati i passi 0–3 completati e il passo 4 come prossimo incremento: contratto batch ed esiti parziali o incerti, un messaggio per codice, prefetch distinto dalla concorrenza e successivo passaggio all'instrumentazione automatica AMQP. Aggiornata la sintesi del README con le date delle verifiche già registrate, preservando la voce sull'avvio Windows.

Eseguiti `uv sync --locked` e la raccolta pytest con `--collect-only`, che conferma **90 test unitari e 9 test di integrazione**, senza eseguirli. Verificati i **155 collegamenti locali**, inclusi **62 riferimenti ad ancore**, nei 10 file Markdown versionati: nessun riferimento mancante. Superato il controllo del diff.

Modificati soltanto documenti. Non rieseguiti test applicativi, controlli di qualità Python, build, collaudi dei container o verifiche GitHub Actions: per queste prove restano gli esiti e i limiti delle voci precedenti.

### 15 novembre 2026 — implementazione e collaudo del passo 4

Implementati batch HTTP, arresto al primo problema con riepilogo degli esiti, limiti indipendenti di prefetch e concorrenza e instrumentazione automatica AMQP. Aggiunta soltanto `opentelemetry-instrumentation-aio-pika==0.66b1`, senza aggiornare le altre dipendenze fissate; aggiornato il lockfile con `uv 0.13.7` e sincronizzato l'ambiente con `uv sync --locked`. Conservate le modifiche locali precedenti al README e alle due voci Windows/documentazione del 15 novembre.

Superati:

- **124 test unitari e 12 test di integrazione con RabbitMQ reale**. Coperti validazione batch, duplicati, conferme sequenziali, esiti parziali/certi/incerti, cancellazione, limiti degli handler, rilascio dello slot prima del settlement e drenaggio dei callback in attesa. Un test sposta indietro l'orologio UTC e conferma l'attesa misurata con orologio monotono.
- Trace batch in memoria a tre provider e 31 span attraverso RabbitMQ reale, con un producer per posizione e parent remoto corretto per ogni consumer. Verificati anche header assenti/non testuali, isolamento fra callback, errori, cancellazione e ripristino dei wrapper e del propagatore dopo un avvio fallito.
- Ruff, controllo della formattazione e pydocstyle Google su sorgenti, test e script; build di wheel e archivio sorgente, validazione Compose e build Docker con dipendenze runtime dal lockfile. Verificati **161 collegamenti locali**, incluse **66 ancore**, nei 10 file Markdown versionati; superato il controllo del diff.
- Tutte le regressioni di `verify_step1.py`: pubblicazione fino all'ack, persistenza dopo riavvio e ricreazione del broker con lo stesso volume, 503 entro il timeout, riconnessione degli stessi processi e shutdown regolare.
- `verify_step2.py`: catena a sei span per una richiesta singola, backlog di circa **6,9 s**, log correlati, pubblicazione e ack con Collector spento, uscita dei servizi con codice zero e ripristino della trace completa.
- `verify_step3.py`: successo a 500 ms, errore 503, timeout con ritardo di 3500 ms e recupero, con una sola chiamata e il settlement atteso per ogni messaggio.
- `verify_step4.py`: batch di sei messaggi incluso un duplicato, 31 span senza duplicazioni, ogni ramo e ack corretto e coda vuota finale. Esiti osservati:

| Prefetch | Concorrenza | Handler sovrapposti | Attesa worker massima osservata |
|---|---|---|---|
| 1 | 1 | 1 | meno di 1 ms |
| 4 | 1 | 1 | circa 1515 ms |
| 4 | 2 | 2 | circa 507 ms |
| 2 | 2 | 2 | meno di 1 ms |

Il controllo negativo nei container con `OTEL_PROPAGATORS=none` nella sola API ha prodotto due trace separate. Ripristinata la configurazione iniziale e verificata nuovamente la trace unita. La prima verifica positiva era partita prima che l'API ricreata fosse pronta; è riuscita attendendo l'endpoint. Anche il conteggio dei consumer nella console RabbitMQ ha richiesto l'attesa dell'aggiornamento delle statistiche dopo la ricreazione finale.

Ricostruita infine l'immagine con i file finali e verificata una nuova richiesta fino all'ack e alla trace completa. I sei servizi sono lasciati avviati, RabbitMQ e upstream healthy, coda vuota e un consumer. Confermati nei container prefetch **4**, concorrenza **2**, upstream **200 dopo 500 ms**. Conservati volume e configurazioni locali, senza creare `.env`.

Ambiente: Python locale `3.13.17`, `uv 0.13.7`; immagini con Python `3.13.16` e `uv 0.8.23`. Download delle dipendenze, Docker e accessi alle porte locali hanno richiesto esecuzione fuori sandbox. La build del pacchetto è riuscita con `uv build --offline`, usando il backend in cache dopo il blocco della rete nel tentativo ordinario.

Non verificata una nuova esecuzione GitHub Actions. La modifica temporanea con `time.sleep` è documentata ma non è stata eseguita; non è presente nella configurazione o nel codice finale. Il prossimo incremento è la cache Redis del passo 5.

### 21 novembre 2026 — revisione prima del commit del passo 4

Confrontati contratto HTTP, pubblicazione AMQP, limiti del worker e trace con la guida e le procedure operative. Precisate la lettura degli esiti durante la riconnessione, la verifica dell'elaborazione nella trace e gli effetti del blocco dell'event loop.

Superati su Windows, con Python `3.13.17` e `uv 0.13.7`: `uv sync --locked --offline`, **124 test unitari**, **12 test di integrazione con RabbitMQ reale**, Ruff, formattazione e pydocstyle Google. Superati anche la build di wheel e archivio sorgente, la validazione Compose e il controllo di **161 collegamenti locali**, incluse **66 ancore**, nei 10 file Markdown.

Build Docker e collaudo `verify_step4.py` riusciti in un progetto Compose temporaneo con porte e volume dedicati. In ciascuno dei quattro scenari sono stati verificati sei ack e 31 span nella stessa trace. Con prefetch maggiore della concorrenza, l'attesa massima nel worker è stata di circa **1514 ms** per `(4,1)` e **509 ms** per `(4,2)`.

Per i collaudi completi dei passi 1–3 e il controllo negativo nei container restano gli esiti del 15 novembre. La verifica del 21 novembre è locale.

### 22 novembre 2026 — stesso codice in parallelo e in sequenza

Eseguita la prova di riferimento prima di Redis con lo stack del passo 4, prefetch 4, concorrenza 2 e upstream configurato a 500 ms. Inviato un batch con `{"codes":["CACHE-A","CACHE-A"]}`, poi due richieste singole per `CACHE-A`, aspettando l'ack della prima prima di inviare la seconda.

| Scenario | Trace in Jaeger | Chiamate `GET /lookup` | Sovrapposizione degli span upstream |
|---|---|---:|---:|
| Batch con due posizioni | Una trace di 11 span | 2 | 502 ms |
| Due richieste singole dopo l'ack | Due trace di 6 span ciascuna | 2 | 0 ms |

Tutte e tre le richieste hanno ricevuto `202`. Verificati quattro `message_id` distinti, ciascuno con un ack correlato alla trace. A fine prova la coda era vuota con un consumer attivo. Lo stack è rimasto in esecuzione con la configurazione iniziale.

Nella trace originale gli handler del batch sono partiti a circa **102 ms** di distanza. I log confermano che erano le prime due consegne dall'avvio del worker. Ripetuti tre batch con il worker già in uso, la distanza tra gli handler è risultata di **1,5–3,3 ms**.

In un processo separato con code di test, un proxy TCP sul lato worker ha misurato l'arrivo delle due consegne da RabbitMQ a meno di **0,3 ms** di distanza. Al primo accesso HTTP i callback sono partiti a **56–58 ms** di distanza, durante l'inizializzazione del client, che ha incluso circa **36 ms** di import sincrono del backend asyncio di AnyIO. Con il solo import anticipato lo scarto è sceso a **1,7–2,3 ms**. La prova riproduce un ritardo prima del callback con entrambe le consegne già arrivate. Per attribuire i 102 ms originali con la stessa precisione servirebbe una misura all'arrivo dei dati anche per quel batch. Vedi [lettura dei tempi](../docs/messaggistica.md#leggere-i-tempi).

### 22 novembre 2026 — arresto del worker con consegne in corso

Eseguiti due batch da quattro codici con container temporanei dell'immagine locale del passo 4, prefetch 4, concorrenza 2 e upstream a 1500 ms. I container hanno condiviso il broker e Jaeger del laboratorio usando un exchange e una coda dedicati. Per ogni batch l'API ha risposto `202` e il worker ha ricevuto `SIGTERM` subito dopo il quarto `message_received`.

| Budget di arresto | Ack prima dell'uscita | Messaggi pronti a worker fermo | Riconsegne al riavvio |
|---|---:|---:|---:|
| 5 s | 4 | 0 | 0 |
| 250 ms | 0 | 4 | 4 |

Con 250 ms la trace mostra due handler interrotti e due callback cancellati prima di ottenere uno slot. Al riavvio tutti e quattro i messaggi avevano lo stesso `message_id` della prima consegna e `redelivered=true`, poi hanno ricevuto l'ack. In entrambi i casi il worker è uscito con codice `0`. Rimosse le risorse temporanee. Alla verifica finale i sei servizi originali erano in esecuzione e la coda principale era vuota con un consumer attivo. Vedi [riconsegna ed errori](../docs/messaggistica.md#riconsegna-ed-errori).

### 22 novembre 2026 — pubblicazione parziale e ripetizione del batch

Superato il [test di integrazione della pubblicazione parziale](../tests/test_integration.py) con RabbitMQ reale. In una seconda prova, tramite API in processo e topologia AMQP isolata, il binding è stato rimosso dopo il confirm di `A` nel batch `[A, B, C]`. L'API ha restituito `503` con `A` in stato `published`, `B` in stato `failed` con motivo `unroutable` e `C` in stato `not_attempted`. In coda è rimasto il solo messaggio di `A`.

Ripristinato il binding, la stessa richiesta ha ricevuto `202`. Verificati in coda quattro messaggi, due per `A` e uno ciascuno per `B` e `C`. I due `A` avevano `message_id` e `request_id` distinti. Il client di prova ha letto e confermato i messaggi, poi ha rimosso coda ed exchange dedicati. Vedi [pubblicazione fallita o incerta](../docs/messaggistica.md#pubblicazione-fallita-o-incerta).

### 22 novembre 2026 — implementazione e collaudo del passo 5

Superati **140 test unitari** e **13 test di integrazione** con RabbitMQ e Redis reali. Superati Ruff, formattazione, pydocstyle Google, build di wheel e archivio sorgente, validazione Compose e build Docker con il lockfile. Ambiente locale Windows con Python `3.13.17` e `uv 0.13.7`. Il job GitHub Actions è stato aggiornato e le verifiche riportate qui sono locali.

Lo script [verify_step5.py](../scripts/verify_step5.py) ha confermato **8 → 5 → 8 span** per tre richieste sequenziali dello stesso codice, con scadenza osservata in Redis. Con Redis fermo ha verificato **7 span**, `GET` in errore, fallback HTTP riuscito, log del guasto correlato allo span Redis e ack. Dopo il riavvio lo stesso worker è tornato a scrivere e riusare la cache.

Superati i collaudi dei passi 1–4, inclusi persistenza dopo riavvio e ricreazione del broker, guasto del Collector, scenari HTTP e quattro combinazioni di prefetch e concorrenza. Con TTL a zero, ciascun batch del passo 4 ha prodotto 31 span e sei ack. Il controllo negativo ha mostrato due trace separate e il ripristino ha ricostruito la trace unica.

Nei primi avvii i contatori campionati dell'API di gestione RabbitMQ erano assenti o in ritardo. Gli script ora interrogano i totali direttamente, attendono il campione dei consumer e tollerano le risposte transitorie durante il riavvio del broker. Il collaudo usa un progetto Compose temporaneo con porte e volume dedicati.

### 22 novembre 2026 — correzioni della revisione del passo 5

Il worker legge i valori Redis come byte. Un valore con codifica UTF-8 invalida attiva il fallback HTTP e viene sostituito quando upstream risponde con un risultato valido. In quella revisione Compose dichiarava Redis una dipendenza facoltativa del worker.

Superati **140 test unitari**, **14 test di integrazione** con RabbitMQ e Redis reali, Ruff, formattazione, pydocstyle Google e validazione Compose. Il nuovo caso con `decode_responses=true` verifica sostituzione, riuso e scadenza della voce. In un progetto Compose temporaneo, con l'immagine applicativa già disponibile, l'avvio del solo worker ha incluso Redis e il worker è rimasto in esecuzione dopo lo stop di Redis. Rimosse le risorse temporanee.

Il collaudo misura ora il TTL residuo subito dopo il primo ack e tiene conto del tempo trascorso dall'invio. Su uno stack Compose dedicato, con l'immagine applicativa già disponibile, `verify_step5.py` è passato con TTL di 30 s e ha misurato **29.501 ms** residui. Con il container del worker a 10 s e la configurazione risolta da Compose a 30 s, il collaudo ha rilevato **9.258 ms** e si è fermato al controllo del TTL. Rimosso lo stack temporaneo. Dopo la modifica al collaudo sono passati anche i 140 test unitari e i controlli di qualità.

Nella verifica successiva, i nuovi test con un codice Unicode e un client Redis configurato in ASCII e con una chiave di tipo incompatibile hanno riprodotto entrambi i difetti. Dopo il passaggio a chiavi UTF-8 e la gestione di `WRONGTYPE` come voce invalida, sono passati **140 test unitari**, **16 test di integrazione** su RabbitMQ e Redis reali, Ruff, formattazione, pydocstyle Google e validazione Compose.

Rimosso Redis dalle dipendenze di avvio del worker. Su un progetto temporaneo con Compose `5.6.1`, una porta host occupata ha impedito l'avvio di Redis. L'avvio mirato di API, worker e tracing è riuscito e una consegna ha prodotto fallback HTTP e ack con 7 span. Avviato Redis su una porta libera, lo stesso worker ha registrato un miss con scrittura e poi un hit, con 8 e 5 span. Superati anche l'avvio completo, `verify_step5.py`, **140 test unitari**, **16 test di integrazione** e i controlli di qualità. Rimossi i container e il volume del progetto temporaneo.

### 22 novembre 2026 — verifica della documentazione del passo 5

Allineati il requisito di instradamento del `202`, il glossario, le prove con TTL a zero e le procedure di collaudo al codice e a Compose. Controllati **185 collegamenti locali**, incluse **83 ancore**, nei 10 file Markdown.

Superati **140 test unitari**, **16 test di integrazione**, Ruff, formattazione, pydocstyle Google, build di wheel e archivio sorgente e validazione Compose. Eseguiti su Windows con Python `3.13.17`, `uv 0.13.7` e Compose `5.6.1`. I test hanno usato il broker locale e un container Redis temporaneo su una porta separata, rimosso al termine. Per gli script di collaudo dei container e per GitHub Actions valgono gli esiti delle voci precedenti.

### 23 novembre 2026 — implementazione e collaudo del passo 6

Superati **158 test unitari** e **18 test di integrazione** con RabbitMQ e Redis reali. Superati Ruff, controllo della formattazione, pydocstyle Google, build di wheel e archivio sorgente, validazione Compose e build Docker. Ambiente locale Windows con Python `3.13.17`, `uv 0.13.7` e Compose `5.6.1`.

Superati i collaudi in container dei passi 1–6. Il passo 6 ha verificato il recupero al secondo tentativo con 9 span, i casi `503` e `ReadTimeout` con tre tentativi e 12 span ciascuno, e la riconsegna dopo l'interruzione del worker durante l'attesa. Con Redis attivo il recupero ha prodotto 12 span, seguiti da 5 span al successivo hit.

Con RabbitMQ reale, la policy è stata applicata a una coda con un messaggio in attesa e il worker ha ritrovato lo stesso ID. Su volume nuovo, Compose ha completato l'inizializzazione, una seconda applicazione della policy è riuscita e la richiesta di prova ha ricevuto l'ack. Rimossi container, rete e volume del progetto temporaneo.

### 23 novembre 2026 — verifica della policy DLQ all'avvio

L'inizializzatore verifica l'instradamento della policy effettiva sulla coda di lavoro prima che Compose avvii API e worker. Con RabbitMQ reale, una policy TTL a priorità maggiore ha bloccato l'inizializzazione e il messaggio già pubblicato è rimasto in coda. Aggiunto l'instradamento alla stessa policy TTL, l'inizializzazione è riuscita e il reject ha raggiunto la DLQ con gli stessi identificativi e il body originale.

Superati **158 test unitari**, **19 test di integrazione** con RabbitMQ e Redis isolati, Ruff, controllo della formattazione, pydocstyle Google, validazione Compose e build Docker. Superato anche `verify_step6.py` sullo stack Compose dedicato, con recupero, rifiuto terminale, timeout, riconsegna e cache.

### 23 novembre 2026 — distinguere retry interrotto e settlement incerto

Il controllo del canale prima di riprovare registra `retry_interrupted` con motivo `channel_closed` e ultimo tentativo eseguito. I test verificano il log e lo span consumer e riservano `settlement_uncertain` ai guasti durante ack o reject.

Superati **159 test unitari**, **19 test di integrazione** con RabbitMQ e Redis isolati, Ruff, controllo della formattazione e pydocstyle Google. In una prova con consegna reale e callback gestito separatamente dal canale, il canale chiuso ha prodotto `retry_interrupted`. Con il callback registrato tramite aio-pika, la chiusura ha cancellato il callback. Entrambi i messaggi sono stati riconsegnati con lo stesso ID e confermati al tentativo 1 della nuova consegna.

### 25 novembre 2026 — scadenza della cache sul passo 5

Eseguito l'[esperimento sulla scadenza Redis](../docs/esperimenti.md#osservare-hit-miss-e-scadenza) su uno stack Compose dedicato, costruito dal commit del passo 5 `db13d87`. Confermata l'immagine `observability-lab:step5` per API, worker e upstream. Con TTL di 30 s e codice nuovo `CACHE-EXP1-2AD0DD852C51`, `PTTL` è sceso da **29.723 ms** dopo il primo ack a **26.463 ms** dopo l'hit. `PEXPIRETIME` ha restituito lo stesso istante di scadenza. Dopo `PTTL=-2`, il terzo invio ha ripopolato la cache con **29.668 ms** residui dopo l'ack.

Le tre richieste hanno ricevuto `202` e i messaggi hanno ricevuto un ack ciascuno. Jaeger ha mostrato miss, hit e miss con **8 → 5 → 8 span**, con una consultazione HTTP per ciascun miss. Worker e Redis sono rimasti in esecuzione. La coda di lavoro era vuota, con un consumer attivo, e lo stack dedicato è rimasto disponibile.

### 25 novembre 2026 — arresto di Redis e confronto delle trace sul passo 5

Completati gli esperimenti 2 e 3 sullo stack dedicato del passo 5 (`db13d87`). Con Redis fermo, il `GET` ha registrato `ConnectionError`, il log del guasto ha identificato lo span Redis e il worker ha completato via HTTP con ack. Dopo il riavvio di Redis, lo stesso worker ha prodotto un miss con scrittura e poi un hit sullo stesso codice. Verificati ID e istante di avvio del worker lungo tutta la prova di guasto e recupero.

Confrontati gli span e i figli di `process_check` per cache disattivata (**6**), miss (**8**), hit (**5**) e guasto in lettura (**7**). Gli esiti `lab.cache.lookup` erano rispettivamente `disabled`, `miss`, `hit` ed `error`. Per la prova con cache disattivata è stato ricreato il solo worker con TTL a zero. Verificato il ripristino a 30 s, Redis attivo e coda di lavoro vuota con un consumer.

### 25 novembre 2026 — duplicati concorrenti e guasto upstream sul passo 5

Eseguiti gli esperimenti 4 e 5 sullo stack dedicato del commit `db13d87`, con prefetch 4, concorrenza 2 e TTL di 30 s. Dopo il riscaldamento del worker, due invii dello stesso codice separati dall'ack hanno prodotto un miss e un hit, con una sola chiamata a upstream. In un batch a cache vuota le due occorrenze hanno prodotto due miss e due ack nella stessa trace di 15 span. Entrambi i `GET` Redis erano terminati **502,4 ms** prima del primo `SET`. Gli span upstream si sono sovrapposti per **499,1 ms**.

Con upstream a `503`, il batch con un codice in cache e uno nuovo ha ricevuto `202`. Prima dell'invio al codice in cache restavano **27.064 ms**. Quel messaggio ha avuto un hit e un ack, mentre il codice nuovo ha avuto un miss e un reject dopo una risposta HTTP `503`. Dopo `PTTL=-2`, il codice prima in cache ha prodotto a sua volta un miss e un reject. Nessuno dei due fallimenti HTTP ha scritto una chiave. Upstream è tornato a rispondere con la configurazione iniziale (`200`, 500 ms). Il worker è rimasto lo stesso e la coda di lavoro era vuota, con un consumer.

### 25 novembre 2026 — Redis lento e Redis fermo sul passo 5

Eseguito l'esperimento 6 sullo stack dedicato del commit `db13d87`, con timeout Redis di 250 ms, upstream a 500 ms, prefetch 4 e concorrenza 2. Dopo lo stop di Redis, la prima lettura ha trovato la connessione chiusa e ha fallito in **4,3 ms**. Con Redis attivo e comandi sospesi per 8 s, la lettura singola ha atteso la risposta per **252,9 ms** prima del fallback. Le due trace sono durate rispettivamente **512,6 ms** e **761,1 ms**.

Nei batch da sei, lo span `GET` Redis ha raggiunto il timeout in entrambi gli scenari. Con Redis fermo, lo stack dell'eccezione mostra l'attesa nella risoluzione del nome durante l'apertura di nuove connessioni. Con Redis lento, mostra l'attesa della risposta all'inizializzazione delle connessioni. L'attesa locale massima è stata rispettivamente **760,6 ms** e **759,0 ms**. Entrambe le trace batch sono durate circa **2,29 s**. Tutti i 14 messaggi nei due scenari hanno completato il fallback HTTP e ricevuto l'ack. Dopo la prova lo stesso worker è tornato a scrivere in Redis e la coda di lavoro era vuota con un consumer.

### 25 novembre 2026 — batch con cache fredda, mista e calda sul passo 5

Eseguito l'esperimento 7 sullo stack dedicato del commit `db13d87`, con prefetch 4, concorrenza 2, TTL di 30 s e upstream a 500 ms. Usati sei codici distinti per scenario. Prima del batch misurato, `PTTL` ha confermato lo stato iniziale di tutte le chiavi. I tempi degli ack partono dall'inizio del `POST /checks` del batch misurato.

| Scenario | Chiamate upstream | Ack degli hit | Ultimo ack | Attesa locale massima | Span |
|---|---:|---:|---:|---:|---:|
| Cache fredda | 6 | — | 1.521,3 ms | 503,8 ms | 43 |
| Cache mista, miss prima | 3 | 511,3–512,5 ms | 1.014,3 ms | 503,5 ms | 34 |
| Cache mista, hit prima | 3 | 3,1–6,1 ms | 1.019,2 ms | 503,6 ms | 34 |
| Cache calda | 0 | 3,3–8,3 ms | 8,3 ms | 0,2 ms | 25 |

Con i miss per primi, il primo hit ha atteso **503,5 ms** per ottenere uno slot, occupato dai primi due miss. Con gli hit per primi, tutti e tre hanno ricevuto l'ack entro **6,1 ms**. I tre miss hanno comunque richiesto due turni in entrambe le prove miste. Verificati i 24 ack dei batch misurati, ciascuno correlato al relativo span consumer. Coda vuota con un consumer al termine.

### 25 novembre 2026 — recupero di voci Redis invalide sul passo 5

Eseguito l'esperimento 8 sullo stack dedicato del commit `db13d87`. Preparate due chiavi temporanee con un JSON valido riferito a un altro codice e una lista Redis. Nel primo caso il `GET` è riuscito e il log `ValueError` è stato correlato a `process_check`. Nel secondo il `GET` ha registrato `WRONGTYPE` e il log `ResponseError` è stato correlato allo span del comando.

Entrambe le trace di recupero hanno mostrato `lab.cache.lookup=invalid`, una chiamata HTTP riuscita e `lab.cache.store=stored`, con **8 span** e un ack ciascuna. In Redis entrambe le chiavi contenevano poi il JSON corretto come stringa, con **29.660 ms** e **29.645 ms** di TTL residuo dopo i rispettivi ack. Il secondo invio di ciascun codice ha prodotto un hit con **5 span** e un ack. A fine prova la coda era vuota con un consumer.

### 25 novembre 2026 — scrittura Redis rifiutata sul passo 5

Eseguito l'esperimento 9 sullo stack dedicato del commit `db13d87`. Una regola ACL temporanea ha vietato `SET` lasciando disponibile `GET`. La chiave precaricata ha prodotto un hit. Due invii dello stesso codice nuovo hanno invece prodotto due miss, due risposte HTTP `200` e due ack. In entrambe le trace da **8 span** lo span `GET` è riuscito, lo span `SET` ha registrato `NoPermissionError` e `process_check` ha riportato `lab.cache.store=error`. Verificati il log correlato a ciascuno span `SET` e l'assenza della chiave dopo ogni ack.

Ripristinata e verificata la regola ACL originale. Sullo stesso worker il successivo invio ha scritto il risultato, con **29.606 ms** di TTL residuo dopo l'ack. L'invio seguente ha prodotto un hit. A fine prova la coda era vuota con un consumer.

### 25 novembre 2026 — riconsegna dopo il SET e prima dell'ack sul passo 5

Eseguito l'esperimento 10 sullo stack dedicato del commit `db13d87`. In entrambe le prove un worker temporaneo si è sospeso subito dopo il `SET` riuscito. Verificati il valore Redis e una consegna in attesa di ack. Dopo `SIGKILL`, RabbitMQ aveva un messaggio pronto e zero consegne senza ack. Al riavvio il worker normale ha ricevuto lo stesso `message_id` con `redelivered=true` e ha inviato l'ack.

Nel primo caso, al riavvio restavano **27.924 ms** di TTL e la riconsegna ha prodotto un hit. L'unica chiamata HTTP era quella della prima consegna. Nel secondo caso, il riavvio è avvenuto dopo `PTTL=-2` e la riconsegna ha prodotto un miss, una seconda chiamata HTTP e un nuovo `SET`. Le trace includono gli span Redis e HTTP conclusi prima dell'arresto e il ramo completo della riconsegna. Rimossi worker temporanei e punto di arresto. Dopo l'ultimo ack il contatore campionato dei consumer indicava ancora zero. La verifica diretta nell'elenco dei consumer ha confermato un consumer attivo e la coda vuota.

### 27 novembre 2026 — verifica di allineamento della documentazione

Confrontati README, roadmap, istruzioni di sviluppo e guida con il checkout `4183b2b`, i test, il lockfile, Compose, Dockerfile, Collector e workflow CI. Confermati i passi 0–6 completati e il passo 7 come prossimo incremento. Precisati il requisito di instradamento del `202`, le funzioni che gestiscono retry e DLQ e il comando per il collaudo HTTP a un solo tentativo. La guida rimanda al registro delle prove Redis eseguite sul passo 5.

Superati `uv sync --locked`, **159 test unitari**, Ruff, controllo della formattazione e pydocstyle Google, con Python `3.13.17` e `uv 0.13.7`. Superate anche la build del pacchetto con cache locale in modalità offline, la validazione Compose e la verifica dei collegamenti e delle ancore nei 10 file Markdown versionati.

Raccolti **19 casi di integrazione**. Il daemon Docker non era raggiungibile durante la verifica, quindi per l'esecuzione dei test di integrazione, la build Docker e i collaudi in container valgono gli esiti precedenti. Lo stato della CI su GitHub resta quello registrato nelle voci precedenti.

### 28 novembre 2026 — esperimento 1 del passo 6: successo all'ultimo tentativo

Eseguite due prove sullo stack Compose `observability-lab` dal checkout `7c7b7f7`, con cache disattivata, tre tentativi disponibili e upstream a 500 ms. L'API ha risposto `202` in entrambi i casi. Ogni trace aveva 12 span, con un solo consumer e tre `process_check` figli. I log `retry_scheduled` riportavano attese di 250 e 500 ms.

| `503` iniziali | Risposte upstream | Attese misurate tra tentativi | Esito |
|---|---|---|---|
| 2 | `503 → 503 → 200` | 250,89 ms e 501,03 ms | Ack al terzo tentativo |
| 3 | `503 → 503 → 503` | 250,71 ms e 501,11 ms | Reject al terzo tentativo e inoltro in DLQ |

In DLQ sono stati verificati body, identificativi e `x-death` con `reason=rejected` e `count=1`. La quarta chiamata, inviata direttamente a upstream dopo il reject, ha ricevuto `200`. Ripristinati e verificati upstream con zero guasti iniziali e il TTL della cache di 30 s. Lo stack è rimasto avviato con la coda di lavoro vuota, un consumer attivo e il messaggio rifiutato disponibile in DLQ.

### 28 novembre 2026 — esperimento 2 del passo 6: timeout dal lato client e server

Confrontate due prove sullo stack `observability-lab` dal checkout `7c7b7f7`, con cache disattivata, timeout di lettura di 2 s e tre tentativi per consegna. L'API ha risposto `202` in entrambi i casi. Ogni trace aveva 12 span, con tre coppie di span HTTP client e server correlate ai `process_check` e ai log.

| Scenario | Esito delle tre chiamate nel worker | Esito delle tre chiamate in upstream | Durata del consumer |
|---|---|---|---|
| `503` dopo 100 ms | `HTTPStatusError`, con risposta `503` | `503` | 1,12 s |
| `200` dopo 3,5 s | `ReadTimeout` dopo 2,005–2,010 s | `200` dopo circa 3,50 s | 6,78 s |

Nello scenario lento, upstream ha concluso le prime due richieste **1.242,84 ms** e **993,46 ms** dopo l'inizio della chiamata client successiva. L'ultima richiesta è terminata **1.494,29 ms** dopo l'evento `message_rejected` del worker. Entrambe le consegne sono terminate con reject al terzo tentativo. I messaggi pronti in DLQ sono passati da uno a tre. Ripristinati il TTL della cache di 30 s e lo scenario upstream `200` dopo 500 ms. Lo stack è rimasto avviato con la coda di lavoro vuota e un consumer attivo.

### 28 novembre 2026 — esperimento 3 del passo 6: rifiuto immediato e dopo i retry

Eseguite le prove sullo stack Compose dedicato `observability-lab-exp3`, con cache disattivata e upstream a `503` dopo 100 ms. Pubblicato il body malformato `{"code":` sull'exchange `lab.checks` tramite l'API di gestione RabbitMQ. Il worker ha registrato `ValidationError` e `message_rejected` sul solo span consumer, durato **3,23 ms**, con `lab.attempts=0`. Il messaggio valido, inviato tramite `POST /checks` con risposta `202`, ha prodotto tre `503`, due `retry_scheduled` e un rifiuto finale. La seconda trace aveva **12 span**, con `lab.attempts=3` e durata del consumer di **1,12 s**.

Verificati in DLQ i body originali, `message_id` e `correlation_id` per entrambi i messaggi. Ciascuno aveva `x-death.queue=lab.checks.worker`, `reason=rejected` e `count=1`. La lettura con requeue li ha lasciati disponibili. Lo stack dedicato è rimasto avviato con la coda di lavoro vuota, un consumer attivo e due messaggi in DLQ.

### 28 novembre 2026 — esperimento 4 del passo 6: prefetch durante il retry

Confrontati prefetch 1 e 2 sullo stack principale con concorrenza 1, cache disattivata e attesa di retry di 5 s. In entrambe le prove upstream ha risposto `503` alla prima richiesta di A e `200` alle successive, dopo circa 100 ms. Il `POST /checks` di B è partito circa 0,7 s dopo `retry_scheduled` di A.

| Prefetch | Invio → ricezione di B | Attesa locale di B | Inizio `POST` → ack di B |
|---|---|---|---|
| 1 | 4.408,81 ms | 0,12 ms | 4.514,20 ms |
| 2 | 1,63 ms | 0,26 ms | 107,60 ms |

Con prefetch 1, RabbitMQ mostrava un messaggio pronto e una consegna senza ack. Il worker ha ricevuto B **0,69 ms** dopo l'ack di A. Con prefetch 2, B ha ricevuto l'ack **4.188,05 ms** prima dell'inizio del secondo tentativo di A. Correlati tutti e quattro gli ack alle rispettive trace. Ripristinati i valori iniziali di worker e upstream, con coda di lavoro vuota, un consumer attivo e tre messaggi pronti in DLQ.

### 28 novembre 2026 — esperimento 5 del passo 6: cache popolata tra due tentativi

Due richieste distinte hanno usato lo stesso codice nuovo `STEP6-EXP5-F4BA13B4`, con prefetch 2, concorrenza 1, TTL di 30 s e attesa di retry di 5 s. Prima della prova, `PTTL=-2` confermava che la chiave era assente. Al primo tentativo A ha osservato un miss e ha ricevuto `503`. B è partito **674,39 ms** dopo `retry_scheduled`, ha osservato un miss, ha ricevuto `200` e ha scritto il risultato in Redis. Dopo l'ack di B, Redis conteneva il risultato atteso con **29.605 ms** di TTL residuo.

Il `SET` di B è terminato **4.219,48 ms** prima del `GET` del secondo tentativo di A. Il tentativo ha osservato `lab.cache.lookup=hit`, ha eseguito il solo `GET` Redis ed è durato **0,70 ms** prima dell'ack della consegna. Le trace di A e B contenevano rispettivamente **9 e 8 span**. I log di upstream hanno confermato le due chiamate, correlate al `503` di A e al `200` di B. Ripristinata la configurazione iniziale, con coda di lavoro vuota, un consumer attivo e tre messaggi pronti in DLQ.

### 28 novembre 2026 — esperimento 6 del passo 6: arresto durante il retry

Confrontati due arresti del worker sullo stack principale con cache disattivata, retry a 5 s e upstream configurato per un solo `503` iniziale. Gli eventi Docker hanno registrato `SIGTERM` durante l'attesa in entrambe le prove. I due processi sono usciti con codice `0`.

| Tempo concesso al drenaggio | Esito osservato | Consegne e tentativi |
|---|---|---|
| 8 s | Ack **4.188,72 ms** dopo `SIGTERM`. Coda di lavoro vuota all'arresto. | Un consumer con due tentativi. |
| 250 ms | `processing_cancelled` **250,83 ms** dopo `SIGTERM`. Un messaggio pronto e zero consegne senza ack all'arresto. | Due consumer nella stessa trace, uno per consegna, con un tentativo ciascuno. |

Nella seconda prova, al riavvio dello stesso container il worker ha ricevuto lo stesso `message_id` con `redelivered=true`. Il nuovo consumer ha ereditato il producer originale e ha inviato l'ack al tentativo 1. Le trace contenevano rispettivamente **9 e 10 span**. Ripristinati il tempo di drenaggio di 5 s e gli altri valori iniziali, con coda di lavoro vuota, un consumer attivo e tre messaggi pronti in DLQ.

### 28 novembre 2026 — esperimento 7 del passo 6: budget per consegna

Inviato un messaggio sullo stack principale con cache disattivata, upstream sempre a `503`, limite di tre tentativi per consegna e attese di 5 e 10 s. Il worker è stato fermato dopo il primo `retry_scheduled`, con un tempo di drenaggio di 250 ms. Alla chiusura, RabbitMQ mostrava un messaggio pronto e zero consegne senza ack. Il worker è uscito con codice `0`.

Al riavvio dello stesso container, RabbitMQ ha riconsegnato lo stesso `message_id` con `redelivered=true`. Jaeger ha mostrato **16 span** e due consumer figli del producer originale, con `lab.attempts=1` e `lab.attempts=3`. I quattro `process_check` riportavano quattro `503`. Il primo consumer si è chiuso con `processing_cancelled`. Il secondo è durato **15,37 s** e ha registrato `message_rejected` dopo il terzo tentativo.

Verificati il body e gli identificativi nella DLQ, con `x-death.queue=lab.checks.worker`, `reason=rejected` e `count=1`. Ripristinata la configurazione iniziale. Alla fine la coda di lavoro era vuota con un consumer e la DLQ conteneva quattro messaggi, incluso quello appena rifiutato.

### 28 novembre 2026 — esperimento aggiuntivo del passo 6: saturazione del prefetch

Inviato un batch di sei codici distinti sullo stack principale con prefetch 4, concorrenza 2, cache disattivata e upstream sempre a `503` dopo circa 100 ms. L'API ha risposto `202`. Il worker aveva tre tentativi disponibili, con attese di 5 e 10 s.

Tra **0,28 e 5,17 s** dall'inizio del `POST`, i primi quattro messaggi erano tra il primo e il secondo tentativo e nessuno span `process_check` era attivo. Nel campionamento tra **1,04 e 1,26 s**, RabbitMQ riportava **4 Unacked e 2 Ready**. L'elenco diretto dei consumer confermava un consumer con prefetch 4. La prima esecuzione si era interrotta dopo la rilevazione di un conteggio campionato dei consumer pari a zero. La seconda ha usato l'elenco dei consumer registrati per verificare il prefetch.

Solo dopo i primi rifiuti, intorno a **15,39 s**, il worker ha ricevuto i due messaggi rimasti pronti. La trace di **67 span** mostrava i sei rami, con **18 tentativi** e al massimo due `process_check` attivi insieme. L'ultimo rifiuto è avvenuto a **30,82 s**. La DLQ è passata da quattro a dieci messaggi. Ripristinata la configurazione iniziale e verificata la coda di lavoro vuota con un consumer attivo.

### 28 novembre 2026 — verifica di allineamento della documentazione

Confrontati README, roadmap, istruzioni di sviluppo e guida con codice, script di collaudo, configurazione Compose e workflow CI del checkout `7c7b7f7`. Precisati il ruolo di `rabbitmq-init`, l'avvio del worker su Windows, i prerequisiti dei collaudi in container e il comportamento di validazione, retry e cache. Collegata la guida ai risultati degli esperimenti del passo 6. Verificati **194 collegamenti locali**, di cui **94 con ancora**, nei 10 file Markdown versionati.

Superati `uv sync --locked`, **159 test unitari**, **19 test di integrazione** con RabbitMQ e Redis già in esecuzione, Ruff, controllo della formattazione, pydocstyle Google e build di wheel e archivio sorgente. Superata la validazione Compose. L'API su `/docs`, upstream su `/health` e l'interfaccia Jaeger hanno risposto `200` sulle porte predefinite. Ambiente Windows con Python `3.13.17`, `uv 0.13.7` e Compose `5.6.1`.

La sandbox ha negato l'accesso al daemon Docker, quindi per la build Docker e gli script dei passi 1–6 valgono gli esiti precedenti. La verifica della CI ha riguardato il workflow nel repository.

### 28 novembre 2026 — collaudo del passo 7

Verificati `uv sync --locked`, **162 test unitari**, **19 test di integrazione** con RabbitMQ e Redis reali, Ruff, formattazione, pydocstyle Google, build di wheel e archivio sorgente e validazione Compose. Il backend di build è stato risolto dalla cache con `uv build --offline` dopo il blocco di rete della sandbox. Verificati anche **203 collegamenti locali**, di cui **99 con ancora**.

Costruita l'immagine del laboratorio e avviato lo stack isolato `observability-lab-step7` su porte dedicate. Il collaudo verifica una risposta `202`, tre `503` da upstream, un reject in DLQ e la corrispondenza fra `request_id`, `message_id`, trace e span consumer nei log indicizzati. Log e trace rimangono accessibili dopo la ricreazione di Elasticsearch e Jaeger con lo stesso volume. Verificati anche `202` e ack su stdout con Collector fermo e il ritorno di entrambi i segnali per una nuova richiesta dopo il riavvio.

La query via API di Grafana ha restituito `processing_failed` con il `TraceId` atteso. L'indirizzo ricavato dal data link ha risposto `200` sulla porta Jaeger rimappata. Il controllo nel browser è stato completato durante la revisione successiva.

### 28 novembre 2026 — verifica in Explore durante la revisione

Sullo stack dedicato già in esecuzione, la query per `message_id` ha mostrato `processing_failed`. Il link del campo `TraceId` ha aperto Jaeger sulla porta `36686` con la stessa trace, 12 span e tre tentativi del worker. Lo `SpanId` del log corrispondeva al consumer. Il grafico **Logs volume** ha restituito un errore perché Elasticsearch mappa `SeverityText` come `text`. La stessa aggregazione su `SeverityText.keyword` è riuscita.

Ripetuti con esito positivo **162 test unitari**, **19 test di integrazione** con RabbitMQ e Redis dello stack dedicato, Ruff, controllo della formattazione, pydocstyle Google, build del pacchetto e validazione Compose. La verifica in Explore ha riusato i dati del collaudo precedente.

### 28 novembre 2026 — correzione del volume dei log

Su un Elasticsearch temporaneo con indice nuovo, il template ha mappato `SeverityText` come `keyword` e l'aggregazione ha contato un evento `WARNING`. Sullo stack dedicato con l'indice esistente, l'aggiornamento del mapping ha conservato il log usato nella revisione. Explore ha mostrato `warning` con totale 1 e il livello `WARN` sulla riga. La verifica via API ha confermato conteggio, riga e destinazione Jaeger. Superati validazione Compose, Ruff, formattazione e pydocstyle sullo script di collaudo.

### 28 novembre 2026 — isolamento dei log e label Jaeger

Due test con API e upstream nello stesso processo hanno verificato l'attribuzione degli eventi su stdout e via OTLP. L'API esporta prima, durante e dopo il lifespan di upstream, anche quando upstream usa solo stdout. Superati **164 test unitari**, **19 test di integrazione** con RabbitMQ e Redis, Ruff, formattazione, pydocstyle, build del pacchetto e validazione Compose.

Ricostruito lo stack dedicato e completato `verify_step7.py`, incluse la persistenza dopo ricreazione e la ripresa dopo il fermo del Collector. In Explore il nuovo log di errore mostrava **Apri in Jaeger** sotto `TraceId`. Il clic ha aperto la trace dello stesso errore con 12 span e tre tentativi del worker.

### 28 novembre 2026 — correzioni al mapping dei codici e a stdout

Verificato l'inizializzatore di Compose su quattro indici temporanei in Elasticsearch `8.19.26`: uno nuovo e tre esistenti, rispettivamente con `code` assente, `date` e `text`. Tutti hanno accettato i log dei codici `2026-01-02` e `ABC123`, con ricerca per `message_id` e aggregazione per livello. I documenti preesistenti sono rimasti consultabili. Su un indice con `code` già di tipo `date`, il documento restituisce il codice originale anche quando quel valore viene escluso dall'indicizzazione del campo. [Configurazione](sviluppo.md#avvio-dei-servizi)

Il test di regressione per stdout verifica un solo JSON per evento con due servizi attivi, il ripristino dell'handler allo shutdown e la consegna all'altro stream. Superati **165 test unitari**, **19 di integrazione** con RabbitMQ e Redis, Ruff, pydocstyle, build del pacchetto e validazione Compose. L'accesso al daemon Docker era bloccato in sandbox. Il collaudo integrale con ricreazione dei container resta quello della verifica precedente.

### 28 novembre 2026 — allineamento della documentazione del passo 7

Confrontati README, roadmap, guida e procedure con i sorgenti, gli script di collaudo, Compose, le configurazioni di telemetria e il workflow CI. La revisione include le modifiche del passo 7 presenti nel working tree a partire da `2ca6501`. Aggiornati il percorso di log e trace, la mappa delle funzioni e la prova in Grafana Explore. Aggiunto un esempio PowerShell per eseguire il collaudo del passo 7 su uno stack dedicato. Il prossimo incremento resta il passo 8.

Superati `uv sync --locked --offline`, **165 test unitari**, **19 test di integrazione** con RabbitMQ e Redis già avviati, Ruff, controllo della formattazione, pydocstyle Google e build offline di wheel e archivio sorgente. Ambiente Windows con Python `3.13.17`, `uv 0.13.7` e Compose `5.6.1`. Verificati **206 collegamenti locali**, di cui **100 con ancora**, nei 10 file Markdown versionati. Compose ha validato sia la configurazione predefinita sia l'esempio dedicato, comprese le porte e l'URL pubblico di Jaeger.

Il daemon Docker era inaccessibile dalla sandbox. Per il collaudo in container e il clic nel browser da Grafana a Jaeger valgono gli esiti del passo 7 riportati sopra.

### 29 novembre 2026 — esperimenti didattici del passo 7

Eseguite sette prove Compose sulle modifiche locali del passo 7 a partire da `2ca6501`. Le query e le trace sono state verificate tramite le API di Grafana, Elasticsearch e Jaeger. Per il rifiuto terminale sono stati verificati anche il volume dei log e la destinazione del link **Apri in Jaeger**. [Guida aggiornata](../docs/esperimenti.md#confrontare-i-log-di-docker-e-grafana)

| Prova | Esito osservato |
|---|---|
| Richiesta riuscita | `202` e ack al primo tentativo. Undici righe Docker riconducibili alla richiesta, tra cui due access log e un log HTTPX. Explore ha restituito 4 eventi per `message_id` e 8 per `TraceId`. Questi ultimi corrispondevano a 5 degli 8 span. |
| Rifiuto terminale | `202`, tre risposte upstream `503` e un `processing_failed` di livello `WARNING`. La trace aveva 12 span. Lo `SpanId` del log corrispondeva al consumer. In DLQ lo stesso messaggio aveva `x-death.reason=rejected`. |
| Retry riuscito | Un `503`, `retry_scheduled` con attesa di 250 ms e `200` al secondo tentativo. Un consumer con due tentativi, ack e DLQ vuota. |
| Batch con codice ripetuto | Tre `message_id` e tre ack per `OBS-A`, `OBS-B`, `OBS-A`. Explore ha restituito 12 log per `request_id`, 4 per ciascun `message_id` e 21 per `TraceId`. La trace aveva 19 span e la seconda occorrenza di `OBS-A` ha trovato un hit in Redis. |
| Collector fermo e riavviato | Durante il fermo, `202` e ack su Docker. La trace in Jaeger rispondeva `404` e l'ack era assente dall'indice. Dopo il riavvio sono comparsi 4 log e 4 span del worker per la prima richiesta. Una seconda richiesta ha prodotto 8 log e 8 span tra API, worker e upstream. I log Docker hanno mostrato errori di export nei tre servizi. |
| Persistenza | Ricreati Elasticsearch e Jaeger con nuovi ID container e lo stesso volume Elasticsearch. La query ha restituito lo stesso `processing_failed` e Jaeger gli stessi 12 span del rifiuto originale. |
| Mapping nuovo | Inviato prima `2026-01-02`, poi `ABC123`, entrambi con `202` e ack. Ricerca esatta su `code.keyword` riuscita con 7 log per codice. **Logs volume** ha contato 14 eventi `INFO` usando `SeverityText`. |

Grafana era sulla porta `3000` per la prima prova, `23000` per rifiuto e persistenza, `33000` per il retry riuscito, `43000` per batch e fermo del Collector e `53000` per il mapping nuovo. Al termine, i cinque datasource rispondevano e i log del batch erano ancora disponibili dopo il fermo. I risultati descrivono queste prove. Per i test e i collaudi completi valgono le verifiche registrate il 28 novembre.

### 29 novembre 2026 — timeout HTTP con log centralizzati

Ripetuta la [prova del timeout](../docs/esperimenti.md#forzare-errore-http-e-timeout) sullo stack `observability-lab-exp2` del passo 7, con cache disattivata, timeout di lettura di 2 s e upstream a `200` dopo 3,5 s. L'API ha risposto `202`. Jaeger ha mostrato 12 span con tre tentativi dello stesso consumer. In Grafana, una sola query per `TraceId` ha restituito nove log, tra cui due `retry_scheduled`, `processing_failed` con `ReadTimeout`, `message_rejected` e tre `lookup_completed` con `200`.

Gli span client sono durati tra 2,01 e 2,18 s e quelli di upstream circa 3,5 s ciascuno. L'ultimo span di upstream si è chiuso 1.482 ms dopo `message_rejected`. Verificato lo stesso messaggio in DLQ, cresciuta da uno a due messaggi. Ripristinato upstream a `503` dopo 500 ms.

### 29 novembre 2026 — fermo del solo Jaeger

Fermato Jaeger sullo stack `observability-lab-exp4` con Collector ed Elasticsearch attivi. Per un codice nuovo l'API ha risposto `202` e il worker ha registrato l'ack su Docker. Durante il fermo, Grafana sulla porta `43000` restituiva otto log di API, worker e upstream per il nuovo `TraceId`. Il relativo URL Jaeger era irraggiungibile.

Dopo il riavvio, entro circa 8 s dalla disponibilità dell'API Jaeger, lo stesso URL rispondeva `200` e la trace conteneva otto span. Lo `SpanId` dell'ack coincideva con quello del consumer. Il Collector ha registrato quattro messaggi di retry per l'export verso Jaeger. I log restavano consultabili in Grafana. [Percorso dei due segnali](../docs/architettura.md#esportazione-e-consultazione-della-telemetria)

### 29 novembre 2026 — verifica della documentazione prima del commit del passo 7

Confrontati guida, roadmap e procedure con i sorgenti, gli script, Compose e il workflow CI. Aggiornato il glossario al passo 7, chiarite le differenze tra la configurazione introdotta al passo 2 e quella attuale e riportate nella guida le istruzioni per osservare il timeout HTTP e il fermo di Jaeger. Verificati **224 collegamenti locali**, di cui **118 con ancora**, nei 10 file Markdown versionati.

Superati `uv sync --locked --offline`, **165 test unitari**, **19 test di integrazione** con RabbitMQ e Redis già attivi, Ruff, controllo della formattazione, pydocstyle Google e build offline di wheel e archivio sorgente. Compose ha validato sia la configurazione predefinita sia quella dello stack dedicato. Il daemon Docker era inaccessibile dalla sandbox. Per le prove in container valgono gli esiti già registrati per il passo 7.

### 29 novembre 2026 — implementazione del passo 8

Superati **165 test unitari**, Ruff, formattazione, pydocstyle e `actionlint 1.7.12`. Verificati 231 collegamenti locali della documentazione. Una verifica con risposte simulate ha controllato i filtri Grafana per `INFO` e `WARNING` e il rifiuto di uno `SpanId` discordante. Validati la configurazione Compose e i tag distinti con nome di progetto predefinito e dedicato. In un clone locale privo di `.env`, `uv sync --locked` ha installato 57 pacchetti e `uv build` ha prodotto wheel e archivio sorgente. Ambiente Windows con Python `3.13.17`, `uv 0.13.7`, Docker Engine `29.9.2` e Compose `5.6.1`.

La build dell'immagine applicativa è riuscita. Durante il primo avvio del progetto con volumi nuovi, Docker Desktop ha smesso di rispondere. Le richieste HTTP al progetto e agli stack già attivi sono andate in timeout. `docker compose ps` e `docker stats` hanno restituito HTTP `500` dal daemon. Interrotto il comando di avvio rimasto in attesa.

### 29 novembre 2026 — collaudo Compose del passo 8

Dopo il ripristino di Docker Desktop, completati build e avvio con `--wait` dal clone locale privo di `.env`, su un progetto con volumi nuovi e porte dedicate. Superati **19 test di integrazione**, la prova breve e **tutti e sette i collaudi dei container in sequenza**. La prova breve ha osservato `202`, ack e coda vuota. La trace di otto span comprendeva miss Redis, chiamata HTTP e scrittura in cache. Confermati via API il log `INFO` in Grafana, lo span consumer e il link alla trace in Jaeger.

Con il Collector fermo, la prova breve ha osservato `202`, ack e coda vuota ed è uscita con codice `1` in attesa della trace. Dopo il riavvio del Collector un nuovo messaggio ha superato l'intera prova.

Ripetute le varianti guidate. Con la propagazione disattivata nella sola API sono comparse due trace. Con Jaeger fermo l'ack era ancora visibile in Grafana, e la stessa trace è tornata disponibile al riavvio. L'intervallo tra l'avvio dei primi due handler è stato inferiore a 1 ms con `asyncio.sleep(1)` e pari a 1,052 s con `time.sleep(1)`. Ripristinato il sorgente del worker e superata di nuovo la prova breve. In un secondo progetto con volume Elasticsearch nuovo, Grafana ha trovato sia `2026-01-02` sia `ABC123` in `code.keyword` dopo averli ricevuti in quest'ordine.

Il collaudo del passo 7 ha verificato via API anche il log `WARNING`, il volume per livello, il link e la persistenza dopo la ricreazione di Elasticsearch e Jaeger. La verifica nel browser è stata interrotta perché lo strumento non ha potuto identificare l'URL corrente di Chrome.

### 30 novembre 2026 — correzioni dopo la review del passo 8

Separato l'avvio con porte dedicate dalla sequenza dei collaudi. La prova del mapping parte da un progetto nuovo e invia il codice con formato data per primo. La pulizia del job Compose rimuove anche il tag dell'immagine del collaudo, se presente. Superati `actionlint 1.7.12`, la validazione del tag con `docker compose config` e le prove simulate in Bash con immagine presente, assente ed errori Docker.

### 30 novembre 2026 — allineamento e verifica della documentazione

Confrontati README, roadmap, guida e procedure con i sorgenti, gli script, Compose e il workflow della copia di lavoro. Aggiornati lo stato del passo 8, la descrizione della prova breve e la procedura per aprire una trace da Grafana Explore. Verificati **235 collegamenti locali**, di cui **128 con ancora**, nei 10 file Markdown versionati.

Superati **165 test unitari**, **19 test di integrazione** con RabbitMQ e Redis, Ruff, formattazione, pydocstyle Google e build del pacchetto. Validati la configurazione Compose predefinita e l'esempio con porte dedicate. Nel checkout di lavoro senza `.env`, la build e l'avvio di uno stack nuovo hanno preceduto la prova breve e `verify_step7.py`, entrambe superate. La prova breve ha verificato il log `INFO` dell'ack e gli otto span della trace. Il passo 7 ha confermato via API il link per `processing_failed`, la persistenza dopo la ricreazione di Elasticsearch e Jaeger e la ripresa dell'export dopo il fermo del Collector.

### 30 novembre 2026 — conferma della CI del passo 8

L'utente ha riportato il successo di tutti e tre i job avviati dal push. [Esecuzione su GitHub Actions](https://github.com/carlo-cento/python-observability-lab/actions/runs/46430418057)

| Job | Durata riportata | Dettagli |
|---|---|---|
| Collaudo Compose | 2 min | [Job su GitHub](https://github.com/carlo-cento/python-observability-lab/actions/runs/46430418057/job/141888375362) |
| Integrazione RabbitMQ e Redis | 41 s | [Job su GitHub](https://github.com/carlo-cento/python-observability-lab/actions/runs/46430418057/job/141888374785) |
| Test unitari e qualità | 29 s | [Job su GitHub](https://github.com/carlo-cento/python-observability-lab/actions/runs/46430418057/job/141888375297) |

### 30 novembre 2026 — collaudo nel browser del passo 8

Avviato uno stack Compose con volumi nuovi e porte dedicate da un clone pulito del commit `14fde93`, privo di `.env`. Superati l'avvio con build e `--wait` e `verify_step7.py`, inclusi il rifiuto in DLQ, la persistenza e la ripresa della telemetria dopo il riavvio del Collector.

In Chrome, Grafana Explore ha mostrato una sola riga `processing_failed` e un evento di livello `warning` nel grafico del volume. **Apri in Jaeger** ha aperto la trace `3b0b664e3e130adfed569b090220d63b`, uguale al `TraceId` del log. Lo span `lab.checks receive` del worker aveva lo stesso `SpanId` del log (`8aa9886025f692a4`), tre figli `process_check` con risposte HTTP `503` e l'evento finale `message_rejected`. Fermato lo stack dedicato con `docker compose stop`, conservando i volumi. [Procedura in Explore](../docs/esperimenti.md#aprire-una-trace-da-un-log-in-grafana)

### 30 novembre 2026 — collaudo del passo 9

Superati **174 test unitari**, **19 test di integrazione**, Ruff, formattazione, pydocstyle Google e validazione Compose. Verificati 253 collegamenti locali e ancore. La build e l'avvio con `--wait` sono riusciti su uno stack dedicato con volumi nuovi e porte dedicate.

La prova breve ha verificato la trace di otto span, il log correlato in Grafana e i delta di un ack e un campione per ciascun istogramma. `verify_step9.py` ha verificato successo immediato, recupero dopo un `503` e rifiuto in DLQ dopo tre `503`. I delta letti tramite Grafana sono due ack, un reject, tre retry pianificati e tre campioni per durata. Gli esiti della CI su GitHub registrati sopra si riferiscono al passo 8.

Verificate via API Grafana le query del dashboard. La finestra che includeva la prova breve e i tre scenari ha mostrato il 25% di rifiuti. Nei batch da 20 con concorrenza 2, passando da prefetch 2 a 4 la latenza media di consegna è scesa da 2,178 s a 1,740 s e l'attesa iniziale media è salita da meno di 1 ms a 434 ms. Con Prometheus fermo, il worker ha prodotto ack e log. Dopo il riavvio sono ripresi lo scrape e le query Grafana.

Nel collaudo della correzione del primo scrape, uno stack Compose con volumi nuovi ha restituito media e p95 per tutte e tre le durate dopo una sola consegna. Sono passati anche `verify_step9.py` con i delta di due ack, un reject e tre retry, 174 test unitari, 19 test di integrazione, Ruff e il controllo delle docstring modificate. [Configurazione e prova breve](sviluppo.md#test-e-collaudo)

### 1 dicembre 2026 — verifica di allineamento della documentazione del passo 9

Confrontati README, guida e procedure con i sorgenti, gli script di collaudo, Compose, il provisioning di Grafana e il workflow CI della copia di lavoro. Precisati il perimetro della prova breve, le condizioni di registrazione delle metriche e i controlli locali del passo 9.

Superati `uv sync --locked`, **174 test unitari**, Ruff, formattazione, pydocstyle Google e build del pacchetto con la cache locale in modalità offline. Validate le configurazioni Compose con porte predefinite e dedicate. Verificati **257 collegamenti locali**, di cui **146 con ancora**, nei 10 file Markdown.

Una seconda esecuzione con accesso al daemon Docker `29.9.2` ha completato la build e l'avvio con `--wait` su `observability-lab-step9-audit-20261201094027`, con porte dedicate e volumi nuovi. Superati **19 test di integrazione** con RabbitMQ e Redis. `verify_smoke.py` ha ritrovato il log dell'ack, la trace di otto span e, dopo una sola consegna, media e p95 per tutte e tre le durate.

`verify_step9.py` ha superato i casi di successo, recupero dopo un `503` e rifiuto in DLQ dopo tre `503`. Grafana ha restituito i delta attesi di due ack, un reject, tre retry e tre osservazioni per durata. Lo stack dedicato è stato fermato conservando i volumi. La conferma dei job su GitHub Actions registrata sopra riguarda il passo 8.

### 2 dicembre 2026 — esperimenti sulle metriche del worker

Avviato lo stack Compose `observability-lab-metriche-demo` con porte dedicate e volumi nuovi. La prova dei tre scenari con upstream ha prodotto 2 ack, 1 reject e 3 retry pianificati. Nella finestra dei soli tre scenari, Grafana ha mostrato il 33,3% di rifiuti. [Procedura del passo 9](sviluppo.md#collaudo-dei-servizi-in-container)

- **Prefetch.** Con concorrenza `2`, i due batch da 20 hanno prodotto 20 ack ciascuno, zero retry e zero reject. Da prefetch `2` a `4`, la latenza media fino al callback è scesa da 2,33 s a 1,93 s, mentre l'attesa iniziale nel worker è salita da 0,17 ms a 468 ms. [Procedura](../docs/esperimenti.md#variare-il-prefetch)
- **Volume.** Con prefetch `4` e concorrenza `2`, le ondate da 20, 60 e 120 codici hanno prodotto in totale 200 ack, zero retry e zero reject. La latenza media fino al callback è salita a 1,87 s, 6,87 s e 14,43 s, con 16, 56 e 116 messaggi pronti nei picchi osservati in RabbitMQ. L'attesa media nel worker è rimasta tra 457 e 496 ms. [Procedura](../docs/esperimenti.md#aumentare-il-carico-e-distanziare-gli-invii)
- **Ritmo di invio.** Sullo stesso worker, ognuna delle due prove con tre batch da 20 ha prodotto 60 ack, zero retry e zero reject. Con invii distanziati di sei secondi, la coda si è svuotata prima di ogni batch e il picco di messaggi pronti è sceso da 56 a 16. La latenza media fino al callback è scesa da 6,87 s a 1,82 s. [Procedura](../docs/esperimenti.md#aumentare-il-carico-e-distanziare-gli-invii)
- **P95.** Con otto ack per scenario e zero retry e reject, portare upstream da 550 a 650 ms ha alzato la durata media fino all'ack da 557,3 a 657,1 ms. Tutti i campioni di entrambe le prove sono finiti nel bucket oltre 500 ms e fino a 750 ms. Grafana ha mostrato 737,5 ms di p95 in entrambe le finestre. [Procedura](../docs/esperimenti.md#osservare-la-stima-del-p95)

Verificati i valori tramite le API di Grafana e Prometheus. Ripristinato upstream a `200` dopo 500 ms e lasciato attivo lo stack dedicato.

### 2 dicembre 2026 — verifica prima del commit del passo 9

Allineate alla configurazione effettiva le istruzioni per consultare le metriche e il perimetro del collaudo CI. Superati **174 test unitari**, Ruff, formattazione, pydocstyle Google, build del pacchetto e validazione Compose con porte predefinite e dedicate. Verificati **267 collegamenti locali**, di cui **156 con ancora**, in 10 file Markdown. I collaudi con container e gli esperimenti sono registrati nelle voci precedenti.
