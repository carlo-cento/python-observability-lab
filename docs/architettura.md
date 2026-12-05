# Architettura attuale

[Indice della guida](README.md) · [Messaggistica](messaggistica.md) · [Esperimenti](esperimenti.md) · [Glossario](glossario.md)

## Servizi e flusso di un batch

API FastAPI, RabbitMQ, worker asincrono, Redis, upstream HTTP, OpenTelemetry Collector, Elasticsearch, Jaeger, Prometheus e Grafana restano avviati. `rabbitmq-init` prepara le code e verifica la policy per i rifiuti terminali. `elasticsearch-init` prepara il mapping dell'indice dei log prima dell'avvio di Collector e Grafana. Entrambi terminano dopo l'inizializzazione. [Configurazione Compose](../compose.yaml)

```mermaid
flowchart TB
    client["Client HTTP"] -->|"POST /checks: codes A, B, A"| api["API"]
    api -->|"pubblicazione"| rabbitmq["RabbitMQ"]
    rabbitmq -->|"confirm positivo, nessun ritorno"| api
    api -->|"202: request_id, items"| client
    rabbitmq -->|"consegna"| worker["worker<br/>validazione e handler"]
    worker -->|"ack dopo il successo"| rabbitmq
    worker -->|"reject terminale"| rabbitmq
    rabbitmq -->|"policy"| dlq["DLQ"]
    worker -->|"GET e SET con TTL"| redis["Redis<br/>cache per codice"]
    worker -->|"GET /lookup quando serve"| upstream["upstream HTTP<br/>latenza ed errori controllabili"]
    api --> logs["log JSON su stdout"]
    worker --> logs
    upstream --> logs
    logs --> console["docker compose logs"]
    api --> collector["OpenTelemetry Collector"]
    worker -->|"log, trace, metriche"| collector
    upstream --> collector
    collector -->|"trace"| jaeger["Jaeger"]
    collector -->|"log"| elasticsearch[("Elasticsearch")]
    jaeger -->|"trace"| elasticsearch
    grafana["Grafana"] -->|"ricerca log in Explore"| elasticsearch
    grafana -->|"apri per trace ID"| jaeger
    prometheus["Prometheus"] -->|"scrape /metrics"| collector
    grafana -->|"query PromQL"| prometheus
    rabbitmq --> volume[("volume nominato<br/>rabbitmq-data")]
    elasticsearch --> telemetry_data[("volume nominato<br/>elasticsearch-data")]
    prometheus --> metrics_data[("volume nominato<br/>prometheus-data")]
```

L'API accetta da 1 a 20 codici per richiesta e pubblica un messaggio per ogni occorrenza, nell'ordine ricevuto. Tutti i messaggi condividono il request ID e hanno message ID distinti.

Con i valori predefiniti, RabbitMQ può avere fino a quattro messaggi già consegnati al worker e ancora in attesa di un `ack` o di un `reject` (prefetch). Il worker ne può elaborare fino a due alla volta (concorrenza). Prima dell'ack, usa un risultato valido dalla cache oppure consulta upstream. Il risultato è visibile nei log e nelle trace.

La separazione tra API e worker permette di accettare lavoro anche quando il consumer è fermo, perché il messaggio può attendere nel broker. Il `202` conferma che RabbitMQ ha accettato e instradato tutti i messaggi del batch. Al primo problema di pubblicazione, l'API risponde `503` con lo stato di ogni elemento. [Conferme ed esiti di pubblicazione](messaggistica.md#che-cosa-garantisce-il-202)

## Processi e risorse condivise

API, worker, upstream e `rabbitmq-init` usano la stessa immagine Python, con comandi di avvio distinti. Il worker è un processo `asyncio` e non espone una porta HTTP. `aio-pika` offre operazioni asincrone leggibili lungo il percorso AMQP; la scelta aiuta gli esercizi successivi sulla concorrenza.

API e worker aprono ciascuno una connessione al broker e riusano canale e topologia fino allo shutdown. Nell'API queste risorse vivono nel lifespan di FastAPI; nel worker sono gestite da `run_worker`.

Il worker condivide un `httpx.AsyncClient` e, quando la cache è attiva, un client `redis.asyncio` con il suo pool. Apre le connessioni Redis al primo comando e consulta upstream se la cache è indisponibile. Dopo il drenaggio il worker chiude broker, Redis, HTTP e gli exporter di metriche, trace e log, in quest'ordine. [Avvio mirato dei servizi](../dev/sviluppo.md#avvio-dei-servizi)

Le connessioni al broker, gli exporter OTLP e i thread dei batch processor vengono avviati durante il ciclo di vita dei servizi. La costruzione delle app API e upstream configura già il tracing HTTP.

Compose avvia `rabbitmq-init` dopo il controllo di salute di RabbitMQ. L'inizializzatore configura e verifica la DLQ tramite l'API di gestione. API e worker attendono che abbia terminato con successo. Il worker attende anche upstream, il cui `/health` risponde subito. Dopo il primo collegamento AMQP riuscito, `aio-pika.connect_robust` ripristina connessioni e risorse negli stessi processi API e worker.

All'arresto il worker ferma nuove consegne, attende i callback entro il limite configurato e cancella le attività residue. Le consegne rimaste senza ack possono tornare disponibili alla chiusura della connessione. I timeout e i margini concessi da Compose sono documentati in [sviluppo locale](../dev/sviluppo.md#configurazione).

## Una trace attraverso i processi

```text
POST /checks                            SERVER, api
├─ lab.checks,check.requested send       PRODUCER, api (messaggio A)
│  └─ lab.checks receive                 CONSUMER, worker
│     └─ process_check                   INTERNAL, worker
│        ├─ GET                         CLIENT, Redis
│        ├─ GET                         CLIENT, HTTP
│        │  └─ GET /lookup              SERVER, upstream
│        └─ SET                         CLIENT, Redis
└─ lab.checks,check.requested send       PRODUCER, api (messaggio B)
   └─ ... ramo del secondo messaggio
```

Le instrumentazioni ufficiali FastAPI, HTTPX e aio-pika gestiscono span di trasporto e propagazione. Il worker aggiunge `process_check` e uno span `CLIENT` per comando Redis tentato, con `db.system.name=redis` e `db.operation.name` uguale a `GET` o `SET`. I due tipi di `GET` si distinguono dagli attributi. Sullo span applicativo, `lab.cache.lookup` indica l'esito della lettura e `lab.cache.store` quello della scrittura tentata.

I conteggi seguenti valgono con la propagazione attiva e per i messaggi riusciti al primo tentativo della prima consegna. Per un singolo messaggio, la trace contiene **5 span** con un hit, **8** con un miss seguito da scrittura in Redis e **7** con una lettura Redis fallita seguita da una consultazione HTTP riuscita. Con la cache disattivata, un batch di N messaggi produce **1 + 5N span**, uno per la richiesta HTTP e cinque per messaggio.

Il producer automatico comprende la chiamata di publish e il confirm; l'attesa preliminare del canale resta nello span HTTP, con eventi `publisher_wait_started`, `publisher_ready` e `message_sent` associati al message ID. Il consumer comprende attesa dello slot, handler e settlement. Una relazione parent/child esprime causalità: il consumo può proseguire dopo la fine del producer o iniziare prima del confirm; gli intervalli non devono essere interamente annidati.

Nel retry più span `process_check` sono figli dello stesso consumer. Ciascuno contiene soltanto le operazioni di quel tentativo. Con la cache disattivata, un messaggio che riesce al secondo tentativo dopo un `503` produce **9 span**. Il retry aggiunge uno span `process_check` e i due span della seconda consultazione HTTP. Una riconsegna aggiunge un consumer sotto lo stesso producer. La [guida alla messaggistica](messaggistica.md#riconsegna-ed-errori) descrive i casi e gli esiti.

I nomi e gli attributi AMQP sono quelli emessi dall'instrumentazione fissata, inclusi `messaging.message.id` e `messaging.conversation_id`. I collaudi identificano i rami tramite kind, ID e parent, senza dipendere dal nome del producer o consumer. Gli errori prima del publish e i timeout esterni sono registrati nello span HTTP: un producer terminato per cancellazione non è necessariamente marcato come errore dall'instrumentazione ufficiale.

`instrument_amqp` installa i wrapper durante il ciclo di vita del servizio e li rimuove dopo la chiusura AMQP, senza impostare un provider globale. I wrapper agiscono sull'intero processo: API e worker usano processi separati; i test con provider distinti separano le fasi di pubblicazione e consumo. Un adattatore del propagatore configurato ignora header non testuali, parte da contesto vuoto e ripristina il propagatore precedente all'uscita. Header assenti o invalidi generano una nuova trace nel worker, senza contaminazioni tra callback.

L'instrumentazione ufficiale HTTPX crea lo span client e propaga il contesto W3C. FastAPI upstream estrae il parent remoto. Il risultato compare in `lab.upstream.result=ok` sull'handler e sul server per le consultazioni HTTP e in `lab.cache.result=ok` sull'handler per gli hit. La [guida HTTP](messaggistica.md#consultazione-http-e-risultato) descrive contratto e fallimenti.

## Esportazione e consultazione della telemetria

Ogni servizio applicativo usa il campionamento al 100% per le operazioni instrumentate. Upstream esclude `/health` dal tracing. I servizi scrivono i log in JSON su stdout. In Compose l'handler stdout inoltra gli eventi emessi con `log_event` all'handler OTLP del servizio corrente. Le righe delle librerie intercettate dal logging restano consultabili su stdout. Il Collector riceve la telemetria in HTTP/protobuf. Esporta i log in Elasticsearch e invia le trace a Jaeger, che le salva nello stesso Elasticsearch.

Quando più servizi condividono un processo, usano lo stesso handler stdout. Un contesto distinto per ogni istanza associa i record al servizio che sta lavorando e al suo exporter OTLP. Il middleware ASGI imposta il contesto a ogni chiamata, perché il server può eseguire il lifespan e le richieste in task separati.

Trace e log usano ciascuno una coda SDK da 256 elementi, un export in background con timeout HTTP di due secondi e fino a cinque secondi di drenaggio fuori dall'event loop. Il lavoro applicativo prosegue con Collector indisponibile. Le code in memoria possono perdere telemetria durante un guasto. I dati già indicizzati sopravvivono alla ricreazione dei container con lo stesso volume Elasticsearch.

Grafana Explore interroga l'indice `lab-application-logs` e mostra il volume dei log per livello usando `SeverityText`. Dal dettaglio di una riga, il link **Apri in Jaeger** usa `TraceId` per aprire la trace. Lo `SpanId` di `processing_failed` individua il consumer che ha registrato il fallimento. [Esperimento di correlazione](esperimenti.md#aprire-una-trace-da-un-log-in-grafana)

### Metriche del worker

Il worker registra le misure con un `MeterProvider` locale e invia aggregati cumulativi via OTLP ogni secondo. Il Collector le espone su `otel-collector:9464` nella rete di Compose. Prometheus esegue lo scrape ogni cinque secondi e conserva i campioni nel proprio volume per sette giorni. Grafana usa il datasource **Metriche del laboratorio** per interrogare le serie. A ogni avvio il worker ottiene un'identità distinta, così Prometheus può calcolare i tassi per istanza prima di sommarli.

Il Collector trasmette il timestamp di inizio delle serie cumulative. Prometheus usa quel timestamp per inserire un punto a zero quando acquisisce una nuova serie. Quando entrambi i punti cadono nella finestra, `rate()` può includere le osservazioni precedenti al primo scrape. [Configurazione della raccolta](../dev/sviluppo.md#configurazione)

| Serie | Significato |
|---|---|
| `lab_worker_delivery_latency_seconds` | Dall'invio al callback AMQP, con rete, broker e attesa del callback. Timestamp assenti, invalidi o futuri fanno omettere il campione. |
| `lab_worker_initial_wait_seconds` | Dal callback all'inizio del primo handler, inclusa la validazione. Viene registrata solo dopo la validazione riuscita del messaggio. |
| `lab_worker_settlement_duration_seconds` | Dal callback al completamento della chiamata AMQP di ack o reject, inclusi tentativi e attese. |
| `lab_worker_deliveries_total` | Chiamate AMQP terminate senza errori, con `outcome=ack` o `outcome=reject`. Una riconsegna costituisce una nuova consegna. |
| `lab_worker_retries_scheduled_total` | Retry pianificati, compresi quelli interrotti durante l'attesa. |

In Prometheus, ogni istogramma è consultabile nelle serie con suffisso `_bucket`, `_sum` e `_count`. Il dashboard usa finestre di un minuto per calcolare media, p95 e tassi di esiti e retry al minuto. La percentuale di rifiuto divide il tasso dei reject per il tasso complessivo di ack e reject quando ci sono esiti nella finestra. Un errore HTTP recuperato incrementa i retry e termina con un ack. Una consegna cancellata prima del settlement o con esito del settlement incerto può aver già prodotto campioni di latenza o attesa iniziale e retry pianificati. Il contatore degli esiti e la durata fino al settlement vengono aggiornati solo dopo una chiamata di ack o reject riuscita. [Esperimento sulle attese](esperimenti.md#confrontare-le-attese-in-grafana)

## Dove leggere le funzioni implementate

| File | Elementi principali e responsabilità |
|---|---|
| [contracts.py](../src/observability_lab/contracts.py) | `ChecksRequested` valida il batch HTTP; `CheckRequested` il messaggio singolo; `CheckPublication`, `ChecksAccepted` e `ChecksFailed` espongono gli esiti; `CheckResult` valida upstream |
| [settings.py](../src/observability_lab/settings.py) | `Settings` legge la configurazione e valida nomi, timeout, prefetch e concorrenza |
| [api.py](../src/observability_lab/api.py) | `create_app` costruisce FastAPI e configura l'instrumentazione HTTP. Il lifespan gestisce broker ed export OTLP. `request_check` pubblica e traduce gli esiti in risposte HTTP |
| [messaging.py](../src/observability_lab/messaging.py) | `build_message` serializza contratto e metadati; `declare_topology` prepara exchange, coda e binding; `open_broker` gestisce le risorse; `Broker.publish` attende conferma e instradamento |
| [worker.py](../src/observability_lab/worker.py) | `delivery_timing` stima la latenza di consegna. `Worker.start` configura QoS e consumer. `handle_message` arricchisce lo span consumer. `_run_attempts` gestisce slot, validazione e tentativi. `process_check` consulta cache e upstream. `_process_delivery` osserva l'esito e invia ack o reject. `stop` drena i callback e `run_worker` gestisce risorse e segnali |
| [logging.py](../src/observability_lab/logging.py) | `export_logs` gestisce stdout, export OTLP facoltativo e drenaggio. `EventFormatter` produce JSON. `ServiceLogging` e `ServiceLoggingMiddleware` associano i record al servizio corrente. `log_event` aggiunge esito e campi applicativi |
| [metrics.py](../src/observability_lab/metrics.py) | `WorkerMetrics` definisce istogrammi e contatori. `export_worker_metrics` gestisce invio periodico e shutdown del provider locale |
| [http_client.py](../src/observability_lab/http_client.py) | `open_http_client` gestisce client condiviso, timeout e trasporto HTTP instrumentato |
| [cache.py](../src/observability_lab/cache.py) | `open_result_cache` gestisce il pool Redis; `ResultCache` valida le letture, scrive con TTL e traccia i comandi |
| [upstream.py](../src/observability_lab/upstream.py) | `create_app` costruisce il simulatore; `lookup` attende e risponde secondo configurazione; `health` verifica il server senza simulare guasti |
| [tracing.py](../src/observability_lab/tracing.py) | `instrument_amqp` gestisce wrapper e propagatore tollerante; `create_provider` prepara identità e campionamento; `export_traces` gestisce export e shutdown; `record_failure` registra errori intercettati |
| [telemetry.py](../src/observability_lab/telemetry.py) | `wait_for_shutdown` attende per un tempo limitato la chiusura dei provider fuori dall'event loop |
| [verify_step1.py](../scripts/verify_step1.py) | Collauda i servizi in container, inclusi persistenza, riconnessione e shutdown |
| [verify_step2.py](../scripts/verify_step2.py) | Verifica trace e parent tramite API Jaeger v3, correlazione dei log, backlog e guasto del Collector |
| [verify_step3.py](../scripts/verify_step3.py) | Verifica successo, 503 e timeout con un tentativo, reject e arrivo in DLQ |
| [verify_step4.py](../scripts/verify_step4.py) | Confronta quattro combinazioni di prefetch e concorrenza su sei messaggi e 31 span, poi ripristina worker e upstream |
| [verify_step5.py](../scripts/verify_step5.py) | Verifica hit, miss, scadenza, fallback e ripresa della cache dopo il riavvio di Redis |
| [broker_setup.py](../src/observability_lab/broker_setup.py) | Configura la DLQ e verifica l'instradamento della policy effettiva sulla coda di lavoro |
| [verify_step6.py](../scripts/verify_step6.py) | Verifica recupero, esaurimento, riconsegna dopo interruzione e cache per tentativo |
| [verify_step7.py](../scripts/verify_step7.py) | Verifica campi indicizzati, query e volume dei log in Grafana, link a Jaeger, persistenza e ripresa dell'export dopo un guasto del Collector |
| [verify_step9.py](../scripts/verify_step9.py) | Verifica le metriche visibili da Grafana nei casi di successo, recupero e rifiuto terminale |
| [verify_smoke.py](../scripts/verify_smoke.py) | Segue una richiesta fino all'ack e verifica il percorso Redis e HTTP, il log, la trace e le metriche |

Per leggere il codice, seguire contratti → API → messaggistica → worker, quindi i [test](../tests/). Questi ultimi mostrano anche i percorsi di errore e i limiti delle garanzie.
