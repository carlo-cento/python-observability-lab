# Architettura attuale

[Indice della guida](README.md) · [Messaggistica](messaggistica.md) · [Esperimenti](esperimenti.md) · [Glossario](glossario.md)

## Cinque servizi e un messaggio

Il laboratorio esegue cinque servizi con [Docker Compose](../compose.yaml): API FastAPI, RabbitMQ, worker asincrono, OpenTelemetry Collector e Jaeger.

```mermaid
flowchart TB
    client["Client HTTP"] -->|"POST /checks: code ABC123"| api["API"]
    api -->|"pubblicazione"| rabbitmq["RabbitMQ"]
    rabbitmq -->|"confirm positivo, nessun ritorno"| api
    api -->|"202: request_id, message_id"| client
    rabbitmq -->|"consegna"| worker["worker<br/>validazione e handler"]
    worker -->|"ack dopo il successo"| rabbitmq
    api --> logs["log JSON su stdout"]
    worker --> logs
    logs --> console["docker compose logs"]
    api --> collector["OpenTelemetry Collector"]
    worker --> collector
    collector --> jaeger["Jaeger<br/>trace in memoria"]
    rabbitmq --> volume[("volume nominato<br/>rabbitmq-data")]
```

L'API accetta un solo codice per richiesta. Il worker valida il messaggio ed esegue un handler che oggi registra soltanto il codice a livello debug. Il completamento si osserva nei log del callback; non esiste ancora un endpoint per consultare risultati.

La separazione tra API e worker permette di accettare lavoro anche quando il consumer è fermo: il messaggio può attendere nel broker. La risposta HTTP conferma la pubblicazione accettata e instradata. Il significato delle conferme e degli esiti incerti è spiegato in [messaggistica](messaggistica.md).

## Processi e risorse condivise

API e worker usano la stessa immagine Python, con comandi di avvio distinti. Il worker è un processo `asyncio` e non espone una porta HTTP. `aio-pika` offre operazioni asincrone leggibili lungo il percorso AMQP; la scelta aiuta gli esercizi successivi sulla concorrenza.

Ogni processo apre una propria connessione al broker e riusa canale e topologia fino allo shutdown. Nell'API queste risorse vivono nel lifespan di FastAPI; nel worker sono gestite da `run_worker`.

Lo stesso ciclo di vita avvia l'exporter OTLP e il thread di `BatchSpanProcessor`, poi drena le trace dopo la chiusura delle risorse AMQP. Il provider può essere costruito senza aprire connessioni o avviare thread: importare il modulo dell'API rimane un'operazione inerte. I test iniettano provider distinti senza sostituire quello globale.

Compose aspetta il healthcheck di RabbitMQ prima di avviare i processi applicativi. Se il primo collegamento fallisce, il servizio termina. Dopo una connessione riuscita, `aio-pika.connect_robust` gestisce riconnessione e ripristino delle risorse. Con `restart: "no"`, il riavvio del broker deve essere recuperato dagli stessi processi API e worker.

All'arresto il worker ferma nuove consegne, attende i callback entro il limite configurato e cancella le attività residue. Le consegne rimaste senza ack possono tornare disponibili alla chiusura della connessione. I timeout e i margini concessi da Compose sono documentati in [sviluppo locale](../dev/sviluppo.md#configurazione).

## Una trace attraverso i processi

```text
POST /checks                    SERVER, api
└─ publish lab.checks            PRODUCER, api
   └─ consume lab.checks.worker  CONSUMER, worker
      └─ process_check           INTERNAL, worker
```

L'instrumentazione ufficiale FastAPI gestisce lo span HTTP e il contesto in ingresso; gli span ASGI tecnici `send` e `receive` sono esclusi. Il codice del laboratorio crea gli span AMQP e usa il propagatore W3C per iniettare negli header il contesto del producer. Il worker lo estrae partendo da un contesto vuoto e lo applica soltanto alla consegna corrente. Un header assente o invalido produce una nuova trace nel worker.

Il producer comprende attesa del canale, pubblicazione e conferma; il consumer va dalla ricezione all'esito di ack/reject. Lo span interno delimita l'handler. Una relazione parent/child esprime causalità: il consumo può proseguire dopo la fine del producer o iniziare prima del suo confirm. I relativi intervalli non devono essere interamente annidati.

Ogni servizio registra tutte le trace. L'exporter usa HTTP/protobuf verso il Collector, che invia batch OTLP HTTP a Jaeger. L'export avviene in background, con timeout HTTP di due secondi. Lo shutdown usa un thread daemon dedicato e attende al massimo cinque secondi fuori dall'event loop; allo scadere registra `tracing_shutdown_timeout` e permette al processo di uscire anche se l'SDK è ancora bloccato, perdendo le trace residue. La coda SDK è limitata a 256 span: con Collector indisponibile il lavoro applicativo continua, ma le trace possono andare perse. Anche il Collector conserva soltanto buffer in memoria.

Jaeger usa storage in memoria: riavviarlo elimina le trace. Log e trace restano segnali distinti; i log JSON includono gli identificativi dello span corrente ma rimangono su stdout. La lettura dei tempi e il controllo negativo sono negli [esperimenti](esperimenti.md#leggere-la-trace-unica).

## Dove leggere le funzioni implementate

| File | Elementi principali e responsabilità |
|---|---|
| [contracts.py](../src/observability_lab/contracts.py) | `CheckRequested` valida input HTTP e body AMQP; `CheckAccepted` espone gli identificativi |
| [settings.py](../src/observability_lab/settings.py) | `Settings` legge configurazione, applica i default e valida nomi e timeout |
| [api.py](../src/observability_lab/api.py) | `create_app` costruisce FastAPI e configura l'instrumentazione HTTP; il lifespan gestisce broker ed export delle trace; `request_check` pubblica e traduce gli esiti in risposte HTTP |
| [messaging.py](../src/observability_lab/messaging.py) | `build_message` serializza contratto e metadati; `declare_topology` prepara exchange, coda e binding; `open_broker` gestisce le risorse; `Broker.publish` attende conferma e instradamento |
| [worker.py](../src/observability_lab/worker.py) | `delivery_timing` calcola la latenza di consegna; `Worker.start` registra il consumer; `handle_message` gestisce span e contesto della consegna, delegando validazione, handler e ack/reject a `_process_delivery`; `stop` drena il lavoro; `run_worker` gestisce broker, tracing e segnali; `main` avvia il processo |
| [logging.py](../src/observability_lab/logging.py) | `configure_logging` configura stdout; `EventFormatter` produce JSON; `log_event` aggiunge esito e campi applicativi |
| [tracing.py](../src/observability_lab/tracing.py) | `create_provider` prepara identità e campionamento; `export_traces` gestisce batch, exporter e shutdown; `record_failure` registra gli errori intercettati |
| [verify_step1.py](../scripts/verify_step1.py) | Collauda i servizi in container, inclusi persistenza, riconnessione e shutdown |
| [verify_step2.py](../scripts/verify_step2.py) | Verifica trace e parent tramite API Jaeger v3, correlazione dei log, backlog e guasto del Collector |

Per leggere il codice, seguire contratti → API → messaggistica → worker, quindi i [test](../tests/). Questi ultimi mostrano anche i percorsi di errore e i limiti delle garanzie.

## Tecnologie già presenti

Il runtime usa Python 3.13, `asyncio`, FastAPI/Uvicorn, Pydantic, `pydantic-settings`, `aio-pika` e OpenTelemetry. I log usano il modulo standard `logging` con un formatter JSON. `httpx` è attualmente una dipendenza di sviluppo per i test. L'instrumentazione automatica di `aio-pika` rimane disattivata fino alle verifiche del passo 4.

Le immagini sono fissate tramite digest e le dipendenze tramite manifest e lockfile. Il [Dockerfile](../Dockerfile) copia il codice e lo installa rispettando `uv.lock`, senza modalità editable; dopo una modifica occorre ricostruire i container.

Upstream HTTP, cache Redis e raccolta centralizzata dei log arriveranno nei passi descritti nel [piano](../dev/progetto.md). La [pagina di stato](../dev/stato.md) indica il prossimo incremento.
