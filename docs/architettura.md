# Architettura attuale

[Indice della guida](README.md) · [Messaggistica](messaggistica.md) · [Esperimenti](esperimenti.md) · [Glossario](glossario.md)

## Tre servizi e un messaggio

Il laboratorio esegue tre servizi con [Docker Compose](../compose.yaml): un'API FastAPI, RabbitMQ e un worker asincrono.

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
    rabbitmq --> volume[("volume nominato<br/>rabbitmq-data")]
```

L'API accetta un solo codice per richiesta. Il worker valida il messaggio ed esegue un handler che oggi registra soltanto il codice a livello debug. Il completamento si osserva nei log del callback; non esiste ancora un endpoint per consultare risultati.

La separazione tra API e worker permette di accettare lavoro anche quando il consumer è fermo: il messaggio può attendere nel broker. La risposta HTTP conferma la pubblicazione accettata e instradata. Il significato delle conferme e degli esiti incerti è spiegato in [messaggistica](messaggistica.md).

## Processi e risorse condivise

API e worker usano la stessa immagine Python, con comandi di avvio distinti. Il worker è un processo `asyncio` e non espone una porta HTTP. `aio-pika` offre operazioni asincrone leggibili lungo il percorso AMQP; la scelta aiuta gli esercizi successivi sulla concorrenza.

Ogni processo apre una propria connessione al broker e riusa canale e topologia fino allo shutdown. Nell'API queste risorse vivono nel lifespan di FastAPI; nel worker sono gestite da `run_worker`.

Compose aspetta il healthcheck di RabbitMQ prima di avviare i processi applicativi. Se il primo collegamento fallisce, il servizio termina. Dopo una connessione riuscita, `aio-pika.connect_robust` gestisce riconnessione e ripristino delle risorse. Con `restart: "no"`, il riavvio del broker deve essere recuperato dagli stessi processi API e worker.

All'arresto il worker ferma nuove consegne, attende i callback entro il limite configurato e cancella le attività residue. Le consegne rimaste senza ack possono tornare disponibili alla chiusura della connessione. I timeout e i margini concessi da Compose sono documentati in [sviluppo locale](../dev/sviluppo.md#configurazione).

## Dove leggere le funzioni implementate

| File | Elementi principali e responsabilità |
|---|---|
| [contracts.py](../src/observability_lab/contracts.py) | `CheckRequested` valida input HTTP e body AMQP; `CheckAccepted` espone gli identificativi |
| [settings.py](../src/observability_lab/settings.py) | `Settings` legge configurazione, applica i default e valida nomi e timeout |
| [api.py](../src/observability_lab/api.py) | `create_app` costruisce FastAPI; il lifespan gestisce il broker; `request_check` pubblica e traduce gli esiti in risposte HTTP |
| [messaging.py](../src/observability_lab/messaging.py) | `build_message` serializza contratto e metadati; `declare_topology` prepara exchange, coda e binding; `open_broker` gestisce le risorse; `Broker.publish` attende conferma e instradamento |
| [worker.py](../src/observability_lab/worker.py) | `Worker.start` registra il consumer; `handle_message` valida, chiama `process_check` e invia ack/reject; `stop` drena il lavoro; `run_worker` gestisce risorse e segnali; `main` avvia il processo |
| [logging.py](../src/observability_lab/logging.py) | `configure_logging` configura stdout; `EventFormatter` produce JSON; `log_event` aggiunge esito e campi applicativi |
| [verify_step1.py](../scripts/verify_step1.py) | Collauda i servizi in container, inclusi persistenza, riconnessione e shutdown |

Per leggere il codice, seguire contratti → API → messaggistica → worker, quindi i [test](../tests/). Questi ultimi mostrano anche i percorsi di errore e i limiti delle garanzie.

## Tecnologie già presenti

Il runtime usa Python 3.13, `asyncio`, FastAPI/Uvicorn, Pydantic, `pydantic-settings` e `aio-pika`. I log usano il modulo standard `logging` con un formatter JSON. `httpx` è attualmente una dipendenza di sviluppo per i test.

Le immagini sono fissate tramite digest e le dipendenze tramite manifest e lockfile. Il [Dockerfile](../Dockerfile) copia il codice e lo installa rispettando `uv.lock`, senza modalità editable; dopo una modifica occorre ricostruire i container.

Tracing distribuito, upstream HTTP, cache Redis e raccolta centralizzata dei log arriveranno nei passi descritti nel [piano](../dev/progetto.md). La [pagina di stato](../dev/stato.md) indica il prossimo incremento.
