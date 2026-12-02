# Obiettivi e piano del laboratorio

Un progetto formativo per imparare a seguire una richiesta attraverso HTTP, un broker di messaggi e un worker asincrono. Le trace mostrano dove passa il tempo, i log riportano cosa è successo e le metriche permettono di confrontare tempi ed esiti su molte consegne.

Questo documento descrive il **traguardo del laboratorio** e l'ordine di realizzazione. Ogni incremento viene verificato prima di aggiungere il successivo. Gli esiti sono nello [stato dello sviluppo](stato.md) e il sistema attuale è descritto nella [guida](../docs/README.md).

## Tematiche da esplorare

- **Tracing distribuito:** leggere una trace, distinguere la latenza di consegna dall'attesa e dall'elaborazione nel worker e individuare il collo di bottiglia. Una trace collega l'intero percorso; gli span rappresentano le operazioni e le loro relazioni temporali e causali.
- **Context propagation:** trasportare il contesto OpenTelemetry attraverso RabbitMQ e confrontare la propagazione manuale con quella automatica.
- **Logging strutturato:** emettere eventi con campi interrogabili e passare da un log alla trace della stessa richiesta.
- **Metriche:** confrontare durate, esiti e retry su un insieme di consegne con Prometheus e Grafana.
- **Architettura a eventi:** comprendere exchange, binding, code, producer, consumer, ack, riconsegna e dead letter queue.
- **Concorrenza asincrona:** osservare come più lavori avanzano durante le attese di rete e come cambia il comportamento del worker. Una chiamata bloccante può bloccare l'event loop e ostacolare anche gli altri lavori.
- **Caching:** usare Redis con chiavi e TTL motivati, distinguendo cache hit, cache miss ed eventuali duplicati.

Il progetto serve all'apprendimento e gira in locale. Alta disponibilità, autoscaling, autenticazione, interfaccia utente e hardening di produzione sono fuori ambito.

## Scenario previsto

L'API accetta una richiesta di consultazione per uno o più codici e restituisce `202 Accepted` dopo aver ricevuto le conferme di pubblicazione per tutti i messaggi e verificato che siano stati instradati a una coda. La topologia del laboratorio prevede un binding esplicito verso la coda di lavoro. Un worker elabora un messaggio per codice: cerca il risultato in Redis e, in caso di cache miss, chiama un servizio HTTP `upstream` con latenza ed errori controllabili. L'esito è visibile nei log e nelle trace.

Flusso applicativo previsto:

```mermaid
flowchart LR
    request["POST /checks"] --> api["API"]
    api --> rabbitmq["RabbitMQ"] --> worker["worker"]
    worker --> redis["Redis"]
    worker -->|"cache miss"| upstream["upstream HTTP"]
```

Raccolta della telemetria prevista

```mermaid
flowchart LR
    services["API / worker / upstream"] --> collector["OpenTelemetry Collector"]
    collector --> jaeger["Jaeger"] --> traces["Elasticsearch<br/>trace"]
    collector --> logs["Elasticsearch<br/>log"] --> grafana["Grafana"]
    prometheus["Prometheus"] -->|"scrape delle metriche del worker"| collector
    grafana -->|"query delle metriche"| prometheus
```

La consultazione per codice è una scelta pratica, non un vincolo di dominio: chiavi ripetute rendono la cache osservabile; più codici nella stessa richiesta rendono visibile la concorrenza; `upstream` dà alla trace un secondo salto tra processi.

## Stack previsto

| Area | Tecnologie |
|---|---|
| Servizi | Python 3.13, `asyncio`, FastAPI per API e upstream |
| Worker e integrazioni | `aio-pika`, `httpx.AsyncClient`, `redis.asyncio` |
| Contratti e configurazione | Pydantic, `pydantic-settings` |
| Messaggistica e cache | RabbitMQ, Redis |
| Osservabilità | OpenTelemetry SDK e Collector, `logging`, Jaeger, Elasticsearch, Prometheus, Grafana |
| Sviluppo locale | `uv`, pytest, Docker Compose |

Il worker è un processo asincrono; non ha bisogno di un server HTTP. `aio-pika` è scelto per usare `await` lungo il percorso di rete e mantenere leggibile l'esperimento sulla concorrenza. Pika offre anche un adapter `asyncio`: la scelta qui riguarda l'API più adatta all'esercizio, non una limitazione del protocollo o di Pika.

Le versioni delle dipendenze e delle immagini vengono fissate quando ciascun componente entra nel progetto. Le dipendenze di sviluppo e il backend di build sono fissati in [pyproject.toml](../pyproject.toml). [uv.lock](../uv.lock) registra anche le versioni e gli hash delle dipendenze transitive.

## Piano di realizzazione

Ogni passo aggiunge un pezzo al sistema funzionante e si chiude con una prova concreta. I servizi di osservabilità entrano solo dopo che il percorso del messaggio funziona.

| Passo | Cosa si costruisce | Come si verifica |
|---|---|---|
| **0 — Base** | Ambiente `uv`, pacchetto Python, test, lint e documentazione con i comandi reali. | Da un checkout pulito si installano le dipendenze ed eseguono i test. |
| **1 — Messaggio** | API, RabbitMQ e worker in Compose: un codice per richiesta, topic exchange e coda durable con binding esplicito, ack manuale. Messaggi persistenti, publisher confirms, pubblicazione `mandatory` con gestione dei messaggi restituiti, riconnessione e volume dati del broker. | Una richiesta produce un consumo. Un messaggio confermato e ancora in attesa sopravvive sia al riavvio del broker sia alla ricreazione del container con lo stesso volume. Il worker riprende dopo una disconnessione. |
| **2 — Trace tra processi** | SDK OpenTelemetry, Collector e Jaeger con storage in memoria. La propagazione di `traceparent` negli header AMQP viene scritta a mano; l'instrumentazione automatica di `aio-pika` resta disattivata. Si registrano gli istanti di invio, ricezione e inizio elaborazione. | Richiesta HTTP, pubblicazione e consumo compaiono nella **stessa trace**. Togliendo l'header, la trace si spezza. Fermando il worker, pubblicando e poi riavviandolo, si osserva l'attesa accumulata prima della ricezione. |
| **3 — Dipendenza HTTP** | Servizio `upstream` con latenza ed errori riproducibili. Il worker usa un client HTTP condiviso con timeout. | La trace mostra lavoro, attesa ed esito di una singola consultazione HTTP. |
| **4 — Più lavori insieme** | L'API pubblica un messaggio per posizione nel batch, con `message_id` distinto. Il worker limita separatamente le consegne senza settlement e gli handler attivi. | Una richiesta genera rami fratelli nella trace. Variando prefetch e concorrenza si osservano le attese e la sovrapposizione degli handler. Ogni ramo resta corretto dopo il passaggio all'instrumentazione automatica. |
| **5 — Cache** | Lettura Redis prima di `upstream`, scrittura delle sole risposte riuscite con TTL e span dedicati per i comandi tentati. | Ripetere un codice evita HTTP fino alla scadenza. Con Redis fermo, il worker prosegue via HTTP. |
| **6 — Guasti e riconsegna** | Retry con limite e attesa, dead letter queue e osservazione dei messaggi riconsegnati. | Un errore transitorio viene riprovato; uno persistente termina nella DLQ senza creare un ciclo infinito. |
| **7 — Log correlati** | Eventi applicativi inviati via OTLP al Collector ed Elasticsearch per log e trace. Grafana Explore usa il campo indicizzato `TraceId` per aprire Jaeger. | Si trova un log di errore in Grafana e da lì si apre la trace della stessa richiesta. |
| **8 — Riproducibilità** | Prova breve dello stack Compose in CI e procedura per il collaudo completo da checkout pulito. | La CI segue una richiesta fino a Grafana e Jaeger. Da checkout pulito si avvia il laboratorio, si riproducono i casi documentati e si apre la trace da Grafana Explore nel browser. |
| **9 — Metriche** | Il worker registra durate, esiti e retry via OTLP. Prometheus interroga il Collector e Grafana visualizza le serie aggregate. | Una richiesta produce le osservazioni attese in Grafana. Tre scenari con upstream verificano due ack, un reject e tre retry pianificati. |

Il passo 8 conclude il percorso su log e trace. Il passo 9 lo estende alle metriche del worker. Gli [esiti dei collaudi](stato.md#registro-dei-collaudi-applicativi) sono registrati nello stato dello sviluppo.

La CI essenziale è stata anticipata prima del passo 2. Il passo 8 aggiunge la build Docker, l'avvio dello stack e la prova di una richiesta riuscita. Il passo 9 estende la stessa prova alle metriche. Il collaudo locale copre anche guasti, persistenza e riconsegna. [CI su GitHub](sviluppo.md#ci-su-github) · [Collaudo locale](sviluppo.md#collaudo-da-checkout-pulito)

La persistenza del passo 1 richiede messaggi persistenti, coda ed exchange durable e conferme di pubblicazione. Il volume conserva i dati quando si ricrea il container; il riavvio del broker e la ricreazione del container sono due prove distinte, eseguite con il worker fermo e un messaggio confermato in attesa. Eliminare il volume azzera intenzionalmente lo stato del laboratorio.

La propagazione AMQP dei passi 2–3 era manuale. Al passo 4 è stata sostituita dall'instrumentazione ufficiale di `aio-pika`, rimuovendo inject/extract e span AMQP manuali. I test verificano che ciascun messaggio erediti il proprio producer, senza duplicazioni. I nomi e i confini degli span seguono l'instrumentazione: l'attesa preliminare del canale rimane nello span HTTP.

Il contratto batch prevede da 1 a 20 codici, un messaggio per posizione anche per codici uguali e publish sequenziali fino al primo problema. Il `202` richiede la conferma e l'instradamento di ogni messaggio. Il `503` riporta gli elementi pubblicati, quello fallito o incerto e quelli non tentati. Ripetere la richiesta genera nuovi ID e può duplicare il lavoro. Il [contratto attuale](../docs/messaggistica.md#contratto-http) contiene i dettagli.

Per leggere le attese si usano timestamp confrontabili tra processi: l'istante di invio viene registrato prima della pubblicazione e trasportato come metadato; il worker registra la ricezione nel callback del client AMQP e l'inizio dell'elaborazione dopo l'eventuale attesa per uno slot libero. Questi istanti sono riportati come attributi o eventi nelle trace. L'intervallo invio → ricezione comprende trasporto e attesa nel broker: è una stima della latenza di consegna, non una misura isolata del tempo in coda. L'intervallo ricezione → inizio elaborazione mostra invece l'attesa nel worker. L'intervallo inizio → fine elaborazione include sia lavoro applicativo sia attese delle dipendenze, da distinguere con gli span. Gli esperimenti dichiarano prefetch e limite di concorrenza, perché il prefetch può spostare parte dell'attesa dal broker al processo consumer.

Il passo 6 riprova i guasti transitori nella stessa consegna e usa `reject(requeue=False)` per gli esiti terminali. Una policy RabbitMQ instrada il reject alla DLQ e una nuova consegna apre un nuovo budget. [Riconsegna ed errori](../docs/messaggistica.md#riconsegna-ed-errori)

Il passo 7 riusa gli eventi strutturati di `logging`. L'adozione di `structlog` e l'idempotenza del worker basata su `message_id` sono fuori roadmap. [Decisioni e motivazioni](stato.md#decisioni-prese)

## Esperimenti del percorso

La [guida agli esperimenti](../docs/esperimenti.md) raccoglie le prove eseguibili per ciascun comportamento.

- **Passo 2, disponibile nella guida:** rimuovere e ripristinare la propagazione di `traceparent`; fermare il worker, accumulare attesa e confrontarla con i tempi della trace; osservare il flusso con Collector spento.
- **Passo 3, disponibile nella guida** — Confrontare latenza HTTP, risposta 503 e timeout con un singolo tentativo.
- **Passo 4, disponibile nella guida:** con latenza HTTP fissata e backlog, variare prefetch e concorrenza; distinguere le due attese e confrontare la sovrapposizione degli span. La guida include la modifica temporanea per osservare una chiamata bloccante sull'event loop.
- **Passo 5, disponibile nella guida:** ripetere un codice prima e dopo la scadenza, seguire gli span Redis e HTTP e verificare il recupero da un guasto Redis.
- **Passo 6, disponibile nella guida** — Osservare recupero, esaurimento del budget, DLQ e riconsegna dopo l'interruzione del worker. Con cache attiva, seguire gli span Redis e HTTP sotto i singoli tentativi.
- **Passo 7, disponibile nella guida** — Trovare un log di errore in Grafana e aprire la trace corrispondente.
- **Passo 9** — Confrontare le attese di due batch a parità di concorrenza. [Esperimento in Grafana](../docs/esperimenti.md#confrontare-le-attese-in-grafana)
