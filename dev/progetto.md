# Obiettivi e piano del laboratorio

Un progetto formativo per imparare a seguire una richiesta attraverso HTTP, un broker di messaggi e un worker asincrono. L'obiettivo è costruire un sistema piccolo ma osservabile: dalle trace si deve capire **dove** passa il tempo; dai log **che cosa** è successo.

Questo documento descrive il **traguardo previsto** e l'ordine di realizzazione. Per sapere che cosa è già implementato, leggere [stato e prossimo passo](stato.md); per capire il sistema attuale, partire dalla [guida](../docs/README.md). Ogni incremento viene verificato prima di aggiungere il successivo.

## Tematiche da esplorare

- **Tracing distribuito:** leggere una trace, distinguere la latenza di consegna dall'attesa e dall'elaborazione nel worker e individuare il collo di bottiglia. Una trace collega l'intero percorso; gli span rappresentano le operazioni e le loro relazioni temporali e causali.
- **Context propagation:** trasportare il contesto OpenTelemetry attraverso RabbitMQ e confrontare la propagazione manuale con quella automatica.
- **Logging strutturato:** emettere eventi con campi interrogabili e passare da un log alla trace della stessa richiesta.
- **Architettura a eventi:** comprendere exchange, binding, code, producer, consumer, ack, riconsegna e dead letter queue.
- **Concorrenza asincrona:** osservare come più lavori avanzano durante le attese di rete e come cambia il comportamento del worker. Una chiamata bloccante può bloccare l'event loop e ostacolare anche gli altri lavori.
- **Caching:** usare Redis con chiavi e TTL motivati, distinguendo cache hit, cache miss ed eventuali duplicati.

Il progetto serve all'apprendimento e gira in locale. Alta disponibilità, autoscaling, autenticazione, interfaccia utente e hardening di produzione sono fuori ambito.

## Scenario previsto

L'API accetta una richiesta di consultazione per uno o più codici e restituisce `202 Accepted` dopo aver ricevuto le conferme di pubblicazione per tutti i messaggi e verificato che siano stati instradati a una coda. La topologia del laboratorio prevede un binding esplicito verso la coda di lavoro. Un worker elabora un messaggio per codice: cerca il risultato in Redis e, in caso di cache miss, chiama un servizio HTTP `upstream` con latenza ed errori controllabili. L'esito è visibile nei log e nelle trace. Un endpoint per recuperare i risultati potrà essere aggiunto solo se utile agli esercizi.

Flusso applicativo previsto:

```mermaid
flowchart LR
    request["POST /checks"] --> api["API"]
    api --> rabbitmq["RabbitMQ"] --> worker["worker"]
    worker --> redis["Redis"]
    worker -->|"cache miss"| upstream["upstream HTTP"]
```

Raccolta di trace e log prevista:

```mermaid
flowchart LR
    services["API / worker / upstream"] --> collector["OpenTelemetry Collector"]
    collector --> jaeger["Jaeger"] --> traces["Elasticsearch<br/>trace"]
    collector --> logs["Elasticsearch<br/>log"] --> grafana["Grafana"]
```

La consultazione per codice è una scelta pratica, non un vincolo di dominio: chiavi ripetute rendono la cache osservabile; più codici nella stessa richiesta rendono visibile la concorrenza; `upstream` dà alla trace un secondo salto tra processi.

## Stack previsto

| Area | Tecnologie |
|---|---|
| Servizi | Python 3.13, `asyncio`, FastAPI per API e upstream |
| Worker e integrazioni | `aio-pika`, `httpx.AsyncClient`, `redis.asyncio` |
| Contratti e configurazione | Pydantic, `pydantic-settings` |
| Messaggistica e cache | RabbitMQ, Redis |
| Osservabilità | OpenTelemetry SDK e Collector, `structlog`, Jaeger, Elasticsearch, Grafana |
| Sviluppo locale | `uv`, pytest, Docker Compose |

Il worker è un processo asincrono; non ha bisogno di un server HTTP. `aio-pika` è scelto per usare `await` lungo il percorso di rete e mantenere leggibile l'esperimento sulla concorrenza. Pika offre anche un adapter `asyncio`: la scelta qui riguarda l'API più adatta all'esercizio, non una limitazione del protocollo o di Pika.

Le versioni delle dipendenze e delle immagini vengono fissate quando ciascun componente entra nel progetto. Le dipendenze di sviluppo e il backend di build sono fissati in [pyproject.toml](../pyproject.toml); [uv.lock](../uv.lock) registra anche le versioni e gli hash delle dipendenze transitive. Prometheus e le metriche potranno essere aggiunti dopo il percorso principale su log e trace.

## Piano di realizzazione

Ogni passo aggiunge un pezzo al sistema funzionante e si chiude con una prova concreta. I servizi di osservabilità entrano solo dopo che il percorso del messaggio funziona.

| Passo | Cosa si costruisce | Come si verifica |
|---|---|---|
| **0 — Base** | Ambiente `uv`, pacchetto Python, test, lint e documentazione con i comandi reali. | Da un checkout pulito si installano le dipendenze ed eseguono i test. |
| **1 — Messaggio** | API, RabbitMQ e worker in Compose: un codice per richiesta, topic exchange e coda durable con binding esplicito, ack manuale. Messaggi persistenti, publisher confirms, pubblicazione `mandatory` con gestione dei messaggi restituiti, riconnessione e volume dati del broker. | Una richiesta produce un consumo. Un messaggio confermato e ancora in attesa sopravvive sia al riavvio del broker sia alla ricreazione del container con lo stesso volume. Il worker riprende dopo una disconnessione. |
| **2 — Trace tra processi** | SDK OpenTelemetry, Collector e Jaeger con storage in memoria. La propagazione di `traceparent` negli header AMQP viene scritta a mano; l'instrumentazione automatica di `aio-pika` resta disattivata. Si registrano gli istanti di invio, ricezione e inizio elaborazione. | Richiesta HTTP, pubblicazione e consumo compaiono nella **stessa trace**. Togliendo l'header, la trace si spezza. Fermando il worker, pubblicando e poi riavviandolo, si osserva l'attesa accumulata prima della ricezione. |
| **3 — Dipendenza HTTP** | Servizio `upstream` con latenza ed errori riproducibili; il worker usa un client HTTP condiviso con timeout. Fino al passo 6, un errore viene registrato e il messaggio viene rifiutato senza riconsegna. | La trace mostra gli span HTTP e permette di distinguere lavoro, attesa e fallimento. Un timeout o un errore HTTP produce un esito di fallimento e lo scarto del messaggio, senza ulteriori tentativi. |
| **4 — Più lavori insieme** | L'API accetta più codici e pubblica un messaggio per ciascuno, con `message_id` distinto. Il worker limita i messaggi in volo. | Una richiesta genera rami fratelli nella trace; variando la concorrenza si vede se gli span si susseguono o si sovrappongono. Ogni ramo resta corretto anche dopo il passaggio all'instrumentazione automatica. |
| **5 — Cache** | Lettura Redis prima di `upstream`, scrittura delle sole risposte riuscite con TTL e indicazione di hit/miss nella trace. | Ripetere un codice evita la chiamata HTTP; dopo la scadenza del TTL, la chiamata ricompare. |
| **6 — Guasti e riconsegna** | Retry con limite e attesa, dead letter queue e osservazione dei messaggi riconsegnati. | Un errore transitorio viene riprovato; uno persistente termina nella DLQ senza creare un ciclo infinito. |
| **7 — Log correlati** | Log strutturati inviati al Collector, Elasticsearch per log e storage delle trace, Grafana con il collegamento `trace_id` → Jaeger. | Si trova un log di errore in Grafana e da lì si apre la trace della stessa richiesta. |
| **8 — Riproducibilità** | Consolidamento della CI già attiva e delle istruzioni per gli esperimenti e l'avvio con Compose. | Un checkout pulito avvia il laboratorio e riproduce i casi documentati senza passaggi impliciti. |

I primi quattro incrementi applicativi sono raggiunti: il messaggio attraversa il sistema, una trace unisce i processi e raggiunge upstream, il batch genera rami fratelli con concorrenza limitata. Dal passo 4 AMQP usa l'instrumentazione automatica. Il prossimo incremento è la cache Redis del passo 5; retry, Elasticsearch e Grafana arrivano nei rispettivi passi successivi.

La [CI essenziale su GitHub](sviluppo.md#ci-su-github), prevista nel passo 8, è stata anticipata prima del passo 2 per verificare automaticamente i test e i controlli già disponibili. Gli altri obiettivi di riproducibilità restano nel passo 8.

La persistenza del passo 1 richiede messaggi persistenti, coda ed exchange durable e conferme di pubblicazione. Il volume conserva i dati quando si ricrea il container; il riavvio del broker e la ricreazione del container sono due prove distinte, eseguite con il worker fermo e un messaggio confermato in attesa. Eliminare il volume azzera intenzionalmente lo stato del laboratorio.

La propagazione AMQP dei passi 2–3 era manuale. Al passo 4 è stata sostituita dall'instrumentazione ufficiale di `aio-pika`, rimuovendo inject/extract e span AMQP manuali. I test verificano che ciascun messaggio erediti il proprio producer, senza duplicazioni. I nomi e i confini degli span seguono l'instrumentazione: l'attesa preliminare del canale rimane nello span HTTP.

Il contratto batch è fissato: da 1 a 20 codici, un messaggio per posizione anche per codici uguali, publish sequenziali fino al primo problema. Il 202 richiede tutti i messaggi confermati; il 503 conserva successi, fallimento o incertezza ed elementi non tentati. Ripetere la richiesta genera nuovi ID e può duplicare il lavoro. Il [contratto attuale](../docs/messaggistica.md#contratto-http) contiene i dettagli.

Per leggere le attese si usano timestamp confrontabili tra processi: l'istante di invio viene registrato prima della pubblicazione e trasportato come metadato; il worker registra la ricezione nel callback del client AMQP e l'inizio dell'elaborazione dopo l'eventuale attesa per uno slot libero. Questi istanti sono riportati come attributi o eventi nelle trace. L'intervallo invio → ricezione comprende trasporto e attesa nel broker: è una stima della latenza di consegna, non una misura isolata del tempo in coda. L'intervallo ricezione → inizio elaborazione mostra invece l'attesa nel worker. L'intervallo inizio → fine elaborazione include sia lavoro applicativo sia attese delle dipendenze, da distinguere con gli span. Gli esperimenti dichiarano prefetch e limite di concorrenza, perché il prefetch può spostare parte dell'attesa dal broker al processo consumer.

La politica provvisoria degli errori, fino al passo 6, è registrare il fallimento e usare `reject` o `nack` con `requeue=False`. In assenza di DLQ il messaggio viene scartato. Il passo 6 sostituisce questa politica con retry limitati e invio alla DLQ dopo l'esaurimento dei tentativi.

L'idempotenza basata su `message_id` è un esercizio facoltativo del passo 6. Il lavoro è una lettura: ripeterlo non altera il dominio, ma la riconsegna permette di studiare la semantica *at-least-once*. La chiave della cache resta invece il codice consultato.

## Esperimenti da introdurre con i rispettivi passi

Le prove sul sistema attuale sono nella [guida agli esperimenti](../docs/esperimenti.md). Aggiungere istruzioni eseguibili alla guida quando il relativo comportamento viene implementato:

- **Passo 2, disponibile nella guida:** rimuovere e ripristinare la propagazione di `traceparent`; fermare il worker, accumulare attesa e confrontarla con i tempi della trace; osservare il flusso con Collector spento.
- **Passo 3, disponibile nella guida:** confrontare latenza HTTP, risposta 503 e timeout; osservare reject senza retry e recupero con una nuova richiesta.
- **Passo 4, disponibile nella guida:** con latenza HTTP fissata e backlog, variare prefetch e concorrenza; distinguere le due attese e confrontare la sovrapposizione degli span. La guida include la modifica temporanea per osservare una chiamata bloccante sull'event loop.
- **Passo 5:** ripetere un codice prima e dopo la scadenza del TTL, osservando cache hit, miss e chiamate a upstream.
- **Passo 6:** forzare timeout, retry e riconsegna, seguendo il messaggio fino alla DLQ.
- **Passo 7:** trovare un log di errore in Grafana e aprire la trace corrispondente.
