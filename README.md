# Laboratorio di osservabilità distribuita

Questo laboratorio didattico in Python mostra come seguire una richiesta in un'applicazione distribuita. Un'API FastAPI riceve uno o più codici da consultare e pubblica un messaggio per ciascuno su RabbitMQ. Un worker asincrono può elaborare più messaggi alla volta. Cerca i risultati in Redis e, quando serve, interroga un servizio HTTP simulato con ritardi ed errori configurabili.

OpenTelemetry collega la richiesta HTTP e l'elaborazione dei messaggi in un'unica trace. In Jaeger si può vedere dove il lavoro attende e quali operazioni terminano con un errore. Da un log strutturato in Grafana Explore si può aprire la trace corrispondente. Le metriche raccolte da Prometheus mostrano in Grafana come variano le attese, gli esiti e i retry su molte consegne.

## Come funziona

```mermaid
flowchart LR
    request["POST /checks<br/>codes: A, B, A"] ==> api["API FastAPI"]
    api ==>|"pubblica"| rabbitmq["RabbitMQ"]
    rabbitmq ==>|"consegna"| worker["Worker asincrono"]
    worker --> redis[("Redis<br/>cache per codice")]
    worker -->|"senza un hit valido"| upstream["upstream HTTP<br/>latenza ed errori controllabili"]
    api -->|"dopo conferma e instradamento"| response["202 con request_id e items"]
    worker -.-> logs["log di elaborazione"]
    worker -.->|"ack dopo il successo"| rabbitmq
    worker -.->|"reject terminale"| rabbitmq
    rabbitmq -->|"policy"| dlq["DLQ"]

    classDef application fill:#1e3a8a,stroke:#60a5fa,stroke-width:2px,color:#ffffff;
    classDef broker fill:#9a3412,stroke:#fb923c,stroke-width:2px,color:#ffffff;
    classDef dependency fill:#e0f2fe,stroke:#0284c7,color:#0c4a6e;
    classDef boundary fill:#f1f5f9,stroke:#64748b,color:#0f172a;
    classDef failure fill:#991b1b,stroke:#f87171,stroke-width:2px,color:#ffffff;

    class api,worker application;
    class rabbitmq broker;
    class redis,upstream dependency;
    class request,response,logs boundary;
    class dlq failure;
```

Il percorso di log, trace e metriche è illustrato nello [schema dell'architettura](docs/architettura.md#servizi-e-flusso-di-un-batch).

- L'API accetta da 1 a 20 codici con `{"codes":["A","B","A"]}` e pubblica un messaggio per posizione. Un batch invalido riceve `422` prima di qualsiasi pubblicazione. L'API risponde `202` dopo aver verificato la conferma e l'instradamento di tutti i messaggi. Al primo problema di pubblicazione si ferma e restituisce `503` con lo stato di ogni elemento del batch.
- Il worker distingue prefetch e concorrenza, con default 4 e 2. Un hit Redis evita la chiamata HTTP. Il worker salva i risultati validi per 30 secondi e usa upstream anche in caso di guasto della cache.
- Il worker riprova i guasti HTTP transitori. Il limite è configurabile e per impostazione predefinita è di tre tentativi complessivi per consegna. RabbitMQ instrada i rifiuti terminali alla dead-letter queue.
- Sono implementati log JSON, persistenza dei messaggi in attesa, riconnessione e arresto controllato.
- Elasticsearch conserva i log applicativi e le trace di Jaeger. Il dashboard Grafana mostra le durate medie, il p95 e la percentuale di rifiuto.
- Sono disponibili test unitari, test di integrazione, lint e un collaudo dei container.
- Il workflow CI esegue test, controlli di qualità, build e una prova Compose che verifica log, trace e metriche di una richiesta riuscita. [Workflow CI](dev/sviluppo.md#ci-su-github)

Gli [esperimenti](docs/esperimenti.md) mostrano attese, concorrenza, cache, retry, riconsegna e correlazione tra log e trace. Gli esiti dei collaudi sono in [dev/stato.md](dev/stato.md).

## Avvio rapido

Con Docker e Docker Compose disponibili, dalla radice del repository:

```sh
docker compose up --build -d
```

Attendere l'avvio dei servizi e inviare `{"codes":["ABC123"]}` a `POST /checks` dall'[interfaccia dell'API](http://localhost:8000/docs). Usare [Grafana Explore](http://localhost:3000/explore) per cercare i log e [Jaeger](http://localhost:16686) per leggere la trace. Per visualizzare le durate aggregate, seguire l'[esperimento sulle metriche](docs/esperimenti.md#confrontare-le-attese-in-grafana). Prerequisiti e comandi completi sono in [sviluppo locale](dev/sviluppo.md).

## Documentazione

- **Per capire il progetto:** [guida e indice](docs/README.md), con architettura, messaggistica, esperimenti e [glossario](docs/glossario.md).
- **Per sviluppare:** [comandi e verifiche](dev/sviluppo.md), [stato e collaudi](dev/stato.md), [obiettivi del progetto](dev/progetto.md).
- **Per l'agente:** [istruzioni di lavoro](AGENTS.md).
