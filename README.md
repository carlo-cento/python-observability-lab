# Laboratorio di osservabilità distribuita

Progetto didattico in Python per seguire una richiesta tra servizi e comprenderne messaggi, tempi ed errori.

## Stato attuale

Il laboratorio segue un batch da HTTP a RabbitMQ e al worker, con trace distribuite, cache Redis e gestione dei guasti. Il **passo 9** aggiunge le metriche del worker con Prometheus, dopo il collaudo del percorso su log e trace al passo 8.

```mermaid
flowchart LR
    request["POST /checks<br/>codes: A, B, A"] --> api["API"]
    api --> rabbitmq["RabbitMQ"] --> worker["worker"]
    worker --> redis["Redis<br/>cache per codice"]
    worker -->|"senza un hit valido"| upstream["upstream HTTP<br/>latenza ed errori controllabili"]
    api --> response["202 con request_id e items"]
    worker --> result["log e ack"]
    worker -->|"reject terminale"| rabbitmq
    rabbitmq -->|"policy"| dlq["DLQ"]
```

- L'API accetta da 1 a 20 codici con `{"codes":["A","B","A"]}` e pubblica un messaggio per posizione. Risponde `202` dopo aver verificato la conferma e l'instradamento di tutti i messaggi. Al primo problema restituisce `503` con gli esiti parziali.
- Il worker distingue prefetch e concorrenza, con default 4 e 2. Un hit Redis evita la chiamata HTTP. Il worker salva i risultati validi per 30 secondi e usa upstream anche in caso di guasto della cache.
- Il worker riprova i guasti HTTP transitori fino a tre tentativi per consegna. RabbitMQ instrada i rifiuti terminali alla dead-letter queue.
- Sono implementati log JSON, persistenza dei messaggi in attesa, riconnessione e arresto controllato.
- Gli span HTTP, AMQP e Redis mostrano quali dipendenze usa ogni messaggio. Elasticsearch conserva i log applicativi e le trace di Jaeger. Da un errore in Grafana Explore si può aprire la trace corrispondente in Jaeger.
- Prometheus raccoglie durate, esiti e retry del worker. Il dashboard Grafana mostra media, p95 e percentuale di rifiuto.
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
- **Per sviluppare:** [comandi e verifiche](dev/sviluppo.md), [stato e collaudi](dev/stato.md), [obiettivi e roadmap](dev/progetto.md).
- **Per l'agente:** [istruzioni di lavoro](AGENTS.md).
