# Laboratorio di osservabilità distribuita

Progetto didattico in Python per seguire una richiesta tra servizi e comprenderne messaggi, tempi ed errori.

## Stato attuale

Sono completati i **passi da 0 a 4**: ambiente riproducibile, flusso HTTP → RabbitMQ → worker → upstream, batch e trace distribuita, eseguiti con Docker Compose.

```mermaid
flowchart LR
    request["POST /checks<br/>codes: A, B, A"] --> api["API"]
    api --> rabbitmq["RabbitMQ"] --> worker["worker"]
    worker --> upstream["upstream HTTP<br/>latenza ed errori controllabili"]
    api --> response["202 con request_id e items"]
    worker --> result["log e ack"]
```

- L'API accetta da 1 a 20 codici con `{"codes":["A","B","A"]}` e pubblica un messaggio per posizione. Risponde `202` dopo tutte le conferme; al primo problema restituisce `503` con gli esiti parziali.
- Il worker distingue prefetch e concorrenza, con default 4 e 2. Consulta upstream con un client HTTP condiviso, valida il risultato prima dell'ack e scarta gli errori senza retry.
- Sono implementati log JSON, persistenza dei messaggi in attesa, riconnessione e arresto controllato.
- L'instrumentazione ufficiale FastAPI, aio-pika e HTTPX collega ogni ramo: un batch riuscito di N codici genera 1 + 5N span. Collector li invia a Jaeger in memoria; i log includono `trace_id` e `span_id` quando disponibili.
- Sono disponibili test unitari, test di integrazione, lint e un collaudo dei container.
- È attiva una [CI GitHub Actions](dev/sviluppo.md#ci-su-github) per test, controlli di qualità e build.

Il risultato dimostrativo è visibile nei log e nelle trace. Gli esperimenti distinguono attesa nel broker, attesa dello slot e handler sovrapposti. Il **prossimo incremento è il passo 5**, con cache Redis.

Il **15 novembre 2026** sono stati superati **124 test unitari e 12 test di integrazione con RabbitMQ reale**, controlli di qualità, build del pacchetto e collaudi dei container dei passi 1–4, incluso il controllo negativo della propagazione e il ripristino. Dettagli e limiti, insieme allo stato della CI, sono in [dev/stato.md](dev/stato.md).

## Avvio rapido

Con Docker e Docker Compose disponibili, dalla radice del repository:

```sh
docker compose up --build -d
```

Aprire l'[interfaccia dell'API](http://localhost:8000/docs) per inviare una richiesta e [Jaeger](http://localhost:16686) per leggerne la trace. Prerequisiti, configurazione e comandi completi sono in [sviluppo locale](dev/sviluppo.md).

## Documentazione

- **Per capire il progetto:** [guida e indice](docs/README.md), con architettura, messaggistica, esperimenti e [glossario](docs/glossario.md).
- **Per sviluppare:** [comandi e verifiche](dev/sviluppo.md), [stato e prossimo passo](dev/stato.md), [obiettivi e roadmap](dev/progetto.md).
- **Per l'agente:** [istruzioni di lavoro](AGENTS.md).
