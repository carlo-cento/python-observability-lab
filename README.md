# Laboratorio di osservabilità distribuita

Progetto didattico in Python per seguire una richiesta tra servizi e comprenderne messaggi, tempi ed errori.

## Stato attuale

Sono completati i **passi da 0 a 3**: ambiente riproducibile, flusso HTTP → RabbitMQ → worker → upstream e trace distribuita, eseguiti con Docker Compose.

```mermaid
flowchart LR
    request["POST /checks<br/>code: ABC123"] --> api["API"]
    api --> rabbitmq["RabbitMQ"] --> worker["worker"]
    worker --> upstream["upstream HTTP<br/>latenza ed errori controllabili"]
    api --> response["202 con request_id e message_id"]
    worker --> result["log e ack"]
```

- L'API accetta un codice per richiesta e risponde `202` dopo conferma e instradamento della pubblicazione.
- Il worker consulta upstream con un client HTTP condiviso e timeout espliciti; valida il risultato prima dell'ack e scarta gli errori senza retry.
- Sono implementati log JSON, persistenza dei messaggi in attesa, riconnessione e arresto controllato.
- Sei span collegano HTTP, pubblicazione, consumo, handler e chiamata a upstream; OpenTelemetry Collector li invia a Jaeger con storage in memoria. I log includono `trace_id` e `span_id` quando disponibili.
- Sono disponibili test unitari, test di integrazione, lint e un collaudo dei container.
- È attiva una [CI GitHub Actions](dev/sviluppo.md#ci-su-github) per test, controlli di qualità e build.

Il risultato dimostrativo è visibile nei log e nelle trace. Il **prossimo incremento è il passo 4**, con batch e più lavori insieme. La propagazione AMQP resta manuale fino alle verifiche di quel passo.

Il **13 novembre 2026** sono stati superati **90 test unitari**, **9 test di integrazione con RabbitMQ reale**, controlli di qualità, build e collaudi dei container dei passi 1–3. Dettagli e limiti delle verifiche, insieme allo stato della CI, sono in [dev/stato.md](dev/stato.md).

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
