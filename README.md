# Laboratorio di osservabilità distribuita

Progetto didattico in Python per seguire una richiesta tra servizi e comprenderne messaggi, tempi ed errori.

## Stato attuale

Sono completati i **passi 0, 1 e 2**: ambiente riproducibile, flusso HTTP → RabbitMQ → worker e trace distribuita, eseguiti con Docker Compose.

```mermaid
flowchart LR
    request["POST /checks<br/>code: ABC123"] --> api["API"]
    api --> rabbitmq["RabbitMQ"] --> worker["worker"]
    api --> response["202 con request_id e message_id"]
    worker --> result["log e ack"]
```

- L'API accetta un codice per richiesta e risponde `202` dopo conferma e instradamento della pubblicazione.
- Il worker valida il messaggio, esegue un handler minimo e invia l'ack.
- Sono implementati log JSON, persistenza dei messaggi in attesa, riconnessione e arresto controllato.
- Una trace collega HTTP, pubblicazione, consumo e handler; OpenTelemetry Collector la invia a Jaeger con storage in memoria. I log includono `trace_id` e `span_id` quando disponibili.
- Sono disponibili test unitari, test di integrazione, lint e un collaudo dei container.
- È attiva una [CI GitHub Actions](dev/sviluppo.md#ci-su-github) per test, controlli di qualità e build; l'esito positivo su GitHub è stato confermato dall'utente.

L'handler oggi registra soltanto il codice. Il **prossimo incremento è il passo 3**, con una dipendenza HTTP a latenza ed errori controllabili. La propagazione AMQP resta manuale fino alle verifiche del passo 4.

L'**11 novembre 2026** sono stati superati **58 test unitari**, controlli di qualità e build del pacchetto. I **7 test di integrazione** e il collaudo completo dei container restano documentati all'**8 novembre 2026**; quest'ultimo precede le correzioni della review. Dettagli e decisioni aperte sono in [dev/stato.md](dev/stato.md).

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
