# Laboratorio di osservabilità distribuita

Progetto didattico in Python per seguire una richiesta tra servizi e comprenderne messaggi, tempi ed errori.

## Stato attuale

Sono completati i **passi 0 e 1**: ambiente di sviluppo riproducibile e flusso HTTP → RabbitMQ → worker, eseguito con Docker Compose.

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
- Sono disponibili test unitari, test di integrazione, lint e un collaudo dei container.
- È predisposta una [CI GitHub Actions](dev/sviluppo.md#ci-su-github) per test, controlli di qualità e build; il primo esito su GitHub resta da verificare.

L'handler oggi registra soltanto il codice: la consultazione HTTP e la cache saranno aggiunte nei passi successivi. Il **prossimo incremento è il passo 2**, con OpenTelemetry, Collector, Jaeger e propagazione manuale del contesto AMQP.

L'ultimo collaudo applicativo documentato è dell'**8 novembre 2026**: 33 test unitari, 5 test di integrazione e prove sui container superati. Dettagli e decisioni aperte sono in [dev/stato.md](dev/stato.md).

## Avvio rapido

Con Docker e Docker Compose disponibili, dalla radice del repository:

```sh
docker compose up --build -d
```

Aprire l'[interfaccia dell'API](http://localhost:8000/docs) per inviare una richiesta. Prerequisiti, configurazione e comandi completi sono in [sviluppo locale](dev/sviluppo.md).

## Documentazione

- **Per capire il progetto:** [guida e indice](docs/README.md), con architettura, messaggistica, esperimenti e [glossario](docs/glossario.md).
- **Per sviluppare:** [comandi e verifiche](dev/sviluppo.md), [stato e prossimo passo](dev/stato.md), [obiettivi e roadmap](dev/progetto.md).
- **Per l'agente:** [istruzioni di lavoro](AGENTS.md).
