# Stato dello sviluppo

Questo è il riferimento operativo per avanzamento, prossimo incremento e decisioni aperte. La [roadmap](progetto.md) descrive l'intero percorso; la [guida](../docs/README.md) spiega ciò che è implementato.

## Incrementi completati

| Passo | Risultato |
|---|---|
| 0 — Base | Python 3.13 con `uv`, pacchetto installabile, lockfile, test, lint e controllo delle docstring |
| 1 — Messaggio | API, RabbitMQ e worker in Compose; un codice per richiesta; pubblicazione confermata e instradata, ack manuali, persistenza, riconnessione e arresto controllato |

L'elaborazione applicativa è minima: `process_check` registra il codice a livello debug. I log JSON su stdout consentono di seguire il messaggio tramite gli identificativi. Non sono ancora configurati tracing, upstream HTTP, Redis, retry applicativi, DLQ, Elasticsearch o Grafana. L'API OpenTelemetry presente fra le dipendenze transitive di FastAPI non costituisce un'instrumentazione del servizio.

## Prossimo incremento: passo 2

Obiettivo: una **trace unica tra richiesta HTTP, pubblicazione AMQP e consumo nel worker**, con OpenTelemetry SDK, Collector e Jaeger con storage in memoria.

1. Scegliere e fissare versioni compatibili di dipendenze e immagini.
2. Configurare SDK, identità dei servizi, esportazione e shutdown nel ciclo di vita di API e worker.
3. Aggiungere Collector e Jaeger a Compose; lo storage in memoria non conserva le trace dopo un riavvio.
4. Rappresentare il tratto HTTP e creare manualmente gli span AMQP. Usare il propagatore OpenTelemetry per iniettare il contesto dello span di pubblicazione negli header ed estrarlo nel callback del worker prima di creare lo span di consumo, limitandone la validità alla consegna corretta.
5. Mantenere disattivata l'instrumentazione automatica di `aio-pika`, prevista dopo le verifiche del passo 4.
6. Registrare invio, ricezione e inizio elaborazione; aggiungere test e istruzioni per gli esperimenti.

### Punti del codice e vincoli da preservare

| File | Lavoro previsto e attenzioni |
|---|---|
| [api.py](../src/observability_lab/api.py) | Gestire il ciclo di vita del tracing e il contesto della richiesta HTTP |
| [messaging.py](../src/observability_lab/messaging.py) | Creare lo span di pubblicazione e iniettare il contesto prima del publish, preservando gli altri header, incluso `sent_at`, gli identificativi, il timeout, `mandatory` e la gestione dei publisher confirms |
| [worker.py](../src/observability_lab/worker.py) | Estrarre il contesto e limitarlo al callback; rappresentare consumo ed elaborazione, registrarne gli esiti e chiudere correttamente gli span anche in caso di errore o cancellazione |
| [settings.py](../src/observability_lab/settings.py), [pyproject.toml](../pyproject.toml), [uv.lock](../uv.lock), [compose.yaml](../compose.yaml) | Aggiungere configurazione e dipendenze del percorso di esportazione |
| [tests/](../tests/) e documentazione | Verificare identità della trace e relazioni fra span, caso senza header, attesa con backlog e regressioni del passo 1; aggiornare le spiegazioni e gli esperimenti |

`request_id`, `message_id` e `trace_id` hanno ruoli diversi: il tracing si aggiunge alla correlazione già presente. Quando disponibili, i log devono includere anche `trace_id` e `span_id`. Il trasporto centralizzato dei log resta al passo 7.

### Criteri di completamento

- Richiesta HTTP, pubblicazione e consumo compaiono nella stessa trace, con relazioni coerenti e servizi distinguibili.
- Rimuovendo temporaneamente `traceparent` si ottengono trace scollegate; ripristinandolo il percorso torna unito.
- Fermando il worker, pubblicando e riavviandolo dopo un intervallo noto, la trace rende leggibile l'attesa prima della ricezione.
- Restano valide le garanzie del passo 1: `202`/`503`, instradamento, confirms, ack, persistenza, riconnessione e shutdown.

L'interpretazione dei tempi e il passaggio successivo all'instrumentazione automatica sono descritti nel [piano](progetto.md). Upstream, cache e dashboard entrano nei rispettivi passi successivi.

## Decisioni da prendere quando serviranno

| Quando | Decisione |
|---|---|
| Passo 2 | Versioni, configurazione OTLP, rappresentazione degli span e modalità di verifica |
| Prima del passo 4 | Risposta in caso di pubblicazione parziale del batch, esiti incerti dopo timeout e duplicati alla ripetizione della richiesta |
| Passo 5 | Forma delle chiavi e TTL della cache, motivati dall'esercizio |
| Passo 6 | Errori da riprovare, numero di tentativi e attese; idempotenza su `message_id` come esercizio facoltativo |
| Passo 7 | Trasporto dei log: provare OTLP diretto e verificare i campi strutturati; valutare raccolta del JSON se serve |
| Prima della CI | Piattaforma e collocazione del repository remoto |
| Solo se utile agli esercizi | Endpoint per recuperare i risultati |

## Registro dei collaudi applicativi

Gli esiti seguenti sono conservati dalla documentazione precedente. Descrivono prove eseguite nelle date indicate; non attestano lo stato attuale dei processi Docker. I [comandi di verifica](sviluppo.md#test-e-collaudo) sono mantenuti separatamente.

### 6 ottobre 2026

Riportati come superati: **33 test unitari, 5 test di integrazione e tutti gli esperimenti sui container**. Ambiente locale: Python `3.13.7` e `uv 0.8.23`; build Docker: Python `3.13.16` e `uv 0.8.23`.

### 8 novembre 2026 — seconda macchina Windows

Riportati come superati: installazione con lockfile, **33 test unitari, 5 test di integrazione**, lint, formattazione, docstring, build del pacchetto e tutte le prove di `scripts/verify_step1.py`.

| Ambiente | Versioni riportate |
|---|---|
| Locale | Python `3.13.17`, `uv 0.13.7` |
| Container | Python `3.13.16`, `uv 0.8.23` |
| Docker | Desktop `4.98.0`, Engine `29.9.2`, Compose `5.6.1` |

Avvio con i valori predefiniti, senza creare `.env`. Al termine di quel collaudo API, RabbitMQ e worker erano avviati.
