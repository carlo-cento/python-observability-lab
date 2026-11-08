# Sviluppo locale

Comandi e procedure operative per lavorare sul repository. Leggere prima [stato e prossimo passo](stato.md) e [obiettivi e piano](progetto.md); le spiegazioni del comportamento sono nella [guida](../docs/README.md).

Tutti i comandi si eseguono dalla radice del repository. I comandi `uv` e `docker compose` riportati qui sono utilizzabili anche da PowerShell.

## Prerequisiti e installazione

Servono Python **3.13**, `uv >= 0.8.23` ([installazione ufficiale](https://docs.astral.sh/uv/getting-started/installation/)) e, per il flusso applicativo, Docker Engine con Docker Compose. Docker deve essere avviato.

[.python-version](../.python-version) seleziona Python 3.13; il vincolo in `pyproject.toml` è `>=3.13,<3.14`. `uv` può scaricare l'interprete se manca. La prima installazione richiede accesso a Internet per dipendenze ed eventuale interprete.

```sh
uv sync --locked
```

Il comando crea `.venv`, installa il pacchetto in modalità editable e include il gruppo `dev` con pytest, Ruff e pydocstyle. Non serve attivare manualmente l'ambiente. `--locked` impedisce aggiornamenti impliciti di `uv.lock` e segnala il disallineamento con `pyproject.toml`.

Configurazioni e versioni delle dipendenze sono in [pyproject.toml](../pyproject.toml) e [uv.lock](../uv.lock). Le versioni degli ambienti già collaudati sono nel [registro](stato.md#registro-dei-collaudi-applicativi).

## Riprendere lo sviluppo

Prima di riprendere il lavoro, riconoscere checkout, modifiche locali e strumenti disponibili:

```sh
git status --short --branch
git log -5 --oneline
git remote -v
uv --version
docker version
docker compose version
```

Preservare le modifiche e le configurazioni locali già presenti. Un remote non è necessario per lavorare in locale; pubblicazione del repository e CI restano fra le [decisioni aperte](stato.md#decisioni-da-prendere-quando-serviranno).

Su un nuovo checkout o dopo un cambio di macchina, seguire questa sequenza prima di aggiungere un incremento:

1. Riallineare l'ambiente con la [procedura di installazione](#prerequisiti-e-installazione) ed eseguire i [controlli locali](#controlli-locali).
2. Avviare i servizi, seguire una [richiesta fino all'ack dello stesso `message_id`](../docs/esperimenti.md#seguire-una-richiesta), eseguire test di integrazione e collaudo dei container secondo le [condizioni d'uso](#test-e-collaudo).
3. Risolvere eventuali problemi della base prima di introdurre OpenTelemetry o altre funzionalità. Verificare in [stato.md](stato.md) l'ambito del prossimo passo.

## Avvio dei servizi

API, worker e RabbitMQ girano in container separati. API e worker usano la stessa immagine Python; non occorre avviare FastAPI sul computer. `uv` serve localmente per test, lint e build.

```sh
docker compose config --quiet
docker compose up --build -d
docker compose ps
docker compose logs -f api worker
```

Il primo avvio scarica immagini e dipendenze. Compose attende il healthcheck di RabbitMQ prima di avviare i servizi applicativi. `broker_connected`, `worker_started` e, per FastAPI, `Application startup complete` segnalano che le risorse sono pronte. Interrompere il comando di lettura dei log con Ctrl+C.

| Accesso con i valori predefiniti | Indirizzo |
|---|---|
| API e documentazione interattiva | [localhost:8000/docs](http://localhost:8000/docs) |
| Console RabbitMQ | [localhost:15672](http://localhost:15672), credenziali locali `lab` / `lab` |
| AMQP per i test locali | `127.0.0.1:5672` |
| AMQP nei container applicativi | `rabbitmq:5672` |

Le porte sono pubblicate solo su localhost. Nei container `localhost` indica il container stesso; il worker non espone una porta HTTP. Per inviare una richiesta e seguirla fino all'ack, usare gli [esperimenti guidati](../docs/esperimenti.md).

## Configurazione

I default consentono l'avvio senza creare file locali. Per personalizzarli, copiare [.env.example](../.env.example) in `.env`, preservando un eventuale file già esistente.

[Settings](../src/observability_lab/settings.py) legge variabili d'ambiente, file `.env` e default, in questo ordine di precedenza. Compose passa esplicitamente ai servizi l'URL AMQP interno; i test locali usano `LAB_AMQP_URL`, che deve puntare al broker dal computer.

| Impostazione | Default | Significato |
|---|---|---|
| `LAB_AMQP_URL` locale | `amqp://lab:lab@127.0.0.1:5672/` | URL per il broker visto dal computer |
| `RABBITMQ_USER` / `RABBITMQ_PASSWORD` | `lab` / `lab` | Credenziali iniziali del laboratorio in Compose |
| `LAB_CONNECT_TIMEOUT` | `10` s | Limite iniziale per connessione e topologia |
| `LAB_OPERATION_TIMEOUT` | `5` s | Limite delle operazioni AMQP; per il publish comprende l'attesa del canale |
| `LAB_RECONNECT_INTERVAL` | `2` s | Intervallo fra tentativi di recupero della connessione |
| `LAB_SHUTDOWN_TIMEOUT` | `5` s | Tempo concesso al worker per fermare le consegne e drenare il lavoro |
| `LAB_API_PORT` | `8000` | Porta HTTP sul computer |
| `LAB_AMQP_PORT` | `5672` | Porta AMQP sul computer |
| `LAB_MANAGEMENT_PORT` | `15672` | Porta della console RabbitMQ sul computer |

Se si cambiano porta AMQP o credenziali, aggiornare anche l'URL dei test locali. Per questo laboratorio usare credenziali semplici, senza caratteri riservati negli URL. Cambiare le credenziali iniziali non modifica gli utenti di un volume RabbitMQ già esistente.

I nomi di exchange, coda e routing key sono definiti in `Settings`; i valori predefiniti e la topologia sono spiegati nella [guida alla messaggistica](../docs/messaggistica.md#topologia-e-contenuto-amqp).

Compose concede 15 secondi ad API e worker per l'arresto, 30 a RabbitMQ. Se si aumentano i timeout di shutdown o chiusura AMQP, adeguare anche `stop_grace_period`. I processi Python ricevono direttamente SIGTERM, senza una shell intermedia.

## Test e collaudo

### Controlli locali

```sh
uv run --locked pytest
uv run --locked ruff check .
uv run --locked ruff format --check .
uv run --locked pydocstyle --convention=google src tests scripts
uv build
```

I test predefiniti non richiedono Docker; quelli marcati `integration` sono esclusi per default. Coprono pacchetto installato, contratti, pubblicazione e cause di fallimento, timeout, metadati, ordine handler → ack, reject, esiti incerti e shutdown.

Il [test del pacchetto](../tests/test_package.py) verifica che `observability_lab` sia importabile e che siano presenti i metadati della distribuzione installata. La struttura `src/` e la modalità `importlib` di pytest richiedono l'installazione del pacchetto senza aggiungere `src/` a `PYTHONPATH`. La build produce wheel e archivio sorgente in `dist/`. Ambienti, cache e artefatti generati sono esclusi da Git tramite [.gitignore](../.gitignore); il lockfile va versionato.

### Integrazione con RabbitMQ

```sh
docker compose up -d rabbitmq
uv run --locked pytest -m integration
```

Questi test esercitano il confine HTTP dell'app in processo tramite ASGI e RabbitMQ reale. Usano exchange e code con nomi unici, eliminati alla fine senza modificare la coda del laboratorio. Coprono flusso fino all'ack, pubblicazione con worker fermo, mancato instradamento, body invalido e riconsegna.

### Collaudo dei servizi in container

```sh
docker compose up --build -d
uv run --locked python scripts/verify_step1.py
```

Lo script [verify_step1.py](../scripts/verify_step1.py) **interrompe temporaneamente i servizi**. Eseguirlo senza altre richieste in corso, partendo dalla coda vuota e con i timeout predefiniti: la prova a broker spento attende una risposta entro 7 secondi, coerente con il timeout operativo di 5 secondi.

Verifica il flusso HTTP fino all'ack nel worker, la persistenza dopo riavvio e dopo ricreazione del broker con lo stesso volume, il `503` a broker spento, il recupero senza cambiare container o istante di avvio dei processi applicativi e lo shutdown con codice di uscita `0`.

Conserva il volume e tenta di ripristinare i servizi anche in caso di errore. Controlla separatamente il log di ack dell'ID atteso e lo stato della coda. Durante la prova non consumare messaggi dalla console. Per capire le singole osservazioni, leggere gli [esperimenti](../docs/esperimenti.md).

## Arresto e modifiche al codice

```sh
docker compose stop
docker compose start
```

`stop` e `start` conservano i container. `docker compose down` rimuove container e rete conservando il volume; un successivo `up` ricrea i container con i dati precedenti. **`docker compose down -v` elimina anche il volume e azzera code, messaggi e utenti del laboratorio.**

Il codice è copiato nell'immagine e installato senza modalità editable. Non sono attivi hot reload o mount della `.venv` locale. Dopo una modifica:

```sh
docker compose up --build -d
```

Per applicare correzioni automatiche del lint e formattare il codice:

```sh
uv run --locked ruff check --fix .
uv run --locked ruff format .
```

## Regole di sviluppo

1. Prima il flusso funzionante, poi l'instrumentazione. Un problema alla volta.
2. Ogni accesso alla rete usa un client asincrono e un timeout esplicito. Connessioni e client condivisi nascono e si chiudono nel ciclo di vita del servizio.
3. Gli eventi hanno un contratto validato. I metadati di trasporto (`message_id`, `traceparent`, timestamp di invio) viaggiano nelle proprietà o negli header AMQP.
4. Un `202` richiede conferma e instradamento della pubblicazione: usare `mandatory` e gestire i messaggi restituiti. Errori, ritorni e timeout impediscono il successo. L'ack del worker segue l'elaborazione riuscita; pubblicazione e consumo si verificano separatamente.
5. Gli errori della dipendenza non entrano in cache. Fino al passo 6 gli errori applicativi producono scarto senza riconsegna; successivamente retry e DLQ avranno limiti espliciti.
6. I log includono almeno servizio, evento, esito, `request_id`, `message_id`, `trace_id` e `span_id` quando disponibili.
7. I test coprono contratti, percorso HTTP → broker → worker, propagazione del contesto e comportamento in caso di errore. Gli esperimenti di osservabilità hanno istruzioni ripetibili.

Le convenzioni per docstring e commenti e le regole di manutenzione dei documenti sono in [AGENTS.md](../AGENTS.md).

## Diagnosi rapida

| Sintomo | Prima verifica |
|---|---|
| Docker non risponde | Daemon avviato e contesto Docker corretto |
| Porta già occupata | Porte in `.env`; usare i nuovi indirizzi anche nei comandi e nei test |
| API o worker terminano all'avvio | Log di avvio e disponibilità del broker; il primo collegamento fallito interrompe il processo |
| Test di integrazione falliscono, unitari passano | Broker reale, porta e credenziali in `LAB_AMQP_URL` |
| Credenziali nuove non funzionano | Gli utenti del volume esistente non cambiano insieme ai default iniziali |
| Modifiche ai sorgenti invisibili nei container | Ricostruire l'immagine con `docker compose up --build -d` |
| `202` senza un risultato consultabile | Cercare il `message_id` fino a `message_acked`; oggi l'handler è minimo |
| `503` con timeout | Cercare gli ID nei log: il broker potrebbe aver ricevuto il messaggio |
