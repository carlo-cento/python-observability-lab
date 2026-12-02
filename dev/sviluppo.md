# Sviluppo locale

Comandi e procedure operative per lavorare sul repository. Per orientarsi, consultare [stato e collaudi](stato.md) e [obiettivi e piano](progetto.md). Le spiegazioni del comportamento sono nella [guida](../docs/README.md).

Tutti i comandi si eseguono dalla radice del repository. I comandi `uv` e `docker compose` riportati qui sono utilizzabili anche da PowerShell.

## Prerequisiti e installazione

Servono Python **3.13**, `uv >= 0.8.23` ([installazione ufficiale](https://docs.astral.sh/uv/getting-started/installation/)) e, per il flusso applicativo, Docker Engine con Docker Compose. Docker deve essere avviato.

[.python-version](../.python-version) seleziona Python 3.13; il vincolo in `pyproject.toml` è `>=3.13,<3.14`. `uv` può scaricare l'interprete se manca. La prima installazione richiede accesso a Internet per dipendenze ed eventuale interprete.

```sh
uv sync --locked
```

Il comando crea `.venv`, installa il pacchetto in modalità editable e include il gruppo `dev` con pytest, Ruff e pydocstyle. Non serve attivare manualmente l'ambiente. `--locked` impedisce aggiornamenti impliciti di `uv.lock` e segnala il disallineamento con `pyproject.toml`.

Per verificare versione e cartella dell'interprete effettivamente usato:

```sh
uv run --locked python -c "import sys; print(sys.version); print(sys.base_prefix)"
```

Se l'interprete proviene dalla cartella di un altro progetto, si può rendere l'ambiente indipendente usando un Python gestito da `uv`. Da PowerShell:

```powershell
uv python install 3.13 --no-bin --no-registry
if ($LASTEXITCODE -ne 0) { throw 'Installazione Python non riuscita' }
$labPython = uv python find --managed-python 3.13
if ($LASTEXITCODE -ne 0) { throw 'Interprete gestito non trovato' }
uv sync --locked --python $labPython
```

L'installazione avviene nel profilo utente senza aggiungere comandi globali né registrazioni Windows. Il riallineamento può ricreare `.venv`; eseguirlo senza processi locali che la stiano usando, poi ripetere i [controlli locali](#controlli-locali). Il lockfile rimane invariato.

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

Preservare le modifiche e le configurazioni locali già presenti. Il repository remoto è su GitHub e il [workflow CI](#ci-su-github) è definito nel progetto. Le verifiche locali si possono eseguire anche su una copia senza remote.

Su un nuovo checkout o dopo un cambio di macchina, seguire questa sequenza per verificare l'ambiente.

1. Riallineare l'ambiente con la [procedura di installazione](#prerequisiti-e-installazione) ed eseguire i [controlli locali](#controlli-locali).
2. Seguire il [collaudo da checkout pulito](#collaudo-da-checkout-pulito) per avviare i servizi e verificare integrazione, prova breve e collaudi dei container.
3. Confrontare i risultati con il [registro dei collaudi](stato.md#registro-dei-collaudi-applicativi) e risolvere eventuali problemi prima di modificare il codice.

## Avvio dei servizi

API, worker, upstream, RabbitMQ, Redis, Collector, Jaeger, Elasticsearch, Prometheus e Grafana girano in container separati. API, worker, upstream e l'inizializzatore `rabbitmq-init` usano la stessa immagine Python. `uv` serve localmente per test, lint e build. Per Elasticsearch su Docker Desktop, verificare che Docker disponga di almeno 4 GB di memoria. Se Elasticsearch segnala un `vm.max_map_count` insufficiente, seguire le istruzioni per Docker Desktop e WSL 2. [Prerequisiti Elasticsearch](https://www.elastic.co/guide/en/elasticsearch/reference/8.19/docker.html)

Su Windows, eseguire il worker nel container Linux. L'avvio diretto registra `SIGINT` e `SIGTERM` con `loop.add_signal_handler`, che nell'event loop di Windows solleva `NotImplementedError`.

```sh
docker compose config --quiet
docker compose up --build -d
docker compose ps
docker compose logs -f api worker
```

Il primo avvio scarica immagini e dipendenze. Dopo il controllo di salute di RabbitMQ, `rabbitmq-init` dichiara le code e verifica che la policy attiva sulla coda di lavoro instradi verso la DLQ. API e worker partono dopo l'uscita con codice `0` dell'inizializzatore. Il worker attende anche l'healthcheck di upstream. L'avvio completo include Redis e il worker apre le connessioni Redis al primo comando. `broker_connected`, `worker_started` e `Application startup complete` segnalano che API e worker sono pronti. Interrompere il comando di lettura dei log con Ctrl+C.

Jaeger attende che Elasticsearch sia healthy. `elasticsearch-init` attende lo stesso controllo e prepara il mapping dell'indice `lab-application-logs`. Collector e Grafana attendono che l'inizializzatore termini con codice `0`. Su un indice nuovo `SeverityText` è `keyword`. Se l'indice esistente lo ha già come `text`, l'inizializzatore abilita `fielddata` sul solo livello, che nel laboratorio ha pochi valori. L'aggiornamento conserva i log indicizzati. In caso di errore leggere `docker compose logs elasticsearch-init`. [Configurazione Compose](../compose.yaml)

Il mapping dichiara `code` come testo anche quando il primo valore ha il formato di una data. Il sotto-campo `code.keyword` supporta la ricerca esatta per valori fino a 256 caratteri. Se un indice preesistente ha già `code` come `date`, l'inizializzatore abilita `ignore_malformed` per quel campo. I nuovi log restano consultabili per `message_id` e mostrano il codice originale. In quell'indice il filtro per `code` continua a operare sui soli valori compatibili con una data.

Per aggiornare uno stack precedente, fermare API e worker con `docker compose stop api worker`, poi usare `docker compose up --build -d`. L'inizializzazione si può ripetere sulla stessa coda e sullo stesso volume, anche con messaggi in attesa. In caso di errore leggere `docker compose logs rabbitmq-init` e verificare l'accesso all'API di gestione con l'utente del broker. Dal passo 7 i dati già indicizzati rimangono in `elasticsearch-data`. Le trace del precedente backend in memoria erano disponibili solo finché il vecchio processo Jaeger restava in esecuzione.

Se il log riporta `Policy DLQ inattiva`, controllare nella console RabbitMQ la policy attiva indicata dal messaggio. Per una policy dedicata alla coda di lavoro, aggiungere `dead-letter-exchange` con valore `""` e `dead-letter-routing-key` con il nome della DLQ indicata. Se la policy copre più code, usare una policy specifica a priorità maggiore che combini le impostazioni necessarie per la coda di lavoro e l'instradamento verso la sua DLQ. Poi rilanciare `docker compose up -d`.

Se Redis è indisponibile all'avvio, selezionare i servizi applicativi e Grafana con il Collector. Compose include automaticamente RabbitMQ, `rabbitmq-init`, upstream, Jaeger ed Elasticsearch.

```sh
docker compose up -d --build api worker otel-collector prometheus grafana
```

Con Redis fermo, il worker consulta upstream via HTTP. Dopo aver risolto il problema, avviare Redis con `docker compose up -d redis`. Il worker riprende a popolare e leggere la cache durante le consegne successive.

Se i servizi di telemetria sono indisponibili, `docker compose up -d --build api worker redis` avvia il flusso applicativo. Gli eventi rimangono consultabili con `docker compose logs`. Per riprendere la raccolta centralizzata avviare `docker compose up -d otel-collector prometheus grafana`.

| Accesso con i valori predefiniti | Indirizzo |
|---|---|
| API e documentazione interattiva | [localhost:8000/docs](http://localhost:8000/docs) |
| Upstream e documentazione interattiva | [localhost:8001/docs](http://localhost:8001/docs) |
| Console RabbitMQ | [localhost:15672](http://localhost:15672), credenziali locali `lab` / `lab` |
| AMQP per i test locali | `127.0.0.1:5672` |
| AMQP nei container applicativi | `rabbitmq:5672` |
| Redis sul computer | `127.0.0.1:6379` |
| Redis nel worker Compose | `redis:6379` |
| Jaeger UI | [localhost:16686](http://localhost:16686) |
| Grafana Explore | [localhost:3000/explore](http://localhost:3000/explore), accesso locale anonimo |
| Prometheus | [localhost:9090](http://localhost:9090) |
| API Elasticsearch | `127.0.0.1:9200` |
| OTLP HTTP sul computer | `127.0.0.1:4318` con percorsi `/v1/traces`, `/v1/logs` e `/v1/metrics` |

Le porte sono pubblicate solo su localhost. Nei container `localhost` indica il container stesso; il worker non espone una porta HTTP. Per inviare una richiesta e seguirla fino all'ack, usare gli [esperimenti guidati](../docs/esperimenti.md).

## Configurazione

I default consentono l'avvio senza creare file locali. Per personalizzarli, copiare [.env.example](../.env.example) in `.env`, preservando un eventuale file già esistente.

[Settings](../src/observability_lab/settings.py) nei processi Python locali legge variabili d'ambiente, file `.env` e default, in questo ordine di precedenza. I test di integrazione usano questa configurazione; `LAB_AMQP_URL` deve quindi puntare al broker dal computer.

Compose usa `.env` per sostituire le variabili dichiarate in [compose.yaml](../compose.yaml). API e worker ricevono l'URL AMQP costruito con `RABBITMQ_USER` e `RABBITMQ_PASSWORD`. Gli endpoint OTLP nei container puntano al Collector interno. Le impostazioni degli endpoint nella tabella contrassegnate come locali valgono per processi Python lanciati dal computer.

Anche upstream usa gli endpoint OTLP interni. Il worker riceve l'indirizzo `http://upstream:8000` in Compose. `LAB_UPSTREAM_BASE_URL` serve ai processi locali.

| Impostazione | Default | Significato |
|---|---|---|
| `LAB_AMQP_URL` locale | `amqp://lab:lab@127.0.0.1:5672/` | URL per il broker visto dal computer |
| `RABBITMQ_USER` / `RABBITMQ_PASSWORD` | `lab` / `lab` | Credenziali iniziali del laboratorio in Compose |
| `LAB_CONNECT_TIMEOUT` | `10` s | Limite iniziale per connessione e topologia |
| `LAB_OPERATION_TIMEOUT` | `5` s | Limite delle operazioni AMQP; per il publish comprende l'attesa del canale |
| `LAB_RECONNECT_INTERVAL` | `2` s | Intervallo fra tentativi di recupero della connessione |
| `LAB_SHUTDOWN_TIMEOUT` | `5` s | Tempo concesso al worker per fermare le consegne e drenare il lavoro |
| `LAB_WORKER_PREFETCH` | `4` | Massimo numero di consegne senza settlement; intero fra 1 e 65535 |
| `LAB_WORKER_CONCURRENCY` | `2` | Massimo numero di validazioni/handler attivi; intero positivo |
| `LAB_WORKER_MAX_ATTEMPTS` | `3` | Tentativi per consegna, incluso il primo. Minimo 1 |
| `LAB_WORKER_RETRY_DELAY_SECONDS` | `0.25` s | Attesa base positiva e finita. Si moltiplica per il numero del tentativo fallito |
| `LAB_API_PORT` | `8000` | Porta HTTP sul computer |
| `LAB_AMQP_PORT` | `5672` | Porta AMQP sul computer |
| `LAB_MANAGEMENT_PORT` | `15672` | Porta della console RabbitMQ sul computer |
| `LAB_BROKER_MANAGEMENT_URL` | `http://127.0.0.1:<LAB_MANAGEMENT_PORT>` | Base URL per l'inizializzatore della DLQ e i test. Compose usa `http://rabbitmq:15672` |
| `LAB_OTLP_TRACES_ENDPOINT` locale | `http://127.0.0.1:4318/v1/traces` | URL HTTP completo dell'exporter; Compose usa `http://otel-collector:4318/v1/traces` |
| `LAB_OTLP_LOGS_ENDPOINT` locale | Assente | URL HTTP completo, per esempio `http://127.0.0.1:4318/v1/logs`. Compose usa `http://otel-collector:4318/v1/logs` |
| `LAB_OTLP_METRICS_ENDPOINT` per il worker locale | Assente | URL HTTP completo, per esempio `http://127.0.0.1:4318/v1/metrics`. Compose usa `http://otel-collector:4318/v1/metrics` |
| `LAB_OTLP_HTTP_PORT` | `4318` | Porta OTLP pubblicata dal Collector sul computer |
| `LAB_JAEGER_PORT` | `16686` | Porta della UI e dell'API Jaeger, usata anche nel link di Grafana |
| `LAB_GRAFANA_PORT` | `3000` | Porta di Grafana sul computer |
| `LAB_PROMETHEUS_PORT` | `9090` | Porta di Prometheus sul computer |
| `LAB_ELASTICSEARCH_PORT` | `9200` | Porta dell'API Elasticsearch sul computer |
| `LAB_UPSTREAM_BASE_URL` locale | `http://127.0.0.1:8001` | Indirizzo di upstream; Compose usa `http://upstream:8000` |
| `LAB_UPSTREAM_TIMEOUT` | `2` s | Timeout positivo e finito per ciascuna fase HTTP del worker |
| `LAB_UPSTREAM_DELAY_MS` | `500` ms | Ritardo intero non negativo prima della risposta di consultazione |
| `LAB_UPSTREAM_STATUS_CODE` | `200` | Risposta simulata, soltanto `200` o `503` |
| `LAB_UPSTREAM_FAIL_FIRST_REQUESTS` | `0` | Con stato `200`, risposte `503` per le prime richieste valide dalla partenza di upstream |
| `LAB_UPSTREAM_PORT` | `8001` | Porta HTTP di upstream pubblicata sul computer |
| `LAB_REDIS_URL` locale | `redis://127.0.0.1:6379/0` | Indirizzo Redis dei processi locali. Compose usa `redis://redis:6379/0` |
| `LAB_REDIS_PORT` | `6379` | Porta Redis pubblicata sul computer |
| `LAB_REDIS_TIMEOUT` | `0.25` s | Limite positivo e finito per ciascun comando Redis |
| `LAB_CACHE_TTL_SECONDS` | `30` s | Durata intera dalla scrittura. Zero disattiva la cache |
| `OTEL_PROPAGATORS` nella sola API Compose | `tracecontext,baggage` | Propagatori ufficiali; `none` serve al controllo negativo guidato |

Se si cambiano porta AMQP o credenziali, aggiornare anche l'URL dei test locali. Per questo laboratorio usare credenziali semplici, senza caratteri riservati negli URL. Cambiare le credenziali iniziali non modifica gli utenti di un volume RabbitMQ già esistente.

Nei processi locali si possono impostare exchange, coda e routing key con `LAB_EXCHANGE_NAME`, `LAB_QUEUE_NAME` e `LAB_ROUTING_KEY`. Per personalizzare la topologia dei container dichiararle nell'ambiente condiviso di API, worker e `rabbitmq-init` in `compose.yaml`. Con processi Python locali, preparare la DLQ con `uv run --locked python -m observability_lab.broker_setup`. Il comando usa credenziali e virtual host di `LAB_AMQP_URL`, con un utente abilitato a dichiarare policy tramite l'API di gestione. [Topologia AMQP](../docs/messaggistica.md#topologia-e-contenuto-amqp)

Compose concede 20 secondi ad API e upstream, 25 al worker e 30 a RabbitMQ ed Elasticsearch. Dopo il drenaggio delle consegne, il worker attende fino a cinque secondi per provider, nell'ordine metriche, trace e log. Se lo shutdown di un provider supera il limite, il processo registra il relativo evento `metrics_shutdown_timeout`, `tracing_shutdown_timeout` o `logging_shutdown_timeout` e prosegue. Se si aumentano i timeout, adeguare anche `stop_grace_period`. I processi Python ricevono direttamente SIGTERM.

L'export OTLP usa HTTP/protobuf, invio ogni secondo e timeout HTTP di due secondi. Trace e log usano code da 256 elementi per segnale. Per le metriche il worker invia aggregati cumulativi. Prometheus `3.16.0` interroga il Collector ogni cinque secondi e conserva i campioni per sette giorni in `prometheus-data`. Lo scrape usa `PrometheusProto` e Compose abilita `created-timestamp-zero-ingestion` per acquisire il punto a zero all'inizio delle nuove serie. Se il Collector è indisponibile, pubblicazione, consumo e log JSON su stdout proseguono. [Configurazione Prometheus](../config/prometheus.yaml) · [Servizio Compose](../compose.yaml)

Le versioni fissate sono OpenTelemetry API/SDK/exporter HTTP `1.45.1`, instrumentazioni FastAPI, HTTPX e aio-pika `0.66b1`, `httpx 0.28.1`, Collector Contrib `0.165.0`, Jaeger `2.23.0`, Elasticsearch `8.19.26` e Grafana OSS `13.3.2`. Aggiornare SDK e instrumentazioni insieme alle convenzioni compatibili. Elasticsearch gira in modalità single-node con sicurezza disattivata nel laboratorio locale. Grafana usa la sorgente `Log del laboratorio` per Explore. [Collector](../config/otel-collector.yaml) · [Jaeger](../config/jaeger.yaml) · [Datasource](../config/grafana/datasources/logs.yaml)

Il worker riceve da Compose entrambi i limiti, indipendenti: il prefetch controlla le consegne senza settlement e la concorrenza gli handler. Modificarli nell'ambiente o in `.env`, poi ricreare soltanto il worker con `docker compose up -d --no-deps --force-recreate worker`. `restart` non rilegge l'ambiente. I valori effettivi compaiono in `worker_started`; gli [esperimenti](../docs/esperimenti.md#confrontare-prefetch-e-concorrenza) spiegano il confronto.

Se si cambia `LAB_OTLP_HTTP_PORT`, adeguare gli URL OTLP dei processi Python locali. I processi nei container usano la porta interna `4318`.

### Scenario HTTP di upstream

I default producono una risposta `200` dopo 500 ms. Per osservare ogni scenario dal worker, impostare [il TTL a zero](#scenario-redis), così ogni consegna raggiunge upstream. Per cambiare scenario, copiare `.env.example` in `.env` se manca, poi modificare le sole voci interessate.

| Prova | Stato HTTP | Ritardo (ms) | Guasti iniziali | Esito con i default del worker |
|---|---:|---:|---:|---|
| Successo | `200` | `500` | `0` | Ack al primo tentativo |
| Guasto transitorio | `200` | `500` | `1` | Un `HTTPStatusError`, poi ack al secondo tentativo |
| Errore persistente | `503` | `500` | `0` | Tre `HTTPStatusError`, poi DLQ |
| Timeout di lettura | `200` | `3500` | `0` | Tre `ReadTimeout` con timeout di 2 s, poi DLQ |

Applicare il nuovo scenario ricreando soltanto upstream; `restart` non rilegge l'ambiente del container:

```sh
docker compose up -d --no-deps --force-recreate upstream
```

Attendere `/health` su [localhost:8001/health](http://localhost:8001/health), quindi inviare una richiesta all'API. Le variabili già esportate nella shell prevalgono sul file `.env`. Al termine ripristinare scenario e TTL iniziali, quindi ricreare upstream e worker. Per applicare una modifica a `LAB_UPSTREAM_TIMEOUT`, ricreare il worker.

Il timeout HTTP si applica separatamente a connessione, lettura, scrittura e attesa nel pool. Il client ignora redirect e proxy d'ambiente. Il worker decide se ripetere la consultazione secondo la politica di retry. [Consultazione HTTP](../docs/messaggistica.md#consultazione-http-e-risultato)

### Scenario Redis

L'immagine Redis `8.10.3-alpine` è fissata anche tramite digest e il client Python è `redis==8.1.0`. Redis gira con persistenza disattivata e i riavvii svuotano la cache. Per i test locali, se cambia `LAB_REDIS_PORT`, impostare anche `LAB_REDIS_URL` con la stessa porta.

Per isolare HTTP, impostare temporaneamente `LAB_CACHE_TTL_SECONDS=0` e ricreare il worker con `docker compose up -d --no-deps --force-recreate worker`. Ripristinare il valore iniziale e ricreare il worker a fine esperimento. Il [collaudo del passo 5](#collaudo-dei-servizi-in-container) richiede invece il TTL predefinito di 30 secondi. Vedi [cache Redis per codice](../docs/messaggistica.md#cache-redis-per-codice).

## Test e collaudo

### Controlli locali

```sh
uv run --locked pytest
uv run --locked ruff check .
uv run --locked ruff format --check .
uv run --locked pydocstyle --convention=google src tests scripts
uv build
```

I test predefiniti non richiedono Docker; quelli marcati `integration` sono esclusi per default. Coprono batch validati prima di pubblicare, esiti parziali/certi/incerti, timeout, metadati, limiti concorrenti, attesa dello slot, ordine handler → ack, reject e drenaggio. Le trace usano provider locali ed exporter in memoria; le prove dei wrapper usano veri `Exchange` e `Queue`, con il solo trasporto simulato. Pubblicazione e consumo con provider diversi avvengono in fasi successive, perché l'instrumentazione aio-pika è globale al processo. Sono verificati parent, identità dei servizi, isolamento, timestamp/header invalidi, log, cancellazione e ripristino dei wrapper. Un test in sottoprocesso verifica l'uscita dopo il budget di shutdown anche con export bloccato.

Le prove HTTP coprono contratto, guasti iniziali, riuso e chiusura del client. Il retry è verificato per tipo di errore, numero di tentativi, attese, rilascio dello slot e cancellazione. Le trace complete usano tre provider e un trasporto ASGI che estrae il parent dagli header. Il timeout di rete reale viene verificato nei container.

Le prove della cache verificano hit, miss e valori invalidi, timeout e guasti dei comandi, mancata scrittura in caso di errore upstream e cancellazione senza settlement. Controllano anche il contesto dello span nei log dei guasti e la chiusura del client Redis dopo il drenaggio.

Le prove del logging verificano campi e contesto dei record OTLP con un exporter di test, attribuzione degli eventi a due servizi nello stesso processo, una sola riga JSON per evento e ripristino degli handler stdout. Un sottoprocesso verifica il budget di arresto con export dei log bloccato.

Le prove delle metriche usano un reader OpenTelemetry in memoria. Controllano durate, bucket e contatori per successo, recupero e rifiuto terminale. Verificano anche timestamp inutilizzabili, cancellazione, settlement incerto ed export disattivato in assenza di endpoint. [Test delle metriche](../tests/test_metrics.py)

Il [test del pacchetto](../tests/test_package.py) verifica che `observability_lab` sia importabile e che siano presenti i metadati della distribuzione installata. La struttura `src/` e la modalità `importlib` di pytest richiedono l'installazione del pacchetto senza aggiungere `src/` a `PYTHONPATH`. La build produce wheel e archivio sorgente in `dist/`. Ambienti, cache e artefatti generati sono esclusi da Git tramite [.gitignore](../.gitignore); il lockfile va versionato.

### CI su GitHub

Il workflow [ci.yml](../.github/workflows/ci.yml) esegue tre job indipendenti su runner GitHub Ubuntu 24.04, a ogni push su `main`, per le pull request e con avvio manuale dalla scheda Actions.

| Job | Controlli |
|---|---|
| `Test unitari e qualità` | Ruff, formattazione, docstring, test predefiniti e build di wheel e archivio sorgente |
| `Integrazione RabbitMQ e Redis` | Validazione Compose, avvio di broker e Redis con attesa degli healthcheck e test `integration` |
| `Collaudo Compose` | Build dell'immagine applicativa, avvio completo e verifica di log, trace e metriche di una richiesta riuscita |

Tutti installano `uv 0.13.7`, Python dalla `.python-version` e le dipendenze con `uv sync --locked`. Le action sono fissate a commit con la versione indicata nel commento. Il token ha solo `contents: read`, la cache uv è separata per job e le esecuzioni superate da nuovi commit vengono annullate. [Guida ufficiale uv per GitHub Actions](https://docs.astral.sh/uv/guides/integration/github/)

Il broker e Redis riusano immagini e healthcheck di [compose.yaml](../compose.yaml). In caso di errore il job mostra i log di entrambe le dipendenze. Al termine rimuove container, rete e volume del runner temporaneo. In locale conservare il volume RabbitMQ come descritto nelle [procedure di arresto](#arresto-e-modifiche-al-codice).

Il job Compose prepara `vm.max_map_count` per Elasticsearch sul runner, usa un nome di progetto per esecuzione e mostra stato e log dei servizi in caso di errore. Rimuove poi i container, la rete, i volumi e il tag dell'immagine applicativa del proprio progetto temporaneo. Gli script dei singoli passi, incluso `verify_step9.py`, e le prove nel browser fanno parte del collaudo locale. [Esiti della CI del passo 8](stato.md#30-novembre-2026--conferma-della-ci-del-passo-8) · [Collaudo da checkout pulito](#collaudo-da-checkout-pulito)

### Integrazione con RabbitMQ e Redis

```sh
docker compose up -d --wait rabbitmq redis
uv run --locked pytest -m integration
```

Le prove con RabbitMQ esercitano il confine HTTP dell'app in processo tramite ASGI. Usano le credenziali di `LAB_AMQP_URL` anche per l'API di gestione e isolano exchange, code e policy per prova. Coprono flusso fino all'ack, pubblicazione con worker fermo, mancato instradamento, body invalido in DLQ e riconsegna. Due prove usano connessioni e provider separati per verificare il parent remoto con propagazione attiva e la creazione di una seconda trace in assenza dell'header.

Le prove con upstream ASGI applicano la policy mentre un messaggio è già in coda e verificano successo, recupero dopo un `503` e consegna alla DLQ dopo tre `503`. Una prova ferma il worker durante l'attesa e verifica la riconsegna. Le prove con Redis reale usano chiavi univoche e verificano popolamento, riuso, scadenza e riparazione delle voci invalide.

Le prove batch verificano sei messaggi, incluso un codice ripetuto, 31 span nella stessa trace, parent remoto per ogni ramo e i limiti `(prefetch=1, concorrenza=3)` e `(4,2)`. Un'altra prova rimuove il binding dopo il primo confirm: il primo messaggio resta disponibile, il secondo fallisce e il terzo non viene tentato. La collaborazione simultanea dei processi applicativi è coperta dai collaudi in container.

La prova di riconsegna attende il messaggio con un consumer e timeout di cinque secondi: dopo la chiusura della prima connessione, RabbitMQ può non averlo ancora riaccodato. `queue.get(timeout=5)` usa `basic.get` e può rispondere subito `QueueEmpty`; il timeout limita l'operazione, senza attendere che la coda si riempia. La pulizia elimina le sole risorse uniche del test anche se rimangono messaggi o consumer dopo un fallimento.

### Collaudo da checkout pulito

Usare un checkout appena ottenuto, senza `.env`, e una nuova shell priva di override del laboratorio. Con Docker avviato, verificare che le [porte predefinite](#avvio-dei-servizi) siano libere. Se sono occupate, prendere dall'[esempio con porte dedicate](#avvio-di-uno-stack-dedicato) le variabili delle porte e gli URL dei test di integrazione. Eseguire poi i comandi di collaudo qui sotto.

Nella stessa shell scegliere per `COMPOSE_PROJECT_NAME` un nome mai usato per il laboratorio, anche quando si usano porte dedicate. Per esempio, da PowerShell usare `$env:COMPOSE_PROJECT_NAME = 'observability-lab-step9'` o, da shell POSIX, `export COMPOSE_PROJECT_NAME=observability-lab-step9`. Il nome isola container, rete, volumi e il tag dell'immagine applicativa. Cambiarlo per ripetere una prova che richiede volumi nuovi.

```sh
uv sync --locked
docker compose config --quiet
docker compose up --build -d --wait --wait-timeout 180
uv run --locked pytest -m integration
uv run --locked python -u scripts/verify_smoke.py
```

Lo script [verify_smoke.py](../scripts/verify_smoke.py) invia un codice nuovo, attende l'ack e verifica una trace di otto span con miss Redis, chiamata HTTP e scrittura in cache. Incrocia il log `message_acked` con lo span consumer e verifica via Grafana la riga `INFO`, il conteggio per livello e l'URL Jaeger. Controlla il target Prometheus, l'incremento di un ack e di una misura per istogramma, poi esegue le sei query di media e p95 caricate da Grafana. Su uno stack nuovo quella consegna è sufficiente per ottenere un valore da ciascuna query. Eseguire la prova con upstream nello scenario di successo, Redis disponibile, TTL positivo, propagazione predefinita e coda di lavoro vuota.

Proseguire con i collaudi qui sotto e con gli [esperimenti guidati](../docs/esperimenti.md#prove-disponibili-e-passi-successivi). Eseguire un collaudo alla volta, senza richieste concorrenti. In caso di errore, fermare la sequenza e raccogliere `docker compose ps --all` e `docker compose logs --no-color` dalla stessa shell. Al termine della sequenza e della [verifica del link in Explore](../docs/esperimenti.md#aprire-una-trace-da-un-log-in-grafana), `docker compose stop` ferma il progetto dedicato conservando i dati delle prove.

### Collaudo dei servizi in container

```sh
uv run --locked python -u scripts/verify_step9.py
uv run --locked python scripts/verify_step1.py
uv run --locked python -u scripts/verify_step2.py
uv run --locked python -u scripts/verify_step3.py
uv run --locked python -u scripts/verify_step4.py
uv run --locked python -u scripts/verify_step5.py
uv run --locked python -u scripts/verify_step6.py
uv run --locked python -u scripts/verify_step7.py
```

Nella sequenza di collaudo, eseguire `verify_step9.py` dopo la prova breve sullo stesso stack dedicato con volumi nuovi e un solo worker. Con i tre tentativi predefiniti e la coda vuota, lo script prova successo immediato, recupero dopo un `503` e rifiuto dopo tre `503`. Controlla il target di Prometheus e legge tramite Grafana i delta di due ack, un reject, tre retry e tre osservazioni per durata. Ricrea soltanto upstream, ripristina lo scenario iniziale e lascia un messaggio in DLQ. [Script del passo 9](../scripts/verify_step9.py)

Avviare prima lo stack come indicato nel [collaudo da checkout pulito](#collaudo-da-checkout-pulito). Gli script leggono da ambiente e `.env` le porte HTTP e le credenziali della console. Tutti chiamano l'API del laboratorio e quella di gestione di RabbitMQ e cercano la coda `lab.checks.worker` nel virtual host `/`. Quando serve la DLQ, cercano `lab.checks.worker.dlq`. I passi 2–7 consultano Jaeger. Il passo 5 interroga Redis e il passo 7 interroga Elasticsearch e Grafana. I passi 1, 2 e 5 richiedono lo scenario di successo. [Topologia predefinita](../docs/messaggistica.md#topologia-e-contenuto-amqp)

I passi 2–4 ricreano il worker con TTL a zero per isolare HTTP e ripristinano il valore risolto da Compose al termine, anche se un'asserzione fallisce. Eseguire gli script in sequenza e senza altre richieste in corso.

Lo script [verify_step1.py](../scripts/verify_step1.py) **interrompe temporaneamente i servizi**. Eseguirlo senza altre richieste in corso, partendo dalla coda vuota e con i timeout predefiniti: la prova a broker spento attende una risposta entro 7 secondi, coerente con il timeout operativo di 5 secondi.

Verifica il flusso HTTP fino all'ack nel worker, la persistenza dopo riavvio e dopo ricreazione del broker con lo stesso volume, il `503` a broker spento, il recupero senza cambiare container o istante di avvio dei processi applicativi e lo shutdown con codice di uscita `0`.

Conserva il volume e tenta di ripristinare i servizi anche in caso di errore. Controlla separatamente il log di ack dell'ID atteso e i totali della coda via API di gestione. Il numero di consumer viene campionato e può richiedere attesa all'avvio. Durante la prova non consumare messaggi dalla console. Per capire le singole osservazioni, leggere gli [esperimenti](../docs/esperimenti.md).

Anche [verify_step2.py](../scripts/verify_step2.py) **interrompe temporaneamente i servizi** e richiede coda vuota, un consumer, topologia e timeout predefiniti, senza richieste concorrenti. Verifica sei span, parent e servizi tramite l'API Jaeger v3, collegamento ai log, backlog con worker fermo almeno cinque secondi, pubblicazione e ack con Collector spento, uscita di API/worker/upstream con codice zero e recupero del tracing. Non rimuove container o volume RabbitMQ. La modalità `--expect-disconnected` serve soltanto al [controllo negativo guidato](../docs/esperimenti.md#interrompere-e-ripristinare-la-propagazione).

[verify_step3.py](../scripts/verify_step3.py) richiede coda di lavoro vuota, un consumer e timeout HTTP di 2 s. Verifica successo, `503` e timeout con TTL a zero e un tentativo per consegna. Controlla settlement, correlazione e arrivo dei due rifiuti in DLQ, dove i messaggi restano disponibili per l'ispezione. Ripristina worker e upstream con i valori iniziali di Compose.

[verify_step4.py](../scripts/verify_step4.py) richiede coda vuota, un consumer e timeout HTTP di 2 s, senza richieste concorrenti. Imposta upstream a successo dopo 500 ms e confronta `(prefetch, concorrenza)` pari a `(1,1)`, `(4,1)`, `(4,2)` e `(2,2)`. Ogni batch contiene sei codici, incluso un duplicato, e accumula almeno un secondo di backlog con worker fermo. Verifica 31 span, ogni ramo e ack, sovrapposizione degli handler e attesa locale quando prefetch supera la concorrenza. Ricrea worker e upstream; nel `finally` ripristina i valori della configurazione Compose iniziale. Non modifica `.env` o volume e non va interrotto forzatamente durante il ripristino.

[verify_step5.py](../scripts/verify_step5.py) richiede coda vuota, un consumer, Redis pronto e TTL di 30 s. Subito dopo il primo ack legge il TTL residuo con `PTTL` e lo confronta con i 30 s attesi, tenendo conto del tempo trascorso dall'invio. La misura deve concludersi entro 5 s per limitare l'incertezza. Verifica poi la sequenza miss → hit → miss, il fallback HTTP con Redis fermo e la ripresa della cache sullo stesso worker. Eseguire il collaudo su uno stack dedicato perché lo stop di Redis svuota le voci della cache.

Eseguire [verify_step6.py](../scripts/verify_step6.py) su uno stack dedicato già avviato, con coda di lavoro vuota, un consumer, timeout HTTP di 2 s e Redis pronto. Lo script ricrea upstream e worker per verificare retry con recupero, `503` e timeout persistenti, arresto durante l'attesa con riconsegna e cache per tentativo. Verifica trace e log, aggiunge due messaggi alla DLQ e ripristina i valori Compose iniziali.

Eseguire [verify_step7.py](../scripts/verify_step7.py) su uno stack dedicato già avviato, con coda di lavoro vuota, un consumer e timeout HTTP predefinito. Lo script disattiva la cache, imposta tre tentativi e usa upstream con 100 ms di ritardo. Ricrea upstream, worker, Elasticsearch e Jaeger e ferma temporaneamente il Collector. Conserva i volumi, aggiunge un messaggio in DLQ e ripristina la configurazione di upstream e worker. Interroga il datasource di Grafana e verifica il livello della riga, il conteggio per livello e l'indirizzo del data link. Stampa la query per ripetere la prova in Explore. [Verifica in Explore](../docs/esperimenti.md#aprire-una-trace-da-un-log-in-grafana)

#### Avvio di uno stack dedicato

Aprire una nuova sessione PowerShell nella radice del repository. Scegliere un nome di progetto distinto e porte libere sul computer. I valori dell'esempio permettono di avviare il laboratorio accanto a uno stack sulle porte predefinite.

```powershell
$env:COMPOSE_PROJECT_NAME = 'observability-lab-collaudo'
$env:LAB_API_PORT = '28000'
$env:LAB_UPSTREAM_PORT = '28001'
$env:LAB_AMQP_PORT = '25672'
$env:LAB_MANAGEMENT_PORT = '25673'
$env:LAB_REDIS_PORT = '26379'
$env:LAB_OTLP_HTTP_PORT = '24318'
$env:LAB_JAEGER_PORT = '26686'
$env:LAB_ELASTICSEARCH_PORT = '29200'
$env:LAB_GRAFANA_PORT = '23000'
$env:LAB_PROMETHEUS_PORT = '29090'
$env:LAB_UPSTREAM_TIMEOUT = '2'
docker compose up --build -d --wait --wait-timeout 180
```

Tenere la stessa sessione per Compose e per gli script. Grafana, Jaeger e Prometheus rispondono sulle porte 23000, 26686 e 29090 dell'esempio. Per eseguire i test di integrazione con queste porte e le credenziali predefinite, impostare anche gli URL usati dai client locali.

```powershell
$env:LAB_AMQP_URL = 'amqp://lab:lab@127.0.0.1:25672/'
$env:LAB_REDIS_URL = 'redis://127.0.0.1:26379/0'
```

La porta di gestione è già impostata da `LAB_MANAGEMENT_PORT`. Se si usa `LAB_BROKER_MANAGEMENT_URL`, adeguare anche quell'URL. Al termine, `docker compose stop` nella stessa sessione ferma lo stack dedicato e conserva i dati del collaudo.

#### Ricreare Elasticsearch e Jaeger

Per verificare manualmente la persistenza, usare la sessione dello stack dedicato e lo stesso nome di progetto che ha prodotto i dati. Conservare una query Grafana e l'URL della sua trace. Confrontare gli ID dei container prima e dopo la ricreazione.

```sh
docker compose ps --quiet elasticsearch jaeger
docker compose up -d --no-deps --force-recreate --wait elasticsearch
docker compose up -d --no-deps --force-recreate --wait jaeger
docker compose ps --quiet elasticsearch jaeger
```

Elasticsearch rimonta il volume `elasticsearch-data` del progetto. Quando Grafana raggiunge di nuovo il datasource e Jaeger risponde, ripetere la query e riaprire la trace. [Osservazioni da confrontare](../docs/esperimenti.md#ritrovare-log-e-trace-dopo-la-ricreazione-dei-container)

## Arresto e modifiche al codice

```sh
docker compose stop
docker compose start
```

`stop` e `start` conservano i container. `docker compose down` rimuove container e rete conservando i volumi. Un successivo `up` ricrea i container con i dati precedenti. **`docker compose down -v` elimina anche i volumi, incluse code, messaggi, utenti RabbitMQ, log, trace e metriche.**

Il codice è copiato nell'immagine e installato senza modalità editable. Non sono attivi hot reload o mount della `.venv` locale. Dopo una modifica:

```sh
docker compose up --build -d
```

Dopo una modifica al provisioning dei datasource o del dashboard, `docker compose restart grafana` rilegge i file montati.

Per applicare correzioni automatiche del lint e formattare il codice:

```sh
uv run --locked ruff check --fix .
uv run --locked ruff format .
```

## Regole di sviluppo

1. Prima il flusso funzionante, poi l'instrumentazione. Un problema alla volta.
2. Ogni accesso alla rete usa un client asincrono e un timeout esplicito. Connessioni e client condivisi nascono e si chiudono nel ciclo di vita del servizio.
3. Gli eventi hanno un contratto validato. I metadati di trasporto (`message_id`, `traceparent`, timestamp di invio) viaggiano nelle proprietà o negli header AMQP.
4. Un `202` richiede conferma e instradamento di ogni elemento: usare `mandatory` e gestire i messaggi restituiti. Fermarsi al primo problema e riportare gli esiti parziali, senza rollback o retry. L'ack del worker segue l'elaborazione riuscita; pubblicazione e consumo si verificano separatamente.
5. Salvare in cache solo risultati validi. Limitare i retry ai guasti transitori e lasciare al broker l'instradamento dei reject terminali alla DLQ.
6. I log includono almeno servizio, evento, esito, `request_id`, `message_id`, `trace_id` e `span_id` quando disponibili.
7. I test coprono contratti, percorso HTTP → broker → worker, propagazione del contesto e comportamento in caso di errore. Gli esperimenti di osservabilità hanno istruzioni ripetibili.

Le convenzioni per docstring e commenti e le regole di manutenzione dei documenti sono in [AGENTS.md](../AGENTS.md).

## Diagnosi rapida

| Sintomo | Prima verifica |
|---|---|
| Docker non risponde | Daemon avviato e contesto Docker corretto |
| Porta già occupata | Porte in `.env`; usare i nuovi indirizzi anche nei comandi e nei test |
| API o worker terminano all'avvio | Log di avvio e disponibilità del broker; il primo collegamento fallito interrompe il processo |
| Test di integrazione falliscono, unitari passano | Verificare gli healthcheck di RabbitMQ e Redis e gli indirizzi `LAB_AMQP_URL` e `LAB_REDIS_URL` dal computer |
| Credenziali nuove non funzionano | Gli utenti del volume esistente non cambiano insieme ai default iniziali |
| Modifiche ai sorgenti invisibili nei container | Ricostruire l'immagine con `docker compose up --build -d` |
| `202` senza un risultato consultabile | Seguire il `message_id` fino al settlement. Nella trace cercare `lab.upstream.result=ok` o `lab.cache.result=ok` |
| L'handler consulta upstream anche per un codice già richiesto | Leggere `lab.cache.lookup` su `process_check` e, in caso di errore, il tipo di errore sullo span Redis |
| Reject dopo chiamata HTTP | Cercare `retry_scheduled`, `processing_failed` e lo stato HTTP. Verificare lo stesso `message_id` in DLQ |
| `retry_interrupted` con motivo `channel_closed` | Cercare la successiva consegna dello stesso `message_id` con `redelivered=true` |
| `503` con `confirmation_timeout` | Verificare lo `status` dell'elemento. Con `failed` il canale era ancora indisponibile. Con `unknown` il broker potrebbe aver ricevuto il messaggio: cercare il `message_id` nei log del worker |
| Trace assenti | Log del Collector, endpoint completo `/v1/traces`, attesa dei batch e stato di Jaeger |
| Trace API e worker separate | Header `traceparent` e iniezione mentre è corrente il producer |
| Log assenti in Grafana | Controllare intervallo temporale, endpoint `/v1/logs`, log del Collector e salute di Elasticsearch |
| Metriche assenti in Grafana | Controllare `up{job="lab-worker"}` in Prometheus e `LAB_OTLP_METRICS_ENDPOINT` nella configurazione del worker. Dopo un ack, cercare `lab_worker_deliveries_total{outcome="ack"}`. Per calcolare i tassi servono almeno due campioni nella finestra. |
| Trace assenti dopo un riavvio | Controllare lo stato di Elasticsearch e che Compose abbia rimontato `elasticsearch-data` dello stesso progetto |
