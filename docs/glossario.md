# Glossario del laboratorio

[Indice della guida](README.md) · [Architettura](architettura.md) · [Messaggistica](messaggistica.md) · [Esperimenti](esperimenti.md)

Definizioni dei termini introdotti nella guida e nei documenti di sviluppo, raccolte per argomento. I nomi inglesi e gli identificativi del codice permettono di ritrovare una voce anche con la ricerca nella pagina.

Il sistema attuale comprende i **passi 0–4**. Le voci indicate come **previste** spiegano concetti già citati nel [piano](../dev/progetto.md), ancora da implementare. Lo [stato dello sviluppo](../dev/stato.md) resta il riferimento per l'avanzamento.

## Indice per argomento

- [Servizi, HTTP e dati](#servizi-http-e-dati)
- [Messaggistica e RabbitMQ](#messaggistica-e-rabbitmq)
- [Conferme, errori e affidabilità](#conferme-errori-e-affidabilità)
- [Asincronia e ciclo di vita](#asincronia-e-ciclo-di-vita)
- [Log, identificativi e tempi](#log-identificativi-e-tempi)
- [Tracing e osservabilità](#tracing-e-osservabilità)
- [Cache prevista](#cache-prevista)
- [Ambiente, container e verifiche](#ambiente-container-e-verifiche)
- [Distinzioni da ricordare](#distinzioni-da-ricordare)

## Servizi, HTTP e dati

Per vedere come questi elementi collaborano, leggere l'[architettura](architettura.md).

### API (Application Programming Interface)

Interfaccia con cui un programma espone operazioni ad altri programmi. Nel laboratorio l'API HTTP riceve richieste di consultazione e pubblica messaggi per il worker.

### HTTP, client e server

HTTP è il protocollo di richiesta e risposta usato per comunicare con l'API. Il client invia la richiesta; il server la riceve e risponde. Il worker è anche client HTTP del servizio upstream.

### Endpoint e metodo HTTP

Un endpoint è un punto di accesso a un'operazione dell'API, identificato da metodo e percorso. `POST /checks` riceve un batch di codici; `POST` è il metodo e `/checks` il percorso.

### Codice di stato HTTP

Numero che descrive l'esito della richiesta. Nell'API `202 Accepted` indica tutte le pubblicazioni confermate e instradate, `422` input non valido e `503 Service Unavailable` batch interrotto per fallimento o incertezza. Upstream restituisce `200` per un risultato valido oppure `503` per l'errore simulato. I dettagli sono nel [contratto dell'API](messaggistica.md#contratto-http) e nel [contratto upstream](messaggistica.md#consultazione-http-e-risultato).

### Contratto e validazione

Il contratto stabilisce struttura e vincoli dei dati scambiati. `ChecksRequested` valida da 1 a 20 codici HTTP prima di pubblicare; `CheckRequested` descrive il singolo codice AMQP/upstream. Ogni codice è testuale, non vuoto dopo il trim; entrambi i contratti rifiutano campi aggiuntivi.

### Body o payload

Contenuto applicativo di una richiesta o di un messaggio. Il body HTTP contiene `{"codes":["ABC123"]}`; ogni messaggio AMQP contiene un solo `{"code":"ABC123"}`. Identificativi e istante di invio viaggiano separatamente come metadati AMQP.

### Header, proprietà e metadati

Informazioni che accompagnano il body e ne descrivono trasporto o contesto. In AMQP `message_id` e `correlation_id` sono proprietà; `sent_at` è un header personalizzato. Gli header HTTP appartengono invece alla richiesta o risposta HTTP.

### JSON e UTF-8

JSON è un formato testuale per rappresentare oggetti, liste e valori. UTF-8 è la codifica che trasforma il testo in byte: il body AMQP è JSON codificato in UTF-8; anche i log applicativi sono JSON.

### Serializzazione e deserializzazione

Trasformazione di dati in una rappresentazione trasmissibile e operazione inversa. Il publisher serializza il contratto in byte JSON; il worker legge quei byte e valida il contenuto ricevuto.

### FastAPI, Uvicorn e ASGI

FastAPI è il framework con cui è costruita l'API. Uvicorn è il server che la esegue e riceve le connessioni HTTP. ASGI è l'interfaccia fra server e applicazione asincrona, usata anche dai test per chiamare l'applicazione in processo.

### Pydantic e pydantic-settings

Pydantic definisce e valida i modelli dei dati, come `CheckRequested`. `pydantic-settings` costruisce la configurazione da variabili d'ambiente, file `.env` e valori predefiniti.

### Upstream e client HTTP

L'upstream è il servizio HTTP da cui il worker ottiene il risultato dimostrativo della consultazione. `httpx.AsyncClient` è condiviso nel ciclo di vita del worker, con timeout per ciascuna fase HTTP. Latenza fissa e risposta `200` o `503` sono configurabili all'avvio; `/health` resta indipendente da questi guasti. Il [contratto HTTP](messaggistica.md#consultazione-http-e-risultato) descrive risposte e gestione degli errori.

### Timeout HTTP e ReadTimeout

Il timeout HTTP limita separatamente connessione, lettura, scrittura e acquisizione di una connessione dal pool; non impone una scadenza totale. `ReadTimeout` indica che il client ha atteso troppo per ricevere dati. Il server può completare dopo il timeout: gli esiti dei due processi possono quindi differire.

## Messaggistica e RabbitMQ

Il percorso concreto è descritto in [topologia e contenuto AMQP](messaggistica.md#topologia-e-contenuto-amqp).

### Architettura a eventi

Organizzazione in cui i componenti comunicano attraverso messaggi che descrivono eventi o lavoro richiesto. Nel laboratorio l'API pubblica `check.requested` e il worker lo elabora senza che la richiesta HTTP debba attendere il risultato.

### Broker e RabbitMQ

Il broker riceve, instrada e conserva messaggi in attesa dei consumer. RabbitMQ è il broker usato nel laboratorio e permette ad API e worker di operare anche in momenti diversi.

### AMQP (Advanced Message Queuing Protocol)

Protocollo usato da API e worker per comunicare con RabbitMQ. Definisce operazioni e concetti come canali, exchange, code, pubblicazioni e conferme di consumo.

### Producer o publisher

Componente che pubblica un messaggio sul broker. Qui è l'API, che costruisce il messaggio e attende l'esito della pubblicazione prima di rispondere al client HTTP.

### Consumer e worker

Il consumer è la sottoscrizione che riceve consegne da una coda; il worker è il processo che ospita il consumer ed esegue il lavoro. Nel laboratorio il worker valida il body, chiama l'handler e invia ack o reject.

### Messaggio

Unità di dati pubblicata sul broker, composta da body e metadati. Una richiesta HTTP produce un messaggio per ogni posizione del batch, anche quando un codice si ripete.

### Exchange e topic exchange

L'exchange riceve le pubblicazioni e le instrada verso le code in base ai binding. Un exchange di tipo `topic` confronta la routing key con i criteri dei binding; qui `lab.checks` usa un binding esplicito su `check.requested`.

### Coda (queue) e coda classic

La coda conserva messaggi per i consumer e tiene traccia delle consegne non confermate. `lab.checks.worker` è una coda di tipo `classic`, configurata come durable. Il tipo della coda e la durabilità sono proprietà distinte.

### Routing key, binding e instradamento

La routing key è il valore associato alla pubblicazione per determinarne la destinazione. Il binding collega exchange e coda con un criterio di corrispondenza. L'instradamento applica questi collegamenti: qui la chiave `check.requested` porta alla coda del worker.

### Topologia e dichiarazione

La topologia è l'insieme di exchange, code e binding. Dichiararla significa richiederne la creazione o verificarne la compatibilità se esiste già. API e worker dichiarano la stessa topologia, così l'API può pubblicare anche con il worker fermo.

### Connessione e canale AMQP

La connessione è il collegamento di rete al broker. Un canale è una sessione logica su quella connessione, usata per pubblicare, consumare e confermare consegne. API e worker aprono ciascuno le proprie risorse.

### aio-pika e Pika

Librerie Python per comunicare con RabbitMQ. Il progetto usa l'API asincrona di `aio-pika`; `connect_robust` gestisce il recupero dopo una connessione riuscita. Anche Pika offre un adapter per `asyncio`, come ricordato nel [piano](../dev/progetto.md#stack-previsto).

### Ready, Unacked e backlog

`Ready` indica messaggi disponibili nella coda; `Unacked` quelli già consegnati ma ancora senza conferma del consumer. Il backlog è il lavoro accumulato in attesa di essere smaltito: per interpretarlo occorre distinguere ciò che attende nel broker da ciò che è già in volo nel worker.

### Prefetch e messaggi in volo

Il prefetch limita le consegne senza settlement: il default è 4. Il limite degli handler concorrenti è separato e vale 2. Aumentare il prefetch può spostare attesa dal broker al worker; se è inferiore alla concorrenza limita anche gli handler effettivamente attivabili.

### Delivery tag

Identificativo di una consegna sul suo canale AMQP, usato per ack o reject. Non identifica stabilmente il lavoro come `message_id`: dopo un cambio di canale il vecchio tag non va riutilizzato.

## Conferme, errori e affidabilità

Garanzie ed esiti attuali sono approfonditi in [messaggistica](messaggistica.md#che-cosa-garantisce-il-202).

### Publisher confirm

Riscontro del broker all'operazione di pubblicazione. Un confirm positivo riguarda l'accettazione da parte del broker; per restituire `202` il laboratorio verifica anche l'instradamento. L'elaborazione nel worker può avvenire più tardi.

### mandatory, messaggio restituito e unroutable

`mandatory=True` richiede che il broker restituisca una pubblicazione che non raggiunge alcuna coda. Il client trasforma il ritorno in errore con `on_return_raises=True`; l'API lo espone come `reason=unroutable` e risponde `503`.

### Consumer ack e ack manuale

L'ack è la conferma con cui il consumer comunica al broker di aver gestito una consegna. Con `no_ack=False` il worker lo invia esplicitamente dopo il successo dell'handler. Il log `message_acked` attesta che l'invio è riuscito.

### Reject, nack e requeue

`reject` e `nack` segnalano al broker una gestione negativa della consegna. `requeue` decide se rimetterla a disposizione. Oggi il worker usa `reject(requeue=False)` per input invalidi o errori dell'handler: senza DLQ, quei messaggi vengono scartati. Un confirm negativo alla pubblicazione riguarda invece il publisher.

### Durable

Proprietà di exchange e code che ne conserva la definizione al riavvio del broker. Per conservare anche i messaggi occorrono ulteriori condizioni, fra cui la pubblicazione persistente e la conservazione dei dati del broker.

### Messaggio persistente e delivery_mode

Un messaggio pubblicato con modalità persistente richiede al broker la conservazione su storage secondo le garanzie della coda. Nel laboratorio la prova di persistenza combina messaggi persistenti, topologia durable, confirms e volume dati conservato.

### Timeout ed esito incerto

Il timeout pone un limite all'attesa di un'operazione. Scadere senza una conferma non dimostra che l'operazione non sia avvenuta: dopo un timeout di pubblicazione il broker potrebbe aver già ricevuto il messaggio. Ripetere la richiesta può duplicare il lavoro.

### Settlement e settlement_uncertain

Il settlement è la risoluzione della consegna tramite ack o rifiuto. Il worker registra `settlement_uncertain` quando l'invio di ack o reject fallisce e non è possibile accertarne l'esito. Il broker può quindi riconsegnare il messaggio.

### Riconnessione

Ripristino del collegamento al broker dopo una disconnessione. Nel progetto `connect_robust` recupera connessione e risorse già stabilite; se fallisce il primo collegamento, il processo termina. La riconnessione non equivale a ripubblicare un messaggio.

### Riconsegna (redelivery) e redelivered

Nuova consegna di un messaggio, per esempio dopo la perdita di una connessione prima dell'ack. Il flag `redelivered` segnala una riconsegna, ma non prova che l'handler abbia già completato il lavoro nel tentativo precedente.

### At-least-once e duplicato

*At-least-once* indica una semantica in cui la consegna può ripetersi fino alla conferma, quindi il lavoro può essere eseguito più volte. Non promette un unico tentativo né il successo dell'handler. Nel laboratorio si studia la riconsegna, ma gli errori rifiutati senza requeue vengono oggi scartati.

### Idempotenza — esercizio facoltativo, passo 6

Proprietà per cui ripetere un'operazione mantiene lo stesso effetto applicativo di una singola esecuzione. Il piano propone di riconoscere il lavoro ripetuto tramite `message_id`; una nuova richiesta HTTP genera però nuovi ID. La cache per codice riusa risultati e ha uno scopo diverso.

### Retry applicativo — previsto, passo 6

Nuovo tentativo deciso dall'applicazione dopo un errore, con numero massimo e attese espliciti. Serve a gestire fallimenti transitori; non coincide con il recupero della connessione o con la riconsegna di un messaggio senza ack.

### Errore transitorio e persistente

Un errore transitorio può risolversi in un tentativo successivo, come un'indisponibilità temporanea. Un errore persistente continua a verificarsi senza un intervento o un cambiamento delle condizioni. La politica di retry dovrà evitare tentativi infiniti per entrambi.

### DLQ (Dead Letter Queue) — prevista, passo 6

Coda destinata a raccogliere messaggi non più elaborabili secondo la politica adottata, per esempio dopo l'esaurimento dei retry. Deve essere configurata esplicitamente: oggi non è presente e i rifiuti con `requeue=False` vengono scartati.

### Batch e pubblicazione parziale

Un batch raggruppa più elementi in una richiesta. Ogni posizione produce un messaggio distinto. L'API pubblica in ordine e si ferma al primo problema, senza annullare i successi precedenti. Il riepilogo distingue `published`, `failed`, `unknown` e `not_attempted`; un 202 richiede tutti gli elementi confermati. Ripetere la richiesta genera nuovi ID e può duplicare il lavoro. Il [contratto](messaggistica.md#pubblicazione-fallita-o-incerta) descrive gli esiti.

## Asincronia e ciclo di vita

Le risorse attuali sono descritte in [processi e risorse condivise](architettura.md#processi-e-risorse-condivise).

### Processo e runtime

Un processo è un programma in esecuzione con le proprie risorse. Il runtime è l'ambiente che ne esegue il codice, qui Python con le librerie applicative. API e worker sono processi separati, anche se usano la stessa immagine Docker.

### asyncio, coroutine e await

`asyncio` è la libreria Python per coordinare attività asincrone. Una funzione `async def` produce una coroutine; `await` ne attende il risultato e può cedere il controllo mentre l'operazione è sospesa, consentendo ad altre attività di avanzare.

### Event loop e chiamata bloccante

L'event loop coordina l'esecuzione delle attività asincrone e la ripresa dopo le attese. Una chiamata bloccante eseguita sul suo thread gli impedisce di far avanzare le altre attività per tutta la durata del blocco.

### Concorrenza e parallelismo

La concorrenza permette a più lavori di avanzare nello stesso intervallo, alternandosi durante le attese. Il parallelismo esegue lavoro simultaneamente su risorse di calcolo diverse. L'uso di `asyncio` permette concorrenza senza implicare parallelismo del codice Python.

### Semaforo e slot

Un semaforo limita quante attività possono entrare contemporaneamente in una sezione del programma. Il worker acquisisce uno slot prima di validazione e handler e lo rilascia prima di ack/reject. I callback già ricevuti possono attendere uno slot mantenendo aperto il proprio consumer span.

### Orologio monotono

Orologio locale adatto a misurare intervalli, che non risente delle correzioni dell'ora civile. Il worker lo usa per `lab.worker_wait_ms`; i timestamp UTC rimangono necessari per confrontare invio e ricezione tra processi.

### Task e cancellazione

Un task è un'attività asincrona gestita dall'event loop. La cancellazione ne richiede l'interruzione e deve permettere la pulizia delle risorse. Allo shutdown il worker cancella le attività residue dopo il tempo concesso per completarle.

### Callback e handler

Il callback viene invocato alla consegna AMQP e coordina log, validazione e ack o reject. L'handler esegue il lavoro applicativo: `process_check` consulta upstream, valida la risposta e registra il risultato.

### Lifespan e risorsa condivisa

Il lifespan è il ciclo di avvio, utilizzo e chiusura dell'applicazione FastAPI. L'API apre connessione e canale del broker nel lifespan e li riusa. Nel worker `run_worker` gestisce broker e client HTTP condivisi, chiudendoli dopo il drenaggio. Il client Redis è previsto al passo 5.

### Shutdown controllato, drain e SIGTERM

Lo shutdown controllato ferma il servizio lasciando tempo per chiudere risorse e lavoro in corso. Il drain attende i callback già avviati dopo aver fermato nuove consegne. SIGTERM è il segnale di arresto ricevuto dai processi nei container; Compose concede un margine prima dell'arresto forzato.

## Log, identificativi e tempi

Per seguire una richiesta con gli ID attuali, usare il [primo esperimento](esperimenti.md#seguire-una-richiesta).

### Log strutturato, evento ed esito

Un log strutturato rappresenta un fatto con campi separati e interrogabili. Qui ogni evento JSON contiene servizio, livello, timestamp, nome dell'evento ed esito, più gli ID disponibili. `message_received` e `message_acked` descrivono momenti diversi dello stesso messaggio.

### Logging, formatter e stdout

Il modulo Python `logging` emette i record; un formatter decide come rappresentarli. `EventFormatter` produce il JSON scritto su stdout, l'uscita standard del processo, da cui Docker raccoglie i log.

### Livello di log

Classificazione della rilevanza del record, usata anche per filtrarlo. Con il livello INFO i messaggi DEBUG non vengono mostrati. Il risultato upstream e gli eventi del callback sono INFO; i fallimenti applicativi sono WARNING.

### Correlazione e UUID

La correlazione collega eventi relativi alla stessa richiesta o allo stesso messaggio tramite campi comuni. Un UUID è un identificativo progettato per avere probabilità di collisione molto bassa; il laboratorio ne genera uno per `request_id` e uno per `message_id`.

### request_id

Identifica la richiesta HTTP ed è condiviso da tutti i messaggi del batch.

### message_id

Identifica il singolo messaggio pubblicato e permette di seguirne consumo e riconsegne. Una nuova richiesta HTTP genera un nuovo `message_id`, anche se contiene lo stesso codice.

### correlation_id

Proprietà AMQP usata qui per trasportare il `request_id`. Permette al worker di associare il messaggio alla richiesta HTTP che l'ha generato.

### Timestamp, UTC e sent_at

Un timestamp indica un istante. UTC è il riferimento temporale comune usato nei log e nell'header `sent_at`, registrato alla costruzione del messaggio prima del publish. Confrontare tempi fra processi richiede orologi coerenti; l'ordine delle righe di log da solo può trarre in inganno.

### Latenza di consegna, attesa ed elaborazione

L'intervallo invio → ricezione comprende trasporto e attesa nel broker. Ricezione → inizio elaborazione misura il tempo prima dell'handler, inclusa la validazione; inizio → fine comprende lavoro e attese delle dipendenze. Le misure del tracing non isolano automaticamente il solo tempo in coda: vedere la [lettura dei tempi](messaggistica.md#leggere-i-tempi).

### Collo di bottiglia

Risorsa o fase che limita la velocità con cui il sistema smaltisce lavoro. Può essere una dipendenza lenta o una concorrenza troppo bassa; i tempi delle singole fasi aiutano a capire dove intervenire.

## Tracing e osservabilità

Il passo 2 configura trace, SDK, Collector e Jaeger. La raccolta centralizzata dei log e gli altri strumenti indicati come previsti entreranno nei rispettivi passi del [piano](../dev/progetto.md).

### Osservabilità e telemetria

L'osservabilità è la capacità di comprendere il comportamento interno di un sistema attraverso i segnali che produce. La telemetria è l'insieme dei dati raccolti, come log, trace e metriche.

### Tracing distribuito e trace

Il tracing distribuito collega le operazioni di una richiesta attraverso processi e servizi diversi. Una trace rappresenta il percorso complessivo tramite span collegati: qui unisce richiesta HTTP, pubblicazione, consumo AMQP, handler e consultazione HTTP di upstream.

### Span, parent e attributi

Uno span rappresenta un'operazione con inizio, fine e contesto. La relazione con un parent ne esprime il legame causale; gli attributi aggiungono dettagli e gli eventi registrano fatti in un istante. Le pubblicazioni dello stesso batch generano rami fratelli: ogni consumer eredita il proprio producer remoto.

### trace_id e span_id

`trace_id` identifica l'intera trace; `span_id` identifica una singola operazione al suo interno. Sono presenti nei log quando uno span valido è corrente e permettono di passare dall'evento al percorso distribuito. Hanno ruoli diversi dagli ID applicativi di richiesta e messaggio.

### Contesto e context propagation

Il contesto trasporta le informazioni necessarie a collegare l'operazione corrente alla sua trace. La propagazione lo trasferisce oltre i confini del processo, per esempio negli header AMQP, così il worker può continuare la trace dell'API.

### Propagatore, inject ed extract

Il propagatore codifica e decodifica il contesto nei metadati di trasporto. `inject` lo scrive negli header; `extract` lo ricostruisce in ricezione. Il worker parte da un contesto vuoto e lo applica soltanto alla consegna corretta, evitando che un messaggio erediti il contesto di un altro.

### traceparent

Header standard del W3C Trace Context che trasporta informazioni come `trace_id`, ID dello span propagato e flag di tracing. Negli header AMQP contiene il contesto del producer. Se manca o è invalido il worker inizia una nuova trace. L'eventuale `tracestate` accompagna il contesto con informazioni aggiuntive del sistema di tracing.

### Instrumentazione manuale e automatica

L'instrumentazione aggiunge telemetria al codice. Quella manuale crea esplicitamente span e propagazione; quella automatica li aggiunge tramite integrazioni delle librerie. Il laboratorio usa FastAPI, HTTPX e aio-pika ufficiali; mantiene lo span applicativo `process_check` e arricchisce il consumer corrente. I wrapper aio-pika sono globali al processo, mentre i provider restano espliciti per servizio.

### OpenTelemetry API e SDK

OpenTelemetry fornisce API e componenti per produrre e trasportare telemetria. Le API definiscono le operazioni richiamate dal codice; l'SDK ne configura raccolta ed esportazione. La sola API presente fra le dipendenze transitive non rende il servizio instrumentato.

### Exporter e OTLP

L'exporter invia la telemetria a una destinazione. OTLP, OpenTelemetry Protocol, trasporta le trace dai servizi al Collector e da questo a Jaeger. Il laboratorio usa protobuf su HTTP, con l'endpoint completo `/v1/traces` per l'exporter Python.

### BatchSpanProcessor e campionamento

Il batch processor raccoglie span terminati in una coda limitata e li esporta da un thread in background. Il campionamento decide quali trace registrare: il laboratorio registra tutte le trace per rendere ripetibili gli esercizi. Un buffer in memoria non garantisce la conservazione durante un guasto del Collector.

### OpenTelemetry Collector

Processo che riceve, elabora e inoltra telemetria. Oggi riceve le trace OTLP HTTP di API, worker e upstream, le raggruppa in batch e le invia a Jaeger. Il trasporto centralizzato dei log arriverà al passo 7.

### Jaeger e storage in memoria

Jaeger permette di raccogliere e consultare trace. Il laboratorio usa storage in memoria: le trace non sono conservate dopo il riavvio. Uno storage persistente è previsto più avanti.

### Elasticsearch, Grafana e dashboard — previsti, passo 7

Elasticsearch conserverà e renderà ricercabili log e trace secondo il percorso del piano. Grafana fornirà la consultazione dei log e il collegamento tramite `trace_id` a Jaeger. Una dashboard è una vista organizzata di informazioni per osservare il sistema.

### structlog — previsto nel piano

Libreria Python per costruire log strutturati. È citata nello stack previsto, ma oggi il laboratorio usa `logging` standard con un formatter JSON.

### Metriche e Prometheus — eventuali, dopo il percorso principale

Le metriche sono misure numeriche osservate nel tempo, come conteggi e durate aggregate. Prometheus è uno strumento per raccoglierle e interrogarle. Il loro inserimento è facoltativo e successivo al percorso su log e trace.

## Cache prevista

Questi concetti entreranno nel sistema al **passo 5**. Il worker attuale consulta upstream a ogni messaggio e non usa Redis.

### Cache e caching

Una cache conserva risultati riutilizzabili per evitare di ripetere operazioni più costose. Il caching è la strategia di lettura, popolamento e scadenza della cache. Qui saranno memorizzate solo risposte riuscite dell'upstream.

### Redis e redis.asyncio

Redis è il sistema di memorizzazione chiave-valore scelto per la cache. `redis.asyncio` sarà il client Python asincrono usato dal worker per accedervi.

### Chiave della cache

Identificativo con cui si cerca un risultato memorizzato. Nel laboratorio sarà basata sul codice consultato; forma esatta e scadenza restano da decidere. Non coincide con `message_id`, che identifica il singolo messaggio.

### Cache hit e cache miss

Si ha un hit quando la cache contiene un risultato utilizzabile per la chiave cercata, un miss quando non lo contiene. Nel flusso previsto un hit evita la chiamata HTTP; un miss porta a consultare l'upstream.

### TTL (Time To Live)

Durata di validità di una voce della cache. Alla scadenza il risultato non è più riutilizzabile dalla cache e una nuova richiesta può richiedere un'altra chiamata upstream. Il valore sarà motivato dall'esercizio.

## Ambiente, container e verifiche

I comandi e le procedure restano in [sviluppo locale](../dev/sviluppo.md).

### Repository, checkout, Git e remote

Il repository conserva file e cronologia tramite Git. Il checkout è la copia di lavoro su cui si modificano i file. Un remote è un riferimento a un repository esterno per scambiare modifiche; non è necessario per lavorare in locale.

### Markdown

Formato testuale usato per scrivere queste pagine, con titoli, elenchi, tabelle e collegamenti. I link relativi collegano i documenti all'interno del repository.

### uv e ambiente virtuale (.venv)

`uv` gestisce interprete, dipendenze, ambiente e comandi Python. `.venv` isola i pacchetti del progetto da quelli di altri ambienti. `uv run --locked` usa l'ambiente del progetto senza richiederne l'attivazione manuale.

### Manifest, pyproject.toml e lockfile

Il manifest `pyproject.toml` dichiara metadati, dipendenze e configurazione degli strumenti. Il lockfile `uv.lock` registra le versioni risolte e gli hash dei pacchetti. `--locked` impedisce aggiornamenti impliciti del lockfile e segnala disallineamenti con il manifest.

### Dipendenza diretta, transitiva e di sviluppo

Una dipendenza diretta è dichiarata dal progetto; una transitiva è richiesta da un'altra dipendenza. Le dipendenze di sviluppo servono a test e strumenti locali, come pytest e Ruff. `httpx` appartiene al runtime dal passo 3 perché il worker lo usa per chiamare upstream.

### Pacchetto, build, wheel e archivio sorgente

Il pacchetto installabile rende disponibili codice e metadati del progetto nell'ambiente Python. La build produce gli artefatti distribuibili: una wheel, pronta per l'installazione, e un archivio sorgente da cui costruire il pacchetto.

### Backend di build e modalità editable

Il backend, qui `uv_build`, costruisce la distribuzione Python. L'installazione editable usa i sorgenti della copia di lavoro, rendendo visibili le modifiche senza reinstallare a ogni intervento. Nei container il codice è invece copiato e installato senza editable: serve ricostruire l'immagine.

### Docker, Engine e daemon

Docker esegue applicazioni in container. L'Engine comprende il daemon che gestisce immagini, container, reti e volumi; il client invia i comandi a quel servizio. Il daemon deve essere avviato per usare il laboratorio in container.

### Immagine, container e Dockerfile

L'immagine è il modello con filesystem e configurazione necessari a eseguire il programma; il container è un'istanza creata da quell'immagine. Il `Dockerfile` descrive come costruirla. API, worker e upstream condividono l'immagine ma usano comandi di avvio diversi.

### Docker Compose e servizio

Compose descrive e avvia insieme servizi, reti e volumi tramite `compose.yaml`. Un servizio è una componente configurata, come `api`, `worker` o `rabbitmq`, dalla quale Compose crea il relativo container.

### Hash, digest e versione fissata

Un hash è un'impronta calcolata dal contenuto. Il digest identifica una specifica immagine Docker; un tag è un nome che può essere riassegnato. Fissare versioni e digest aiuta a ricreare l'ambiente con gli stessi componenti.

### Volume nominato e persistenza dei dati

Un volume nominato conserva dati separatamente dal ciclo di vita del container. `rabbitmq-data` mantiene i dati del broker durante la ricreazione del container, purché il volume sia conservato. `docker compose down -v` lo elimina.

### Rete, porta e localhost

Una porta identifica un punto di accesso di rete a un processo. `localhost` indica l'ambiente da cui ci si collega: dal computer è il computer, da un container è quel container. Perciò i servizi applicativi raggiungono il broker come `rabbitmq:5672`, mentre i test locali usano `127.0.0.1:5672`.

### Variabile d'ambiente, .env e default

Le variabili d'ambiente forniscono configurazione al processo; `.env` è un file locale con valori di configurazione. Il default è il valore usato in assenza di un'impostazione esplicita. `Settings` legge `.env` nei processi Python locali; Compose lo usa per sostituire i valori del manifest e passa ai container solo le variabili dichiarate. Precedenza e impostazioni effettivamente inoltrate sono descritte in [configurazione](../dev/sviluppo.md#configurazione).

### Healthcheck e stop_grace_period

Il healthcheck è una verifica periodica dello stato di un servizio: Compose attende quello di RabbitMQ prima di avviare API e worker; il worker attende anche upstream. `/health` segnala che il server risponde, senza garantire il successo delle consultazioni simulate. `stop_grace_period` è il tempo concesso al container per terminare dopo il segnale di arresto, prima della terminazione forzata.

### Test unitario, test di integrazione e collaudo dei container

I test unitari verificano comportamenti isolati; quelli di integrazione esercitano la collaborazione con RabbitMQ reale. Il collaudo dei container verifica i servizi avviati, includendo persistenza, riconnessione e shutdown. Ambito e condizioni d'uso sono in [test e collaudo](../dev/sviluppo.md#test-e-collaudo).

### pytest, marker e fixture

`pytest` esegue i test. Un marker li classifica, come `integration`, escluso per default nel progetto. Una fixture prepara risorse o dati per un test e può occuparsi della pulizia al termine.

### Lint, formattazione e Ruff

Il lint cerca problemi e violazioni delle regole del codice senza eseguire il flusso applicativo. La formattazione uniforma la disposizione del testo. Ruff svolge entrambi i compiti con comandi separati.

### Docstring, PEP 257 e pydocstyle

Una docstring documenta un modulo, una classe o una funzione nel codice Python. PEP 257 ne descrive le convenzioni generali; `pydocstyle` verifica quelle configurate. Il progetto usa lo stile Google, con sezioni come `Args`, `Returns` e `Raises` quando utili.

### CI (Continuous Integration)

Esecuzione automatica di controlli quando si integrano modifiche al repository. Il progetto ha attivato una [CI GitHub Actions](../dev/sviluppo.md#ci-su-github) per test unitari, controlli di qualità, build del pacchetto e test di integrazione con RabbitMQ reale. È stata anticipata rispetto al passo 8; lo [stato dello sviluppo](../dev/stato.md#ci-di-base-prima-del-passo-2) riporta le verifiche locali e la conferma dell'utente sull'esito positivo su GitHub.

## Distinzioni da ricordare

| Termini | Differenza utile per il ripasso |
|---|---|
| Publisher confirm / consumer ack | Il broker conferma la pubblicazione; il worker conferma la gestione della consegna. |
| `202` / lavoro completato | Tutte le pubblicazioni sono confermate e instradate; i lavori possono essere ancora in attesa. |
| Durable / messaggio persistente / volume | Si conservano rispettivamente la topologia, il contenuto pubblicato e i dati oltre la ricreazione del container, nelle condizioni della prova. |
| `message_id` / delivery tag | Il primo identifica il messaggio; il secondo una consegna sul relativo canale. |
| Riconnessione / riconsegna / retry | Si recupera un collegamento, si riceve di nuovo un messaggio oppure si decide un nuovo tentativo applicativo. |
| Prefetch / concorrenza | Si limitano le consegne senza ack oppure le elaborazioni attive. |
| `request_id` / `message_id` / `trace_id` / `span_id` | Identificano richiesta HTTP, messaggio, percorso distribuito e singola operazione. |
| Cache / idempotenza | Si riusa un risultato oppure si mantiene lo stesso effetto quando un'operazione viene ripetuta. |
| Latenza di consegna / tempo in coda | Invio → ricezione comprende anche trasporto; da solo non isola l'attesa nel broker. |
| Immagine / container / volume | Modello del programma, sua istanza e dati conservati separatamente. |

Il glossario va ampliato quando la guida o i documenti di sviluppo introducono nuovi termini; esempi e stato delle voci devono seguire il passo effettivamente realizzato. Le procedure operative restano nei documenti collegati.
