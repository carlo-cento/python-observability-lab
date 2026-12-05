# Esperimenti sul sistema attuale

[Indice della guida](README.md) · [Architettura](architettura.md) · [Messaggistica](messaggistica.md) · [Glossario](glossario.md)

Queste prove seguono il percorso dalla pubblicazione AMQP alle metriche del worker. Eseguire i comandi dalla radice del repository dopo l'avvio dei servizi. Usare un laboratorio senza altre richieste in corso e partire dalla coda vuota per le prove di persistenza. Per gli esperimenti generali usare lo scenario HTTP di successo predefinito. [Avvio dei servizi](../dev/sviluppo.md#avvio-dei-servizi)

La console RabbitMQ è disponibile con i valori predefiniti su [localhost:15672](http://localhost:15672), con credenziali locali `lab` / `lab`. Gli indirizzi e le credenziali negli esempi di questa pagina usano i default: se sono stati modificati, adeguarli secondo la [configurazione](../dev/sviluppo.md#configurazione). Osservare la coda `lab.checks.worker` senza usare la funzione di consumo della console.

## Seguire una richiesta

Inviare `POST /checks` dall'[interfaccia dell'API](http://localhost:8000/docs), con `{"codes":["ABC123"]}`. Annotare `request_id` e il `message_id` del primo elemento di `items`, restituiti con `202`.

In alternativa, da PowerShell:

```powershell
$response = Invoke-WebRequest -UseBasicParsing -TimeoutSec 10 -Method Post -Uri http://localhost:8000/checks -ContentType 'application/json' -Body '{"codes":["ABC123"]}'
$response.StatusCode
$accepted = $response.Content | ConvertFrom-Json
$accepted
docker compose logs --no-color api worker | Select-String -SimpleMatch $accepted.items[0].message_id
```

Da una shell POSIX:

```sh
curl -i --max-time 10 http://localhost:8000/checks \
  -H 'Content-Type: application/json' \
  -d '{"codes":["ABC123"]}'
docker compose logs --no-color api worker | rg '<message_id>'
```

Nel filtro POSIX sostituire `<message_id>` con l'ID ricevuto; `rg` serve solo per filtrare i log. Cercare `message_published` nell'API e `message_received` → `message_processed` → `message_acked` nel worker. A consumer attivo il lavoro è rapido: trovare zero messaggi Ready dopo l'ack è normale.

Per osservare il contratto, inviare anche un codice vuoto o numerico: la risposta deve essere `422`, senza pubblicazione. Il [contratto HTTP](messaggistica.md#contratto-http) elenca i casi rifiutati.

## Osservare l'attesa e il riavvio del broker

1. Verificare che la coda sia vuota, poi fermare il worker:

   ```sh
   docker compose stop worker
   ```

2. Inviare una nuova richiesta come nel primo esperimento e annotare il `message_id`. L'API deve rispondere `202` anche con il worker fermo. Nella console attendere un messaggio **Ready** e nessun consumer.
3. Riavviare RabbitMQ:

   ```sh
   docker compose restart rabbitmq
   ```

4. Attendere che il broker sia pronto. Il messaggio deve essere ancora Ready.
5. Riavviare il worker e cercare l'ack dello stesso ID nei log:

   ```sh
   docker compose start worker
   ```

Il messaggio attende nel broker e sopravvive al suo riavvio. Il solo `202` non avrebbe dimostrato la persistenza: questa prova verifica anche la disponibilità successiva della stessa pubblicazione.

## Ricreare il container conservando il volume

Ripetere la prova precedente con un **nuovo messaggio**, fermando di nuovo il worker. Quando il messaggio è Ready, sostituire il comando di restart con:

```sh
docker compose up -d --no-deps --force-recreate rabbitmq
```

Aspettare che RabbitMQ sia pronto, osservare ancora il messaggio in attesa e riavviare il worker. Deve comparire l'ack dello stesso ID. Qui cambia il container; volume e identità del nodo rimangono stabili.

**`docker compose down -v` elimina il volume e azzera code, messaggi e utenti del laboratorio:** non fa parte di questa prova. Le differenze fra stop, down e ricostruzione sono in [sviluppo locale](../dev/sviluppo.md#arresto-e-modifiche-al-codice).

## Osservare la riconnessione

Con API e worker attivi, fermare solo il broker:

```sh
docker compose stop rabbitmq
```

Inviare una richiesta dall'interfaccia dell'API. Con i timeout predefiniti, l'API deve rispondere `503` entro il limite operativo. Leggere lo `status` del singolo elemento. `failed` indica qui che il canale era indisponibile prima del publish. Se la connessione cade durante il publish, `unknown` indica che il broker potrebbe aver ricevuto il messaggio. Conservare gli identificativi per cercarli nei log.

Ripristinare RabbitMQ senza riavviare API e worker:

```sh
docker compose start rabbitmq
```

Attendere che il broker sia pronto e che i client recuperino la connessione, poi inviare una nuova richiesta e seguirla fino all'ack. Questa prova riguarda il recupero dei processi già attivi; il [collaudo automatico](../dev/sviluppo.md#test-e-collaudo) verifica anche che la loro identità e il loro istante di avvio rimangano invariati.

## Leggere la trace unica

Per seguire l'intero percorso HTTP a sei span, impostare [il TTL a zero](../dev/sviluppo.md#scenario-redis) e inviare una richiesta come nel primo esperimento. Nei log dello stesso `message_id`, API e worker devono riportare lo stesso `trace_id` e `span_id` differenti.

Aprire [Jaeger](http://localhost:16686), selezionare il servizio `api` e cercare le trace recenti; in alternativa aprire `http://localhost:16686/trace/<trace_id>`, sostituendo l'ID. L'esportazione usa batch: attendere qualche secondo prima di concludere che manchi una trace.

La trace mostra il percorso dal server API al server upstream.

```text
POST /checks → lab.checks,check.requested send → lab.checks receive → process_check
                                                                    └─ GET → GET /lookup
```

Controllare che il producer sia figlio dello span HTTP, il consumer figlio remoto del producer e `process_check` figlio del consumer. Lo span client HTTP `GET` è figlio dell'handler e `GET /lookup` ne eredita il contesto remoto. Per verificare l'elaborazione, cercare `lab.upstream.result=ok` sullo span dell'handler e il log `message_acked` del messaggio. Ripristinare il TTL iniziale al termine della prova. Con la cache attiva, i figli di `process_check` dipendono dall'[esito Redis](#osservare-hit-miss-e-scadenza).

## Interrompere e ripristinare la propagazione

La propagazione è ora automatica: non c'è più una riga di inject applicativo da commentare. Disabilitare temporaneamente il propagatore nella **sola API** tramite `OTEL_PROPAGATORS=none`. Compose inoltra questa variabile soltanto all'API; worker e upstream continuano a propagare tra loro. Gli span AMQP vengono comunque creati.

Da PowerShell, conservando e ripristinando l'eventuale variabile precedente anche su errore:

```powershell
$labPreviousPropagators = $env:OTEL_PROPAGATORS
try {
    $env:OTEL_PROPAGATORS = 'none'
    docker compose up -d --no-deps --force-recreate api
    uv run --locked python -u scripts/verify_step2.py --expect-disconnected
} finally {
    if ($null -eq $labPreviousPropagators) {
        Remove-Item Env:OTEL_PROPAGATORS -ErrorAction SilentlyContinue
    } else {
        $env:OTEL_PROPAGATORS = $labPreviousPropagators
    }
    docker compose up -d --no-deps --force-recreate api
}
```

Da una shell POSIX, usando una variabile valida soltanto per il comando e un ripristino all'uscita dal sottoprocesso shell:

```sh
(
  trap 'docker compose up -d --no-deps --force-recreate api' EXIT
  OTEL_PROPAGATORS=none docker compose up -d --no-deps --force-recreate api
  uv run --locked python -u scripts/verify_step2.py --expect-disconnected
)
```

Lo script mostra due link: una trace contiene HTTP e producer, l'altra consumer, handler e i due span HTTP verso upstream. Gli ID applicativi restano correlabili; i trace ID sono diversi. Dopo il ripristino, eseguire `uv run --locked python -u scripts/verify_step2.py`: il percorso torna unito e vengono verificate anche backlog e indisponibilità del Collector. Partire da propagazione attiva nella configurazione iniziale; `restart` non rilegge l'ambiente.

## Misurare l'attesa con il worker fermo

Con coda vuota e nessun'altra richiesta, fermare il worker, pubblicare un codice annotando il `message_id`, attendere almeno cinque secondi e riavviarlo:

```sh
docker compose stop worker
```

Inviare la richiesta, attendere l'intervallo scelto, quindi eseguire:

```sh
docker compose start worker
```

Nella trace controllare `lab.sent_at`, `lab.received_at`, `lab.delivery_latency_ms` e gli eventi `message_received`, `processing_started`, `processing_finished`, `message_acked`. Il producer termina dopo il confirm; il consumer inizia alla consegna successiva e non viene retrodatato all'invio. L'intervallo fra invio e ricezione rende leggibile il backlog.

I default sono **prefetch 4 e concorrenza 2**. Con un solo messaggio `lab.worker_wait_ms` comprende soprattutto la validazione; con un batch può includere l'attesa dello slot. La latenza invio → ricezione comprende rete e attesa nel broker, con orologi confrontabili; non isola il solo tempo in coda. Non confonderla con la durata del consumer. Vedere [lettura dei tempi](messaggistica.md#leggere-i-tempi).

## Spegnere il Collector

Con i servizi pronti su uno [stack dedicato](../dev/sviluppo.md#avvio-di-uno-stack-dedicato), fermare soltanto il Collector.

```sh
docker compose stop otel-collector
```

Inviare un codice nuovo e cercare il suo `message_acked` in `docker compose logs worker` mentre il Collector è ancora fermo. Annotare il `trace_id` del log e cercarlo in Explore e Jaeger. Il `202` e l'ack mostrano che la pubblicazione e l'elaborazione sono riuscite durante il guasto.

```sh
docker compose start otel-collector
```

Attendere che il Collector sia pronto e inviare un secondo codice nuovo. Verificare la nuova trace in Jaeger e il nuovo ack in Explore. Cercare di nuovo anche il primo `TraceId`. Alcuni batch possono arrivare dopo il riavvio e altri possono andare persi. Confrontare i servizi presenti nei due risultati con i log su Docker. [Esiti della prova](../dev/stato.md#29-novembre-2026--esperimenti-didattici-del-passo-7)

## Fermare solo Jaeger

Sullo stack dedicato, lasciare Collector ed Elasticsearch attivi, impostare upstream a `200` e fermare Jaeger con `docker compose stop jaeger`. Inviare un codice nuovo e annotare il `trace_id` dell'ack in `docker compose logs worker`. Cercare `TraceId.keyword:"<trace_id>"` in Grafana Explore. I log restano consultabili mentre il link alla trace è irraggiungibile.

Riavviare Jaeger con `docker compose start jaeger`. Cercare nei log del Collector i tentativi di riesportazione verso Jaeger e riaprire lo stesso link. Se il Collector ha ancora il batch, la trace diventa consultabile e lo `SpanId` dell'ack permette di individuare il consumer. [Esito della prova](../dev/stato.md#29-novembre-2026--fermo-del-solo-jaeger)

## Distinguere lavoro e attesa HTTP

Con upstream nello scenario predefinito e [TTL a zero](../dev/sviluppo.md#scenario-redis), inviare una richiesta e seguire il suo `message_id` fino all'ack. Nella trace confrontare `process_check` con gli span HTTP `GET` e `GET /lookup`. Il server attende circa 500 ms tramite `asyncio.sleep`, lasciando l'event loop libero. L'attesa del client HTTP è già compresa nella durata dell'handler.

Il log `upstream_result` e l'attributo `lab.upstream.result=ok` mostrano il risultato dimostrativo. I tempi di consegna AMQP restano distinti da questa attesa, come spiegato nella [lettura dei tempi](messaggistica.md#leggere-i-tempi). Con più codici si osservano rami fratelli e span HTTP sovrapposti, entro i limiti del worker.

## Confrontare prefetch e concorrenza

Con coda vuota e timeout HTTP predefinito, eseguire:

```sh
uv run --locked python -u scripts/verify_step4.py
```

Il collaudo imposta upstream a successo dopo 500 ms, usa TTL a zero e accumula almeno un secondo di backlog con il worker fermo. Pubblica sei codici incluso un duplicato e confronta quattro configurazioni.

| Prefetch | Concorrenza | Osservazione attesa |
|---|---|---|
| 1 | 1 | Handler seriali; l'attesa resta soprattutto prima della ricezione |
| 4 | 1 | Handler seriali; fino a tre consegne attendono lo slot nel worker |
| 4 | 2 | Due handler sovrapposti; altre consegne possono attendere nel worker |
| 2 | 2 | Due handler sovrapposti, con uno slot per ogni consegna ammessa dal prefetch |

Ogni trace contiene 31 span: uno HTTP iniziale e cinque per ciascuna posizione. I producer sono fratelli; ogni consumer eredita il proprio producer remoto. Seguire i message ID, non soltanto il codice, perché i duplicati rappresentano lavori distinti. Le risposte HTTP confermate non promettono l'ordine di completamento.

Lo script mostra i link Jaeger, conta gli handler sovrapposti e riporta attesa locale e latenza di consegna. Verifica ogni ack e l'assenza di messaggi residui; nel `finally` ricrea worker e upstream con i valori iniziali della configurazione Compose, senza riscrivere `.env` o eliminare il volume. Le durate includono il riavvio del consumer: confrontare separatamente le due attese, senza ricavarne un tempo puro nel broker.

## Bloccare temporaneamente l'event loop

Usare [TTL a zero](../dev/sviluppo.md#scenario-redis) per osservare la chiamata HTTP in ogni ramo. Preservare ogni altra modifica locale e ripristinare le righe introdotte e il TTL iniziale al termine.

1. In `process_check`, dopo la docstring e prima della chiamata HTTP, aggiungere `await asyncio.sleep(1)`. Ricostruire soltanto il worker con `docker compose up --build -d --no-deps worker`.
2. Inviare `{"codes":["BLOCK-A","BLOCK-B","BLOCK-C","BLOCK-D"]}` e osservare gli span `process_check`: due lavori possono avanzare durante le attese.
3. Aggiungere temporaneamente `import time` e sostituire soltanto l'attesa introdotta con `time.sleep(1)`. Ricostruire il worker e ripetere lo stesso batch. Durante il blocco l'event loop del worker non può eseguire altri callback o elaborare le risposte HTTP già arrivate. Gli span di queste operazioni possono durare di più e i timeout possono scadere.
4. Rimuovere l'attesa aggiunta e l'import temporaneo, preservando il resto del codice. Ricostruire il worker e ripetere una richiesta: deve ricomparire il comportamento iniziale.

Lo span HTTP client aiuta a distinguere l'attesa simulata nel worker dall'attesa di upstream. Non introdurre questa modalità nella configurazione permanente del servizio.

## Forzare errore HTTP e timeout

Impostare [TTL a zero](../dev/sviluppo.md#scenario-redis) e `LAB_UPSTREAM_FAIL_FIRST_REQUESTS=0`. Configurare upstream prima con `503` e ritardo di 500 ms, poi con `200` e ritardo di 3500 ms. Ricreare upstream dopo ogni modifica, attendere il suo healthcheck e conservare gli identificativi delle richieste. Seguire la [procedura per lo scenario HTTP](../dev/sviluppo.md#scenario-http-di-upstream).

In entrambi i casi l'API risponde `202`, perché la pubblicazione riesce. Con il budget predefinito, seguire tre `process_check` sotto lo stesso consumer e due `retry_scheduled`. Con `503`, il log riporta `HTTPStatusError` e lo stato HTTP. Con il ritardo superiore al timeout compare `ReadTimeout`. Upstream può completare in seguito con `200`. Attendere l'export dei suoi span prima di confrontare le durate.

In Explore, partire da `processing_failed` e filtrare per il suo `TraceId`. Nel caso del timeout, confrontare `ReadTimeout` e `message_rejected` del worker con i `lookup_completed` a `200` di upstream. Usare i timestamp per vedere quali consultazioni sono finite dopo il rifiuto. [Esito della prova del timeout](../dev/stato.md#29-novembre-2026--timeout-http-con-log-centralizzati)

Nella console RabbitMQ aprire `lab.checks.worker.dlq` e ispezionare i messaggi con l'opzione di requeue, che li conserva in coda. Confrontare `message_id`, `correlation_id` e `x-death` con i log e la coda di origine. Ripristinare lo scenario HTTP e il TTL iniziali, poi ricreare upstream e worker.

Per riprodurre il passo 3 sul checkout attuale, eseguire `uv run --locked python -u scripts/verify_step3.py`. Lo script imposta un solo tentativo per consegna e TTL a zero, verifica successo, `503` e timeout e ripristina la configurazione iniziale di worker e upstream. [Prerequisiti del collaudo](../dev/sviluppo.md#collaudo-dei-servizi-in-container)

## Osservare recupero e riconsegna

Con il TTL a zero, impostare `LAB_UPSTREAM_STATUS_CODE=200` e `LAB_UPSTREAM_FAIL_FIRST_REQUESTS=1`, poi ricreare upstream e inviare un solo codice. La prima chiamata riceve `503`, il suo `process_check` termina in errore e il secondo tentativo porta all'ack nella stessa consegna. In Jaeger, i due tentativi sono figli dello stesso consumer.

Per ripetere la prova con la cache, impostare il TTL a 30 s e ricreare il worker. Ricreare anche upstream con lo stesso scenario per ripristinare il `503` iniziale. Inviare un codice nuovo. Entrambi i tentativi eseguono un `GET` Redis e una chiamata HTTP. Il secondo salva il risultato con `SET` dopo il successo. Dopo l'ack, inviare di nuovo lo stesso codice prima della scadenza per osservare un hit.

In Explore, cercare `TraceId.keyword:"<trace_id>"` per vedere il `lookup_completed` con `503`, `retry_scheduled`, il secondo `lookup_completed` con `200` e `message_acked`. I warning descrivono il primo tentativo. L'ack mostra l'esito della consegna. Confrontarlo con il [rifiuto dopo tre tentativi](#aprire-una-trace-da-un-log-in-grafana).

Per vedere una riconsegna, ricreare upstream nello scenario con il primo `503`. Impostare `LAB_WORKER_RETRY_DELAY_SECONDS=20`, `LAB_SHUTDOWN_TIMEOUT=0.25` e TTL a zero, poi ricreare il worker. Inviare un codice, attendere `retry_scheduled` e fermare subito il worker con `docker compose stop worker`. La consegna torna pronta in RabbitMQ. Al `docker compose start worker`, cercare lo stesso `message_id` con `redelivered=true`, un nuovo consumer nella stessa trace e `lab.attempt=1` sullo span che porta all'ack. Ripristinare le variabili iniziali e ricreare upstream e worker. [Configurazione locale](../dev/sviluppo.md#configurazione)

Il registro del 28 novembre 2026 raccoglie le misure di varianti di queste prove e degli esperimenti su DLQ, saturazione del prefetch e cache popolata tra due tentativi della stessa consegna. [Registro degli esperimenti del passo 6](../dev/stato.md#28-novembre-2026--esperimento-1-del-passo-6-successo-allultimo-tentativo)

## Osservare hit, miss e scadenza

Usare Redis attivo, TTL di 30 secondi e upstream nello scenario predefinito. Inviare un codice nuovo, per esempio `CACHE-DEMO-1`. Appena si vede il suo ack, inviare lo stesso codice per la seconda volta. Dopo la scadenza, inviarlo una terza volta. Per controllare la scadenza, leggere il TTL dal container Redis.

```sh
docker compose exec -T redis redis-cli PTTL lab:checks:v1:CACHE-DEMO-1
```

Un valore positivo indica i millisecondi residui. Quando il comando restituisce `-2`, la chiave è assente. Aprire in Jaeger le tre trace usando i rispettivi `message_id` per trovare i log di ack e i trace ID.

| Richiesta | `lab.cache.lookup` | Figli di `process_check` | Span totali |
|---|---|---|---:|
| Prima | `miss` | `GET` Redis, client HTTP, `SET` Redis | 8 |
| Prima della scadenza | `hit` | `GET` Redis | 5 |
| Dopo la scadenza | `miss` | `GET` Redis, client HTTP, `SET` Redis | 8 |

Confrontare le barre dei comandi Redis e quella del client HTTP, da cui discende `GET /lookup`. Un hit mantiene la scadenza fissata dal `SET`. Due occorrenze dello stesso codice inviate insieme possono trovare entrambe la chiave assente.

Il [collaudo del passo 5](../dev/sviluppo.md#collaudo-dei-servizi-in-container) automatizza la sequenza e ripete la prova con Redis fermo. La trace del fallback ha 7 span, con un `GET` Redis in errore, il percorso HTTP riuscito e l'ack correlato. Il log del guasto identifica lo span Redis. Dopo il riavvio di Redis, lo stesso worker torna a scrivere e riusare i risultati.

Le misure degli esperimenti del 25 novembre 2026, inclusi quelli su cache mista, voci invalide e riconsegna, provengono da uno stack dedicato al commit del passo 5. [Registro degli esperimenti Redis](../dev/stato.md#25-novembre-2026--scadenza-della-cache-sul-passo-5)

## Confrontare i log di Docker e Grafana

Con upstream a `200`, [inviare una richiesta](#seguire-una-richiesta) con un codice nuovo. In [Grafana Explore](http://localhost:3000/explore), scegliere `Log del laboratorio` e il tipo di query **Logs**. Ogni stack dedicato usa il proprio Elasticsearch. Aprire Grafana sulla porta dello stack che ha ricevuto la richiesta e scegliere un intervallo che includa l'invio. [Porte di uno stack dedicato](../dev/sviluppo.md#avvio-di-uno-stack-dedicato)

1. Cercare `message_id.keyword:"<message_id>"`. Confrontare `message_published` e `message_acked` con le righe di `docker compose logs api worker`. I campi `trace_id` e `span_id` di stdout corrispondono a `TraceId` e `SpanId` in Explore.
2. Cercare `TraceId.keyword:"<trace_id>"`. La ricerca comprende anche `lookup_completed` di upstream e gli eventi di cache correlati. Per confrontare tutte le righe, includere anche `upstream` nei log Docker e cercare per trace ID e codice.
3. Espandere un log e usare **Apri in Jaeger** sotto `TraceId` per aprire l'intera trace. Usare `SpanId` per individuare la barra. `message_received`, `message_processed` e `message_acked` del singolo messaggio possono indicare tutti la stessa barra del consumer. Gli **Events** sono annotazioni dello span. Il worker registra `message_acked` sia come annotazione sia come log.

Explore mostra gli eventi esportati tramite `log_event`. Docker mostra anche gli access log di Uvicorn e il log di HTTPX della chiamata a upstream. La riga di HTTPX può riportare gli ID di tracing su stdout. Per capire quali righe sono esportate, consultare il [percorso della telemetria](architettura.md#esportazione-e-consultazione-della-telemetria).

## Filtrare per richiesta, messaggio e trace

Con lo scenario di successo e Redis attivo, inviare `{"codes":["OBS-A","OBS-B","OBS-A"]}` usando codici assenti dalla cache. Annotare il `request_id` e i tre `message_id` restituiti con `202`. Eseguire ogni filtro separatamente in Explore.

| Filtro | Cosa cercare |
|---|---|
| `request_id.keyword:"<request_id>"` | Eventi di pubblicazione, ricezione, elaborazione e ack dei tre messaggi del batch. |
| `message_id.keyword:"<message_id>"` | Gli stessi passaggi per una sola posizione, anche se il codice compare più volte. |
| `TraceId.keyword:"<trace_id>"` | Eventi di tutta la trace, compresi i log di cache del worker e quelli di upstream che riportano il contesto di tracing. |

In Jaeger, seguire i tre rami che partono dallo span del `POST /checks`. Le due occorrenze di `OBS-A` hanno `message_id` distinti. Confrontare `lab.cache.lookup` nei due `process_check` per vedere se il secondo ha trovato il risultato già scritto in Redis. L'esito dipende dall'ordine di elaborazione. [Esiti della prova](../dev/stato.md#29-novembre-2026--esperimenti-didattici-del-passo-7)

## Aprire una trace da un log in Grafana

Usare la query stampata da `verify_step7.py` durante il [collaudo da checkout pulito](../dev/sviluppo.md#collaudo-da-checkout-pulito). Per avviare direttamente lo script, usare uno [stack dedicato](../dev/sviluppo.md#avvio-di-uno-stack-dedicato) ed eseguire `uv run --locked python -u scripts/verify_step7.py`. Lo script invia il codice `2026-01-02` con upstream impostato a `503` e cache disattivata, lascia il messaggio rifiutato in DLQ dopo tre tentativi e stampa la query e il link Jaeger. Durante il collaudo ricrea anche Elasticsearch e Jaeger conservando i volumi, poi ferma e riavvia il Collector.

Per generare il log manualmente, impostare lo [scenario HTTP](../dev/sviluppo.md#scenario-http-di-upstream) a `503`, disattivare la cache, mantenere tre tentativi e annotare il `message_id` della richiesta.

1. Aprire [Grafana Explore](http://localhost:3000/explore), selezionare `Log del laboratorio` e scegliere il tipo di query **Logs**. Usare la porta Grafana dello stack e un intervallo che includa il collaudo.
2. Eseguire la query stampata dallo script oppure usare `message_id.keyword:"<message_id>" AND Body.keyword:"processing_failed"` inserendo l'ID del messaggio appena annotato. Deve apparire una riga e il grafico **Logs volume** deve contare un evento al livello `warning`.
3. Espandere la riga `processing_failed`. Nella sezione **Links**, sotto `TraceId`, selezionare **Apri in Jaeger**. Verificare che l'URL riporti lo stesso ID. Nella timeline aprire `lab.checks receive` del worker e confrontare lo `SpanID` in fondo ai dettagli con lo `SpanId` del log. Sotto lo span compaiono tre `process_check`. Nella sezione **Events** dello span, usare **show more...** per trovare l'evento finale `message_rejected`.
4. Tornare in Explore e cercare `TraceId.keyword:"<trace_id>"`. Nella stessa trace si trovano la pubblicazione dell'API, i log del worker e i tre `lookup_completed` di upstream con `http_status_code=503`. Il log terminale usa livello `WARNING` e campo `outcome=failure`.

## Ritrovare log e trace dopo la ricreazione dei container

Conservare la query per `processing_failed` e l'URL della relativa trace. [Ricreare Elasticsearch e Jaeger con lo stesso volume](../dev/sviluppo.md#ricreare-elasticsearch-e-jaeger). Ripetere la query con l'intervallo originale e riaprire l'URL Jaeger. Confrontare il timestamp del log, `TraceId`, `SpanId` e le barre della trace prima e dopo. La prova riutilizza la richiesta già elaborata.

## Cercare codici con formati diversi

Avviare uno [stack dedicato](../dev/sviluppo.md#avvio-di-uno-stack-dedicato) con un nome di progetto mai usato, così Elasticsearch monta un volume nuovo. Con upstream a `200`, inviare `2026-01-02` come primo codice, prima di eseguire la prova breve o gli altri collaudi. Attendere l'ack e il log in Explore, poi inviare `ABC123`. Cercare entrambi i codici nella stessa query.

```text
code.keyword:"2026-01-02" OR code.keyword:"ABC123"
```

Entrambi i codici devono essere ricercabili. Con il mapping dinamico, il primo valore potrebbe essere interpretato come una data e il successivo codice alfanumerico potrebbe causare il rifiuto del log. Il template del laboratorio dichiara `code` come testo e fornisce `code.keyword` per la ricerca esatta. **Logs volume** usa `SeverityText`, definito come `keyword` nell'indice nuovo, per contare i log per livello. [Mapping e indici esistenti](../dev/sviluppo.md#avvio-dei-servizi)

## Confrontare le attese in Grafana

Usare uno [stack dedicato](../dev/sviluppo.md#avvio-di-uno-stack-dedicato) con un solo worker e upstream nello scenario predefinito (`200` dopo 500 ms). Partire dalla coda di lavoro vuota e usare codici distinti e nuovi a ogni invio, così ogni consegna consulta upstream. Tenere separata la [prova del passo 9 con i `503` simulati](../dev/sviluppo.md#collaudo-dei-servizi-in-container).

In Grafana, aprire **Dashboards** e cercare **Metriche del worker**. Annotare l'ora di invio. Ogni punto dei pannelli delle durate mostra media o p95 su una finestra mobile di un minuto. Dopo ogni prova attendere che le misure arrivino in Prometheus tramite l'export OTLP e lo scrape. Lasciare trascorrere almeno un minuto dall'ultimo incremento visibile degli ack prima della prova successiva, così ogni finestra include una sola prova. Per seguire una singola consegna, usare i log o la trace. [Definizioni delle metriche](architettura.md#metriche-del-worker) · [Risultati degli esperimenti](../dev/stato.md#2-dicembre-2026--esperimenti-sulle-metriche-del-worker)

### Variare il prefetch

1. Impostare `LAB_WORKER_PREFETCH=2` e `LAB_WORKER_CONCURRENCY=2`, poi ricreare il worker. Prima del batch attendere che Prometheus mostri le serie a zero di `lab_worker_deliveries_total` per la nuova istanza, identificata dalla label `exported_instance`. [Configurazione del worker](../dev/sviluppo.md#configurazione)
2. Inviare un batch da 20 codici. Dopo gli ack, osservare i pannelli **Latenza di consegna**, **Attesa iniziale nel worker** e **Durata della consegna nel worker**.
3. Ripetere con prefetch `4`, concorrenza `2` e codici nuovi. Confrontare le finestre intorno ai due batch usando gli orari annotati. Ripristinare gli override del worker al termine.

Con prefetch `2`, gran parte dell'attesa accumulata precede il callback. Con prefetch `4`, alcune consegne arrivano prima al worker e attendono uno slot, quindi aumenta l'attesa iniziale. La latenza di consegna include anche il trasporto.

### Aumentare il carico e distanziare gli invii

Tenere prefetch a `4` e concorrenza a `2`. Per confrontare il volume, inviare prima un batch, poi tre batch di fila e infine sei batch di fila, sempre da 20 codici e in finestre separate. Verificare che gli ack aumentino rispettivamente di 20, 60 e 120, con delta di retry e reject pari a zero. Confrontare i pannelli **Latenza di consegna** e **Attesa iniziale nel worker** con il numero di messaggi pronti per la consegna nella console RabbitMQ. Con il worker saturo, il carico aggiuntivo si accumula principalmente prima del callback.

Per isolare l'effetto del ritmo di invio, confrontare tre batch da 20 inviati di fila con tre batch da 20 inviati a sei secondi di distanza. Controllare se la coda si svuota prima di ciascun invio distanziato. Confrontare la latenza fino al callback e il tasso di ack nelle due finestre. Anche con lo stesso numero di ack, l'attesa nel broker può cambiare molto.

### Osservare la stima del p95

Con la coda vuota e upstream impostato a `200` con zero guasti iniziali, portare `LAB_UPSTREAM_DELAY_MS` a `550` e ricreare solo upstream. Inviare otto codici nuovi uno alla volta, aspettando l'ack prima di ogni nuovo invio. Ripetere a `650` ms in una finestra separata e ripristinare il ritardo iniziale. [Configurazione dello scenario HTTP](../dev/sviluppo.md#scenario-http-di-upstream)

Nel pannello **Durata della consegna nel worker**, confrontare media e p95. Prima e dopo ogni serie, leggere `lab_worker_settlement_duration_seconds_bucket` con `le="0.5"` e `le="0.75"` per il worker della prova. Questi contatori sono cumulativi. Un incremento di zero per il primo e di otto per il secondo indica che tutte le nuove durate ricadono nell'intervallo oltre 500 ms e fino a 750 ms. La media usa la somma delle durate. Quando tutti i campioni della finestra sono in quel bucket, l'interpolazione lineare del p95 restituisce `500 + 0,95 × (750 − 500) = 737,5 ms`.

## Prove disponibili e passi successivi

Per partire da un nuovo checkout, seguire il [collaudo da checkout pulito](../dev/sviluppo.md#collaudo-da-checkout-pulito). La prova breve verifica la trace, il log e le metriche prodotti da un singolo ack. I collaudi dei container coprono anche persistenza, riconnessione, shutdown, concorrenza, cache e guasti. [Comandi e prerequisiti](../dev/sviluppo.md#collaudo-dei-servizi-in-container)

Dopo i collaudi, usare la query del passo 7 per [aprire la trace da Grafana](#aprire-una-trace-da-un-log-in-grafana) e ripetere le varianti manuali. Eseguire la [prova del mapping](#cercare-codici-con-formati-diversi) su un progetto separato con un volume Elasticsearch nuovo. Per [bloccare l'event loop](#bloccare-temporaneamente-levent-loop), usare il checkout dedicato e ripristinare codice e TTL prima di passare agli altri esperimenti.
