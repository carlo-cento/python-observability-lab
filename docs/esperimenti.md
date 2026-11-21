# Esperimenti sul sistema attuale

[Indice della guida](README.md) · [Architettura](architettura.md) · [Messaggistica](messaggistica.md) · [Glossario](glossario.md)

Queste prove aiutano a osservare il comportamento dei passi 1–4. Eseguire i comandi dalla radice del repository, dopo l'[avvio dei servizi](../dev/sviluppo.md#avvio-dei-servizi). Usare un laboratorio senza altre richieste in corso; per le prove di persistenza partire dalla coda vuota. Salvo gli esperimenti HTTP dedicati, mantenere upstream nello scenario di successo predefinito.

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

Inviare una richiesta come nel primo esperimento. Nei log dello stesso `message_id` trovare `trace_id`: API e worker devono riportare lo stesso valore, con `span_id` differenti.

Aprire [Jaeger](http://localhost:16686), selezionare il servizio `api` e cercare le trace recenti; in alternativa aprire `http://localhost:16686/trace/<trace_id>`, sostituendo l'ID. L'esportazione usa batch: attendere qualche secondo prima di concludere che manchi una trace.

La trace contiene sei operazioni:

```text
POST /checks → lab.checks,check.requested send → lab.checks receive → process_check
                                                                    └─ GET → GET /lookup
```

Controllare che il producer sia figlio dello span HTTP, il consumer figlio remoto del producer e `process_check` figlio del consumer. Lo span client `GET` è figlio dell'handler e `GET /lookup` ne eredita il contesto remoto. I servizi sono `api` per i primi due span, `worker` per i tre successivi e `upstream` per l'ultimo. Il `202` conferma la pubblicazione. Per verificare l'elaborazione, cercare `lab.upstream.result=ok` sullo span dell'handler e il log `message_acked` per lo stesso messaggio.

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

Con servizi pronti, fermare soltanto la raccolta:

```sh
docker compose stop otel-collector
```

Inviare una richiesta e seguirla fino a `message_acked`: deve continuare a funzionare. Nei log possono comparire errori di esportazione; i buffer sono limitati e la conservazione delle trace non è garantita durante il guasto. Ripristinare il Collector e generare una nuova richiesta:

```sh
docker compose start otel-collector
```

La nuova trace deve comparire in Jaeger. La sua persistenza rimane in memoria: riavviare Jaeger elimina le trace precedenti.

## Distinguere lavoro e attesa HTTP

Con upstream nello scenario predefinito, inviare una richiesta e seguire il suo `message_id` fino all'ack. Nella trace confrontare lo span `process_check` con gli span `GET` e `GET /lookup`: il server attende circa 500 ms tramite `asyncio.sleep`, senza bloccare l'event loop. Quella durata fa parte dell'elaborazione del worker e rappresenta attesa di rete per il chiamante. Non va sommata alla durata dell'handler, che già la comprende.

Il log `upstream_result` e l'attributo `lab.upstream.result=ok` mostrano il risultato dimostrativo. I tempi di consegna AMQP restano distinti da questa attesa, come spiegato nella [lettura dei tempi](messaggistica.md#leggere-i-tempi). Con più codici si osservano rami fratelli e span HTTP sovrapposti, entro i limiti del worker.

## Confrontare prefetch e concorrenza

Con coda vuota e timeout HTTP predefinito, eseguire:

```sh
uv run --locked python -u scripts/verify_step4.py
```

Il collaudo imposta upstream a successo dopo 500 ms, ferma il worker, pubblica sei codici incluso un duplicato e accumula almeno un secondo di backlog. Confronta quattro configurazioni:

| Prefetch | Concorrenza | Osservazione attesa |
|---|---|---|
| 1 | 1 | Handler seriali; l'attesa resta soprattutto prima della ricezione |
| 4 | 1 | Handler seriali; fino a tre consegne attendono lo slot nel worker |
| 4 | 2 | Due handler sovrapposti; altre consegne possono attendere nel worker |
| 2 | 2 | Due handler sovrapposti, con uno slot per ogni consegna ammessa dal prefetch |

Ogni trace contiene 31 span: uno HTTP iniziale e cinque per ciascuna posizione. I producer sono fratelli; ogni consumer eredita il proprio producer remoto. Seguire i message ID, non soltanto il codice, perché i duplicati rappresentano lavori distinti. Le risposte HTTP confermate non promettono l'ordine di completamento.

Lo script mostra i link Jaeger, conta gli handler sovrapposti e riporta attesa locale e latenza di consegna. Verifica ogni ack e l'assenza di messaggi residui; nel `finally` ricrea worker e upstream con i valori iniziali della configurazione Compose, senza riscrivere `.env` o eliminare il volume. Le durate includono il riavvio del consumer: confrontare separatamente le due attese, senza ricavarne un tempo puro nel broker.

## Bloccare temporaneamente l'event loop

Questa prova modifica soltanto il worker. Preservare ogni altra modifica locale e ripristinare esattamente le righe introdotte al termine.

1. In `process_check`, dopo la docstring e prima della chiamata HTTP, aggiungere `await asyncio.sleep(1)`. Ricostruire soltanto il worker con `docker compose up --build -d --no-deps worker`.
2. Inviare `{"codes":["BLOCK-A","BLOCK-B","BLOCK-C","BLOCK-D"]}` e osservare gli span `process_check`: due lavori possono avanzare durante le attese.
3. Aggiungere temporaneamente `import time` e sostituire soltanto l'attesa introdotta con `time.sleep(1)`. Ricostruire il worker e ripetere lo stesso batch. Durante il blocco l'event loop del worker non può eseguire altri callback o elaborare le risposte HTTP già arrivate. Gli span di queste operazioni possono durare di più e i timeout possono scadere.
4. Rimuovere l'attesa aggiunta e l'import temporaneo, preservando il resto del codice. Ricostruire il worker e ripetere una richiesta: deve ricomparire il comportamento iniziale.

Lo span HTTP client aiuta a distinguere l'attesa simulata nel worker dall'attesa di upstream. Non introdurre questa modalità nella configurazione permanente del servizio.

## Forzare errore HTTP e timeout

Usare la procedura di [configurazione dello scenario](../dev/sviluppo.md#scenario-http-di-upstream): prima `503` con ritardo 500 ms, poi `200` con ritardo 3500 ms. Ricreare solo upstream dopo ogni modifica e attendere il suo healthcheck. Inviare una nuova richiesta all'API per ciascun caso e conservare gli identificativi.

In entrambi i casi l'API risponde `202`, perché la pubblicazione riesce. Nel worker cercare `processing_failed` e `message_rejected` dello stesso messaggio, senza `message_acked` o ulteriori tentativi. Con `503`, il log riporta `HTTPStatusError` e lo stato HTTP; gli span client, server, handler e consumer mostrano errore. Con il ritardo superiore al timeout, compare `ReadTimeout` e falliscono gli span client, handler e consumer. Upstream può completare in seguito con `200`: attendere l'export del suo span prima di confrontare le durate.

Il reject usa `requeue=False`: in assenza di DLQ quel messaggio è scartato. Ripristinare lo scenario iniziale, ricreare upstream e inviare un nuovo codice; devono ricomparire risultato valido e ack. Il timeout del client non è un retry né una garanzia che il server abbia interrotto il lavoro.

## Prove disponibili e passi successivi

I test di integrazione coprono anche mancato instradamento, body invalido e riconsegna di un messaggio senza ack. Lo script sui container rende ripetibili le prove complete di flusso, persistenza, riconnessione e shutdown: comandi e condizioni d'uso sono in [sviluppo locale](../dev/sviluppo.md#test-e-collaudo).

Il [collaudo del passo 2](../scripts/verify_step2.py) verifica trace unica, backlog e guasto del Collector. Il [passo 3](../scripts/verify_step3.py) automatizza successo, errore HTTP, timeout e recupero; il [passo 4](../scripts/verify_step4.py) batch, concorrenza e attese. Cache, retry e raccolta centralizzata dei log restano nel [piano](../dev/progetto.md).
