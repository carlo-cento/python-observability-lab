# Esperimenti sul sistema attuale

[Indice della guida](README.md) · [Architettura](architettura.md) · [Messaggistica](messaggistica.md) · [Glossario](glossario.md)

Queste prove aiutano a osservare il comportamento dei passi 1 e 2. Eseguire i comandi dalla radice del repository, dopo l'[avvio dei servizi](../dev/sviluppo.md#avvio-dei-servizi). Usare un laboratorio senza altre richieste in corso; per le prove di persistenza partire dalla coda vuota.

La console RabbitMQ è disponibile con i valori predefiniti su [localhost:15672](http://localhost:15672), con credenziali locali `lab` / `lab`. Gli indirizzi e le credenziali negli esempi di questa pagina usano i default: se sono stati modificati, adeguarli secondo la [configurazione](../dev/sviluppo.md#configurazione). Osservare la coda `lab.checks.worker` senza usare la funzione di consumo della console.

## Seguire una richiesta

Inviare `POST /checks` dall'[interfaccia dell'API](http://localhost:8000/docs), con `{"code":"ABC123"}`. Annotare `request_id` e `message_id` restituiti con `202`.

In alternativa, da PowerShell:

```powershell
$response = Invoke-WebRequest -UseBasicParsing -TimeoutSec 10 -Method Post -Uri http://localhost:8000/checks -ContentType 'application/json' -Body '{"code":"ABC123"}'
$response.StatusCode
$accepted = $response.Content | ConvertFrom-Json
$accepted
docker compose logs --no-color api worker | Select-String -SimpleMatch $accepted.message_id
```

Da una shell POSIX:

```sh
curl -i --max-time 10 http://localhost:8000/checks \
  -H 'Content-Type: application/json' \
  -d '{"code":"ABC123"}'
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

Inviare una richiesta dall'interfaccia dell'API. Con i timeout predefiniti, l'API deve rispondere `503` entro il limite operativo. Un esito incerto non prova che il broker non abbia ricevuto il messaggio: conservare gli identificativi e verificare i log prima di ripetere una richiesta.

Ripristinare RabbitMQ senza riavviare API e worker:

```sh
docker compose start rabbitmq
```

Attendere che il broker sia pronto e che i client recuperino la connessione, poi inviare una nuova richiesta e seguirla fino all'ack. Questa prova riguarda il recupero dei processi già attivi; il [collaudo automatico](../dev/sviluppo.md#test-e-collaudo) verifica anche che la loro identità e il loro istante di avvio rimangano invariati.

## Leggere la trace unica

Inviare una richiesta come nel primo esperimento. Nei log dello stesso `message_id` trovare `trace_id`: API e worker devono riportare lo stesso valore, con `span_id` differenti.

Aprire [Jaeger](http://localhost:16686), selezionare il servizio `api` e cercare le trace recenti; in alternativa aprire `http://localhost:16686/trace/<trace_id>`, sostituendo l'ID. L'esportazione usa batch: attendere qualche secondo prima di concludere che manchi una trace.

La trace contiene quattro operazioni:

```text
POST /checks → publish lab.checks → consume lab.checks.worker → process_check
```

Controllare che il producer sia figlio dello span HTTP, il consumer figlio remoto del producer e `process_check` figlio del consumer. I primi due appartengono ad `api`, gli ultimi due a `worker`. L'assenza di errori e il `202` riguardano la pubblicazione; il log `message_acked` documenta separatamente la conferma del consumo.

## Interrompere e ripristinare la propagazione

Questo esercizio modifica temporaneamente **una sola riga** del codice; preservare ogni altra modifica locale e ripristinare la riga al termine, anche se una verifica fallisce.

1. In [messaging.py](../src/observability_lab/messaging.py), dentro `Broker.publish`, commentare soltanto `TraceContextTextMapPropagator().inject(message.headers)`.
2. Ricostruire l'API e verificare il controllo negativo:

   ```sh
   docker compose up --build -d --no-deps api
   uv run --locked python -u scripts/verify_step2.py --expect-disconnected
   ```

   Lo script attende l'API pronta, pubblica un nuovo messaggio e mostra due link: una trace contiene HTTP e producer, l'altra consumer e handler. `request_id` e `message_id` restano correlabili; i `trace_id` sono diversi.
3. Ripristinare la riga di inject e ricostruire nuovamente l'API:

   ```sh
   docker compose up --build -d --no-deps api
   uv run --locked python -u scripts/verify_step2.py
   ```

   Il percorso deve tornare unito. Questa seconda modalità esegue anche backlog e guasto del Collector, interrompendo temporaneamente i servizi come descritto nel [collaudo](../dev/sviluppo.md#collaudo-dei-servizi-in-container).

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

Il laboratorio usa **prefetch uno**, senza un ulteriore limite di concorrenza: l'intervallo ricezione → handler, `lab.worker_wait_ms`, comprende soprattutto la validazione. La latenza invio → ricezione comprende rete e attesa nel broker, con orologi confrontabili; non isola il solo tempo in coda. Non confondere questa stima con la durata dello span di consumo. Vedere [lettura dei tempi](messaggistica.md#leggere-i-tempi).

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

## Prove disponibili e passi successivi

I test di integrazione coprono anche mancato instradamento, body invalido e riconsegna di un messaggio senza ack. Lo script sui container rende ripetibili le prove complete di flusso, persistenza, riconnessione e shutdown: comandi e condizioni d'uso sono in [sviluppo locale](../dev/sviluppo.md#test-e-collaudo).

Il [collaudo del passo 2](../scripts/verify_step2.py) rende ripetibili trace unica, lettura del backlog e guasto del Collector. Le prove successive su dipendenza HTTP, concorrenza, cache, retry e raccolta centralizzata dei log restano nel [piano](../dev/progetto.md).
