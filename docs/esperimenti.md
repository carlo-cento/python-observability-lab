# Esperimenti sul sistema attuale

[Indice della guida](README.md) · [Architettura](architettura.md) · [Messaggistica](messaggistica.md) · [Glossario](glossario.md)

Queste prove aiutano a osservare il comportamento del passo 1. Eseguire i comandi dalla radice del repository, dopo l'[avvio dei servizi](../dev/sviluppo.md#avvio-dei-servizi). Usare un laboratorio senza altre richieste in corso; per le prove di persistenza partire dalla coda vuota.

La console RabbitMQ è disponibile con i valori predefiniti su [localhost:15672](http://localhost:15672), con credenziali locali `lab` / `lab`. Osservare la coda `lab.checks.worker` senza usare la funzione di consumo della console.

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

## Prove disponibili e passi successivi

I test di integrazione coprono anche mancato instradamento, body invalido e riconsegna di un messaggio senza ack. Lo script sui container rende ripetibili le prove complete di flusso, persistenza, riconnessione e shutdown: comandi e condizioni d'uso sono in [sviluppo locale](../dev/sviluppo.md#test-e-collaudo).

Gli esperimenti sulle trace saranno aggiunti quando sarà implementato il passo 2. Le prove successive su concorrenza, cache, retry e log correlati restano nel [piano](../dev/progetto.md).
