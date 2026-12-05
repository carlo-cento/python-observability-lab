# Dalla richiesta al consumo

[Indice della guida](README.md) · [Architettura](architettura.md) · [Esperimenti](esperimenti.md) · [Glossario](glossario.md)

## Contratto HTTP

L'endpoint applicativo è `POST /checks`, con un body come questo:

```json
{"codes":["ABC123","XYZ789","ABC123"]}
```

`ChecksRequested` richiede da **1 a 20 codici**. Ogni codice deve essere una stringa non vuota dopo il trim degli spazi esterni; non viene convertito in maiuscolo. Lista mancante, vuota o troppo lunga, elementi invalidi, il vecchio body `{"code":"ABC123"}` e campi aggiuntivi producono `422`, prima di qualsiasi pubblicazione. L'intero batch viene validato insieme e il campo `detail` della risposta contiene gli errori rilevati.

Una richiesta valida genera un `request_id` condiviso e un `message_id` per ogni posizione, prima di iniziare i publish. Ordine e duplicati sono preservati: i due `ABC123` dell'esempio generano lavori distinti. Un solo codice si invia come `{"codes":["ABC123"]}`.

Le risposte di pubblicazione `202` e `503` contengono `request_id` e una lista `items` che segue l'ordine dell'input. Ogni elemento espone `code`, `message_id` e `status`. Il campo `reason` compare in caso di fallimento o esito incerto. La risposta `202` ha questa forma.

```json
{
  "request_id": "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa",
  "items": [
    {"code":"ABC123","message_id":"bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb","status":"published"}
  ]
}
```

Gli esiti sono quelli della **pubblicazione**, non dell'elaborazione. L'API pubblica sequenzialmente all'interno di ciascuna richiesta; richieste diverse possono intercalarsi e il worker può completare i lavori in un altro ordine.

## Topologia e contenuto AMQP

Con i valori predefiniti:

```mermaid
flowchart TB
    exchange["Exchange topic durable<br/>lab.checks"]
    queue["Coda classic durable<br/>lab.checks.worker"]
    exchange -->|"Binding esplicito<br/>routing key: check.requested"| queue
    queue -->|"reject terminale<br/>exchange predefinito"| dlq["Coda classic durable<br/>lab.checks.worker.dlq"]
```

Il binding instrada le pubblicazioni dall'exchange alla coda di lavoro. API e worker dichiarano entrambi quella topologia, così l'API può pubblicare con il worker fermo. Prima dell'avvio, `rabbitmq-init` prepara le code e verifica che la policy attiva sulla coda di lavoro instradi verso la DLQ. Una policy concorrente con un instradamento incompatibile interrompe l'inizializzazione. [Avvio e risoluzione dei conflitti](../dev/sviluppo.md#avvio-dei-servizi)

| Parte del messaggio | Contenuto |
|---|---|
| Body JSON UTF-8 | Solo il codice validato, per esempio `{"code":"ABC123"}` |
| `message_id` | Identificativo della pubblicazione |
| `correlation_id` | Il `request_id` HTTP |
| Header `sent_at` | Istante UTC registrato alla costruzione del messaggio, prima del publish |
| Header `traceparent` / eventuale `tracestate` | Contesto W3C dello span di pubblicazione, aggiunto senza sostituire gli altri header |
| `delivery_mode` | Persistente |
| `type` | `check.requested` |

Il body del singolo messaggio resta `CheckRequested`, con un solo `code`: il batch esiste al confine HTTP. Il contratto applicativo e i metadati di trasporto rimangono separati. L'instrumentazione ufficiale di `aio-pika` scrive `traceparent` mentre è corrente il producer ed estrae il suo contesto nel consumer. Gli altri header, incluso `sent_at`, sono preservati.

## Che cosa garantisce il 202

Il publisher usa `publisher_confirms=True`, `mandatory=True` e `on_return_raises=True`. L'API risponde `202` soltanto dopo un confirm positivo e in assenza di ritorno per **tutti** gli elementi del batch; ogni `item` ha allora `status=published`.

Il **publisher confirm** è il riscontro del broker alla pubblicazione. Il **consumer ack** è il riscontro inviato dal worker dopo l'elaborazione. Sono momenti distinti: un `202` permette di considerare accettata e instradata la pubblicazione, mentre l'elaborazione può essere ancora in attesa.

Le dichiarazioni `durable` conservano exchange e coda al riavvio del broker. RabbitMQ recupera da disco i messaggi persistenti rimasti nella coda durable. Per un messaggio persistente instradato a una coda durable, il confirm positivo attesta che RabbitMQ lo ha scritto su disco. [Publisher confirms in RabbitMQ](https://blog.rabbitmq.com/docs/4.3/confirms#when-will-published-messages-be-confirmed-by-the-broker)

Il volume nominato mantiene i dati quando il container viene ricreato. L'impostazione `hostname: rabbitmq` in Compose conserva l'identità del nodo RabbitMQ. Riavvio del broker e ricreazione del container sono due prove separate.

## Pubblicazione fallita o incerta

Al primo problema l'API si ferma e risponde `503` con `detail`, `request_id` e tutti gli `items`. Le pubblicazioni precedenti non vengono annullate.

| `status` | Significato |
|---|---|
| `published` | Confirm positivo e instradamento accertato |
| `failed` | Fallimento certo, incluso un errore prima di chiamare publish |
| `unknown` | Publish tentato, ma accettazione e instradamento non accertabili |
| `not_attempted` | Posizione successiva al primo problema, senza tentativo di pubblicazione |

Gli ID degli elementi non tentati sono già assegnati ma non identificano messaggi inviati. L'elemento fallito o incerto include una delle cause seguenti:

| `reason` | Significato |
|---|---|
| `unroutable` | Messaggio restituito per mancato instradamento |
| `negative_confirmation` | Conferma negativa del broker |
| `confirmation_timeout` | Esito non ottenuto entro il limite, anche durante l'attesa del recupero del canale |
| `connection_lost` | Errore di trasporto o connessione |
| `missing_confirmation` | Risultato diverso dal confirm positivo atteso |

Ritorni e conferme negative producono `failed`. Timeout o perdita della connessione prima di chiamare publish sono anch'essi `failed`; dopo l'avvio della chiamata producono `unknown`. Una conferma mancante è `unknown`.

Il budget operativo vale per ogni pubblicazione e comprende l'attesa del canale; non c'è una scadenza totale aggiuntiva del batch. Non ci sono transazioni, rollback o retry automatici. Dopo un timeout il broker potrebbe aver già ricevuto il messaggio; anche il timeout del client HTTP non garantisce che l'API abbia smesso di lavorare. Una cancellazione effettiva viene propagata e impedisce ulteriori publish.

Ripetere la richiesta genera nuovi identificativi e può duplicare sia i lavori confermati sia quelli incerti. Cercare gli ID nei log aiuta a ricostruire l'esito; non costituisce idempotenza.

## Elaborazione e ack manuale

Il worker usa `no_ack=False` e due limiti distinti: **prefetch 4** limita le consegne senza settlement; **concorrenza 2**, tramite un semaforo, limita validazione e handler attivi. I limiti sono configurabili e indipendenti: con prefetch 1 e concorrenza 3 si può elaborare al massimo un messaggio alla volta. Prefetch zero non è ammesso.

Il callback segue questa sequenza:

1. L'instrumentazione apre il consumer con il contesto estratto. Il callback registra subito la ricezione ed emette `message_received`, con identificativi e flag `redelivered`.
2. Attende uno slot e valida il body una volta per consegna. Con un body valido, ogni tentativo esegue `process_check` dentro il proprio span interno e consulta di nuovo la cache se è attiva. Il worker rilascia lo slot prima dell'attesa di retry o del settlement.
3. In caso di successo registra `message_processed`, invia l'ack e registra `message_acked`.
4. Per un fallimento terminale registra `processing_failed`, invia `reject(requeue=False)` e registra `message_rejected`. RabbitMQ applica la policy DLQ al reject.

`upstream_result` registra il risultato HTTP e `cache_lookup` con esito `hit` quello riusato. Gli eventi del callback riportano anche `request_id` e `message_id`. `message_acked` indica che l'invio dell'ack è riuscito; se ack o reject falliscono durante il trasporto, il worker registra `settlement_uncertain` e non riusa il delivery tag su un nuovo canale.

Lo span consumer rimane aperto fino al settlement. Gli errori di ogni handler compaiono sullo span del tentativo. Sul consumer compaiono gli errori terminali, i guasti di settlement e le cancellazioni. Una cancellazione durante lo slot, il lavoro o l'attesa di retry lascia la consegna senza settlement e marca anche l'eventuale span di tentativo ancora aperto. Il contesto precedente viene ripristinato all'uscita.

Allo stop non vengono accettati nuovi callback; quelli già ricevuti, inclusi quelli in attesa dello slot, vengono drenati entro il timeout. Le attività residue vengono cancellate, liberando gli slot. La chiusura della connessione permette la riconsegna dei messaggi rimasti senza settlement.

Producer e consumer identificano RabbitMQ con l'attributo standard `messaging.system=rabbitmq`, utilizzabile per filtrare gli span AMQP.

## Cache Redis per codice

Il worker usa la chiave `lab:checks:v1:<codice-normalizzato>` codificata in UTF-8. Legge il valore come byte e valida il JSON di `CheckResult`, che deve contenere lo stesso codice. Un hit evita il passaggio HTTP. Se la voce manca o è invalida, il worker consulta upstream e salva l'eventuale risposta valida con un singolo `SET` con scadenza. Il TTL predefinito è di 30 secondi dalla scrittura. Due consegne concorrenti per lo stesso codice possono osservare entrambe un miss e avviare entrambe la consultazione.

Una risposta `WRONGTYPE` segnala una voce di tipo incompatibile e consente di sostituirla dopo un risultato HTTP valido. Gli altri errori o timeout del `GET` portano a upstream e saltano la scrittura per quel tentativo. Un errore del `SET` lascia riuscita l'elaborazione se upstream aveva risposto con un risultato valido. I due comandi hanno un timeout individuale e vengono eseguiti al massimo una volta per tentativo di elaborazione.

In Jaeger, `process_check` riporta `lab.cache.lookup` con uno fra `hit`, `miss`, `invalid`, `error` e `disabled`. Quando il worker tenta la scrittura compare anche `lab.cache.store` con `stored` o `error`. Un comando fallito marca il proprio span e il log `cache_lookup` o `cache_store` ne riporta lo `span_id`. Un JSON invalido viene segnalato sull'handler dopo una lettura Redis riuscita. Vedi gli [esperimenti sulla cache](esperimenti.md#osservare-hit-miss-e-scadenza).

## Consultazione HTTP e risultato

Upstream espone `GET /lookup?code=ABC123`. Il codice segue gli stessi vincoli di `CheckRequested`, inclusi normalizzazione degli spazi e rifiuto dei campi aggiuntivi. Viaggia come parametro query: slash, spazi interni e caratteri speciali non diventano segmenti del percorso.

Una risposta riuscita è `200` con `{"code":"ABC123","result":"ok"}`. `CheckResult` richiede il codice e il risultato letterale `ok`, senza campi aggiuntivi. Il worker controlla lo stato HTTP, valida il JSON e verifica che il codice corrisponda a quello richiesto, prima di consentire l'ack.

Un'attesa asincrona precede la risposta `200` o `503`. Nello scenario di successo si può far rispondere `503` alle prime richieste valide di ogni processo. `/health` risponde subito con `{"status":"ok"}` e lascia intatto quel contatore. Configurazione e comandi sono in [sviluppo locale](../dev/sviluppo.md#scenario-http-di-upstream).

Il worker condivide un client con timeout espliciti per connessione, lettura, scrittura e acquisizione dal pool. Il client effettua una sola consultazione per tentativo applicativo, con redirect disattivati. Il callback AMQP applica la politica di retry.

Un timeout di lettura significa che il client ha smesso di attendere. Upstream può completare dopo quel momento e registrare `200`. Gli span client e handler mostrano il fallimento osservato dal worker. Il consumer registra l'esito finale della consegna, che può riuscire con un tentativo successivo.

## Leggere i tempi

Il consumer riporta `lab.sent_at`, `lab.received_at` e `lab.delivery_latency_ms`. Gli eventi `message_received`, `processing_started` e `processing_finished` separano ricezione, attesa ed elaborazione. `lab.worker_wait_ms` misura con un orologio monotono il tempo dalla ricezione all'inizio del primo handler, includendo attesa dello slot e validazione. `retry_scheduled` indica l'attesa minima prima di richiedere un nuovo slot. Gli istanti degli eventi restano UTC.

Con prefetch maggiore della concorrenza una parte dell'attesa passa dal broker al worker. Con prefetch basso rimane soprattutto prima della ricezione. La durata dell'handler include le attese delle dipendenze. Le barre degli span Redis e HTTP mostrano la quota spesa nelle rispettive operazioni.

Invio → ricezione copre anche il tempo che precede l'esecuzione del callback del consumer, oltre al passaggio nel broker e sulla rete. Se l'event loop è occupato, un messaggio già arrivato al processo può comparire più tardi nella trace. Il confronto richiede orologi allineati; una latenza negativa viene mantenuta per rendere visibile un possibile disallineamento. `sent_at` assente, non testuale, invalido o senza fuso orario fa omettere la stima, senza impedire elaborazione e ack.

## Riconsegna ed errori

Il worker riprova HTTP `502`, `503` e `504`, i timeout di HTTPX, gli errori di rete e gli errori di protocollo provenienti dal server. Gli altri status di errore, i risultati invalidi e gli errori inattesi terminano la consegna appena si presentano. Un body malformato viene rifiutato prima di eseguire `process_check`, con `lab.attempts=0` sul consumer. Il limite predefinito è **tre tentativi per consegna**, con attese di **250 ms** e **500 ms**. La consegna occupa prefetch durante l'attesa e cede lo slot di concorrenza. `lab.attempt` numera gli span `process_check` e `lab.attempts` conta i tentativi sul consumer. I log `retry_scheduled` includono l'attesa e il tipo di errore, oltre allo stato HTTP quando disponibile.

Se il canale originale risulta chiuso prima del prossimo tentativo, il worker registra `retry_interrupted` nel log e nello span consumer. Il motivo è `channel_closed` e il numero riportato corrisponde all'ultimo tentativo eseguito. Il callback termina lasciando la consegna senza settlement. Se aio-pika cancella il callback prima del controllo, lo span riporta `processing_cancelled`.

Se il processo o la connessione si interrompono prima del settlement, RabbitMQ può riconsegnare lo stesso messaggio. La nuova consegna ha `redelivered=true` e riparte dal tentativo 1. Con la propagazione W3C attiva e un `traceparent` valido, il nuovo span consumer è figlio del producer originale. Se il contesto è assente o invalido, il worker avvia una nuova trace. Ripetute interruzioni possono quindi far eseguire il lavoro più volte. Il budget vive nel callback della singola consegna.

Un reject terminale viene instradato alla DLQ `lab.checks.worker.dlq`. Il broker conserva body e identificativi e scrive `x-death` con la coda di origine e il motivo `rejected`. Il campo `count` della voce indica quante volte il messaggio ha subito il dead-lettering da quella coda per quel motivo. Il log `message_rejected` attesta l'invio del reject. Per verificare l'arrivo, ispezionare la DLQ. Il dead-lettering delle code classiche avviene senza publisher confirm interno, quindi la disponibilità della coda di destinazione è necessaria perché il broker possa conservarvi il messaggio. [Dead-letter exchange in RabbitMQ](https://blog.rabbitmq.com/docs/4.3/dlx)

## Leggere i log

Gli eventi applicativi sono JSON su stdout, con timestamp UTC, servizio, livello, evento ed esito. Richiesta, messaggio, codice e `redelivered` sono inclusi quando disponibili. `request_id` e `message_id` identificano richiesta e messaggio. `trace_id` e `span_id` identificano trace e operazione corrente. Gli ID del tracing sono esadecimali, rispettivamente di 32 e 16 caratteri, e compaiono quando è attivo un contesto valido.

In Compose gli stessi eventi passano anche a Elasticsearch tramite OTLP e Collector. Nell'indice `lab-application-logs` il nome dell'evento è `Body`, il livello è `SeverityText`, il servizio è `Resource.service.name` e gli ID di tracing sono `TraceId` e `SpanId`. Gli eventi riusciti hanno livello `INFO` e i fallimenti `WARNING`. Gli attributi applicativi, come `http_status_code`, mantengono il valore e il tipo nel documento. Per seguire upstream, cercare lo stesso `TraceId` del worker. [Ricerca in Grafana](esperimenti.md#aprire-una-trace-da-un-log-in-grafana)

I log dei processi possono essere intercalati: il consumo può essere già iniziato quando l'API registra `message_published`. Per una prova guidata, seguire il [primo esperimento](esperimenti.md#seguire-una-richiesta).
