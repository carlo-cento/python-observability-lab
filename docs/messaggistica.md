# Dalla richiesta al consumo

[Indice della guida](README.md) · [Architettura](architettura.md) · [Esperimenti](esperimenti.md) · [Glossario](glossario.md)

## Contratto HTTP

L'endpoint applicativo è `POST /checks`, con un body come questo:

```json
{"codes":["ABC123","XYZ789","ABC123"]}
```

`ChecksRequested` richiede da **1 a 20 codici**. Ogni codice deve essere una stringa non vuota dopo il trim degli spazi esterni; non viene convertito in maiuscolo. Lista mancante, vuota o troppo lunga, elementi invalidi, il vecchio body `{"code":"ABC123"}` e campi aggiuntivi producono `422`, prima di qualsiasi pubblicazione. L'intero batch viene validato insieme.

Una richiesta valida genera un `request_id` condiviso e un `message_id` per ogni posizione, prima di iniziare i publish. Ordine e duplicati sono preservati: i due `ABC123` dell'esempio generano lavori distinti. Un solo codice si invia come `{"codes":["ABC123"]}`.

Le risposte contengono `request_id` e `items`, nell'ordine dell'input. Ogni elemento espone `code`, `message_id` e `status`; soltanto un fallimento o un esito incerto aggiungono `reason`. Per esempio:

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
```

Si pubblica sull'exchange; il binding determina l'instradamento alla coda; il worker consuma dalla coda. API e worker dichiarano la stessa topologia. La dichiara anche l'API per poter pubblicare con il worker fermo.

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

`durable` riguarda la topologia, cioè exchange e coda; la persistenza del messaggio riguarda invece il contenuto pubblicato. La persistenza delle prove del laboratorio richiede entrambi, conferma di pubblicazione e conservazione dei dati del broker. Il volume nominato mantiene i dati quando il container viene ricreato; `hostname: rabbitmq` in Compose conserva l'identità del nodo RabbitMQ. Riavvio del broker e ricreazione del container sono due prove separate.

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
2. Attende uno slot, valida il body e chiama `process_check` dentro uno span interno. L'handler usa un risultato valido dalla cache oppure consulta upstream. Il worker rilascia lo slot prima del settlement.
3. In caso di successo registra `message_processed`, invia l'ack e registra `message_acked`.
4. In caso di input invalido o errore dell'handler registra `processing_failed`, invia `reject(requeue=False)` e registra `message_rejected`.

`upstream_result` registra il risultato HTTP e `cache_lookup` con esito `hit` quello riusato. Gli eventi del callback riportano anche `request_id` e `message_id`. `message_acked` indica che l'invio dell'ack è riuscito; se ack o reject falliscono durante il trasporto, il worker registra `settlement_uncertain` e non riusa il delivery tag su un nuovo canale.

Lo span consumer rimane aperto fino al settlement. Gli errori di validazione, handler e settlement vengono registrati anche quando il codice li intercetta. Una cancellazione durante l'attesa dello slot o l'handler lascia la consegna senza ack/reject e marca il consumer come errore; se l'handler era iniziato, marca anche il suo span. Il contesto precedente viene ripristinato all'uscita.

Allo stop non vengono accettati nuovi callback; quelli già ricevuti, inclusi quelli in attesa dello slot, vengono drenati entro il timeout. Le attività residue vengono cancellate, liberando gli slot. La chiusura della connessione permette la riconsegna dei messaggi rimasti senza settlement.

Producer e consumer identificano RabbitMQ con l'attributo standard `messaging.system=rabbitmq`, utilizzabile per filtrare gli span AMQP.

## Cache Redis per codice

Il worker usa la chiave `lab:checks:v1:<codice-normalizzato>` codificata in UTF-8. Legge il valore come byte e valida il JSON di `CheckResult`, che deve contenere lo stesso codice. Un hit evita il passaggio HTTP. Se la voce manca o è invalida, il worker consulta upstream e salva l'eventuale risposta valida con un singolo `SET` con scadenza. Il TTL predefinito è di 30 secondi dalla scrittura. Due consegne concorrenti per lo stesso codice possono osservare entrambe un miss e avviare entrambe la consultazione.

Una risposta `WRONGTYPE` segnala una voce di tipo incompatibile e consente di sostituirla dopo un risultato HTTP valido. Gli altri errori o timeout del `GET` portano a upstream e saltano la scrittura per quella consegna. Un errore del `SET` lascia riuscita l'elaborazione se upstream aveva risposto con un risultato valido. I due comandi hanno un timeout individuale e un solo tentativo.

In Jaeger, `process_check` riporta `lab.cache.lookup` con uno fra `hit`, `miss`, `invalid`, `error` e `disabled`. Quando il worker tenta la scrittura compare anche `lab.cache.store` con `stored` o `error`. Un comando fallito marca il proprio span e il log `cache_lookup` o `cache_store` ne riporta lo `span_id`. Un JSON invalido viene segnalato sull'handler dopo una lettura Redis riuscita. Vedi gli [esperimenti sulla cache](esperimenti.md#osservare-hit-miss-e-scadenza).

## Consultazione HTTP e risultato

Upstream espone `GET /lookup?code=ABC123`. Il codice segue gli stessi vincoli di `CheckRequested`, inclusi normalizzazione degli spazi e rifiuto dei campi aggiuntivi. Viaggia come parametro query: slash, spazi interni e caratteri speciali non diventano segmenti del percorso.

Una risposta riuscita è `200` con `{"code":"ABC123","result":"ok"}`. `CheckResult` richiede il codice e il risultato letterale `ok`, senza campi aggiuntivi. Il worker controlla lo stato HTTP, valida il JSON e verifica che il codice corrisponda a quello richiesto, prima di consentire l'ack.

Lo scenario è fisso per la vita di upstream: un'attesa asincrona precede la risposta configurata, `200` oppure `503` con `{"detail":"Errore upstream simulato"}`. `/health` risponde subito con `{"status":"ok"}`, anche quando le consultazioni sono lente o falliscono. Configurazione e comandi sono in [sviluppo locale](../dev/sviluppo.md#scenario-http-di-upstream).

Il worker condivide un client con timeout espliciti per connessione, lettura, scrittura e acquisizione dal pool. Non segue redirect e non effettua retry. Errori HTTP, connessione fallita, timeout e risposte invalide producono `processing_failed` e `message_rejected`; il log include il tipo di errore e, quando disponibile, lo stato HTTP. Senza DLQ il messaggio viene scartato. Il `202` dell'API continua a riguardare solo la pubblicazione.

Un timeout di lettura significa che il client ha smesso di attendere. Upstream può completare dopo quel momento e registrare `200`: la sua trace non deve necessariamente mostrare un errore. Gli span client, handler e consumer mostrano invece il fallimento osservato dal worker. Una cancellazione durante lo shutdown resta distinta: lascia il messaggio senza ack/reject, permettendo una futura riconsegna del broker.

## Leggere i tempi

Il consumer riporta `lab.sent_at`, `lab.received_at` e `lab.delivery_latency_ms`. Gli eventi `message_received`, `processing_started` e `processing_finished` separano ricezione, attesa ed elaborazione. `lab.worker_wait_ms` misura con un orologio monotono ricezione → inizio handler, includendo attesa dello slot e validazione. Gli istanti degli eventi restano UTC.

Con prefetch maggiore della concorrenza una parte dell'attesa passa dal broker al worker. Con prefetch basso rimane soprattutto prima della ricezione. La durata dell'handler include le attese delle dipendenze. Le barre degli span Redis e HTTP mostrano la quota spesa nelle rispettive operazioni.

Invio → ricezione copre anche il tempo che precede l'esecuzione del callback del consumer, oltre al passaggio nel broker e sulla rete. Se l'event loop è occupato, un messaggio già arrivato al processo può comparire più tardi nella trace. Il confronto richiede orologi allineati; una latenza negativa viene mantenuta per rendere visibile un possibile disallineamento. `sent_at` assente, non testuale, invalido o senza fuso orario fa omettere la stima, senza impedire elaborazione e ack.

## Riconsegna ed errori

Se il processo o la connessione si interrompono prima dell'ack, RabbitMQ può riconsegnare il messaggio. Il flag `redelivered` aiuta a riconoscere questa situazione. Il lavoro può quindi essere eseguito più di una volta.

Un errore dell'handler segue invece la politica esplicita `requeue=False`: oggi manca una DLQ e il messaggio rifiutato viene scartato. Questa politica resta prevista fino al passo 6, quando arriveranno retry limitati e dead letter queue.

La riconsegna del broker può seguire una consegna senza ack. Il retry applicativo richiede una politica di nuovi tentativi. La cache riusa risultati per codice, mentre l'esercizio futuro di idempotenza riconoscerà i lavori ripetuti dal `message_id`.

## Leggere i log

Gli eventi applicativi sono JSON su stdout, con timestamp UTC, servizio, livello, evento ed esito. Richiesta, messaggio, codice e `redelivered` sono inclusi quando disponibili. `request_id` e `message_id` identificano richiesta e messaggio; `trace_id` e `span_id` identificano trace e operazione corrente. Gli ID del tracing sono esadecimali, rispettivamente di 32 e 16 caratteri; fuori da un contesto valido vengono omessi.

I log dei processi possono essere intercalati: il consumo può essere già iniziato quando l'API registra `message_published`. Per una prova guidata, seguire il [primo esperimento](esperimenti.md#seguire-una-richiesta).
