# Dalla richiesta al consumo

[Indice della guida](README.md) · [Architettura](architettura.md) · [Esperimenti](esperimenti.md) · [Glossario](glossario.md)

## Contratto HTTP

L'endpoint applicativo è `POST /checks`, con un body come questo:

```json
{"code":"ABC123"}
```

`CheckRequested` richiede una stringa non vuota dopo la rimozione degli spazi esterni. Non impone un formato di dominio e non converte il codice in maiuscolo. Codice mancante, vuoto, di tipo diverso, array e campi aggiuntivi producono `422`, prima di qualsiasi pubblicazione.

Una richiesta valida genera due UUID: `request_id` identifica la richiesta HTTP; `message_id` identifica il singolo messaggio. La risposta `202` li restituisce entrambi. Questa distinzione prepara il passo futuro in cui una richiesta potrà generare più messaggi.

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

Il contratto applicativo e i metadati di trasporto rimangono separati. `traceparent` viene scritto dal propagatore OpenTelemetry mentre è corrente lo span producer; il suo span ID diventa il parent remoto del consumer. Gli ID applicativi restano invariati.

## Che cosa garantisce il 202

Il publisher usa `publisher_confirms=True`, `mandatory=True` e `on_return_raises=True`. L'API risponde `202` dopo un confirm positivo e in assenza di ritorno del messaggio per mancato instradamento.

Il **publisher confirm** è il riscontro del broker alla pubblicazione. Il **consumer ack** è il riscontro inviato dal worker dopo l'elaborazione. Sono momenti distinti: un `202` permette di considerare accettata e instradata la pubblicazione, mentre l'elaborazione può essere ancora in attesa.

`durable` riguarda la topologia, cioè exchange e coda; la persistenza del messaggio riguarda invece il contenuto pubblicato. La persistenza delle prove del laboratorio richiede entrambi, conferma di pubblicazione e conservazione dei dati del broker. Il volume nominato mantiene i dati quando il container viene ricreato; `hostname: rabbitmq` in Compose conserva l'identità del nodo RabbitMQ. Riavvio del broker e ricreazione del container sono due prove separate.

## Pubblicazione fallita o incerta

Se non può accertare il successo, l'API risponde `503` con `detail`, `reason`, `request_id` e `message_id`.

| `reason` | Significato |
|---|---|
| `unroutable` | Messaggio restituito per mancato instradamento |
| `negative_confirmation` | Conferma negativa del broker |
| `confirmation_timeout` | Esito non ottenuto entro il limite, anche durante l'attesa del recupero del canale |
| `connection_lost` | Errore di trasporto o connessione |
| `missing_confirmation` | Risultato diverso dal confirm positivo atteso |

Dopo un timeout il broker potrebbe aver già ricevuto il messaggio. Il publisher non ripubblica automaticamente; ripetere la richiesta HTTP genera nuovi identificativi e può duplicare il lavoro. Cercare gli ID nei log aiuta a ricostruire l'esito osservato.

## Elaborazione e ack manuale

Il worker usa `prefetch_count=1` e `no_ack=False`: per questo consumer c'è al massimo una consegna non confermata alla volta. Il prefetch limita le consegne in volo; nei passi futuri andrà distinto dal limite delle elaborazioni concorrenti.

Il callback segue questa sequenza:

1. Registra l'istante di ricezione, estrae il contesto AMQP e apre lo span consumer; emette `message_received`, con identificativi e flag `redelivered`.
2. Valida il body con `CheckRequested`, registra l'inizio elaborazione e chiama `process_check` dentro uno span interno; l'handler consulta upstream e valida la risposta.
3. In caso di successo registra `message_processed`, invia l'ack e registra `message_acked`.
4. In caso di input invalido o errore dell'handler registra `processing_failed`, invia `reject(requeue=False)` e registra `message_rejected`.

`upstream_result` registra il risultato con codice e contesto di tracing; gli eventi del callback riportano anche `request_id` e `message_id`. `message_acked` indica che l'invio dell'ack è riuscito; se ack o reject falliscono durante il trasporto, il worker registra `settlement_uncertain` e non riusa il delivery tag su un nuovo canale.

Lo span consumer rimane aperto fino al settlement. Gli errori di validazione, handler e settlement vengono registrati anche quando il codice li intercetta; la cancellazione chiude gli span di elaborazione e consumo con esito di errore e lascia la consegna senza ack/reject. Il contesto precedente viene ripristinato all'uscita dal callback.

Producer e consumer identificano RabbitMQ con l'attributo standard `messaging.system=rabbitmq`, utilizzabile per filtrare gli span AMQP.

## Consultazione HTTP e risultato

Upstream espone `GET /lookup?code=ABC123`. Il codice segue gli stessi vincoli di `CheckRequested`, inclusi normalizzazione degli spazi e rifiuto dei campi aggiuntivi. Viaggia come parametro query: slash, spazi interni e caratteri speciali non diventano segmenti del percorso.

Una risposta riuscita è `200` con `{"code":"ABC123","result":"ok"}`. `CheckResult` richiede il codice e il risultato letterale `ok`, senza campi aggiuntivi. Il worker controlla lo stato HTTP, valida il JSON e verifica che il codice corrisponda a quello richiesto, prima di consentire l'ack.

Lo scenario è fisso per la vita di upstream: un'attesa asincrona precede la risposta configurata, `200` oppure `503` con `{"detail":"Errore upstream simulato"}`. `/health` risponde subito con `{"status":"ok"}`, anche quando le consultazioni sono lente o falliscono. Configurazione e comandi sono in [sviluppo locale](../dev/sviluppo.md#scenario-http-di-upstream).

Il worker condivide un client con timeout espliciti per connessione, lettura, scrittura e acquisizione dal pool. Non segue redirect e non effettua retry. Errori HTTP, connessione fallita, timeout e risposte invalide producono `processing_failed` e `message_rejected`; il log include il tipo di errore e, quando disponibile, lo stato HTTP. Senza DLQ il messaggio viene scartato. Il `202` dell'API continua a riguardare solo la pubblicazione.

Un timeout di lettura significa che il client ha smesso di attendere. Upstream può completare dopo quel momento e registrare `200`: la sua trace non deve necessariamente mostrare un errore. Gli span client, handler e consumer mostrano invece il fallimento osservato dal worker. Una cancellazione durante lo shutdown resta distinta: lascia il messaggio senza ack/reject, permettendo una futura riconsegna del broker.

## Leggere i tempi

Il consumer riporta `lab.sent_at`, `lab.received_at` e `lab.delivery_latency_ms`. Gli eventi `processing_started` e `processing_finished` delimitano l'elaborazione; `lab.worker_wait_ms` misura ricezione → inizio handler e comprende oggi la validazione. Con prefetch uno e senza attesa per slot aggiuntivi questa fase è normalmente breve.

Invio → ricezione comprende rete e attesa nel broker: **non misura isolatamente il tempo in coda**. Il confronto richiede orologi allineati; una latenza negativa viene mantenuta per rendere visibile un possibile disallineamento. `sent_at` assente, non testuale, invalido o senza fuso orario fa omettere la stima, senza impedire elaborazione e ack.

## Riconsegna ed errori

Se il processo o la connessione si interrompono prima dell'ack, RabbitMQ può riconsegnare il messaggio. Il flag `redelivered` aiuta a riconoscere questa situazione. Il lavoro può quindi essere eseguito più di una volta.

Un errore dell'handler segue invece la politica esplicita `requeue=False`: oggi manca una DLQ e il messaggio rifiutato viene scartato. Questa politica resta prevista fino al passo 6, quando arriveranno retry limitati e dead letter queue.

La riconsegna del broker e il retry applicativo hanno cause diverse: il primo può seguire una consegna senza ack; il secondo richiede una politica di nuovi tentativi, oggi assente. La futura idempotenza su `message_id` e la cache per codice avranno inoltre scopi distinti: riconoscere un lavoro ripetuto e riusare un risultato.

## Leggere i log

Gli eventi applicativi sono JSON su stdout, con timestamp UTC, servizio, livello, evento ed esito. Richiesta, messaggio, codice e `redelivered` sono inclusi quando disponibili. `request_id` e `message_id` identificano richiesta e messaggio; `trace_id` e `span_id` identificano trace e operazione corrente. Gli ID del tracing sono esadecimali, rispettivamente di 32 e 16 caratteri; fuori da un contesto valido vengono omessi.

I log dei processi possono essere intercalati: il consumo può essere già iniziato quando l'API registra `message_published`. Per una prova guidata, seguire il [primo esperimento](esperimenti.md#seguire-una-richiesta).
