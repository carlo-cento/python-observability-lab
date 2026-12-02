"""Consuma messaggi AMQP con conferme manuali e arresto controllato.

Il worker riprova i guasti transitori nella stessa consegna e rifiuta
gli errori terminali per instradarli alla dead-letter queue.
"""

import asyncio
import logging
import signal
from collections.abc import Awaitable, Callable
from contextlib import AsyncExitStack
from datetime import UTC, datetime
from functools import partial
from time import monotonic_ns, time_ns

import httpx
from aio_pika.abc import AbstractIncomingMessage
from aio_pika.exceptions import ChannelInvalidStateError
from opentelemetry import trace
from opentelemetry.metrics import Meter, NoOpMeter
from opentelemetry.trace import Span, TracerProvider
from pydantic import ValidationError

from observability_lab.cache import ResultCache, open_result_cache
from observability_lab.contracts import CheckRequested, CheckResult
from observability_lab.http_client import open_http_client
from observability_lab.logging import ServiceLogging, export_logs, log_event
from observability_lab.messaging import TRANSPORT_ERRORS, Broker, open_broker
from observability_lab.metrics import WorkerMetrics, export_worker_metrics
from observability_lab.settings import Settings
from observability_lab.tracing import (
    create_provider,
    export_traces,
    instrument_amqp,
    record_failure,
)

logger = logging.getLogger(__name__)
Handler = Callable[[CheckRequested], Awaitable[None]]


def _retryable_failure(error: Exception) -> bool:
    """Riconosce gli errori transitori della consultazione HTTP."""
    if isinstance(error, httpx.HTTPStatusError):
        return error.response.status_code in (502, 503, 504)
    return isinstance(
        error, (httpx.TimeoutException, httpx.NetworkError, httpx.RemoteProtocolError)
    )


def _error_fields(error: Exception) -> dict[str, str | int]:
    """Aggiunge ai log il tipo di errore e l'eventuale stato HTTP."""
    fields: dict[str, str | int] = {"error_type": type(error).__name__}
    if isinstance(error, httpx.HTTPStatusError):
        fields["http_status_code"] = error.response.status_code
    return fields


def delivery_timing(sent_at: object, received_at: int) -> dict[str, str | float]:
    """Calcola una stima della latenza di consegna da timestamp confrontabili.

    L'intervallo comprende rete e attesa nel broker. Un valore negativo
    rimane visibile: può indicare orologi non allineati. Un metadato assente
    o invalido non deve trasformarsi in un errore applicativo.

    Args:
        sent_at: Header UTC ISO 8601, se presente nel messaggio.
        received_at: Istante del callback, in nanosecondi Unix.

    Returns:
        Ricezione UTC e, con un invio valido, invio e latenza in millisecondi.
    """
    timing: dict[str, str | float] = {
        "received_at": datetime.fromtimestamp(received_at / 1e9, UTC).isoformat()
    }
    if not isinstance(sent_at, str):
        return timing
    try:
        sent = datetime.fromisoformat(sent_at)
        if sent.tzinfo is None:
            return timing
        latency = (received_at / 1e9 - sent.timestamp()) * 1000
    except (ValueError, OverflowError, OSError):
        return timing
    timing.update(sent_at=sent_at, delivery_latency_ms=latency)
    return timing


async def process_check(
    check: CheckRequested,
    *,
    client: httpx.AsyncClient,
    cache: ResultCache | None = None,
) -> None:
    """Riusa un risultato valido dalla cache oppure consulta upstream una volta.

    Gli errori Redis lasciano proseguire il lavoro. Quelli di upstream
    raggiungono il callback, che decide se iniziare un nuovo tentativo.

    Args:
        check: Codice validato ricevuto dal messaggio AMQP.
        client: Client condiviso, con timeout e tracing già configurati.
        cache: Cache condivisa, quando abilitata nel worker.

    Raises:
        httpx.HTTPError: Errore HTTP, di rete o timeout della dipendenza.
        ValueError: JSON o risultato invalido, incluso un codice discordante.
    """
    span = trace.get_current_span()
    span.set_attribute("lab.code", check.code)
    lookup = "disabled"
    cached_result = None
    if cache is not None:
        lookup, cached_result = await cache.lookup(check.code)
    span.set_attribute("lab.cache.lookup", lookup)
    if cached_result is not None:
        span.set_attribute("lab.cache.result", cached_result.result)
        return

    response = await client.get("/lookup", params={"code": check.code})
    response.raise_for_status()
    result = CheckResult.model_validate(response.json())
    if result.code != check.code:
        raise ValueError(
            "Il codice restituito da upstream non corrisponde alla richiesta"
        )
    span.set_attribute("lab.upstream.result", result.result)
    log_event(
        logger, "upstream_result", "success", code=result.code, result=result.result
    )
    if cache is not None and lookup != "error":
        span.set_attribute("lab.cache.store", await cache.store(result))


class Worker:
    """Coordina consumo, conferme e arresto del worker.

    Prefetch e semaforo limitano rispettivamente consegne senza settlement
    e handler attivi. I client delle dipendenze sono condivisi tra le elaborazioni.

    Attributes:
        broker: Risorse AMQP condivise per la durata di questo worker.
        handler: Lavoro da completare prima di confermare il messaggio.
        consumer_tag: Identificativo del consumer da cancellare all'arresto.
        stopping: Impedisce di iniziare nuove elaborazioni durante la chiusura.
        tasks: Callback in corso da attendere prima di chiudere la connessione.
    """

    def __init__(
        self, broker: Broker, handler: Handler, *, meter: Meter | None = None
    ) -> None:
        """Prepara il consumer senza iniziare ancora a ricevere messaggi.

        Args:
            broker: Connessione, canale e coda già aperti da ``open_broker``.
            handler: Elaborazione asincrona da completare prima dell'ack.
            meter: Strumenti locali per i tempi e gli esiti delle consegne.
        """
        self.broker = broker
        self.handler = handler
        self.consumer_tag: str | None = None
        self.stopping = False
        self.tasks: set[asyncio.Task] = set()
        self._slots = asyncio.Semaphore(broker.settings.worker_concurrency)
        self._metrics = WorkerMetrics(meter or NoOpMeter(__name__))

    async def start(self) -> None:
        """Registra il consumer con prefetch configurabile e conferme manuali."""
        async with asyncio.timeout(self.broker.settings.connect_timeout):
            await self.broker.channel.set_qos(
                prefetch_count=self.broker.settings.worker_prefetch,
                timeout=self.broker.settings.operation_timeout,
            )
            self.consumer_tag = await self.broker.queue.consume(
                self.handle_message,
                no_ack=False,
                timeout=self.broker.settings.operation_timeout,
            )
        log_event(
            logger,
            "worker_started",
            "success",
            prefetch=self.broker.settings.worker_prefetch,
            concurrency=self.broker.settings.worker_concurrency,
            max_attempts=self.broker.settings.worker_max_attempts,
            retry_delay_seconds=self.broker.settings.worker_retry_delay_seconds,
        )

    async def handle_message(self, message: AbstractIncomingMessage) -> None:
        """Valida ed elabora una consegna, poi ne comunica l'esito al broker.

        I tentativi applicativi condividono la consegna. Un successo produce
        ``ack`` e un fallimento terminale ``reject(requeue=False)``. Se il
        trasporto fallisce durante il settlement, l'esito resta incerto.

        Args:
            message: Consegna AMQP con body JSON e identificativi di trasporto.
        """
        received_at = time_ns()
        received_monotonic = monotonic_ns()
        if self.stopping:
            return
        task = asyncio.current_task()
        if task is not None:
            self.tasks.add(task)
        span = trace.get_current_span()
        span.set_attributes(
            {
                "lab.request_id": message.correlation_id or "",
                "lab.redelivered": message.redelivered,
            }
        )
        try:
            await self._process_delivery(message, span, received_at, received_monotonic)
        except asyncio.CancelledError as exc:
            span.add_event("processing_cancelled")
            record_failure(span, exc)
            raise
        finally:
            if task is not None:
                self.tasks.discard(task)

    async def _process_delivery(
        self,
        message: AbstractIncomingMessage,
        span: Span,
        received_at: int,
        received_monotonic: int,
    ) -> None:
        """Esegue il flusso applicativo mentre lo span di consumo è corrente.

        Args:
            message: Consegna su cui inviare ack oppure reject.
            span: Consumo aperto fino al completamento della conferma.
            received_at: Istante del callback, prima della validazione.
            received_monotonic: Orologio locale per misurare l'attesa dello slot.
        """
        timing = delivery_timing(message.headers.get("sent_at"), received_at)
        delivery_latency_ms = timing.get("delivery_latency_ms")
        if isinstance(delivery_latency_ms, float) and delivery_latency_ms >= 0:
            self._metrics.delivery_latency.record(delivery_latency_ms / 1000)
        span.set_attributes({f"lab.{key}": value for key, value in timing.items()})
        span.add_event("message_received", timestamp=received_at)
        fields = {
            "request_id": message.correlation_id,
            "message_id": message.message_id,
            "redelivered": message.redelivered,
            **timing,
        }
        log_event(logger, "message_received", "success", **fields)
        span.set_attribute("lab.attempts", 0)
        try:
            failure = await self._run_attempts(
                message, span, fields, received_monotonic
            )
        except ChannelInvalidStateError as exc:
            record_failure(span, exc)
            span.add_event(
                "retry_interrupted",
                attributes={
                    "lab.attempt": fields["attempt"],
                    "lab.retry.reason": "channel_closed",
                },
            )
            log_event(
                logger,
                "retry_interrupted",
                "failure",
                reason="channel_closed",
                **fields,
            )
            return

        if failure is None:
            log_event(logger, "message_processed", "success", **fields)
        else:
            record_failure(span, failure)
            log_event(
                logger,
                "processing_failed",
                "failure",
                **_error_fields(failure),
                **fields,
            )

        try:
            async with asyncio.timeout(self.broker.settings.operation_timeout):
                if failure is None:
                    await message.ack()
                else:
                    await message.reject(requeue=False)
        except TRANSPORT_ERRORS as exc:
            record_failure(span, exc)
            span.add_event("settlement_uncertain")
            # Il broker può riconsegnare un messaggio rimasto senza settlement.
            log_event(
                logger,
                "settlement_uncertain",
                "failure",
                error_type=type(exc).__name__,
                **fields,
            )
            return

        seconds = (monotonic_ns() - received_monotonic) / 1e9
        self._metrics.record_settlement(seconds, "ack" if failure is None else "reject")
        if failure is None:
            log_event(logger, "message_acked", "success", **fields)
            span.add_event("message_acked")
            span.set_attribute("lab.outcome", "success")
        else:
            log_event(logger, "message_rejected", "failure", **fields)
            span.add_event("message_rejected")

    async def _run_attempts(
        self,
        message: AbstractIncomingMessage,
        consumer: Span,
        fields: dict,
        received_monotonic: int,
    ) -> Exception | None:
        """Esegue i tentativi della consegna e restituisce l'eventuale errore finale.

        Lo slot limita la validazione e il lavoro applicativo. Durante
        l'attesa tra tentativi la consegna occupa soltanto prefetch.

        Args:
            message: Consegna da validare al primo tentativo.
            consumer: Span che copre l'intera consegna.
            fields: Contesto dei log, aggiornato con codice e ultimo tentativo.
            received_monotonic: Istante locale da cui misurare l'attesa iniziale.

        Returns:
            L'errore terminale, oppure ``None`` quando il lavoro riesce.

        Raises:
            ChannelInvalidStateError: Il canale originale è chiuso prima del retry.
        """
        settings = self.broker.settings
        max_attempts = settings.worker_max_attempts
        for attempt in range(1, max_attempts + 1):
            async with self._slots:
                if attempt == 1:
                    try:
                        check = CheckRequested.model_validate_json(message.body)
                    except ValidationError as exc:
                        return exc
                    fields["code"] = check.code
                    wait_ns = monotonic_ns() - received_monotonic
                    consumer.set_attribute("lab.worker_wait_ms", wait_ns / 1e6)
                    self._metrics.initial_wait.record(wait_ns / 1e9)
                else:
                    # L'accesso verifica il canale della singola consegna.
                    _ = message.channel
                fields["attempt"] = attempt
                consumer.set_attribute("lab.attempts", attempt)
                attributes = {"lab.attempt": attempt}
                consumer.add_event("processing_started", attributes=attributes)
                with self.broker.tracer.start_as_current_span(
                    "process_check",
                    attributes=attributes,
                    record_exception=False,
                    set_status_on_exception=False,
                ) as processing:
                    try:
                        await self.handler(check)
                    except asyncio.CancelledError as exc:
                        record_failure(processing, exc)
                        raise
                    except Exception as exc:
                        record_failure(processing, exc)
                        failure = exc
                    else:
                        processing.set_attribute("lab.outcome", "success")
                        return None
                    finally:
                        consumer.add_event("processing_finished", attributes=attributes)

            if attempt == max_attempts or not _retryable_failure(failure):
                return failure
            delay = settings.worker_retry_delay_seconds * attempt
            self._metrics.retries_scheduled.add(1)
            consumer.add_event(
                "retry_scheduled",
                attributes={**attributes, "lab.retry.delay_ms": delay * 1000},
            )
            log_event(
                logger,
                "retry_scheduled",
                "failure",
                retry_delay_ms=delay * 1000,
                **_error_fields(failure),
                **fields,
            )
            await asyncio.sleep(delay)

    async def stop(self) -> None:
        """Ferma nuove consegne e attende i callback già avviati.

        L'attesa è limitata da ``shutdown_timeout``; le attività residue
        vengono cancellate. Alla chiusura della connessione, RabbitMQ
        rimette in coda le consegne rimaste senza ack.
        """
        self.stopping = True
        try:
            async with asyncio.timeout(self.broker.settings.shutdown_timeout):
                if self.consumer_tag is not None:
                    await self.broker.queue.cancel(
                        self.consumer_tag,
                        timeout=self.broker.settings.operation_timeout,
                    )
                if self.tasks:
                    await asyncio.gather(*self.tasks, return_exceptions=True)
        except TRANSPORT_ERRORS as exc:
            log_event(
                logger,
                "worker_drain_interrupted",
                "failure",
                error_type=type(exc).__name__,
            )
        finally:
            pending = tuple(self.tasks)
            for task in pending:
                task.cancel()
            if pending:
                await asyncio.wait(pending, timeout=1)
        log_event(logger, "worker_stopped", "success")


async def run_worker(
    settings: Settings | None = None,
    stop_event: asyncio.Event | None = None,
    *,
    tracer_provider: TracerProvider | None = None,
) -> None:
    """Esegue il worker fino a una richiesta di arresto.

    Senza un evento fornito registra SIGINT e SIGTERM; nei test attende
    l'evento passato. Condivide broker e client HTTP e Redis, poi chiude
    le risorse anche se il ciclo di esecuzione fallisce.

    Args:
        settings: Configurazione esplicita, oppure valori letti dall'ambiente.
        stop_event: Evento esterno che sostituisce i segnali di processo.
        tracer_provider: Provider posseduto dal chiamante per isolare i test;
            se omesso, il worker configura e chiude l'export OTLP.
    """
    settings = settings or Settings()
    provider = tracer_provider or create_provider("worker")
    loop = asyncio.get_running_loop()
    signals = (signal.SIGINT, signal.SIGTERM) if stop_event is None else ()
    stop_event = stop_event or asyncio.Event()
    for signum in signals:
        loop.add_signal_handler(signum, stop_event.set)
    try:
        async with AsyncExitStack() as stack:
            await stack.enter_async_context(
                export_logs(ServiceLogging("worker"), settings)
            )
            if tracer_provider is None:
                await stack.enter_async_context(export_traces(provider, settings))
            meter = await stack.enter_async_context(export_worker_metrics(settings))
            stack.enter_context(instrument_amqp(provider))
            client = await stack.enter_async_context(
                open_http_client(settings, tracer_provider=provider)
            )
            tracer = provider.get_tracer(__name__)
            cache = None
            if settings.cache_ttl_seconds > 0:
                cache = await stack.enter_async_context(
                    open_result_cache(settings, tracer)
                )
            broker = await stack.enter_async_context(
                open_broker(settings, "worker", tracer=tracer)
            )
            worker = Worker(
                broker, partial(process_check, client=client, cache=cache), meter=meter
            )
            try:
                await worker.start()
                await stop_event.wait()
            finally:
                await worker.stop()
    finally:
        for signum in signals:
            loop.remove_signal_handler(signum)


def main() -> None:
    """Avvia il ciclo asincrono del worker come processo autonomo.

    Un errore nella connessione iniziale non viene assorbito e termina
    il processo, rendendo visibile il fallimento all'avvio.
    """
    asyncio.run(run_worker())


if __name__ == "__main__":
    main()
