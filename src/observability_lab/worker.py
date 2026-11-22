"""Consuma messaggi AMQP con conferme manuali e arresto controllato.

Il worker conferma i messaggi dopo l'elaborazione; nel passo attuale
rifiuta gli errori senza richiedere una nuova consegna.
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
from opentelemetry import trace
from opentelemetry.trace import Span, TracerProvider

from observability_lab.cache import ResultCache, open_result_cache
from observability_lab.contracts import CheckRequested, CheckResult
from observability_lab.http_client import open_http_client
from observability_lab.logging import configure_logging, log_event
from observability_lab.messaging import TRANSPORT_ERRORS, Broker, open_broker
from observability_lab.settings import Settings
from observability_lab.tracing import (
    create_provider,
    export_traces,
    instrument_amqp,
    record_failure,
)

logger = logging.getLogger(__name__)
Handler = Callable[[CheckRequested], Awaitable[None]]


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

    Gli errori Redis lasciano proseguire il lavoro; quelli di upstream
    raggiungono il callback, che rifiuta la consegna senza riconsegna.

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

    def __init__(self, broker: Broker, handler: Handler) -> None:
        """Prepara il consumer senza iniziare ancora a ricevere messaggi.

        Args:
            broker: Connessione, canale e coda già aperti da ``open_broker``.
            handler: Elaborazione asincrona da completare prima dell'ack.
        """
        self.broker = broker
        self.handler = handler
        self.consumer_tag: str | None = None
        self.stopping = False
        self.tasks: set[asyncio.Task] = set()
        self._slots = asyncio.Semaphore(broker.settings.worker_concurrency)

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
        )

    async def handle_message(self, message: AbstractIncomingMessage) -> None:
        """Valida ed elabora una consegna, poi ne comunica l'esito al broker.

        Un successo produce ``ack``. Un errore di validazione o dell'handler
        produce ``reject(requeue=False)``; senza una dead letter queue il
        messaggio viene scartato. Se il trasporto fallisce durante ack o
        reject, l'esito resta incerto e viene registrato nei log.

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
        span.set_attributes({f"lab.{key}": value for key, value in timing.items()})
        span.add_event("message_received", timestamp=received_at)
        fields = {
            "request_id": message.correlation_id,
            "message_id": message.message_id,
            "redelivered": message.redelivered,
            **timing,
        }
        log_event(logger, "message_received", "success", **fields)
        try:
            try:
                async with self._slots:
                    check = CheckRequested.model_validate_json(message.body)
                    fields["code"] = check.code
                    started_at = time_ns()
                    span.add_event("processing_started", timestamp=started_at)
                    span.set_attribute(
                        "lab.worker_wait_ms",
                        (monotonic_ns() - received_monotonic) / 1e6,
                    )
                    try:
                        with self.broker.tracer.start_as_current_span(
                            "process_check"
                        ) as processing_span:
                            try:
                                await self.handler(check)
                            except asyncio.CancelledError as exc:
                                record_failure(processing_span, exc)
                                raise
                    finally:
                        span.add_event("processing_finished")
            except Exception as exc:
                record_failure(span, exc)
                error_fields = {"error_type": type(exc).__name__}
                if isinstance(exc, httpx.HTTPStatusError):
                    error_fields["http_status_code"] = exc.response.status_code
                log_event(
                    logger,
                    "processing_failed",
                    "failure",
                    **error_fields,
                    **fields,
                )
                async with asyncio.timeout(self.broker.settings.operation_timeout):
                    await message.reject(requeue=False)
                log_event(logger, "message_rejected", "failure", **fields)
                span.add_event("message_rejected")
            else:
                log_event(logger, "message_processed", "success", **fields)
                async with asyncio.timeout(self.broker.settings.operation_timeout):
                    await message.ack()
                log_event(logger, "message_acked", "success", **fields)
                span.add_event("message_acked")
                span.set_attribute("lab.outcome", "success")
        except TRANSPORT_ERRORS as exc:
            record_failure(span, exc)
            span.add_event("settlement_uncertain")
            # Non si riusa il delivery tag su un nuovo canale: il broker riconsegnerà.
            log_event(
                logger,
                "settlement_uncertain",
                "failure",
                error_type=type(exc).__name__,
                **fields,
            )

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
    configure_logging("worker")
    provider = tracer_provider or create_provider("worker")
    loop = asyncio.get_running_loop()
    signals = (signal.SIGINT, signal.SIGTERM) if stop_event is None else ()
    stop_event = stop_event or asyncio.Event()
    for signum in signals:
        loop.add_signal_handler(signum, stop_event.set)
    try:
        async with AsyncExitStack() as stack:
            if tracer_provider is None:
                await stack.enter_async_context(export_traces(provider, settings))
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
            worker = Worker(broker, partial(process_check, client=client, cache=cache))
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
