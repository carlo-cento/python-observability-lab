"""Gestisce topologia, messaggi e connessioni AMQP del laboratorio.

API e worker dichiarano la stessa topologia e mantengono ciascuno una
connessione per la durata del proprio processo.
"""

import asyncio
import logging
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from datetime import UTC, datetime

import aio_pika
from aio_pika.abc import (
    AbstractRobustChannel,
    AbstractRobustConnection,
    AbstractRobustExchange,
    AbstractRobustQueue,
)
from aio_pika.exceptions import AMQPError, DeliveryError, PublishError
from aiormq import spec
from opentelemetry.trace import NoOpTracer, SpanKind, Tracer
from opentelemetry.trace.propagation.tracecontext import TraceContextTextMapPropagator

from observability_lab.contracts import CheckRequested
from observability_lab.logging import log_event
from observability_lab.settings import Settings
from observability_lab.tracing import record_failure

logger = logging.getLogger(__name__)
TRANSPORT_ERRORS = (AMQPError, ConnectionError, OSError, RuntimeError, TimeoutError)


class PublicationFailed(Exception):
    """Segnala che l'API non può considerare accettata la pubblicazione.

    ``reason`` espone una causa stabile senza includere dettagli di connessione
    o credenziali nella risposta HTTP.
    """

    def __init__(self, reason: str) -> None:
        """Conserva la causa da riportare al chiamante.

        Args:
            reason: Codice pubblico che distingue il tipo di fallimento.
        """
        super().__init__(reason)
        self.reason = reason


def build_message(
    check: CheckRequested, request_id: str, message_id: str
) -> aio_pika.Message:
    """Crea un messaggio AMQP persistente per il codice richiesto.

    Il body contiene solo il contratto applicativo. Gli identificativi e
    l'istante di invio sono metadati del trasporto, disponibili al consumer.

    Args:
        check: Codice già validato da inviare al worker.
        request_id: Identificativo della richiesta HTTP da correlare al messaggio.
        message_id: Identificativo univoco di questa pubblicazione.

    Returns:
        Messaggio con body JSON UTF-8 e proprietà AMQP per persistenza e correlazione.
    """
    return aio_pika.Message(
        body=check.model_dump_json().encode("utf-8"),
        content_type="application/json",
        content_encoding="utf-8",
        delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
        message_id=message_id,
        correlation_id=request_id,
        type="check.requested",
        headers={"sent_at": datetime.now(UTC).isoformat()},
    )


async def declare_topology(
    channel: AbstractRobustChannel, settings: Settings
) -> tuple[AbstractRobustExchange, AbstractRobustQueue]:
    """Dichiara exchange, coda e regola di instradamento del laboratorio.

    API e worker eseguono la stessa dichiarazione: con parametri identici
    possono ritrovare la topologia esistente. Exchange e coda durable
    sopravvivono al riavvio del broker; il binding collega la routing key
    alla coda di lavoro.

    Args:
        channel: Canale robusto su cui dichiarare le risorse AMQP.
        settings: Nomi della topologia e limite di tempo per le operazioni.

    Returns:
        Exchange su cui pubblicare e coda da cui consumare, in quest'ordine.
    """
    exchange = await channel.declare_exchange(
        settings.exchange_name,
        aio_pika.ExchangeType.TOPIC,
        durable=True,
        auto_delete=False,
        timeout=settings.operation_timeout,
    )
    queue = await channel.declare_queue(
        settings.queue_name,
        durable=True,
        exclusive=False,
        auto_delete=False,
        arguments={"x-queue-type": "classic"},
        timeout=settings.operation_timeout,
    )
    await queue.bind(
        exchange, routing_key=settings.routing_key, timeout=settings.operation_timeout
    )
    return exchange, queue


@dataclass
class Broker:
    """Raggruppa le risorse AMQP usate da un singolo servizio.

    ``open_broker`` crea questa raccolta dopo aver dichiarato la topologia.
    API e worker riusano le proprie risorse fino alla chiusura del contesto.

    Attributes:
        connection: Connessione robusta di questo processo al broker.
        channel: Canale su cui avvengono pubblicazione e consumo.
        exchange: Destinazione delle pubblicazioni dell'API.
        queue: Sorgente dei messaggi consumati dal worker.
        settings: Configurazione usata per nomi, timeout e riconnessione.
        tracer: Tracer del servizio; in assenza di SDK non registra span.
    """

    connection: AbstractRobustConnection
    channel: AbstractRobustChannel
    exchange: AbstractRobustExchange
    queue: AbstractRobustQueue
    settings: Settings
    tracer: Tracer = field(default_factory=NoOpTracer)

    async def publish(
        self, check: CheckRequested, request_id: str, message_id: str
    ) -> None:
        """Pubblica il codice e attende instradamento e conferma del broker.

        Attende prima il recupero del canale, se necessario. Una conferma
        positiva consente all'API di rispondere 202, ma non implica che il
        worker abbia già elaborato il messaggio.

        Args:
            check: Codice validato da serializzare nel messaggio.
            request_id: Richiesta HTTP da indicare come correlation ID.
            message_id: Identificativo AMQP di questa pubblicazione.

        Returns:
            Nessun valore; il ritorno indica che il broker ha accettato
            e instradato il messaggio.

        Raises:
            PublicationFailed: Instradamento, conferma o trasporto falliti
                oppure non accertabili entro il timeout.
        """
        with self.tracer.start_as_current_span(
            f"publish {self.settings.exchange_name}",
            kind=SpanKind.PRODUCER,
            attributes={
                "messaging.system": "rabbitmq",
                "messaging.destination.name": self.settings.exchange_name,
                "messaging.operation.type": "send",
                "messaging.rabbitmq.destination.routing_key": self.settings.routing_key,
                "messaging.message.id": message_id,
                "lab.request_id": request_id,
            },
        ) as span:
            try:
                # Il timeout esterno copre anche ready(), che attende il recupero.
                async with asyncio.timeout(self.settings.operation_timeout):
                    await self.channel.ready()
                    message = build_message(check, request_id, message_id)
                    TraceContextTextMapPropagator().inject(message.headers)
                    span.set_attribute("lab.sent_at", message.headers["sent_at"])
                    span.add_event("message_sent")
                    # Mandatory fa emergere un ritorno anche con confirm positivo.
                    result = await self.exchange.publish(
                        message,
                        routing_key=self.settings.routing_key,
                        mandatory=True,
                        timeout=self.settings.operation_timeout,
                    )
                    if not isinstance(result, spec.Basic.Ack):
                        raise PublicationFailed("missing_confirmation")
            except PublishError as exc:
                raise PublicationFailed("unroutable") from exc
            except DeliveryError as exc:
                raise PublicationFailed("negative_confirmation") from exc
            # Dopo un timeout non sappiamo se il broker abbia ricevuto il messaggio.
            except TimeoutError as exc:
                raise PublicationFailed("confirmation_timeout") from exc
            except TRANSPORT_ERRORS as exc:
                raise PublicationFailed("connection_lost") from exc
            except asyncio.CancelledError as exc:
                record_failure(span, exc)
                raise
            else:
                span.set_attribute("lab.outcome", "success")


@asynccontextmanager
async def open_broker(
    settings: Settings, service: str, *, tracer: Tracer | None = None
) -> AsyncGenerator[Broker]:
    """Apre le risorse AMQP e le chiude all'uscita dal contesto.

    Un errore nel primo tentativo interrompe l'avvio; dopo una connessione
    riuscita il client può riconnettersi e ripristinare canale e topologia.
    Il timeout iniziale copre connessione e dichiarazione delle risorse.

    Args:
        settings: URL AMQP, nomi della topologia e tempi di attesa.
        service: Nome del processo mostrato nei log e nella connessione AMQP.
        tracer: Tracer esplicito del servizio, oppure un tracer senza registrazione.

    Yields:
        Risorse del servizio, valide fino all'uscita da ``async with``.

    Raises:
        TimeoutError: Connessione o dichiarazione iniziale oltre il limite.
        AMQPError: Errore AMQP durante connessione o dichiarazione.
        OSError: Connessione iniziale al broker non riuscita.
    """
    connection = None
    try:
        async with asyncio.timeout(settings.connect_timeout):
            connection = await aio_pika.connect_robust(
                settings.amqp_url.get_secret_value(),
                timeout=settings.connect_timeout,
                reconnect_interval=settings.reconnect_interval,
                fail_fast=True,
                heartbeat=10,
                client_properties={"connection_name": service},
            )
            channel = await connection.channel(
                publisher_confirms=True, on_return_raises=True
            )
            exchange, queue = await declare_topology(channel, settings)

        async def on_closed(sender: object, exc: BaseException | None) -> None:
            """Registra la perdita inattesa della connessione.

            La chiusura volontaria è esclusa tramite ``is_closed``.

            Args:
                sender: Connessione che invoca il callback; non usata qui.
                exc: Causa della chiusura; non esposta nei log.
            """
            if not connection.is_closed:
                log_event(logger, "broker_disconnected", "failure", service=service)

        async def on_reconnected(sender: object) -> None:
            """Registra il ripristino della connessione e della topologia.

            Args:
                sender: Connessione ripristinata; non usata qui.
            """
            log_event(logger, "broker_reconnected", "success", service=service)

        connection.close_callbacks.add(on_closed)
        connection.reconnect_callbacks.add(on_reconnected)
        log_event(logger, "broker_connected", "success", service=service)
        yield Broker(
            connection, channel, exchange, queue, settings, tracer or NoOpTracer()
        )
    finally:
        if connection is not None:
            try:
                async with asyncio.timeout(settings.operation_timeout):
                    await connection.close()
            except TRANSPORT_ERRORS as exc:
                log_event(
                    logger,
                    "broker_close_failed",
                    "failure",
                    error_type=type(exc).__name__,
                )
