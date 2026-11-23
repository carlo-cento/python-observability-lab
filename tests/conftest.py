"""Risorse simulate per verificare i confini senza un broker reale."""

from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock

import httpx
import pytest
from aio_pika import Exchange, Queue
from aiormq import spec
from opentelemetry.context import Context, attach, detach
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter

from observability_lab.messaging import Broker
from observability_lab.settings import Settings
from observability_lab.tracing import create_provider, instrument_amqp


class IncomingTestMessage(SimpleNamespace):
    """Simula una consegna con proprietà coerenti anche dopo gli override."""

    @property
    def properties(self):
        """Espone gli identificativi letti dall'instrumentazione ufficiale."""
        return SimpleNamespace(
            message_id=self.message_id, correlation_id=self.correlation_id
        )


@pytest.fixture
def amqp_methods(broker):
    """Usa i veri metodi aio-pika e simula soltanto il trasporto sottostante."""
    transport = SimpleNamespace(
        basic_publish=AsyncMock(return_value=spec.Basic.Ack()),
        basic_consume=AsyncMock(return_value=SimpleNamespace(consumer_tag="test")),
        basic_cancel=AsyncMock(),
    )
    broker.connection.url = SimpleNamespace(host="localhost", port=5672)
    broker.channel._connection = broker.connection
    broker.channel.is_closed = False
    broker.channel.transport = transport
    broker.channel.get_underlay_channel = AsyncMock(return_value=transport)
    broker.exchange = Exchange(broker.channel, broker.settings.exchange_name)
    broker.queue = Queue(
        broker.channel,
        broker.settings.queue_name,
        durable=True,
        exclusive=False,
        auto_delete=False,
        arguments=None,
    )
    return broker


@pytest.fixture
def outgoing(broker):
    """Ricostruisce il messaggio osservato al confine del trasporto simulato."""

    def last_message():
        """Legge body, header e identificativi della pubblicazione più recente."""
        args = broker.channel.transport.basic_publish.await_args.kwargs
        properties = args["properties"]
        return SimpleNamespace(
            body=args["body"],
            headers=properties.headers,
            message_id=properties.message_id,
            correlation_id=properties.correlation_id,
        )

    return last_message


@pytest.fixture
def remote_asgi():
    """Simula un altro processo ASGI, senza ereditare il contesto del client."""

    def transport_for(app):
        """Lascia che il server estragga il parent solo dagli header HTTP."""

        async def isolated(scope, receive, send):
            """Ripristina il contesto del client dopo la risposta del server."""
            token = attach(Context())
            try:
                await app(scope, receive, send)
            finally:
                detach(token)

        return httpx.ASGITransport(app=isolated)

    return transport_for


@pytest.fixture
def tracing():
    """Crea provider distinti e un exporter condiviso, senza rete o globali."""
    exporter = InMemorySpanExporter()
    providers = {
        service: create_provider(service) for service in ("api", "worker", "upstream")
    }
    for provider in providers.values():
        provider.add_span_processor(SimpleSpanProcessor(exporter))
    yield providers, exporter
    for provider in providers.values():
        provider.shutdown()


@pytest.fixture
def broker(tracing) -> Broker:
    """Restituisce risorse AMQP simulate, con conferma positiva di default."""
    return Broker(
        connection=SimpleNamespace(),
        channel=SimpleNamespace(ready=AsyncMock(), set_qos=AsyncMock()),
        exchange=SimpleNamespace(publish=AsyncMock(return_value=spec.Basic.Ack())),
        queue=SimpleNamespace(
            consume=AsyncMock(return_value="test"), cancel=AsyncMock()
        ),
        settings=Settings(_env_file=None),
        tracer=tracing[0]["api"].get_tracer("test"),
    )


@pytest.fixture
def message() -> SimpleNamespace:
    """Restituisce una consegna valida con ack e reject osservabili dai test."""
    return IncomingTestMessage(
        body=b'{"code":"ABC123"}',
        correlation_id="request-1",
        message_id="message-1",
        redelivered=False,
        exchange="lab.checks",
        routing_key="check.requested",
        channel=SimpleNamespace(),
        headers={},
        ack=AsyncMock(),
        reject=AsyncMock(),
    )


@pytest.fixture
def consumer(tracing, amqp_methods):
    """Registra callback attraverso Queue.consume instrumentato, senza rete."""

    @asynccontextmanager
    async def registered(worker):
        """Mantiene attivi wrapper e propagatore fino al settlement."""
        worker.broker.tracer = tracing[0]["worker"].get_tracer("test")
        with instrument_amqp(tracing[0]["worker"]):
            await worker.start()
            callback = worker.broker.channel.transport.basic_consume.await_args.kwargs[
                "consumer_callback"
            ].args[0]
            try:
                yield callback
            finally:
                await worker.stop()

    return registered
