"""Risorse simulate per verificare i confini senza un broker reale."""

from types import SimpleNamespace
from unittest.mock import AsyncMock

import httpx
import pytest
from aiormq import spec
from opentelemetry.context import Context, attach, detach
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter

from observability_lab.messaging import Broker
from observability_lab.settings import Settings
from observability_lab.tracing import create_provider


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
    return SimpleNamespace(
        body=b'{"code":"ABC123"}',
        correlation_id="request-1",
        message_id="message-1",
        redelivered=False,
        headers={},
        ack=AsyncMock(),
        reject=AsyncMock(),
    )
