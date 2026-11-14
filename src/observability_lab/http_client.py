"""Mantiene un client HTTP osservabile per tutta la vita del worker."""

from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager

import httpx
from opentelemetry.instrumentation.httpx import AsyncOpenTelemetryTransport
from opentelemetry.trace import TracerProvider

from observability_lab.settings import Settings


@asynccontextmanager
async def open_http_client(
    settings: Settings,
    *,
    tracer_provider: TracerProvider,
    transport: httpx.AsyncBaseTransport | None = None,
) -> AsyncGenerator[httpx.AsyncClient]:
    """Apre un client condiviso e instrumenta soltanto il suo trasporto.

    Non modifica client globali. I timeout limitano connessione, lettura,
    scrittura e attesa nel pool, non la durata totale della richiesta.
    Il trasporto predefinito non riprova le connessioni fallite.

    Args:
        settings: Indirizzo upstream e timeout delle fasi HTTP.
        tracer_provider: Provider del worker, gestito dal chiamante.
        transport: Trasporto alternativo per test senza rete.

    Yields:
        Client valido fino all'uscita dal contesto, senza redirect automatici.
    """
    telemetry_transport = AsyncOpenTelemetryTransport(
        transport
        if transport is not None
        else httpx.AsyncHTTPTransport(retries=0, trust_env=False),
        tracer_provider=tracer_provider,
    )
    async with httpx.AsyncClient(
        base_url=str(settings.upstream_base_url),
        timeout=httpx.Timeout(settings.upstream_timeout),
        transport=telemetry_transport,
        follow_redirects=False,
        trust_env=False,
    ) as client:
        yield client
