"""Simula una dipendenza HTTP con latenza fissa ed errori riproducibili."""

import asyncio
import logging
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from typing import Annotated

from fastapi import FastAPI, Query
from fastapi.responses import JSONResponse
from opentelemetry import trace
from opentelemetry.instrumentation.fastapi import FastAPIInstrumentor
from opentelemetry.trace import TracerProvider

from observability_lab.contracts import CheckRequested, CheckResult
from observability_lab.logging import configure_logging, log_event
from observability_lab.settings import Settings
from observability_lab.tracing import create_provider, export_traces

logger = logging.getLogger(__name__)


def create_app(
    settings: Settings | None = None, *, tracer_provider: TracerProvider | None = None
) -> FastAPI:
    """Costruisce upstream senza avviare exporter o thread.

    La configurazione resta fissa per la vita del processo. Un provider
    esterno consente test con exporter in memoria e chiusura del chiamante.

    Args:
        settings: Scenario esplicito, oppure configurazione dall'ambiente.
        tracer_provider: Provider esterno; se omesso il lifespan gestisce OTLP.

    Returns:
        App con consultazione simulata e healthcheck indipendente dallo scenario.
    """
    settings = settings or Settings()
    provider = tracer_provider or create_provider("upstream")

    @asynccontextmanager
    async def lifespan(application: FastAPI) -> AsyncGenerator[None]:
        """Gestisce logging ed export durante l'esecuzione di upstream.

        Args:
            application: Applicazione che sta entrando nel lifespan.

        Yields:
            Il controllo al server HTTP fino allo shutdown.
        """
        configure_logging("upstream")
        if tracer_provider is None:
            async with export_traces(provider, settings):
                yield
        else:
            yield

    application = FastAPI(title="Observability Lab Upstream", lifespan=lifespan)

    @application.get("/health")
    async def health() -> dict[str, str]:
        """Segnala che il server risponde, senza applicare ritardo o guasti."""
        return {"status": "ok"}

    @application.get("/lookup", response_model=CheckResult)
    async def lookup(
        check: Annotated[CheckRequested, Query()],
    ) -> CheckResult | JSONResponse:
        """Attende senza bloccare l'event loop e restituisce lo scenario scelto.

        Args:
            check: Codice validato e normalizzato dai parametri della query.

        Returns:
            Risultato dimostrativo con 200, oppure errore simulato con 503.
        """
        span = trace.get_current_span()
        span.set_attributes(
            {
                "lab.code": check.code,
                "lab.upstream.delay_ms": settings.upstream_delay_ms,
            }
        )
        await asyncio.sleep(settings.upstream_delay_ms / 1000)
        failed = settings.upstream_status_code == 503
        log_event(
            logger,
            "lookup_completed",
            "failure" if failed else "success",
            code=check.code,
            http_status_code=settings.upstream_status_code,
            delay_ms=settings.upstream_delay_ms,
        )
        if failed:
            return JSONResponse(
                status_code=503, content={"detail": "Errore upstream simulato"}
            )
        span.set_attribute("lab.upstream.result", "ok")
        return CheckResult(code=check.code, result="ok")

    FastAPIInstrumentor.instrument_app(
        application,
        tracer_provider=provider,
        exclude_spans=["send", "receive"],
        excluded_urls=r"/health$",
    )
    return application


app = create_app()
