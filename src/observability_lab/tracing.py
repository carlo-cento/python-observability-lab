"""Configura le trace senza installare un provider globale nel processo.

La costruzione del provider è inerte. Exporter e thread del batch processor
nascono nel ciclo di vita del servizio, mentre i test iniettano provider locali.
"""

import asyncio
import logging
from collections.abc import AsyncGenerator
from concurrent.futures import Future
from contextlib import asynccontextmanager
from threading import Thread

from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor
from opentelemetry.sdk.trace.sampling import ALWAYS_ON
from opentelemetry.trace import Span, StatusCode

from observability_lab.logging import log_event
from observability_lab.settings import Settings

logger = logging.getLogger(__name__)


def create_provider(service: str) -> TracerProvider:
    """Crea un provider inerte che registra tutte le trace del servizio.

    Args:
        service: Identità del processo mostrata in Jaeger, ``api`` o ``worker``.

    Returns:
        Provider senza exporter o thread; il chiamante ne gestisce la chiusura.
    """
    # Resource.create() esegue detector in un thread pool. Una risorsa statica
    # basta per il laboratorio e mantiene inerte la costruzione del provider.
    return TracerProvider(
        resource=Resource({"service.name": service}),
        sampler=ALWAYS_ON,
        shutdown_on_exit=False,
    )


@asynccontextmanager
async def export_traces(
    provider: TracerProvider, settings: Settings
) -> AsyncGenerator[None]:
    """Esporta in background e limita l'attesa dello shutdown del servizio.

    Il timeout di due secondi appartiene all'exporter: quello del batch
    processor non limita le richieste HTTP. Non è una scadenza totale della
    risposta. La coda contiene al massimo un batch in attesa, oltre a quello
    eventualmente già in esportazione. Lo shutdown attende il drenaggio per
    cinque secondi; alla scadenza il processo può uscire perdendo trace residue.

    Args:
        provider: Provider posseduto dal servizio, ancora senza processor.
        settings: Endpoint HTTP completo del Collector.

    Yields:
        Il controllo al servizio mentre il batch processor è attivo.
    """
    exporter = OTLPSpanExporter(endpoint=str(settings.otlp_traces_endpoint), timeout=2)
    provider.add_span_processor(
        BatchSpanProcessor(
            exporter,
            max_queue_size=256,
            max_export_batch_size=256,
            schedule_delay_millis=1000,
        )
    )
    try:
        yield
    finally:
        shutdown_result: Future[None] = Future()

        def shutdown_provider() -> None:
            """Conserva l'esito dello shutdown eseguito nel thread daemon."""
            try:
                provider.shutdown()
            except BaseException as exc:
                shutdown_result.set_exception(exc)
            else:
                shutdown_result.set_result(None)

        shutdown_thread = Thread(
            target=shutdown_provider, name="tracing-shutdown", daemon=True
        )
        shutdown_thread.start()
        # asyncio.run() attende l'executor alla fine: gli affidiamo solo un
        # join limitato, mentre lo shutdown può proseguire nel thread daemon.
        await asyncio.to_thread(shutdown_thread.join, 5)
        if shutdown_thread.is_alive():
            log_event(logger, "tracing_shutdown_timeout", "failure")
        else:
            shutdown_result.result()


def record_failure(span: Span, error: BaseException) -> None:
    """Registra anche gli errori che il flusso applicativo intercetta.

    Args:
        span: Operazione fallita o interrotta, ancora aperta.
        error: Causa osservata; una cancellazione resta propagata dal chiamante.
    """
    span.record_exception(error)
    span.set_attribute("error.type", type(error).__name__)
    span.set_attribute("lab.outcome", "failure")
    span.set_status(StatusCode.ERROR)
