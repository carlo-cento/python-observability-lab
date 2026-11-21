"""Configura le trace senza installare un provider globale nel processo.

La costruzione del provider è inerte. Exporter e thread del batch processor
nascono nel ciclo di vita del servizio, mentre i test iniettano provider locali.
"""

import asyncio
import logging
from collections.abc import AsyncGenerator, Iterator
from concurrent.futures import Future
from contextlib import asynccontextmanager, contextmanager
from threading import Thread

from opentelemetry import propagate
from opentelemetry.context import Context
from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
from opentelemetry.instrumentation.aio_pika import AioPikaInstrumentor
from opentelemetry.propagators.textmap import (
    Getter,
    TextMapPropagator,
    default_getter,
    default_setter,
)
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor
from opentelemetry.sdk.trace.sampling import ALWAYS_ON
from opentelemetry.trace import Span, StatusCode

from observability_lab.logging import log_event
from observability_lab.settings import Settings

logger = logging.getLogger(__name__)


class StringGetter(Getter):
    """Ignora metadati non testuali senza modificare il carrier ricevuto."""

    def __init__(self, getter: Getter) -> None:
        """Conserva il getter del trasporto HTTP o AMQP."""
        self.getter = getter

    def get(self, carrier, key):
        """Restituisce soltanto stringhe utilizzabili dai propagatori W3C."""
        values = self.getter.get(carrier, key)
        return [value for value in values if isinstance(value, str)] if values else None

    def keys(self, carrier):
        """Delega l'elenco delle chiavi al getter del trasporto."""
        return self.getter.keys(carrier)


class TolerantPropagator(TextMapPropagator):
    """Delega la propagazione configurata tollerando header non testuali.

    Il contesto vuoto impedisce di ereditare span ambientali quando mancano
    header validi, anche se il propagatore configurato è ``none``.
    """

    def __init__(self, delegate: TextMapPropagator) -> None:
        """Conserva il propagatore scelto da OpenTelemetry o dall'ambiente."""
        self.delegate = delegate

    def extract(self, carrier, context=None, getter=default_getter):
        """Estrae il contesto ignorando valori di tipo incompatibile."""
        return self.delegate.extract(
            carrier,
            context=Context() if context is None else context,
            getter=StringGetter(getter),
        )

    def inject(self, carrier, context=None, setter=default_setter):
        """Scrive il contesto mediante il propagatore configurato."""
        self.delegate.inject(carrier, context=context, setter=setter)

    @property
    def fields(self):
        """Espone gli header usati dal propagatore delegato."""
        return self.delegate.fields


@contextmanager
def instrument_amqp(provider: TracerProvider) -> Iterator[None]:
    """Instrumenta aio-pika soltanto durante la vita del servizio.

    I wrapper sono globali al processo: API e worker con provider diversi
    devono vivere in processi distinti o in fasi successive dei test.
    Non modifica il provider globale e ripristina il propagatore all'uscita.

    Args:
        provider: Provider esplicito del servizio, posseduto dal chiamante.

    Yields:
        Il controllo mentre publish e callback AMQP sono instrumentati.

    Raises:
        RuntimeError: Un'altra instrumentazione aio-pika è già attiva.
    """
    instrumentor = AioPikaInstrumentor()
    if instrumentor.is_instrumented_by_opentelemetry:
        raise RuntimeError("Instrumentazione aio-pika già attiva nel processo")
    previous = propagate.get_global_textmap()
    propagate.set_global_textmap(TolerantPropagator(previous))
    try:
        instrumentor.instrument(tracer_provider=provider)
        yield
    finally:
        try:
            if instrumentor.is_instrumented_by_opentelemetry:
                instrumentor.uninstrument()
        finally:
            propagate.set_global_textmap(previous)


def create_provider(service: str) -> TracerProvider:
    """Crea un provider inerte che registra tutte le trace del servizio.

    Args:
        service: Identità del processo mostrata in Jaeger, anche ``upstream``.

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
