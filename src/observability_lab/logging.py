"""Emette eventi JSON su stdout ed esporta gli eventi applicativi via OTLP."""

from __future__ import annotations

import json
import logging
import sys
from collections.abc import AsyncGenerator, Iterator
from contextlib import asynccontextmanager, contextmanager
from contextvars import ContextVar
from datetime import UTC, datetime
from threading import Lock
from typing import Any

from opentelemetry import trace
from opentelemetry._logs import SeverityNumber
from opentelemetry.context import get_current
from opentelemetry.exporter.otlp.proto.http._log_exporter import OTLPLogExporter
from opentelemetry.sdk._logs import LoggerProvider
from opentelemetry.sdk._logs.export import BatchLogRecordProcessor
from opentelemetry.sdk.resources import Resource
from starlette.types import ASGIApp, Receive, Scope, Send

from observability_lab.settings import Settings
from observability_lab.telemetry import wait_for_shutdown

logger = logging.getLogger(__name__)
_current_service: ContextVar[ServiceLogging | None] = ContextVar(
    "log_service", default=None
)
_stdout_lock = Lock()


class ServiceLogging:
    """Identifica una singola istanza di servizio e il suo handler OTLP."""

    def __init__(self, name: str) -> None:
        """Conserva il nome della risorsa prima di configurare l'export."""
        self.name = name
        self.otlp_handler: OTLPEventHandler | None = None

    @contextmanager
    def bind(self) -> Iterator[None]:
        """Associa i log al servizio durante il lavoro e ripristina il contesto."""
        token = _current_service.set(self)
        try:
            yield
        finally:
            _current_service.reset(token)


class ServiceLoggingMiddleware:
    """Associa ogni chiamata ASGI al servizio anche fuori dal task del lifespan."""

    def __init__(self, app: ASGIApp, service: ServiceLogging) -> None:
        """Collega il middleware all'istanza di logging della stessa app."""
        self.app = app
        self.service = service

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        """Mantiene l'associazione anche nelle chiamate ASGI annidate."""
        with self.service.bind():
            await self.app(scope, receive, send)


class EventFormatter(logging.Formatter):
    """Formatta ogni record con servizio, istante UTC e campi dell'evento."""

    def __init__(self, service: str) -> None:
        """Imposta il nome da usare per i record senza contesto di servizio."""
        super().__init__()
        self.service = service

    def format(self, record: logging.LogRecord) -> str:
        """Restituisce JSON con i campi applicativi o il messaggio della libreria."""
        service = _current_service.get()
        context = trace.get_current_span().get_span_context()
        trace_fields = (
            {
                "trace_id": format(context.trace_id, "032x"),
                "span_id": format(context.span_id, "016x"),
            }
            if context.is_valid
            else {}
        )
        return json.dumps(
            {
                "timestamp": datetime.fromtimestamp(record.created, UTC).isoformat(),
                "service": service.name if service is not None else self.service,
                "level": record.levelname,
                "event": record.getMessage(),
                **getattr(record, "event_fields", {}),
                **trace_fields,
            },
            ensure_ascii=False,
        )


class EventOutputHandler(logging.StreamHandler):
    """Scrive ogni record una volta e accoda l'evento al servizio corrente."""

    def __init__(self) -> None:
        """Condivide stdout tra i servizi attivi nello stesso processo."""
        super().__init__(sys.stdout)
        self.services: list[ServiceLogging] = []
        self.previous_levels: dict[logging.Logger, int] = {}
        self.previous_stdout_handlers: list[logging.StreamHandler] = []

    def emit(self, record: logging.LogRecord) -> None:
        """Invia gli eventi al solo handler OTLP del contesto corrente."""
        super().emit(record)
        service = _current_service.get()
        if service is not None and (handler := service.otlp_handler) is not None:
            handler.handle(record)


def _skip_stdout(_record: logging.LogRecord) -> bool:
    """Sospende un handler preesistente che scrive sullo stesso stream."""
    return False


@contextmanager
def _configure_logging(service: ServiceLogging) -> Iterator[None]:
    """Tiene attivo un solo handler stdout fino all'uscita dell'ultimo servizio."""
    root = logging.getLogger()
    with _stdout_lock:
        handler = next(
            (item for item in root.handlers if isinstance(item, EventOutputHandler)),
            None,
        )
        if handler is None:
            handler = EventOutputHandler()
            handler.setFormatter(EventFormatter(service.name))
            for item in root.handlers:
                if (
                    isinstance(item, logging.StreamHandler)
                    and item.stream is handler.stream
                ):
                    item.addFilter(_skip_stdout)
                    handler.previous_stdout_handlers.append(item)
            levels = {
                root: logging.INFO,
                logging.getLogger("aio_pika"): logging.WARNING,
                logging.getLogger("aiormq"): logging.WARNING,
            }
            for target, level in levels.items():
                handler.previous_levels[target] = target.level
                target.setLevel(level)
            root.addHandler(handler)
        handler.services.append(service)
        if len(handler.services) == 2:
            handler.setFormatter(EventFormatter("process"))
    try:
        yield
    finally:
        with _stdout_lock:
            handler.services.remove(service)
            if len(handler.services) == 1:
                handler.setFormatter(EventFormatter(handler.services[0].name))
            elif not handler.services:
                root.removeHandler(handler)
                handler.close()
                for item in handler.previous_stdout_handlers:
                    item.removeFilter(_skip_stdout)
                for target, level in handler.previous_levels.items():
                    target.setLevel(level)


class OTLPEventHandler(logging.Handler):
    """Converte in record OTLP soltanto gli eventi emessi da ``log_event``."""

    def __init__(self, provider: LoggerProvider) -> None:
        """Usa il provider del servizio e il suo processor a batch."""
        super().__init__()
        self.event_logger = provider.get_logger(__name__)

    def emit(self, record: logging.LogRecord) -> None:
        """Accoda l'evento con i suoi attributi e il contesto corrente."""
        fields = getattr(record, "event_fields", None)
        if fields is None:
            return
        self.event_logger.emit(
            timestamp=int(record.created * 1_000_000_000),
            context=get_current(),
            severity_number=(
                SeverityNumber.WARN
                if record.levelno == logging.WARNING
                else SeverityNumber.INFO
            ),
            severity_text=record.levelname,
            body=record.getMessage(),
            attributes={
                key: value for key, value in fields.items() if value is not None
            },
        )


@asynccontextmanager
async def export_logs(
    service: ServiceLogging, settings: Settings
) -> AsyncGenerator[None]:
    """Attiva stdout e l'eventuale export OTLP durante il ciclo di vita.

    Args:
        service: Istanza da associare ai record e alla risorsa OpenTelemetry.
        settings: Endpoint HTTP completo per i log. Se assente, usa solo stdout.

    Yields:
        Il controllo al servizio. All'uscita scollega l'handler prima del drenaggio.
    """
    with service.bind(), _configure_logging(service):
        endpoint = settings.otlp_logs_endpoint
        if endpoint is None:
            yield
            return

        provider = LoggerProvider(
            resource=Resource({"service.name": service.name}), shutdown_on_exit=False
        )
        exporter = OTLPLogExporter(endpoint=str(endpoint), timeout=2)
        provider.add_log_record_processor(
            BatchLogRecordProcessor(
                exporter,
                max_queue_size=256,
                max_export_batch_size=256,
                schedule_delay_millis=1000,
            )
        )
        handler = OTLPEventHandler(provider)
        service.otlp_handler = handler
        try:
            yield
        finally:
            service.otlp_handler = None
            handler.close()
            if not await wait_for_shutdown(provider.shutdown, name="logging-shutdown"):
                log_event(logger, "logging_shutdown_timeout", "failure")


def log_event(logger: logging.Logger, event: str, outcome: str, **fields: Any) -> None:
    """Emette un evento con esito e campi interrogabili, senza serializzare segreti."""
    level = logging.INFO if outcome == "success" else logging.WARNING
    logger.log(level, event, extra={"event_fields": {"outcome": outcome, **fields}})
