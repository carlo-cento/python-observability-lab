"""Eventi JSON su stdout; il trasporto al Collector entrerà in un passo successivo."""

import json
import logging
import sys
from datetime import UTC, datetime
from typing import Any

from opentelemetry import trace


class EventFormatter(logging.Formatter):
    """Formatta ogni record con servizio, istante UTC e campi dell'evento."""

    def __init__(self, service: str) -> None:
        """Associa tutti i record al nome del processo che li emette."""
        super().__init__()
        self.service = service

    def format(self, record: logging.LogRecord) -> str:
        """Restituisce JSON con i campi applicativi o il messaggio della libreria."""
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
                "service": self.service,
                "level": record.levelname,
                "event": record.getMessage(),
                **getattr(record, "event_fields", {}),
                **trace_fields,
            },
            ensure_ascii=False,
        )


def configure_logging(service: str) -> None:
    """Configura stdout per il processo; le librerie AMQP emettono solo warning."""
    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(EventFormatter(service))
    logging.basicConfig(level=logging.INFO, handlers=[handler], force=True)
    logging.getLogger("aio_pika").setLevel(logging.WARNING)
    logging.getLogger("aiormq").setLevel(logging.WARNING)


def log_event(logger: logging.Logger, event: str, outcome: str, **fields: Any) -> None:
    """Emette un evento con esito e campi interrogabili, senza serializzare segreti."""
    level = logging.INFO if outcome == "success" else logging.WARNING
    logger.log(level, event, extra={"event_fields": {"outcome": outcome, **fields}})
