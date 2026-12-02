"""Definisce le misure del worker e il loro export periodico via OTLP."""

import logging
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Literal
from uuid import uuid4

from opentelemetry.exporter.otlp.proto.http.metric_exporter import OTLPMetricExporter
from opentelemetry.metrics import Meter, NoOpMeter
from opentelemetry.sdk.metrics import Counter, Histogram, MeterProvider
from opentelemetry.sdk.metrics.export import (
    AggregationTemporality,
    PeriodicExportingMetricReader,
)
from opentelemetry.sdk.resources import Resource

from observability_lab.logging import log_event
from observability_lab.settings import Settings
from observability_lab.telemetry import wait_for_shutdown

logger = logging.getLogger(__name__)
DURATION_BUCKETS = (
    0.001,
    0.005,
    0.01,
    0.05,
    0.1,
    0.25,
    0.5,
    0.75,
    1,
    2,
    3,
    5,
    10,
    20,
    30,
    60,
)


class WorkerMetrics:
    """Registra durate in secondi ed esiti per singola consegna AMQP."""

    def __init__(self, meter: Meter) -> None:
        """Crea gli strumenti e rende visibili i contatori anche a riposo."""
        self.delivery_latency = meter.create_histogram(
            "lab.worker.delivery.latency",
            unit="s",
            description="Tempo dall'invio al callback del consumer",
            explicit_bucket_boundaries_advisory=DURATION_BUCKETS,
        )
        self.initial_wait = meter.create_histogram(
            "lab.worker.initial.wait",
            unit="s",
            description="Tempo dalla ricezione all'inizio del primo handler",
            explicit_bucket_boundaries_advisory=DURATION_BUCKETS,
        )
        self.settlement_duration = meter.create_histogram(
            "lab.worker.settlement.duration",
            unit="s",
            description="Tempo dalla ricezione al completamento di ack o reject",
            explicit_bucket_boundaries_advisory=DURATION_BUCKETS,
        )
        self.deliveries = meter.create_counter(
            "lab.worker.deliveries",
            description="Consegne per esito della chiamata AMQP",
        )
        self.retries_scheduled = meter.create_counter(
            "lab.worker.retries.scheduled",
            description="Retry pianificati durante le consegne",
        )
        self.deliveries.add(0, {"outcome": "ack"})
        self.deliveries.add(0, {"outcome": "reject"})
        self.retries_scheduled.add(0)

    def record_settlement(
        self, seconds: float, outcome: Literal["ack", "reject"]
    ) -> None:
        """Registra la durata e l'esito dopo una chiamata AMQP riuscita."""
        self.settlement_duration.record(seconds)
        self.deliveries.add(1, {"outcome": outcome})


@asynccontextmanager
async def export_worker_metrics(settings: Settings) -> AsyncIterator[Meter]:
    """Avvia l'export periodico e chiude il provider fuori dall'event loop.

    Args:
        settings: Configurazione con l'endpoint HTTP completo, se abilitato.

    Yields:
        Meter locale al worker. Con endpoint assente le misure sono inerti.
    """
    if settings.otlp_metrics_endpoint is None:
        yield NoOpMeter("observability_lab.worker")
        return

    exporter = OTLPMetricExporter(
        endpoint=str(settings.otlp_metrics_endpoint),
        timeout=2,
        preferred_temporality={
            Counter: AggregationTemporality.CUMULATIVE,
            Histogram: AggregationTemporality.CUMULATIVE,
        },
    )
    reader = PeriodicExportingMetricReader(
        exporter, export_interval_millis=1000, export_timeout_millis=2000
    )
    provider = MeterProvider(
        resource=Resource(
            {"service.name": "worker", "service.instance.id": str(uuid4())}
        ),
        metric_readers=[reader],
        shutdown_on_exit=False,
    )
    try:
        yield provider.get_meter("observability_lab.worker")
    finally:
        if not await wait_for_shutdown(provider.shutdown, name="metrics-shutdown"):
            log_event(logger, "metrics_shutdown_timeout", "failure")
