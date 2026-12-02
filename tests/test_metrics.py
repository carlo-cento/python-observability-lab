"""Verifica le misure del worker con l'SDK OpenTelemetry in memoria."""

import asyncio
from datetime import UTC, datetime
from unittest.mock import AsyncMock

import httpx
import pytest
from opentelemetry.sdk.metrics import MeterProvider
from opentelemetry.sdk.metrics.export import InMemoryMetricReader

from observability_lab import worker as worker_module
from observability_lab.metrics import DURATION_BUCKETS, export_worker_metrics
from observability_lab.settings import Settings
from observability_lab.worker import Worker


@pytest.fixture
def metric_reader():
    """Fornisce un meter locale e una funzione per leggere i punti per strumento."""
    reader = InMemoryMetricReader()
    provider = MeterProvider(metric_readers=[reader], shutdown_on_exit=False)

    def collect():
        """Legge i punti cumulativi dopo le operazioni del worker."""
        return {
            metric.name: metric.data.data_points
            for resource in reader.get_metrics_data().resource_metrics
            for scope in resource.scope_metrics
            for metric in scope.metrics
        }

    try:
        yield provider.get_meter("test"), collect
    finally:
        provider.shutdown()


@pytest.mark.parametrize(
    ("scenario", "ack", "reject", "retry"),
    [("success", 1, 0, 0), ("recover", 1, 0, 1), ("exhausted", 0, 1, 2)],
)
@pytest.mark.asyncio
async def test_delivery_metrics(
    broker, message, monkeypatch, metric_reader, scenario, ack, reject, retry
):
    """Registra un settlement e un'attesa iniziale indipendentemente dai retry."""
    meter, collect = metric_reader
    request = httpx.Request("GET", "http://upstream/lookup")
    unavailable = httpx.HTTPStatusError(
        "indisponibile", request=request, response=httpx.Response(503, request=request)
    )
    attempts = {
        "success": [None],
        "recover": [unavailable, None],
        "exhausted": [unavailable] * 3,
    }
    handler = AsyncMock(side_effect=attempts[scenario])
    wall_time = 1_800_000_000_000_000_000
    message.headers["sent_at"] = datetime.fromtimestamp(
        wall_time / 1e9 - 0.5, UTC
    ).isoformat()
    monotonic_time = 0

    async def backoff(delay: float) -> None:
        """Avanza l'orologio controllato dell'intera attesa del retry."""
        nonlocal monotonic_time
        monotonic_time += round(delay * 1e9)

    monkeypatch.setattr(worker_module, "time_ns", lambda: wall_time)
    monkeypatch.setattr(worker_module, "monotonic_ns", lambda: monotonic_time)
    monkeypatch.setattr(worker_module.asyncio, "sleep", backoff)
    await Worker(broker, handler, meter=meter).handle_message(message)

    points = collect()
    assert {
        point.attributes["outcome"]: point.value
        for point in points["lab.worker.deliveries"]
    } == {"ack": ack, "reject": reject}
    assert points["lab.worker.retries.scheduled"][0].value == retry
    for metric, seconds in (
        ("lab.worker.delivery.latency", 0.5),
        ("lab.worker.initial.wait", 0),
        ("lab.worker.settlement.duration", (0, 0.25, 0.75)[retry]),
    ):
        (point,) = points[metric]
        assert point.attributes == {}
        assert point.count == 1 and point.sum == pytest.approx(seconds)
        assert point.explicit_bounds == DURATION_BUCKETS


@pytest.mark.parametrize("sent_at", [None, "invalido", "9999-12-31T12:00:00+00:00"])
@pytest.mark.asyncio
async def test_invalid_or_future_timestamp_omits_only_latency(
    broker, message, metric_reader, sent_at
):
    """Un header inutilizzabile lascia misurabili le durate locali e l'esito."""
    meter, collect = metric_reader
    if sent_at is not None:
        message.headers["sent_at"] = sent_at
    await Worker(broker, AsyncMock(), meter=meter).handle_message(message)
    points = collect()
    assert "lab.worker.delivery.latency" not in points
    assert points["lab.worker.initial.wait"][0].count == 1
    assert points["lab.worker.settlement.duration"][0].count == 1
    message.ack.assert_awaited_once()


@pytest.mark.parametrize("interruption", ["cancelled", "uncertain"])
@pytest.mark.asyncio
async def test_interruption_has_no_settlement_metrics(
    broker, message, metric_reader, interruption
):
    """Una consegna interrotta o incerta non entra nei totali degli esiti."""
    meter, collect = metric_reader
    handler = AsyncMock()
    worker = Worker(broker, handler, meter=meter)
    if interruption == "cancelled":
        handler.side_effect = asyncio.CancelledError
        with pytest.raises(asyncio.CancelledError):
            await worker.handle_message(message)
    else:
        message.ack.side_effect = TimeoutError
        await worker.handle_message(message)

    points = collect()
    assert points["lab.worker.initial.wait"][0].count == 1
    assert "lab.worker.settlement.duration" not in points
    assert all(point.value == 0 for point in points["lab.worker.deliveries"])


@pytest.mark.asyncio
async def test_disabled_export_does_not_create_exporter(monkeypatch):
    """Il worker locale può restare privo di endpoint delle metriche."""
    monkeypatch.setattr("observability_lab.metrics.OTLPMetricExporter", None)
    async with export_worker_metrics(Settings(otlp_metrics_endpoint=None)) as meter:
        meter.create_counter("test").add(1)
