"""Verifica causalità, isolamento e ciclo di vita delle trace senza rete."""

import asyncio
import json
import logging
import subprocess
import sys
import threading
from contextlib import asynccontextmanager
from dataclasses import replace
from datetime import UTC, datetime
from functools import partial
from textwrap import dedent
from unittest.mock import AsyncMock, Mock

import httpx
import pytest
import pytest_asyncio
from opentelemetry import trace
from opentelemetry.sdk.trace.export import SpanExportResult
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from opentelemetry.trace import SpanKind, StatusCode
from opentelemetry.trace.propagation.tracecontext import TraceContextTextMapPropagator

from observability_lab import api, messaging, upstream
from observability_lab import tracing as tracing_module
from observability_lab.contracts import CheckRequested
from observability_lab.http_client import open_http_client
from observability_lab.logging import EventFormatter
from observability_lab.settings import Settings
from observability_lab.tracing import create_provider, export_traces, instrument_amqp
from observability_lab.worker import Worker, process_check

pytestmark = pytest.mark.usefixtures("amqp_methods")


@pytest.mark.parametrize("status", [200, 503])
@pytest.mark.parametrize("propagate", [True, False])
@pytest.mark.asyncio
async def test_trace_reaches_upstream_with_remote_http_parent(
    traced_client,
    broker,
    message,
    tracing,
    remote_asgi,
    status,
    propagate,
    outgoing,
    consumer,
):
    """HTTP resta collegato al worker anche quando manca la propagazione AMQP."""
    broker.settings.worker_max_attempts = 1
    response = await traced_client.post("/checks", json={"codes": ["ABC123"]})
    sent = outgoing()
    message.body, message.headers = sent.body, sent.headers.copy()
    if not propagate:
        message.headers.pop("traceparent")
    app = upstream.create_app(
        Settings(_env_file=None, upstream_delay_ms=0, upstream_status_code=status),
        tracer_provider=tracing[0]["upstream"],
    )
    worker_broker = replace(broker, tracer=tracing[0]["worker"].get_tracer("test"))
    async with app.router.lifespan_context(app):
        async with open_http_client(
            broker.settings,
            tracer_provider=tracing[0]["worker"],
            transport=remote_asgi(app),
        ) as client:
            worker = Worker(worker_broker, partial(process_check, client=client))
            async with consumer(worker) as callback:
                await callback(message)
    assert response.status_code == 202
    spans = tracing[1].get_finished_spans()
    assert len(spans) == 6
    server = next(s for s in spans if s.name == "POST /checks")
    producer = next(s for s in spans if s.kind == SpanKind.PRODUCER)
    consumer = next(s for s in spans if s.kind == SpanKind.CONSUMER)
    processing = next(s for s in spans if s.name == "process_check")
    http = next(s for s in spans if s.kind == SpanKind.CLIENT)
    remote = next(s for s in spans if s.name == "GET /lookup")
    chain = (server, producer, consumer, processing, http, remote)
    if propagate:
        assert len({s.context.trace_id for s in spans}) == 1
        assert consumer.parent.span_id == producer.context.span_id
    else:
        assert consumer.parent is None
        assert server.context.trace_id != consumer.context.trace_id
        assert sum(s.context.trace_id == server.context.trace_id for s in spans) == 2
        assert sum(s.context.trace_id == consumer.context.trace_id for s in spans) == 4
    assert producer.parent.span_id == server.context.span_id
    for parent, child in zip(chain[2:], chain[3:], strict=False):
        assert child.parent.span_id == parent.context.span_id
    assert remote.parent.is_remote
    assert remote.resource.attributes["service.name"] == "upstream"
    assert http.resource.attributes["service.name"] == "worker"
    if status == 200:
        message.ack.assert_awaited_once()
        message.reject.assert_not_awaited()
    else:
        message.reject.assert_awaited_once_with(requeue=False)
        assert all(s.status.status_code == StatusCode.ERROR for s in chain[2:])
    assert not trace.get_current_span().get_span_context().is_valid


@pytest_asyncio.fixture
async def traced_client(monkeypatch, broker, tracing):
    """Usa HTTP reale in processo e il metodo publish con trasporto simulato."""

    @asynccontextmanager
    async def fake_broker(settings, service, *, tracer):
        """Condivide il broker simulato con il tracer dell'API."""
        broker.tracer = tracer
        yield broker

    monkeypatch.setattr(api, "open_broker", fake_broker)
    app = api.create_app(broker.settings, tracer_provider=tracing[0]["api"])

    class LifespanTransport(httpx.ASGITransport):
        """Chiude il producer prima della fase consumer con provider diverso."""

        async def handle_async_request(self, request):
            """Esegue il lifespan reale per la singola richiesta del test."""
            async with app.router.lifespan_context(app):
                return await super().handle_async_request(request)

    async with httpx.AsyncClient(
        transport=LifespanTransport(app=app), base_url="http://test"
    ) as client:
        yield client


def test_building_app_does_not_start_exporter(monkeypatch) -> None:
    """Import e costruzione dell'app non avviano esportazione o thread SDK."""
    exporter = Mock(side_effect=AssertionError("exporter prematuro"))
    start_thread = Mock(side_effect=AssertionError("thread prematuro"))
    monkeypatch.setattr(tracing_module, "OTLPSpanExporter", exporter)
    monkeypatch.setattr(threading.Thread, "start", start_thread)
    api.create_app()
    exporter.assert_not_called()
    start_thread.assert_not_called()


@pytest.mark.asyncio
async def test_exporter_drains_and_shuts_down_off_event_loop(
    monkeypatch, broker
) -> None:
    """Anche l'ultimo span viene esportato e lo shutdown usa un altro thread."""
    observed = {}

    class Exporter(InMemorySpanExporter):
        """Osserva il thread di chiusura senza accedere alla rete."""

        def shutdown(self):
            """Registra la chiusura eseguita dal ciclo di vita del servizio."""
            observed["shutdown_thread"] = threading.get_ident()
            super().shutdown()

    exporter = Exporter()
    factory = Mock(return_value=exporter)
    monkeypatch.setattr(tracing_module, "OTLPSpanExporter", factory)
    provider = create_provider("api")
    async with export_traces(provider, broker.settings):
        with provider.get_tracer("test").start_as_current_span("last"):
            pass
    assert [span.name for span in exporter.get_finished_spans()] == ["last"]
    assert observed["shutdown_thread"] != threading.get_ident()
    factory.assert_called_once_with(
        endpoint=str(broker.settings.otlp_traces_endpoint), timeout=2
    )


def test_blocked_export_does_not_hold_process_exit() -> None:
    """Il processo esce dopo il budget anche se l'export resta bloccato.

    Il sottoprocesso esercita anche la chiusura dell'executor di asyncio;
    verificare soltanto il ritorno della coroutine non rileva la regressione.
    """
    script = dedent(
        """
        import asyncio
        import json
        import threading
        import time
        from unittest.mock import Mock, patch

        from opentelemetry.sdk.trace.export.in_memory_span_exporter import (
            InMemorySpanExporter,
        )
        from observability_lab import tracing
        from observability_lab.settings import Settings

        export_started = threading.Event()

        def blocked_export(spans):
            export_started.set()
            threading.Event().wait()

        async def main():
            exporter = InMemorySpanExporter()
            exporter.export = Mock(side_effect=blocked_export)
            with patch.object(tracing, 'OTLPSpanExporter', return_value=exporter):
                provider = tracing.create_provider('shutdown-test')
                async with tracing.export_traces(provider, Settings(_env_file=None)):
                    with provider.get_tracer('test').start_as_current_span('last'):
                        pass

        started_at = time.monotonic()
        asyncio.run(main())
        print(json.dumps({
            'elapsed': time.monotonic() - started_at,
            'export_started': export_started.is_set(),
        }), flush=True)
        """
    )
    result = subprocess.run(
        [sys.executable, "-c", script],
        capture_output=True,
        text=True,
        check=True,
        timeout=12,
    )
    observed = json.loads(result.stdout)
    assert observed["export_started"]
    assert 4.5 <= observed["elapsed"] < 8
    assert "tracing_shutdown_timeout" in result.stderr


@pytest.mark.asyncio
async def test_exporter_shutdown_error_is_propagated(monkeypatch, broker) -> None:
    """Un errore nello shutdown completato raggiunge il chiamante del lifespan."""
    exporter = InMemorySpanExporter()
    exporter.shutdown = Mock(side_effect=RuntimeError("shutdown failed"))
    monkeypatch.setattr(tracing_module, "OTLPSpanExporter", Mock(return_value=exporter))
    provider = create_provider("api")
    with pytest.raises(RuntimeError, match="shutdown failed"):
        async with export_traces(provider, broker.settings):
            pass
    exporter.shutdown.assert_called_once()


@pytest.mark.asyncio
async def test_failed_export_does_not_fail_publication(monkeypatch, broker) -> None:
    """Un guasto dell'exporter resta nel percorso di telemetria in background."""
    exporter = InMemorySpanExporter()
    exporter.export = Mock(return_value=SpanExportResult.FAILURE)
    monkeypatch.setattr(tracing_module, "OTLPSpanExporter", Mock(return_value=exporter))
    provider = create_provider("api")
    broker.tracer = provider.get_tracer("test")
    async with export_traces(provider, broker.settings):
        with instrument_amqp(provider):
            await broker.publish(CheckRequested(code="ABC123"), "r", "m")
    exporter.export.assert_called_once()


@pytest.mark.asyncio
async def test_startup_failure_closes_tracing(monkeypatch, broker) -> None:
    """Il fallimento iniziale del broker chiude anche le risorse del tracing."""
    exporter = InMemorySpanExporter()
    exporter.shutdown = Mock()
    monkeypatch.setattr(tracing_module, "OTLPSpanExporter", Mock(return_value=exporter))

    @asynccontextmanager
    async def unavailable(settings, service, *, tracer):
        """Simula l'avvio fallito prima di poter offrire un broker."""
        raise ConnectionError("broker non disponibile")
        yield  # pragma: no cover

    monkeypatch.setattr(api, "open_broker", unavailable)
    app = api.create_app(broker.settings)
    with pytest.raises(ConnectionError):
        async with app.router.lifespan_context(app):
            pass
    exporter.shutdown.assert_called_once()


@pytest.mark.asyncio
async def test_http_publish_consume_share_trace(
    traced_client, broker, message, tracing, monkeypatch, outgoing, consumer
) -> None:
    """Il carrier trasporta il producer, non il server o il contesto del callback."""
    original_builder = messaging.build_message

    def build_with_extra_header(*args):
        """Aggiunge un header indipendente che inject deve preservare."""
        outgoing = original_builder(*args)
        outgoing.headers["exercise"] = "preserved"
        return outgoing

    monkeypatch.setattr(messaging, "build_message", build_with_extra_header)
    response = await traced_client.post("/checks", json={"codes": ["ABC123"]})
    assert response.status_code == 202
    sent = outgoing()
    message.body = sent.body
    message.headers = sent.headers.copy()
    message.message_id = sent.message_id
    message.correlation_id = sent.correlation_id
    worker_broker = replace(broker, tracer=tracing[0]["worker"].get_tracer("test"))
    async with consumer(Worker(worker_broker, AsyncMock())) as callback:
        await callback(message)

    spans = tracing[1].get_finished_spans()
    assert len(spans) == 4
    server = next(span for span in spans if span.kind == SpanKind.SERVER)
    producer = next(span for span in spans if span.kind == SpanKind.PRODUCER)
    consumer = next(span for span in spans if span.kind == SpanKind.CONSUMER)
    processing = next(span for span in spans if span.name == "process_check")
    assert len({span.context.trace_id for span in spans}) == 1
    assert producer.parent.span_id == server.context.span_id
    assert consumer.parent.span_id == producer.context.span_id
    assert consumer.parent.is_remote
    assert processing.parent.span_id == consumer.context.span_id
    assert server.resource.attributes["service.name"] == "api"
    assert consumer.resource.attributes["service.name"] == "worker"
    assert processing.resource.attributes["service.name"] == "worker"
    assert sent.headers["exercise"] == "preserved"
    assert "sent_at" in sent.headers
    assert (
        response.json()["items"][0]["message_id"]
        == consumer.attributes["messaging.message.id"]
    )
    assert not trace.get_current_span().get_span_context().is_valid


@pytest.mark.asyncio
async def test_http_accepts_remote_context(traced_client, tracing) -> None:
    """FastAPI estrae il contesto del chiamante e crea un server span figlio."""
    header = f"00-{'a' * 32}-{'b' * 16}-01"
    response = await traced_client.post(
        "/checks",
        json={"codes": ["ABC123"]},
        headers={"traceparent": header, "tracestate": "lab=exercise"},
    )
    assert response.status_code == 202
    server = next(
        span for span in tracing[1].get_finished_spans() if span.kind == SpanKind.SERVER
    )
    assert server.context.trace_id == int("a" * 32, 16)
    assert server.parent.span_id == int("b" * 16, 16)
    assert server.parent.is_remote
    producer = next(
        span
        for span in tracing[1].get_finished_spans()
        if span.kind == SpanKind.PRODUCER
    )
    assert producer.context.trace_state.get("lab") == "exercise"


@pytest.mark.asyncio
async def test_failed_publish_marks_http_and_producer(traced_client, broker, tracing):
    """Una pubblicazione fallita conclude entrambi gli span con stato di errore."""
    broker.channel.transport.basic_publish.side_effect = TimeoutError()
    response = await traced_client.post("/checks", json={"codes": ["ABC123"]})
    assert response.status_code == 503
    spans = tracing[1].get_finished_spans()
    assert len(spans) == 2
    assert all(span.status.status_code == StatusCode.ERROR for span in spans)
    producer = next(span for span in spans if span.kind == SpanKind.PRODUCER)
    assert any(event.name == "exception" for event in producer.events)


@pytest.mark.parametrize("header", [None, "invalid", 123, b"invalid"])
@pytest.mark.asyncio
async def test_missing_or_invalid_context_starts_root_and_restores_ambient(
    broker, message, tracing, header, consumer
) -> None:
    """Un messaggio legacy non eredita il contesto ambientale del callback."""
    if header is not None:
        message.headers["traceparent"] = header
    broker.tracer = tracing[0]["worker"].get_tracer("test")
    with broker.tracer.start_as_current_span("unrelated") as ambient:
        async with consumer(Worker(broker, AsyncMock())) as callback:
            await callback(message)
        assert trace.get_current_span() is ambient
    consumer = next(
        span
        for span in tracing[1].get_finished_spans()
        if span.kind == SpanKind.CONSUMER
    )
    assert consumer.parent is None
    assert consumer.context.trace_id != ambient.get_span_context().trace_id
    message.ack.assert_awaited_once()


@pytest.mark.asyncio
async def test_concurrent_deliveries_keep_their_context(
    broker, message, tracing, consumer
) -> None:
    """Callback sovrapposti mantengono i propri parent e log context separati."""
    incoming = []
    parents = {}
    propagator = TraceContextTextMapPropagator()
    for index in range(2):
        headers = {}
        with broker.tracer.start_as_current_span(f"source-{index}") as parent:
            propagator.inject(headers)
            parents[str(index)] = parent.get_span_context()
        incoming.append(
            type(message)(
                **{
                    **vars(message),
                    "body": json.dumps({"code": str(index)}).encode(),
                    "headers": headers,
                }
            )
        )
    broker.tracer = tracing[0]["worker"].get_tracer("test")
    observed = {}
    both_started = asyncio.Event()

    async def handler(check):
        """Mantiene sovrapposti i callback e osserva il contesto di ciascuno."""
        observed[check.code] = trace.get_current_span().get_span_context().trace_id
        if len(observed) == 2:
            both_started.set()
        await asyncio.wait_for(both_started.wait(), timeout=1)
        assert (
            trace.get_current_span().get_span_context().trace_id == observed[check.code]
        )

    worker = Worker(broker, handler)
    async with consumer(worker) as callback:
        await asyncio.gather(*(callback(item) for item in incoming))
    assert observed == {code: context.trace_id for code, context in parents.items()}
    assert not trace.get_current_span().get_span_context().is_valid
    assert not worker.tasks


@pytest.mark.parametrize("failure", ["invalid_body", "handler", "ack", "reject"])
@pytest.mark.asyncio
async def test_consumption_failures_end_error_spans(
    broker, message, tracing, failure, consumer
) -> None:
    """Gli errori intercettati restano visibili anche quando non vengono rilanciati."""
    broker.tracer = tracing[0]["worker"].get_tracer("test")
    handler = AsyncMock()
    if failure in ("invalid_body", "reject"):
        message.body = b"invalid-json"
    if failure == "handler":
        handler.side_effect = ValueError("handler failed")
    if failure == "ack":
        message.ack.side_effect = ConnectionError("ack uncertain")
    if failure == "reject":
        message.reject.side_effect = ConnectionError("reject uncertain")
    async with consumer(Worker(broker, handler)) as callback:
        await callback(message)
    consumer = next(
        span
        for span in tracing[1].get_finished_spans()
        if span.kind == SpanKind.CONSUMER
    )
    assert consumer.status.status_code == StatusCode.ERROR
    assert any(event.name == "exception" for event in consumer.events)
    assert not trace.get_current_span().get_span_context().is_valid


@pytest.mark.asyncio
async def test_cancelled_consumption_ends_spans_without_settling(
    broker, message, tracing, consumer
) -> None:
    """La cancellazione chiude gli span e lascia il messaggio senza ack/reject."""
    started = asyncio.Event()
    broker.tracer = tracing[0]["worker"].get_tracer("test")

    async def handler(check):
        """Attende fino alla cancellazione richiesta dal test."""
        started.set()
        await asyncio.Event().wait()

    worker = Worker(broker, handler)
    async with consumer(worker) as callback:
        task = asyncio.create_task(callback(message))
        await asyncio.wait_for(started.wait(), timeout=1)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
    spans = tracing[1].get_finished_spans()
    assert len(spans) == 2
    assert all(span.status.status_code == StatusCode.ERROR for span in spans)
    message.ack.assert_not_awaited()
    message.reject.assert_not_awaited()
    assert not worker.tasks
    assert not trace.get_current_span().get_span_context().is_valid


@pytest.mark.parametrize("sent_at", [None, "bad", "2026-11-08T10:00:00", 123])
@pytest.mark.asyncio
async def test_invalid_sent_at_does_not_fail_processing(
    broker, message, tracing, sent_at, consumer
) -> None:
    """Timestamp mancanti o invalidi omettono la stima senza scartare il messaggio."""
    message.headers["sent_at"] = sent_at
    async with consumer(Worker(broker, AsyncMock())) as callback:
        await callback(message)
    consumer = next(
        span
        for span in tracing[1].get_finished_spans()
        if span.kind == SpanKind.CONSUMER
    )
    assert "lab.delivery_latency_ms" not in consumer.attributes
    message.ack.assert_awaited_once()


@pytest.mark.asyncio
async def test_delivery_timing_and_processing_events(
    broker, message, tracing, monkeypatch, consumer
) -> None:
    """L'attesa prima della ricezione è leggibile senza allungare lo span producer."""
    received_at = int(datetime(2026, 11, 8, 10, 0, 5, tzinfo=UTC).timestamp() * 1e9)
    message.headers["sent_at"] = "2026-11-08T10:00:00+00:00"
    monkeypatch.setattr("observability_lab.worker.time_ns", lambda: received_at)
    async with consumer(Worker(broker, AsyncMock())) as callback:
        await callback(message)
    consumer = next(
        span
        for span in tracing[1].get_finished_spans()
        if span.kind == SpanKind.CONSUMER
    )
    assert consumer.attributes["lab.delivery_latency_ms"] == pytest.approx(5000)
    assert consumer.events[0].timestamp == received_at
    assert [event.name for event in consumer.events] == [
        "message_received",
        "processing_started",
        "processing_finished",
        "message_acked",
    ]


def test_json_logs_include_current_ids_only_when_valid(tracing) -> None:
    """I log usano ID esadecimali e non inventano identificativi fuori dagli span."""
    formatter = EventFormatter("worker")
    record = logging.LogRecord("test", logging.INFO, "", 0, "event", (), None)
    with (
        tracing[0]["worker"]
        .get_tracer("test")
        .start_as_current_span("operation") as span
    ):
        payload = json.loads(formatter.format(record))
        context = span.get_span_context()
        assert payload["trace_id"] == format(context.trace_id, "032x")
        assert payload["span_id"] == format(context.span_id, "016x")
    outside = json.loads(formatter.format(record))
    assert "trace_id" not in outside
    assert "span_id" not in outside


@pytest.mark.asyncio
async def test_batch_has_one_remote_branch_per_occurrence(
    traced_client, broker, message, tracing, remote_asgi, consumer
):
    """Tre posizioni, anche uguali, restano tre rami corretti in una sola trace."""
    response = await traced_client.post("/checks", json={"codes": ["A", "B", "A"]})
    assert response.status_code == 202
    incoming = []
    for call in broker.channel.transport.basic_publish.await_args_list:
        args = call.kwargs
        properties = args["properties"]
        incoming.append(
            type(message)(
                **{
                    **vars(message),
                    "body": args["body"],
                    "headers": properties.headers,
                    "message_id": properties.message_id,
                    "correlation_id": properties.correlation_id,
                    "ack": AsyncMock(),
                    "reject": AsyncMock(),
                }
            )
        )
    app = upstream.create_app(
        Settings(_env_file=None, upstream_delay_ms=10),
        tracer_provider=tracing[0]["upstream"],
    )
    broker.tracer = tracing[0]["worker"].get_tracer("test")
    async with open_http_client(
        broker.settings,
        tracer_provider=tracing[0]["worker"],
        transport=remote_asgi(app),
    ) as client:
        async with consumer(
            Worker(broker, partial(process_check, client=client))
        ) as callback:
            await asyncio.gather(*(callback(item) for item in incoming))
    spans = tracing[1].get_finished_spans()
    assert len(spans) == 16
    assert len({span.context.trace_id for span in spans}) == 1
    root = next(span for span in spans if span.name == "POST /checks")
    for item in response.json()["items"]:
        producers = [
            s
            for s in spans
            if s.kind == SpanKind.PRODUCER
            and s.attributes["messaging.message.id"] == item["message_id"]
        ]
        consumers = [
            s
            for s in spans
            if s.kind == SpanKind.CONSUMER
            and s.attributes["messaging.message.id"] == item["message_id"]
        ]
        assert len(producers) == len(consumers) == 1
        producer, consumed = producers[0], consumers[0]
        assert producer.parent.span_id == root.context.span_id
        assert consumed.parent.span_id == producer.context.span_id
        assert consumed.parent.is_remote
        processing = next(
            s
            for s in spans
            if s.parent and s.parent.span_id == consumed.context.span_id
        )
        assert processing.attributes["lab.code"] == item["code"]
        http = next(
            s
            for s in spans
            if s.parent and s.parent.span_id == processing.context.span_id
        )
        remote = next(
            s for s in spans if s.parent and s.parent.span_id == http.context.span_id
        )
        assert remote.parent.is_remote
    assert not trace.get_current_span().get_span_context().is_valid


def test_amqp_instrumentation_restores_process_state_on_failure(tracing):
    """Anche un avvio fallito ripristina wrapper e propagatore del chiamante."""
    from opentelemetry import propagate
    from opentelemetry.instrumentation.aio_pika import AioPikaInstrumentor

    previous = propagate.get_global_textmap()
    with pytest.raises(ValueError):
        with instrument_amqp(tracing[0]["api"]):
            with pytest.raises(RuntimeError, match="gi.* attiva"):
                with instrument_amqp(tracing[0]["worker"]):
                    pass
            raise ValueError("startup")
    assert propagate.get_global_textmap() is previous
    assert not AioPikaInstrumentor().is_instrumented_by_opentelemetry


@pytest.mark.asyncio
async def test_slot_wait_uses_monotonic_clock_despite_wall_clock_change(
    broker, message, tracing, consumer, monkeypatch
):
    """L'attesa dello slot resta corretta anche se l'orologio UTC torna indietro."""
    broker.settings.worker_concurrency = 1
    clock = {"elapsed": 0, "utc": 2_000_000_000}
    monkeypatch.setattr(
        "observability_lab.worker.monotonic_ns", lambda: clock["elapsed"]
    )
    monkeypatch.setattr("observability_lab.worker.time_ns", lambda: clock["utc"])
    entered, release = asyncio.Event(), asyncio.Event()

    async def handler(check):
        """Mantiene il primo slot occupato mentre arriva un altro messaggio."""
        entered.set()
        await release.wait()

    second = type(message)(
        **{
            **vars(message),
            "message_id": "second",
            "ack": AsyncMock(),
            "reject": AsyncMock(),
        }
    )
    worker = Worker(broker, handler)
    async with consumer(worker) as callback:
        first_task = asyncio.create_task(callback(message))
        await asyncio.wait_for(entered.wait(), 1)
        second_task = asyncio.create_task(callback(second))
        await asyncio.sleep(0)
        try:
            assert len(worker.tasks) == 2
            clock.update(elapsed=500_000_000, utc=1_000_000_000)
            release.set()
            await asyncio.wait_for(asyncio.gather(first_task, second_task), 1)
        finally:
            release.set()
            await asyncio.gather(first_task, second_task, return_exceptions=True)
    consumed = next(
        s
        for s in tracing[1].get_finished_spans()
        if s.kind == SpanKind.CONSUMER
        and s.attributes["messaging.message.id"] == "second"
    )
    assert consumed.attributes["lab.worker_wait_ms"] == 500
