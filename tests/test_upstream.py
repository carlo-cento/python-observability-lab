"""Verifica contratto HTTP, scenari deterministici e politica del worker."""

import asyncio
import threading
from functools import partial
from unittest.mock import Mock

import httpx
import pytest
from opentelemetry.trace import SpanKind, StatusCode
from pydantic import ValidationError

from observability_lab import upstream
from observability_lab.http_client import open_http_client
from observability_lab.settings import Settings
from observability_lab.worker import Worker, process_check


@pytest.mark.parametrize("status", [200, 503])
@pytest.mark.asyncio
async def test_upstream_returns_configured_scenario(tracing, monkeypatch, status):
    """Il ritardo precede entrambi gli esiti e il codice mantiene i suoi caratteri."""
    sleep = Mock(wraps=asyncio.sleep)
    monkeypatch.setattr(upstream.asyncio, "sleep", sleep)
    settings = Settings(
        _env_file=None, upstream_delay_ms=25, upstream_status_code=status
    )
    app = upstream.create_app(settings, tracer_provider=tracing[0]["upstream"])
    async with app.router.lifespan_context(app):
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://upstream"
        ) as client:
            response = await client.get("/lookup", params={"code": " a/b ?é&+ "})
    assert response.status_code == status
    assert response.json() == (
        {"code": "a/b ?é&+", "result": "ok"}
        if status == 200
        else {"detail": "Errore upstream simulato"}
    )
    sleep.assert_called_once_with(0.025)
    spans = tracing[1].get_finished_spans()
    assert len(spans) == 1
    assert spans[0].kind == SpanKind.SERVER
    assert (spans[0].status.status_code == StatusCode.ERROR) == (status == 503)


@pytest.mark.parametrize("params", [{}, {"code": " "}, {"code": "A", "extra": "x"}])
@pytest.mark.asyncio
async def test_invalid_lookup_does_not_wait(tracing, monkeypatch, params):
    """La validazione ferma richieste invalide prima dell'attesa simulata."""
    sleep = Mock(side_effect=AssertionError("attesa prematura"))
    monkeypatch.setattr(upstream.asyncio, "sleep", sleep)
    app = upstream.create_app(tracer_provider=tracing[0]["upstream"])
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://upstream"
    ) as client:
        assert (await client.get("/lookup", params=params)).status_code == 422
    sleep.assert_not_called()


@pytest.mark.asyncio
async def test_health_ignores_scenario_and_does_not_create_span(tracing, monkeypatch):
    """Un upstream lento e guasto resta healthy senza generare trace di polling."""
    monkeypatch.setattr(
        upstream.asyncio, "sleep", Mock(side_effect=AssertionError("health lento"))
    )
    app = upstream.create_app(
        Settings(_env_file=None, upstream_delay_ms=60000, upstream_status_code=503),
        tracer_provider=tracing[0]["upstream"],
    )
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://upstream"
    ) as client:
        response = await client.get("/health")
    assert response.status_code == 200
    assert response.json() == {"status": "ok"}
    assert not tracing[1].get_finished_spans()


@pytest.mark.asyncio
async def test_only_valid_lookups_consume_the_initial_failures(tracing):
    """Health e query invalide lasciano intatto il budget dei 503 iniziali."""
    app = upstream.create_app(
        Settings(_env_file=None, upstream_delay_ms=0, upstream_fail_first_requests=2),
        tracer_provider=tracing[0]["upstream"],
    )
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://upstream"
    ) as client:
        assert (await client.get("/health")).status_code == 200
        assert (await client.get("/lookup")).status_code == 422
        responses = await asyncio.gather(
            *(client.get("/lookup", params={"code": str(code)}) for code in range(3))
        )
    assert [response.status_code for response in responses] == [503, 503, 200]


@pytest.mark.parametrize(
    "overrides",
    [
        {"upstream_timeout": 0},
        {"upstream_timeout": float("inf")},
        {"upstream_timeout": float("nan")},
        {"upstream_delay_ms": -1},
        {"upstream_delay_ms": 1.5},
        {"upstream_status_code": 404},
        {"upstream_fail_first_requests": -1},
        {"upstream_base_url": "invalid"},
    ],
)
def test_invalid_upstream_settings_fail_at_startup(overrides):
    """Uno scenario non supportato non raggiunge il servizio in esecuzione."""
    with pytest.raises(ValidationError):
        Settings(_env_file=None, **overrides)


@pytest.mark.parametrize("status", ["200", "503"])
def test_scenario_can_be_configured_from_environment(monkeypatch, status):
    """Le variabili Compose sono stringhe, incluse quelle per lo stato HTTP."""
    monkeypatch.setenv("LAB_UPSTREAM_STATUS_CODE", status)
    monkeypatch.setenv("LAB_UPSTREAM_DELAY_MS", "3500")
    monkeypatch.setenv("LAB_UPSTREAM_TIMEOUT", "2")
    settings = Settings(_env_file=None)
    assert settings.upstream_status_code == int(status)
    assert settings.upstream_delay_ms == 3500
    assert settings.upstream_timeout == 2


def test_building_upstream_does_not_start_threads(monkeypatch):
    """La costruzione dell'app rimane inerte anche senza un provider esterno."""
    monkeypatch.setattr(
        threading.Thread, "start", Mock(side_effect=AssertionError("thread prematuro"))
    )
    monkeypatch.setattr(
        upstream, "export_traces", Mock(side_effect=AssertionError("export prematuro"))
    )
    upstream.create_app()


@pytest.mark.parametrize(
    "scenario",
    [
        "success",
        "http_error",
        "timeout",
        "connection",
        "json",
        "code",
        "result",
        "redirect",
    ],
)
@pytest.mark.asyncio
async def test_worker_calls_once_and_settles_after_http(
    broker, message, tracing, scenario, caplog, consumer
):
    """Con budget di uno, solo una risposta valida consente l'ack."""
    broker.settings.worker_max_attempts = 1
    calls = []

    async def respond(request):
        """Osserva timeout e propagazione senza simulare il comportamento del worker."""
        calls.append(request)
        message.ack.assert_not_awaited()
        assert request.url.params["code"] == "ABC123"
        assert "traceparent" in request.headers
        assert request.extensions["timeout"] == dict.fromkeys(
            ("connect", "read", "write", "pool"), 2
        )
        if scenario == "timeout":
            raise httpx.ReadTimeout("upstream lento", request=request)
        if scenario == "connection":
            raise httpx.ConnectError("upstream spento", request=request)
        if scenario == "json":
            return httpx.Response(200, content=b"not-json")
        status = {"http_error": 503, "redirect": 302}.get(scenario, 200)
        return httpx.Response(
            status,
            headers={"Location": "/elsewhere"},
            json={
                "code": "other" if scenario == "code" else "ABC123",
                "result": "bad" if scenario == "result" else "ok",
            },
        )

    broker.tracer = tracing[0]["worker"].get_tracer("test")
    async with open_http_client(
        broker.settings,
        tracer_provider=tracing[0]["worker"],
        transport=httpx.MockTransport(respond),
    ) as client:
        worker = Worker(broker, partial(process_check, client=client))
        async with consumer(worker) as callback:
            await callback(message)
    assert client.is_closed
    assert len(calls) == 1
    spans = tracing[1].get_finished_spans()
    assert len(spans) == 3
    consumer = next(span for span in spans if span.kind == SpanKind.CONSUMER)
    processing = next(span for span in spans if span.name == "process_check")
    http = next(span for span in spans if span.kind == SpanKind.CLIENT)
    assert http.parent.span_id == processing.context.span_id
    if scenario == "success":
        message.ack.assert_awaited_once()
        message.reject.assert_not_awaited()
        assert processing.attributes["lab.upstream.result"] == "ok"
    else:
        message.ack.assert_not_awaited()
        message.reject.assert_awaited_once_with(requeue=False)
        assert consumer.status.status_code == StatusCode.ERROR
        assert processing.status.status_code == StatusCode.ERROR
        if scenario in ("http_error", "timeout", "connection"):
            assert http.status.status_code == StatusCode.ERROR
        if scenario == "http_error":
            failed = next(
                record for record in caplog.records if record.msg == "processing_failed"
            )
            assert failed.event_fields["http_status_code"] == 503


@pytest.mark.asyncio
async def test_cancelled_http_call_leaves_delivery_unsettled(broker, message, tracing):
    """Una richiesta HTTP cancellata libera il client senza rifiutare la consegna."""
    started = asyncio.Event()

    async def respond(request):
        """Mantiene la chiamata pendente fino alla cancellazione del callback."""
        started.set()
        await asyncio.Event().wait()

    async with open_http_client(
        broker.settings,
        tracer_provider=tracing[0]["worker"],
        transport=httpx.MockTransport(respond),
    ) as client:
        worker = Worker(broker, partial(process_check, client=client))
        task = asyncio.create_task(worker.handle_message(message))
        await asyncio.wait_for(started.wait(), timeout=1)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
    assert client.is_closed
    message.ack.assert_not_awaited()
    message.reject.assert_not_awaited()
