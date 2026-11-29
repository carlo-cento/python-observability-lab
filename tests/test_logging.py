"""Verifica la correlazione degli eventi tra stdout ed export OTLP."""

import asyncio
import io
import json
import logging
import subprocess
import sys
import threading
from contextlib import asynccontextmanager
from textwrap import dedent
from unittest.mock import Mock

import httpx
import pytest
from opentelemetry._logs import SeverityNumber
from opentelemetry.sdk._logs.export import InMemoryLogRecordExporter

from observability_lab import api, upstream
from observability_lab import logging as lab_logging
from observability_lab.logging import ServiceLogging, export_logs, log_event
from observability_lab.settings import Settings

ENDPOINT = "http://127.0.0.1:4318/v1/logs"
logger = logging.getLogger(__name__)


@pytest.mark.asyncio
async def test_otlp_preserves_the_event_and_its_context(monkeypatch, tracing) -> None:
    """Confronta i due output e verifica che il drenaggio esporti l'ultimo log."""
    exporter = InMemoryLogRecordExporter()
    shutdown = exporter.shutdown

    def observe_shutdown() -> None:
        """Verifica che l'attesa non esegua lo shutdown sull'event loop."""
        assert threading.current_thread() is not threading.main_thread()
        shutdown()

    exporter.shutdown = Mock(side_effect=observe_shutdown)
    factory = Mock(return_value=exporter)
    monkeypatch.setattr(lab_logging, "OTLPLogExporter", factory)
    output = io.StringIO()
    monkeypatch.setattr(sys, "stdout", output)
    providers, _ = tracing
    settings = Settings(otlp_logs_endpoint=ENDPOINT, _env_file=None)
    async with export_logs(ServiceLogging("worker"), settings):
        with providers["worker"].get_tracer("test").start_as_current_span("consume"):
            log_event(
                logger,
                "processing_failed",
                "failure",
                request_id="request",
                message_id="message",
                attempt=3,
                redelivered=False,
                delivery_ms=1.25,
            )
        log_event(logger, "worker_stopped", "success", message_id=None)
        logger.warning("Diagnostica di libreria")
    log_event(logger, "after_shutdown", "success")

    factory.assert_called_once_with(endpoint=ENDPOINT, timeout=2)
    exporter.shutdown.assert_called_once()
    failure, stopped = exporter.get_finished_logs()
    failure_record = failure.log_record
    stdout_failure, stdout_stopped, *_ = map(json.loads, output.getvalue().splitlines())
    assert failure.resource.attributes["service.name"] == stdout_failure["service"]
    assert failure_record.body == stdout_failure["event"] == "processing_failed"
    assert f"{failure_record.trace_id:032x}" == stdout_failure["trace_id"]
    assert f"{failure_record.span_id:016x}" == stdout_failure["span_id"]
    assert failure_record.severity_text == stdout_failure["level"] == "WARNING"
    assert failure_record.severity_number == SeverityNumber.WARN
    assert failure_record.attributes == {
        "outcome": "failure",
        "request_id": "request",
        "message_id": "message",
        "attempt": 3,
        "redelivered": False,
        "delivery_ms": 1.25,
    }
    assert type(failure_record.attributes["redelivered"]) is bool
    assert type(failure_record.attributes["attempt"]) is int
    assert type(failure_record.attributes["delivery_ms"]) is float
    assert stopped.log_record.body == stdout_stopped["event"] == "worker_stopped"
    assert not stopped.log_record.trace_id and "trace_id" not in stdout_stopped
    assert not stopped.log_record.span_id and "span_id" not in stdout_stopped
    assert "message_id" not in stopped.log_record.attributes
    assert stopped.log_record.severity_number == SeverityNumber.INFO


@pytest.mark.parametrize("upstream_export_enabled", [True, False])
@pytest.mark.asyncio
async def test_overlapping_services_keep_their_own_logs(
    upstream_export_enabled, broker, monkeypatch, tracing, capsys
) -> None:
    """Verifica i log HTTP mentre i lifespan si sovrappongono e dopo l'uscita."""
    api_exporter = InMemoryLogRecordExporter()
    upstream_exporter = InMemoryLogRecordExporter()
    monkeypatch.setattr(
        lab_logging,
        "OTLPLogExporter",
        Mock(side_effect=[api_exporter, upstream_exporter]),
    )

    @asynccontextmanager
    async def fake_broker(*args, **kwargs):
        """Rende disponibile il broker simulato per tutto il lifespan dell'API."""
        yield broker

    monkeypatch.setattr(api, "open_broker", fake_broker)
    providers, _ = tracing
    api_app = api.create_app(
        Settings(otlp_logs_endpoint=ENDPOINT, _env_file=None),
        tracer_provider=providers["api"],
    )
    upstream_app = upstream.create_app(
        Settings(
            otlp_logs_endpoint=ENDPOINT if upstream_export_enabled else None,
            upstream_delay_ms=0,
            _env_file=None,
        ),
        tracer_provider=providers["upstream"],
    )
    root = logging.getLogger()
    root_handlers, root_level = root.handlers[:], root.level

    async with (
        api_app.router.lifespan_context(api_app),
        httpx.AsyncClient(
            transport=httpx.ASGITransport(app=api_app), base_url="http://api"
        ) as client,
    ):
        before = await client.post("/checks", json={"codes": ["BEFORE"]})
        async with (
            upstream_app.router.lifespan_context(upstream_app),
            httpx.AsyncClient(
                transport=httpx.ASGITransport(app=upstream_app),
                base_url="http://upstream",
            ) as upstream_client,
        ):
            during, lookup = await asyncio.gather(
                client.post("/checks", json={"codes": ["DURING"]}),
                upstream_client.get("/lookup?code=UPSTREAM"),
            )
        after = await client.post("/checks", json={"codes": ["AFTER"]})
    assert [response.status_code for response in (before, during, after, lookup)] == [
        202,
        202,
        202,
        200,
    ]
    assert root.handlers == root_handlers
    assert root.level == root_level

    api_logs = api_exporter.get_finished_logs()
    assert [log.log_record.attributes["code"] for log in api_logs] == [
        "BEFORE",
        "DURING",
        "AFTER",
    ]
    assert {log.resource.attributes["service.name"] for log in api_logs} == {"api"}
    if upstream_export_enabled:
        (log,) = upstream_exporter.get_finished_logs()
        assert log.log_record.body == "lookup_completed"
        assert log.resource.attributes["service.name"] == "upstream"
    else:
        assert not upstream_exporter.get_finished_logs()

    records = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
    assert sorted(
        (record["service"], record["code"]) for record in records if "code" in record
    ) == [
        ("api", "AFTER"),
        ("api", "BEFORE"),
        ("api", "DURING"),
        ("upstream", "UPSTREAM"),
    ]


@pytest.mark.asyncio
async def test_exporter_starts_only_in_lifespan_with_an_endpoint(monkeypatch) -> None:
    """La costruzione delle app e la modalità stdout lasciano inerte l'export."""
    factory = Mock(side_effect=AssertionError("Export OTLP inatteso"))
    monkeypatch.setattr(lab_logging, "OTLPLogExporter", factory)
    settings = Settings(otlp_logs_endpoint=ENDPOINT, _env_file=None)
    api.create_app(settings)
    upstream.create_app(settings)
    async with export_logs(
        ServiceLogging("worker"), Settings(otlp_logs_endpoint=None, _env_file=None)
    ):
        log_event(logger, "worker_stopped", "success")
    factory.assert_not_called()


@pytest.mark.asyncio
async def test_existing_stdout_handler_resumes_after_last_service(capsys) -> None:
    """Scrive un solo JSON su stdout e riattiva la configurazione preesistente."""
    root = logging.getLogger()
    stdout_handler = logging.StreamHandler(sys.stdout)
    other_output = io.StringIO()
    other_handler = logging.StreamHandler(other_output)
    root.addHandler(stdout_handler)
    root.addHandler(other_handler)
    settings = Settings(otlp_logs_endpoint=None, _env_file=None)
    try:
        async with export_logs(ServiceLogging("api"), settings):
            async with export_logs(ServiceLogging("upstream"), settings):
                log_event(logger, "lookup_completed", "success")
            log_event(logger, "message_published", "success")
        logger.warning("handler riattivato")
    finally:
        root.removeHandler(stdout_handler)
        root.removeHandler(other_handler)
        stdout_handler.close()
        other_handler.close()

    lookup, published, restored = capsys.readouterr().out.splitlines()
    assert json.loads(lookup)["event"] == "lookup_completed"
    assert json.loads(published)["event"] == "message_published"
    assert restored == "handler riattivato"
    assert other_output.getvalue().splitlines() == [
        "lookup_completed",
        "message_published",
        "handler riattivato",
    ]


def test_blocked_log_export_does_not_hold_process_exit() -> None:
    """Una coda bloccata lascia uscire anche il processo dopo cinque secondi."""
    script = dedent(
        """
        import asyncio
        import logging
        import threading
        import time
        from unittest.mock import patch

        from opentelemetry.sdk._logs.export import InMemoryLogRecordExporter

        from observability_lab import logging as lab_logging
        from observability_lab.settings import Settings

        started = threading.Event()

        def blocked_export(batch):
            started.set()
            threading.Event().wait()

        async def main():
            exporter = InMemoryLogRecordExporter()
            exporter.export = blocked_export
            settings = Settings(otlp_logs_endpoint='http://localhost/v1/logs')
            service = lab_logging.ServiceLogging('worker')
            with patch.object(lab_logging, 'OTLPLogExporter', return_value=exporter):
                async with lab_logging.export_logs(service, settings):
                    lab_logging.log_event(logging.getLogger('test'), 'last', 'failure')

        start = time.monotonic()
        asyncio.run(main())
        assert started.is_set()
        print(time.monotonic() - start)
        """
    )
    result = subprocess.run(
        [sys.executable, "-c", script],
        capture_output=True,
        text=True,
        check=True,
        timeout=12,
    )
    *records, elapsed = result.stdout.splitlines()
    assert 4.5 <= float(elapsed) < 8
    assert any(
        json.loads(record)["event"] == "logging_shutdown_timeout" for record in records
    )
