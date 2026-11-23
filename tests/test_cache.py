"""Verifica gli esiti della cache e il loro effetto sul settlement del worker."""

import asyncio
from contextlib import asynccontextmanager
from functools import partial
from types import SimpleNamespace
from unittest.mock import AsyncMock

import httpx
import pytest
from opentelemetry import trace
from opentelemetry.trace import SpanKind, StatusCode
from pydantic import ValidationError
from redis.client import NEVER_DECODE
from redis.exceptions import ConnectionError as RedisConnectionError

from observability_lab import cache as cache_module
from observability_lab.cache import ResultCache
from observability_lab.http_client import open_http_client
from observability_lab.settings import Settings
from observability_lab.worker import Worker, process_check

KEY = b"lab:checks:v1:ABC123"
RESULT = b'{"code":"ABC123","result":"ok"}'


@pytest.fixture
def redis():
    """Fornisce operazioni Redis osservabili con chiave inizialmente assente."""
    return SimpleNamespace(
        execute_command=AsyncMock(return_value=None), set=AsyncMock(return_value=True)
    )


@pytest.fixture
def cached_consumer(broker, redis, tracing, consumer):
    """Apre il consumer instrumentato con Redis e upstream isolati dalla rete."""
    provider = tracing[0]["worker"]

    @asynccontextmanager
    async def receive(*, status=200, body=RESULT, redis_timeout=0.25):
        """Fornisce callback e chiamate HTTP per lo scenario richiesto."""
        requests = []

        def upstream(request):
            """Conta le richieste e risponde con il risultato dello scenario."""
            requests.append(request)
            return httpx.Response(status, content=body)

        settings = Settings(_env_file=None, redis_timeout=redis_timeout)
        cache = ResultCache(redis, settings, provider.get_tracer("test"))
        async with open_http_client(
            settings,
            tracer_provider=provider,
            transport=httpx.MockTransport(upstream),
        ) as client:
            worker = Worker(broker, partial(process_check, client=client, cache=cache))
            async with consumer(worker) as callback:
                yield callback, requests

    return receive


def spans_by_operation(tracing):
    """Raggruppa gli span del singolo handler per operazione Redis."""
    spans = tracing[1].get_finished_spans()
    processing = next(s for s in spans if s.name == "process_check")
    redis_spans = [s for s in spans if s.attributes.get("db.system.name") == "redis"]
    commands = {s.attributes["db.operation.name"]: s for s in redis_spans}
    assert len(commands) == len(redis_spans)
    for span in commands.values():
        assert span.kind == SpanKind.CLIENT
        assert span.parent.span_id == processing.context.span_id
        assert span.context.trace_id == processing.context.trace_id
    return processing, commands


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        (None, "miss"),
        (RESULT, "hit"),
        (b"{", "invalid"),
        (b'{"code":"ALTRO","result":"ok"}', "invalid"),
    ],
)
@pytest.mark.asyncio
async def test_cache_lookup(value, expected, redis, message, tracing, cached_consumer):
    """Solo un hit valido evita HTTP; miss e valore invalido popolano la cache."""
    redis.execute_command.return_value = value
    async with cached_consumer() as (callback, requests):
        await callback(message)
    redis.execute_command.assert_awaited_once_with("GET", KEY, **{NEVER_DECODE: True})
    message.ack.assert_awaited_once()
    message.reject.assert_not_awaited()
    processing, commands = spans_by_operation(tracing)
    assert processing.attributes["lab.cache.lookup"] == expected
    assert commands["GET"].status.status_code == StatusCode.UNSET
    if expected == "hit":
        assert processing.attributes["lab.cache.result"] == "ok"
        assert not requests
        assert commands.keys() == {"GET"}
        redis.set.assert_not_awaited()
    else:
        assert [request.url.params["code"] for request in requests] == ["ABC123"]
        assert processing.attributes["lab.cache.store"] == "stored"
        assert commands.keys() == {"GET", "SET"}
        redis.set.assert_awaited_once_with(KEY, RESULT, ex=30)


@pytest.mark.parametrize("operation", ["get", "set"])
@pytest.mark.parametrize("timeout", [False, True])
@pytest.mark.asyncio
async def test_cache_command_failure(
    operation, timeout, redis, message, tracing, cached_consumer, monkeypatch
):
    """Il solo comando fallito è in errore e il suo log conserva lo span ID."""
    events = []

    def log_event(logger, event, outcome, **fields):
        """Cattura il contesto attivo durante la scrittura del log."""
        span = trace.get_current_span().get_span_context()
        events.append((event, outcome, fields, span))

    async def hang(*args, **kwargs):
        """Lascia scadere la deadline esplicita del comando."""
        await asyncio.Future()

    monkeypatch.setattr(cache_module, "log_event", log_event)
    command = redis.execute_command if operation == "get" else redis.set
    command.side_effect = hang if timeout else RedisConnectionError()
    async with cached_consumer(redis_timeout=0.01) as (callback, requests):
        await callback(message)
    command.assert_awaited_once()
    assert len(requests) == 1
    message.ack.assert_awaited_once()
    message.reject.assert_not_awaited()
    processing, commands = spans_by_operation(tracing)
    assert processing.status.status_code == StatusCode.UNSET
    if operation == "get":
        assert processing.attributes["lab.cache.lookup"] == "error"
        assert commands.keys() == {"GET"}
        redis.set.assert_not_awaited()
    else:
        assert processing.attributes["lab.cache.lookup"] == "miss"
        assert processing.attributes["lab.cache.store"] == "error"
        assert commands.keys() == {"GET", "SET"}
    failed = commands[operation.upper()]
    assert failed.status.status_code == StatusCode.ERROR
    expected_error = "TimeoutError" if timeout else "ConnectionError"
    assert failed.attributes["error.type"] == expected_error
    ((event, _, fields, context),) = [
        entry for entry in events if entry[1] == "failure"
    ]
    assert event == ("cache_lookup" if operation == "get" else "cache_store")
    assert fields["error_type"] == expected_error
    assert context == failed.context


@pytest.mark.parametrize(("status", "attempts"), [(503, 3), (200, 1)])
@pytest.mark.asyncio
async def test_upstream_failure_stays_uncached(
    status, attempts, redis, message, tracing, cached_consumer
):
    """Ogni tentativo consulta la cache senza scrivere errori o risultati invalidi."""
    async with cached_consumer(status=status, body=b"{}") as (callback, requests):
        await callback(message)
    assert len(requests) == attempts
    redis.set.assert_not_awaited()
    message.ack.assert_not_awaited()
    message.reject.assert_awaited_once_with(requeue=False)
    spans = tracing[1].get_finished_spans()
    processing = [span for span in spans if span.name == "process_check"]
    commands = [
        span for span in spans if span.attributes.get("db.system.name") == "redis"
    ]
    assert len(processing) == len(commands) == attempts
    for attempt, (attempt_span, command) in enumerate(
        zip(processing, commands, strict=True), start=1
    ):
        assert attempt_span.attributes["lab.attempt"] == attempt
        assert attempt_span.status.status_code == StatusCode.ERROR
        assert attempt_span.attributes["lab.cache.lookup"] == "miss"
        assert command.parent.span_id == attempt_span.context.span_id


@pytest.mark.parametrize("operation", ["get", "set"])
@pytest.mark.asyncio
async def test_cancelled_redis_command(operation, redis, message, cached_consumer):
    """La cancellazione di un comando lascia la consegna senza settlement."""
    entered = asyncio.Event()

    async def hang(*args, **kwargs):
        """Segnala il comando in corso e aspetta la cancellazione."""
        entered.set()
        await asyncio.Future()

    command = redis.execute_command if operation == "get" else redis.set
    command.side_effect = hang
    async with cached_consumer(redis_timeout=5) as (callback, requests):
        task = asyncio.create_task(callback(message))
        try:
            await asyncio.wait_for(entered.wait(), 1)
        finally:
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
    assert len(requests) == (1 if operation == "set" else 0)
    message.ack.assert_not_awaited()
    message.reject.assert_not_awaited()


@pytest.mark.parametrize(
    "settings",
    [{"redis_timeout": 0}, {"redis_timeout": float("inf")}, {"cache_ttl_seconds": -1}],
)
def test_invalid_redis_settings(settings):
    """Il timeout è positivo e finito e il TTL ammette zero per il bypass."""
    with pytest.raises(ValidationError):
        Settings(_env_file=None, **settings)
