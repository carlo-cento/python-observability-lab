"""La conferma del consumer deve riflettere elaborazione, errori e interruzioni."""

import asyncio
from contextlib import asynccontextmanager
from unittest.mock import AsyncMock, PropertyMock, call

import httpx
import pytest
from aio_pika.exceptions import ChannelInvalidStateError
from opentelemetry.trace import SpanKind, StatusCode
from pydantic import ValidationError
from redis.asyncio import Redis

from observability_lab import worker as worker_module
from observability_lab.http_client import open_http_client
from observability_lab.messaging import Broker
from observability_lab.settings import Settings
from observability_lab.worker import Worker


@pytest.mark.parametrize(
    ("failure", "retried"),
    [
        (502, True),
        (503, True),
        (504, True),
        (500, False),
        (429, False),
        (httpx.ReadTimeout("timeout"), True),
        (httpx.ConnectError("connessione chiusa"), True),
        (httpx.RemoteProtocolError("risposta interrotta"), True),
        (httpx.LocalProtocolError("richiesta invalida"), False),
        (ValueError("risultato invalido"), False),
    ],
)
@pytest.mark.asyncio
async def test_worker_retries_only_transient_http_errors(
    broker, message, monkeypatch, failure, retried
):
    """Applica l'attesa soltanto agli errori transitori prima del settlement."""
    if isinstance(failure, int):
        request = httpx.Request("GET", "http://upstream/lookup")
        response = httpx.Response(failure, request=request)
        failure = httpx.HTTPStatusError("errore", request=request, response=response)
    sleep = AsyncMock()
    monkeypatch.setattr(worker_module.asyncio, "sleep", sleep)
    handler = AsyncMock(side_effect=[failure, None])
    await Worker(broker, handler).handle_message(message)
    if retried:
        assert handler.await_count == 2
        sleep.assert_awaited_once_with(0.25)
        message.ack.assert_awaited_once()
        message.reject.assert_not_awaited()
    else:
        handler.assert_awaited_once()
        sleep.assert_not_awaited()
        message.ack.assert_not_awaited()
        message.reject.assert_awaited_once_with(requeue=False)


@pytest.mark.asyncio
async def test_exhausted_retry_budget_records_each_attempt(
    broker, message, monkeypatch, tracing, consumer
):
    """Due attese e tre tentativi terminano con un solo reject della consegna."""
    sleep = AsyncMock()
    monkeypatch.setattr(worker_module.asyncio, "sleep", sleep)
    handler = AsyncMock(side_effect=httpx.ReadTimeout("upstream lento"))
    async with consumer(Worker(broker, handler)) as callback:
        await callback(message)
    assert handler.await_count == 3
    assert sleep.await_args_list == [call(0.25), call(0.5)]
    message.reject.assert_awaited_once_with(requeue=False)
    message.ack.assert_not_awaited()
    spans = tracing[1].get_finished_spans()
    delivery = next(span for span in spans if span.kind == SpanKind.CONSUMER)
    attempts = [span for span in spans if span.name == "process_check"]
    assert [span.attributes["lab.attempt"] for span in attempts] == [1, 2, 3]
    assert all(span.parent.span_id == delivery.context.span_id for span in attempts)
    assert all(span.status.status_code == StatusCode.ERROR for span in spans)
    assert delivery.attributes["lab.attempts"] == 3


@pytest.mark.asyncio
async def test_retry_wait_releases_slot_and_cancellation_leaves_delivery_unsettled(
    broker, message, monkeypatch
):
    """Un secondo messaggio avanza mentre il primo attende e può essere interrotto."""
    broker.settings.worker_concurrency = 1
    waiting = asyncio.Event()

    async def pause(delay):
        """Tiene sospeso soltanto il retry del primo messaggio."""
        waiting.set()
        await asyncio.Event().wait()

    monkeypatch.setattr(worker_module.asyncio, "sleep", pause)
    handler = AsyncMock(side_effect=[httpx.ReadTimeout("lento"), None])
    worker = Worker(broker, handler)
    other = type(message)(
        **{**vars(message), "message_id": "message-2", "ack": AsyncMock()}
    )
    task = asyncio.create_task(worker.handle_message(message))
    try:
        await asyncio.wait_for(waiting.wait(), 1)
        await asyncio.wait_for(worker.handle_message(other), 1)
        other.ack.assert_awaited_once()
    finally:
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
    message.ack.assert_not_awaited()
    message.reject.assert_not_awaited()


@pytest.mark.asyncio
async def test_retry_skips_delivery_with_a_closed_channel(
    broker, message, monkeypatch, tracing, consumer, caplog
):
    """Il canale chiuso interrompe il retry e lascia la consegna senza settlement."""
    monkeypatch.setattr(worker_module.asyncio, "sleep", AsyncMock())
    monkeypatch.setattr(
        type(message),
        "channel",
        PropertyMock(side_effect=ChannelInvalidStateError),
        raising=False,
    )
    handler = AsyncMock(side_effect=httpx.ReadTimeout("lento"))
    async with consumer(Worker(broker, handler)) as callback:
        await callback(message)
    handler.assert_awaited_once()
    message.ack.assert_not_awaited()
    message.reject.assert_not_awaited()

    spans = tracing[1].get_finished_spans()
    delivery = next(span for span in spans if span.kind == SpanKind.CONSUMER)
    attempts = [span for span in spans if span.name == "process_check"]
    assert [span.attributes["lab.attempt"] for span in attempts] == [1]
    assert delivery.attributes["lab.attempts"] == 1
    assert delivery.status.status_code == StatusCode.ERROR
    events = [event.name for event in delivery.events]
    assert events.index("retry_scheduled") < events.index("retry_interrupted")
    assert "settlement_uncertain" not in events
    (interrupted,) = [
        event for event in delivery.events if event.name == "retry_interrupted"
    ]
    assert dict(interrupted.attributes) == {
        "lab.attempt": 1,
        "lab.retry.reason": "channel_closed",
    }
    (logged,) = [
        record.event_fields
        for record in caplog.records
        if record.getMessage() == "retry_interrupted"
    ]
    assert (logged["reason"], logged["attempt"]) == ("channel_closed", 1)
    assert "settlement_uncertain" not in caplog.messages


@pytest.fixture
def redis_client(monkeypatch):
    """Sostituisce il client Redis con un pool osservabile senza rete."""
    client = AsyncMock(spec=Redis)
    client.__aenter__.return_value = client
    client.execute_command = AsyncMock(return_value=None)
    client.set = AsyncMock(return_value=True)
    constructor = []

    def from_url(url, **options):
        """Registra opzioni e invocazioni del costruttore nel worker."""
        constructor.append((url, options))
        return client

    monkeypatch.setattr(Redis, "from_url", from_url)
    return client, constructor


@pytest.mark.asyncio
async def test_worker_reuses_http_client_and_drains_before_closing(
    broker, message, tracing, monkeypatch, redis_client
):
    """Due consegne condividono entrambi i client fino alla fine del drenaggio."""
    redis, constructor = redis_client
    registered, in_flight, finish = asyncio.Event(), asyncio.Event(), asyncio.Event()
    observed = {}
    calls = []

    async def respond(request):
        """Lascia la seconda chiamata in volo mentre viene richiesto lo stop."""
        calls.append(request)
        if len(calls) == 2:
            in_flight.set()
            await finish.wait()
        return httpx.Response(200, json={"code": "ABC123", "result": "ok"})

    @asynccontextmanager
    async def shared_client(settings, *, tracer_provider):
        """Osserva il client reale con un trasporto isolato dalla rete."""
        async with open_http_client(
            settings,
            tracer_provider=tracer_provider,
            transport=httpx.MockTransport(respond),
        ) as client:
            observed["client"] = client
            yield client

    @asynccontextmanager
    async def shared_broker(settings, service, *, tracer):
        """Sostituisce soltanto il trasporto AMQP del processo worker."""
        broker.tracer = tracer
        yield broker

    async def consume(*args, **kwargs):
        """Segnala che il callback reale è disponibile al test."""
        registered.set()
        return "test"

    monkeypatch.setattr(worker_module, "open_http_client", shared_client)
    monkeypatch.setattr(worker_module, "open_broker", shared_broker)
    monkeypatch.setattr(worker_module, "configure_logging", lambda service: None)
    broker.queue.consume.side_effect = consume
    stop = asyncio.Event()
    running = asyncio.create_task(
        worker_module.run_worker(
            broker.settings, stop, tracer_provider=tracing[0]["worker"]
        )
    )
    await asyncio.wait_for(registered.wait(), timeout=1)
    callback = broker.queue.consume.await_args.args[0]
    try:
        await callback(message)
        second = asyncio.create_task(callback(message))
        await asyncio.wait_for(in_flight.wait(), timeout=1)
        stop.set()
        await asyncio.sleep(0)
        assert not observed["client"].is_closed
        redis.__aexit__.assert_not_awaited()
        assert not running.done()
        finish.set()
        await asyncio.wait_for(second, timeout=1)
        await asyncio.wait_for(running, timeout=1)
    finally:
        finish.set()
        stop.set()
        await asyncio.wait_for(running, timeout=1)
    assert len(calls) == 2
    assert observed["client"].is_closed
    assert redis.execute_command.await_count == redis.set.await_count == 2
    redis.__aexit__.assert_awaited_once()
    ((url, options),) = constructor
    assert url == str(broker.settings.redis_url)
    assert options["socket_connect_timeout"] == options["socket_timeout"] == 0.25
    assert options["retry"].get_retries() == 0


@pytest.mark.parametrize("failure", ["broker", "consumer"])
@pytest.mark.asyncio
async def test_startup_failure_closes_http_client(
    broker, tracing, monkeypatch, failure, redis_client
):
    """I client vengono chiusi anche se l'avvio AMQP fallisce."""
    redis, _ = redis_client
    observed = {}

    @asynccontextmanager
    async def shared_client(settings, *, tracer_provider):
        """Conserva il client per osservarne la chiusura dopo l'errore."""
        async with open_http_client(
            settings, tracer_provider=tracer_provider
        ) as client:
            observed["client"] = client
            yield client

    @asynccontextmanager
    async def failing_broker(settings, service, *, tracer):
        """Fallisce durante una delle due fasi di avvio AMQP."""
        if failure == "broker":
            raise ConnectionError("broker non disponibile")
        broker.queue.consume.side_effect = ConnectionError("consumer non disponibile")
        yield broker

    monkeypatch.setattr(worker_module, "open_http_client", shared_client)
    monkeypatch.setattr(worker_module, "open_broker", failing_broker)
    monkeypatch.setattr(worker_module, "configure_logging", lambda service: None)
    with pytest.raises(ConnectionError):
        await worker_module.run_worker(
            broker.settings, asyncio.Event(), tracer_provider=tracing[0]["worker"]
        )
    assert observed["client"].is_closed
    redis.__aexit__.assert_awaited_once()


@pytest.mark.asyncio
async def test_worker_with_zero_ttl_skips_redis(
    broker, tracing, monkeypatch, redis_client
):
    """La modalità HTTP isolata avvia il consumer senza creare il client Redis."""
    redis, constructor = redis_client
    broker.settings.cache_ttl_seconds = 0

    @asynccontextmanager
    async def shared_broker(settings, service, *, tracer):
        """Fornisce il broker simulato fino all'arresto."""
        yield broker

    monkeypatch.setattr(worker_module, "open_broker", shared_broker)
    monkeypatch.setattr(worker_module, "configure_logging", lambda service: None)
    stop = asyncio.Event()
    stop.set()
    await worker_module.run_worker(
        broker.settings, stop, tracer_provider=tracing[0]["worker"]
    )
    assert not constructor
    redis.__aenter__.assert_not_awaited()


@pytest.mark.asyncio
async def test_ack_only_follows_successful_processing(broker: Broker, message) -> None:
    """Un handler ancora in esecuzione mantiene il messaggio senza ack."""
    started, finish = asyncio.Event(), asyncio.Event()

    async def handler(check) -> None:
        """Blocca l'elaborazione per rendere osservabile l'ordine degli eventi."""
        started.set()
        await finish.wait()

    worker = Worker(broker, handler)
    task = asyncio.create_task(worker.handle_message(message))
    await asyncio.wait_for(started.wait(), timeout=1)
    message.ack.assert_not_awaited()
    finish.set()
    await asyncio.wait_for(task, timeout=1)
    message.ack.assert_awaited_once()
    message.reject.assert_not_awaited()


@pytest.mark.parametrize("invalid_body", [True, False])
@pytest.mark.asyncio
async def test_failures_are_rejected_without_requeue(
    broker: Broker, message, invalid_body
) -> None:
    """Contratto invalido ed errore dell'handler comportano lo scarto."""
    handler = AsyncMock(side_effect=ValueError("failure"))
    if invalid_body:
        message.body = b"invalid-json"
    await Worker(broker, handler).handle_message(message)
    message.ack.assert_not_awaited()
    message.reject.assert_awaited_once_with(requeue=False)
    if invalid_body:
        handler.assert_not_awaited()


@pytest.mark.parametrize(
    ("operation", "failure"), [("ack", None), ("reject", ValueError())]
)
@pytest.mark.asyncio
async def test_connection_loss_during_settlement_is_uncertain(
    broker: Broker, message, operation, failure, tracing, consumer, caplog
) -> None:
    """Un guasto durante ack o reject registra un solo settlement incerto."""
    getattr(message, operation).side_effect = ConnectionError()
    async with consumer(Worker(broker, AsyncMock(side_effect=failure))) as callback:
        await callback(message)
    if operation == "ack":
        message.ack.assert_awaited_once()
        message.reject.assert_not_awaited()
    else:
        message.reject.assert_awaited_once_with(requeue=False)
        message.ack.assert_not_awaited()
    delivery = next(
        span
        for span in tracing[1].get_finished_spans()
        if span.kind == SpanKind.CONSUMER
    )
    assert delivery.status.status_code == StatusCode.ERROR
    events = [event.name for event in delivery.events]
    assert events.count("settlement_uncertain") == 1
    assert "retry_interrupted" not in events
    assert caplog.messages.count("settlement_uncertain") == 1
    assert "retry_interrupted" not in caplog.messages


@pytest.mark.asyncio
async def test_cancelled_processing_leaves_message_unacked(
    broker: Broker, message
) -> None:
    """L'interruzione del processo lascia al broker la possibilità di riconsegnare."""
    started = asyncio.Event()

    async def handler(check) -> None:
        """Simula lavoro interrotto prima del completamento."""
        started.set()
        await asyncio.Event().wait()

    task = asyncio.create_task(Worker(broker, handler).handle_message(message))
    await asyncio.wait_for(started.wait(), timeout=1)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    message.ack.assert_not_awaited()
    message.reject.assert_not_awaited()


@pytest.mark.asyncio
async def test_start_uses_manual_ack_and_configured_prefetch(broker: Broker) -> None:
    """QoS segue la configurazione mentre il settlement resta esplicito."""
    worker = Worker(broker, AsyncMock())
    await worker.start()
    assert (
        broker.channel.set_qos.await_args.kwargs["prefetch_count"]
        == broker.settings.worker_prefetch
    )
    assert broker.queue.consume.await_args.kwargs["no_ack"] is False
    await worker.stop()
    broker.queue.cancel.assert_awaited_once()


@pytest.mark.asyncio
async def test_shutdown_has_deadline_even_when_disconnected(
    broker: Broker, message
) -> None:
    """Lo shutdown può terminare anche quando cancel attende la riconnessione."""

    async def blocked(*args, **kwargs) -> None:
        """Simula il trasporto non disponibile durante la cancellazione del consumer."""
        await asyncio.Event().wait()

    broker.settings.shutdown_timeout = 0.01
    broker.queue.cancel.side_effect = blocked
    worker = Worker(broker, AsyncMock())
    worker.consumer_tag = "test"
    async with asyncio.timeout(0.5):
        await worker.stop()
    await worker.handle_message(message)
    message.ack.assert_not_awaited()
    message.reject.assert_not_awaited()


@pytest.mark.parametrize("limit", [1, 2])
@pytest.mark.asyncio
async def test_handler_concurrency_is_bounded(broker, message, limit):
    """Altri callback ricevuti attendono lo slot senza entrare nell'handler."""
    broker.settings.worker_concurrency = limit
    entered, release = asyncio.Event(), asyncio.Event()
    active = maximum = calls = 0

    async def handler(check):
        """Osserva quante elaborazioni possono restare contemporaneamente attive."""
        nonlocal active, maximum, calls
        active += 1
        calls += 1
        maximum = max(maximum, active)
        if calls == limit:
            entered.set()
        try:
            await release.wait()
        finally:
            active -= 1

    worker = Worker(broker, handler)
    tasks = [asyncio.create_task(worker.handle_message(message)) for _ in range(4)]
    try:
        await asyncio.wait_for(entered.wait(), 1)
        assert calls == limit
        assert len(worker.tasks) == 4
        release.set()
        await asyncio.wait_for(asyncio.gather(*tasks), 1)
    finally:
        release.set()
        await asyncio.gather(*tasks, return_exceptions=True)
    assert maximum == limit
    assert calls == 4
    assert not worker.tasks


@pytest.mark.parametrize("cancel_waiter", [False, True])
@pytest.mark.asyncio
async def test_shutdown_drains_or_cancels_waiting_callbacks(
    broker, message, cancel_waiter
):
    """Lo stop include i callback ricevuti che non hanno ancora uno slot."""
    broker.settings.worker_concurrency = 1
    broker.settings.shutdown_timeout = 0.02 if cancel_waiter else 1
    entered, release = asyncio.Event(), asyncio.Event()
    calls = []

    async def handler(check):
        """Tiene occupato lo slot mentre viene accettata una seconda consegna."""
        calls.append(check.code)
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
    first_task = asyncio.create_task(worker.handle_message(message))
    await asyncio.wait_for(entered.wait(), 1)
    second_task = asyncio.create_task(worker.handle_message(second))
    await asyncio.sleep(0)
    stopping = asyncio.create_task(worker.stop())
    try:
        if not cancel_waiter:
            await asyncio.sleep(0)
            assert not stopping.done()
            release.set()
        await asyncio.wait_for(stopping, 1)
        await asyncio.gather(first_task, second_task, return_exceptions=True)
    finally:
        release.set()
        await asyncio.gather(first_task, second_task, stopping, return_exceptions=True)
    assert calls == ["ABC123"] * (1 if cancel_waiter else 2)
    for delivery in (message, second):
        if cancel_waiter:
            delivery.ack.assert_not_awaited()
        else:
            delivery.ack.assert_awaited_once()
        delivery.reject.assert_not_awaited()
    assert not worker.tasks


@pytest.mark.asyncio
async def test_handler_slot_is_released_before_slow_settlement(broker, message):
    """Un ack lento occupa prefetch ma non impedisce l'uso dello slot handler."""
    broker.settings.worker_concurrency = 1
    ack_started, finish_ack = asyncio.Event(), asyncio.Event()

    async def ack():
        """Mantiene la prima consegna in attesa del settlement."""
        ack_started.set()
        await finish_ack.wait()

    message.ack.side_effect = ack
    other = type(message)(
        **{**vars(message), "ack": AsyncMock(), "reject": AsyncMock()}
    )
    handler = AsyncMock()
    worker = Worker(broker, handler)
    task = asyncio.create_task(worker.handle_message(message))
    try:
        await asyncio.wait_for(ack_started.wait(), 1)
        await asyncio.wait_for(worker.handle_message(other), 1)
        assert handler.await_count == 2
        assert not task.done()
    finally:
        finish_ack.set()
        await task


@pytest.mark.parametrize("failure", ["error", "cancel"])
@pytest.mark.asyncio
async def test_failed_or_cancelled_handler_releases_slot(broker, message, failure):
    """Uno slot resta utilizzabile dopo errore o cancellazione dell'handler."""
    broker.settings.worker_concurrency = 1
    handler = AsyncMock(
        side_effect=[
            ValueError("failure") if failure == "error" else asyncio.CancelledError(),
            None,
        ]
    )
    worker = Worker(broker, handler)
    try:
        await worker.handle_message(message)
    except asyncio.CancelledError:
        assert failure == "cancel"
    await asyncio.wait_for(worker.handle_message(message), 1)
    assert handler.await_count == 2


@pytest.mark.parametrize(
    "values",
    [
        {"worker_prefetch": 0},
        {"worker_prefetch": -1},
        {"worker_prefetch": 65536},
        {"worker_concurrency": 0},
        {"worker_concurrency": -1},
        {"worker_max_attempts": 0},
        {"worker_retry_delay_seconds": 0},
        {"worker_retry_delay_seconds": float("inf")},
    ],
)
def test_worker_limits_must_be_positive(values):
    """I limiti di elaborazione e retry richiedono valori positivi e finiti."""
    with pytest.raises(ValidationError):
        Settings(_env_file=None, **values)


def test_worker_limits_are_independent_and_read_environment(monkeypatch):
    """Un prefetch inferiore alla concorrenza resta una configurazione valida."""
    monkeypatch.setenv("LAB_WORKER_PREFETCH", "1")
    monkeypatch.setenv("LAB_WORKER_CONCURRENCY", "3")
    settings = Settings(_env_file=None)
    assert (settings.worker_prefetch, settings.worker_concurrency) == (1, 3)
