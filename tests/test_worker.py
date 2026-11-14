"""La conferma del consumer deve riflettere elaborazione, errori e interruzioni."""

import asyncio
from contextlib import asynccontextmanager
from unittest.mock import AsyncMock

import httpx
import pytest

from observability_lab import worker as worker_module
from observability_lab.http_client import open_http_client
from observability_lab.messaging import Broker
from observability_lab.worker import Worker


@pytest.mark.asyncio
async def test_worker_reuses_http_client_and_drains_before_closing(
    broker, message, tracing, monkeypatch
):
    """Due consegne usano lo stesso client, mantenuto aperto durante il drenaggio."""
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


@pytest.mark.parametrize("failure", ["broker", "consumer"])
@pytest.mark.asyncio
async def test_startup_failure_closes_http_client(
    broker, tracing, monkeypatch, failure
):
    """Il client viene chiuso anche se l'avvio AMQP fallisce."""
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


@pytest.mark.asyncio
async def test_connection_loss_during_ack_does_not_reject(
    broker: Broker, message
) -> None:
    """Un ack incerto non viene seguito da un reject su un canale diverso."""
    message.ack.side_effect = ConnectionError()
    await Worker(broker, AsyncMock()).handle_message(message)
    message.ack.assert_awaited_once()
    message.reject.assert_not_awaited()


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
async def test_start_uses_manual_ack_and_prefetch_one(broker: Broker) -> None:
    """Il primo passo limita a uno i messaggi in volo, senza ack automatici."""
    worker = Worker(broker, AsyncMock())
    await worker.start()
    assert broker.channel.set_qos.await_args.kwargs["prefetch_count"] == 1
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
