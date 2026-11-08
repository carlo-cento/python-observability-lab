"""La conferma del consumer deve riflettere elaborazione, errori e interruzioni."""

import asyncio
from unittest.mock import AsyncMock

import pytest

from observability_lab.messaging import Broker
from observability_lab.worker import Worker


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
    worker = Worker(broker)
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
    worker = Worker(broker)
    worker.consumer_tag = "test"
    async with asyncio.timeout(0.5):
        await worker.stop()
    await worker.handle_message(message)
    message.ack.assert_not_awaited()
    message.reject.assert_not_awaited()
