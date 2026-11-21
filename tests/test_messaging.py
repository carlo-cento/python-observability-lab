"""Verifica conferme, instradamento obbligatorio e attese limitate."""

import asyncio
import json
from datetime import datetime
from types import SimpleNamespace

import aio_pika
import pytest
from aio_pika.exceptions import DeliveryError, PublishError
from aiormq import spec

from observability_lab.contracts import CheckRequested
from observability_lab.messaging import Broker, PublicationFailed, build_message


def test_message_has_persistent_delivery_and_transport_metadata() -> None:
    """Gli identificativi e l'istante UTC restano fuori dal contratto di dominio."""
    message = build_message(CheckRequested(code="ABC123"), "request-1", "message-1")
    assert json.loads(message.body) == {"code": "ABC123"}
    assert message.delivery_mode == aio_pika.DeliveryMode.PERSISTENT
    assert message.content_type == "application/json"
    assert message.correlation_id == "request-1"
    assert message.message_id == "message-1"
    assert (
        datetime.fromisoformat(message.headers["sent_at"]).utcoffset().total_seconds()
        == 0
    )


@pytest.mark.asyncio
async def test_publisher_waits_for_ack_and_requires_routing(broker: Broker) -> None:
    """Il publish è atteso con mandatory; non basta scrivere sul socket."""
    await broker.publish(CheckRequested(code="ABC123"), "request-1", "message-1")
    broker.channel.ready.assert_awaited_once()
    arguments = broker.exchange.publish.await_args.kwargs
    assert arguments["mandatory"] is True
    assert arguments["routing_key"] == "check.requested"


@pytest.mark.parametrize(
    ("error", "reason"),
    [
        (
            PublishError(
                SimpleNamespace(delivery=spec.Basic.Return(reply_text="NO_ROUTE")),
                spec.Basic.Return(reply_text="NO_ROUTE"),
            ),
            "unroutable",
        ),
        (DeliveryError(None, spec.Basic.Nack()), "negative_confirmation"),
        (ConnectionError(), "connection_lost"),
        (TimeoutError(), "confirmation_timeout"),
    ],
)
@pytest.mark.asyncio
async def test_publish_errors_are_not_retried(
    broker: Broker, error: Exception, reason: str
) -> None:
    """Gli errori impediscono il successo senza ripubblicare il messaggio."""
    broker.exchange.publish.side_effect = error
    with pytest.raises(PublicationFailed) as failure:
        await broker.publish(CheckRequested(code="ABC123"), "request-1", "message-1")
    assert failure.value.reason == reason
    assert failure.value.outcome == (
        "failed" if reason in ("unroutable", "negative_confirmation") else "unknown"
    )
    broker.exchange.publish.assert_awaited_once()


@pytest.mark.asyncio
async def test_missing_confirmation_is_not_success(broker: Broker) -> None:
    """Un canale senza confirms non deve accidentalmente permettere il 202."""
    broker.exchange.publish.return_value = None
    with pytest.raises(PublicationFailed, match="missing_confirmation"):
        await broker.publish(CheckRequested(code="ABC123"), "request-1", "message-1")


@pytest.mark.asyncio
async def test_timeout_also_bounds_wait_for_reconnection(broker: Broker) -> None:
    """L'attesa di ready non può tenere aperta indefinitamente una richiesta HTTP."""

    async def unavailable() -> None:
        """Simula un canale che non torna mai pronto."""
        await asyncio.Event().wait()

    broker.settings.operation_timeout = 0.01
    broker.channel.ready.side_effect = unavailable
    async with asyncio.timeout(0.5):
        with pytest.raises(PublicationFailed, match="confirmation_timeout"):
            await broker.publish(
                CheckRequested(code="ABC123"), "request-1", "message-1"
            )
    broker.exchange.publish.assert_not_awaited()


@pytest.mark.parametrize("after_send", [False, True])
@pytest.mark.asyncio
async def test_outer_timeout_classifies_whether_publish_was_attempted(
    broker, after_send
):
    """Un timeout prima di publish non ha la stessa incertezza di un confirm perso."""

    async def blocked(*args, **kwargs):
        """Simula attesa illimitata di riconnessione o conferma."""
        await asyncio.Event().wait()

    broker.settings.operation_timeout = 0.01
    if after_send:
        broker.exchange.publish.side_effect = blocked
    else:
        broker.channel.ready.side_effect = blocked
    with pytest.raises(PublicationFailed) as failure:
        await broker.publish(CheckRequested(code="A"), "r", "m")
    assert failure.value.reason == "confirmation_timeout"
    assert failure.value.outcome == ("unknown" if after_send else "failed")
