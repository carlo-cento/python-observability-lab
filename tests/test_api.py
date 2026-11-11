"""Risposte HTTP legate all'esito della pubblicazione, non al consumo."""

import asyncio
from contextlib import asynccontextmanager
from unittest.mock import AsyncMock
from uuid import UUID

import httpx
import pytest
import pytest_asyncio

from observability_lab import api
from observability_lab.messaging import Broker, PublicationFailed


@pytest.fixture
def application(monkeypatch: pytest.MonkeyPatch, broker: Broker, tracing):
    """Crea l'API con ciclo di vita reale e un publisher senza rete."""
    broker.publish = AsyncMock()

    @asynccontextmanager
    async def fake_broker(settings, service, *, tracer):
        """Condivide il publisher simulato per tutta la durata dell'API."""
        yield broker

    monkeypatch.setattr(api, "open_broker", fake_broker)
    return api.create_app(broker.settings, tracer_provider=tracing[0]["api"])


@pytest_asyncio.fixture
async def client(application):
    """Espone l'API tramite ASGI dopo averne avviato le risorse condivise."""
    async with application.router.lifespan_context(application):
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=application), base_url="http://test"
        ) as client:
            yield client


@pytest.mark.parametrize("body", [{}, {"code": " "}, {"code": 123}, {"codes": ["a"]}])
@pytest.mark.asyncio
async def test_invalid_input_never_publishes(
    client, broker: Broker, body: dict
) -> None:
    """La validazione HTTP deve fermare l'input prima del confine AMQP."""
    assert (await client.post("/checks", json=body)).status_code == 422
    broker.publish.assert_not_awaited()


@pytest.mark.asyncio
async def test_accepted_response_contains_correlated_ids(
    client, broker: Broker
) -> None:
    """Gli identificativi restituiti sono quelli passati alla pubblicazione."""
    response = await client.post("/checks", json={"code": " ABC123 "})
    assert response.status_code == 202
    body = response.json()
    UUID(body["request_id"])
    UUID(body["message_id"])
    check, request_id, message_id = broker.publish.await_args.args
    assert check.code == "ABC123"
    assert (request_id, message_id) == (body["request_id"], body["message_id"])


@pytest.mark.parametrize(
    "reason",
    ["unroutable", "negative_confirmation", "confirmation_timeout", "connection_lost"],
)
@pytest.mark.asyncio
async def test_unconfirmed_publication_returns_503(
    client, broker: Broker, reason: str
) -> None:
    """Un errore conserva gli identificativi per seguire anche gli esiti incerti."""
    broker.publish.side_effect = PublicationFailed(reason)
    response = await client.post("/checks", json={"code": "ABC123"})
    assert response.status_code == 503
    assert response.json()["reason"] == reason
    assert response.json()["message_id"] == broker.publish.await_args.args[2]
    broker.publish.assert_awaited_once()


@pytest.mark.asyncio
async def test_http_response_waits_for_confirmation(
    application, broker: Broker
) -> None:
    """La richiesta resta pendente finché il publisher non conclude l'attesa."""
    started, confirmed = asyncio.Event(), asyncio.Event()

    async def publish(*args) -> None:
        """Segnala l'invio e attende la conferma controllata dal test."""
        started.set()
        await confirmed.wait()

    broker.publish.side_effect = publish
    async with application.router.lifespan_context(application):
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=application), base_url="http://test"
        ) as client:
            request = asyncio.create_task(
                client.post("/checks", json={"code": "ABC123"})
            )
            await asyncio.wait_for(started.wait(), timeout=1)
            assert not request.done()
            confirmed.set()
            assert (await asyncio.wait_for(request, timeout=1)).status_code == 202
