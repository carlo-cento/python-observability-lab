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


@pytest.mark.parametrize(
    "body",
    [
        {},
        {"codes": [" "]},
        {"codes": [123]},
        {"code": "a"},
        {"codes": []},
        {"codes": ["a", ""]},
        {"codes": ["a"] * 21},
        {"codes": "a"},
        {"codes": ["a"], "extra": True},
    ],
)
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
    response = await client.post("/checks", json={"codes": [" ABC123 "]})
    assert response.status_code == 202
    body = response.json()
    UUID(body["request_id"])
    UUID(body["items"][0]["message_id"])
    check, request_id, message_id = broker.publish.await_args.args
    assert check.code == "ABC123"
    assert (request_id, message_id) == (
        body["request_id"],
        body["items"][0]["message_id"],
    )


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
    response = await client.post("/checks", json={"codes": ["ABC123"]})
    assert response.status_code == 503
    assert response.json()["items"][0]["reason"] == reason
    assert (
        response.json()["items"][0]["message_id"] == broker.publish.await_args.args[2]
    )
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
                client.post("/checks", json={"codes": ["ABC123"]})
            )
            await asyncio.wait_for(started.wait(), timeout=1)
            assert not request.done()
            confirmed.set()
            assert (await asyncio.wait_for(request, timeout=1)).status_code == 202


@pytest.mark.parametrize("codes", [[" A ", "B", "A"], ["A"] * 20])
@pytest.mark.asyncio
async def test_batch_preserves_positions_and_unique_message_ids(client, broker, codes):
    """Anche i duplicati hanno identificativi propri e una pubblicazione ciascuno."""
    response = await client.post("/checks", json={"codes": codes})
    assert response.status_code == 202
    body = response.json()
    items = body["items"]
    assert [item["code"] for item in items] == [code.strip() for code in codes]
    assert len({item["message_id"] for item in items}) == len(codes)
    assert all(item["status"] == "published" and "reason" not in item for item in items)
    assert [call.args[1] for call in broker.publish.await_args_list] == [
        body["request_id"]
    ] * len(codes)
    assert [call.args[2] for call in broker.publish.await_args_list] == [
        item["message_id"] for item in items
    ]


@pytest.mark.parametrize("position", [0, 1, 2])
@pytest.mark.parametrize(
    ("reason", "status"),
    [("unroutable", "failed"), ("confirmation_timeout", "unknown")],
)
@pytest.mark.asyncio
async def test_partial_batch_stops_at_first_problem(
    client, broker, position, reason, status
):
    """Un errore conserva i successi precedenti e non tenta i codici successivi."""
    broker.publish.side_effect = [None] * position + [PublicationFailed(reason)]
    response = await client.post("/checks", json={"codes": ["A", "B", "C"]})
    assert response.status_code == 503
    items = response.json()["items"]
    assert [item["status"] for item in items] == (
        ["published"] * position + [status] + ["not_attempted"] * (2 - position)
    )
    assert items[position]["reason"] == reason
    assert all("reason" not in item for i, item in enumerate(items) if i != position)
    assert broker.publish.await_count == position + 1
    assert len({item["message_id"] for item in items}) == 3


@pytest.mark.asyncio
async def test_batch_waits_for_last_confirm_and_does_not_publish_in_parallel(
    client, broker
):
    """Il secondo publish parte dopo il primo confirm e il 202 attende l'ultimo."""
    entered = [asyncio.Event(), asyncio.Event()]
    confirmed = [asyncio.Event(), asyncio.Event()]
    calls = 0

    async def publish(*args):
        """Controlla separatamente la conferma di ciascuna pubblicazione."""
        nonlocal calls
        index = calls
        calls += 1
        entered[index].set()
        await confirmed[index].wait()

    broker.publish.side_effect = publish
    request = asyncio.create_task(client.post("/checks", json={"codes": ["A", "B"]}))
    try:
        await asyncio.wait_for(entered[0].wait(), 1)
        assert not entered[1].is_set()
        confirmed[0].set()
        await asyncio.wait_for(entered[1].wait(), 1)
        assert not request.done()
        confirmed[1].set()
        assert (await asyncio.wait_for(request, 1)).status_code == 202
    finally:
        for event in confirmed:
            event.set()
        await request


@pytest.mark.asyncio
async def test_cancelled_batch_does_not_continue_or_retry(client, broker):
    """La cancellazione dopo un successo non tenta il resto del batch."""
    broker.publish.side_effect = [None, asyncio.CancelledError()]
    with pytest.raises(asyncio.CancelledError):
        await client.post("/checks", json={"codes": ["A", "B", "C"]})
    assert broker.publish.await_count == 2


def test_openapi_documents_batch_and_failure(application):
    """I client vedono i modelli batch e il riepilogo 503 nello schema pubblico."""
    schema = application.openapi()
    operation = schema["paths"]["/checks"]["post"]
    assert "503" in operation["responses"]
    codes = schema["components"]["schemas"]["ChecksRequested"]["properties"]["codes"]
    assert (codes["minItems"], codes["maxItems"]) == (1, 20)
