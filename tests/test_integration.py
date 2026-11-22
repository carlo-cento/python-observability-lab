"""Confini reali HTTP/AMQP; ogni test usa nomi isolati sul broker locale."""

import asyncio
import json
from contextlib import asynccontextmanager
from functools import partial
from unittest.mock import AsyncMock
from urllib.parse import urlsplit
from uuid import uuid4

import aio_pika
import httpx
import pytest
import pytest_asyncio
from opentelemetry.trace import SpanKind
from opentelemetry.trace.propagation.tracecontext import TraceContextTextMapPropagator
from redis.asyncio import Redis

from observability_lab import api, upstream
from observability_lab import worker as worker_module
from observability_lab.cache import cache_key, open_result_cache
from observability_lab.contracts import CheckRequested
from observability_lab.http_client import open_http_client
from observability_lab.messaging import Broker, open_broker
from observability_lab.settings import Settings
from observability_lab.tracing import instrument_amqp
from observability_lab.worker import Worker, process_check

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]


@pytest.mark.parametrize("status", [200, 503])
async def test_real_broker_to_http_upstream(
    real_broker, real_client, tracing, remote_asgi, monkeypatch, status
):
    """Il risultato HTTP determina ack o reject dopo il passaggio nel broker reale."""
    settled = asyncio.Event()
    observed = []

    def record_event(logger, event, outcome, **fields):
        """Osserva il settlement dello specifico messaggio senza consumare la coda."""
        if event in ("message_acked", "message_rejected"):
            observed.append((event, fields["message_id"]))
            settled.set()

    monkeypatch.setattr(worker_module, "log_event", record_event)
    app = upstream.create_app(
        Settings(_env_file=None, upstream_delay_ms=0, upstream_status_code=status),
        tracer_provider=tracing[0]["upstream"],
    )
    response = await real_client.post("/checks", json={"codes": ["ABC123"]})
    assert response.status_code == 202
    with instrument_amqp(tracing[0]["worker"]):
        async with app.router.lifespan_context(app):
            async with open_http_client(
                real_broker.settings,
                tracer_provider=tracing[0]["worker"],
                transport=remote_asgi(app),
            ) as client:
                async with open_broker(
                    real_broker.settings,
                    "integration-worker",
                    tracer=tracing[0]["worker"].get_tracer("test"),
                ) as worker_broker:
                    worker = Worker(
                        worker_broker, partial(process_check, client=client, cache=None)
                    )
                    await worker.start()
                    try:
                        await asyncio.wait_for(settled.wait(), timeout=5)
                    finally:
                        await worker.stop()
    expected = "message_acked" if status == 200 else "message_rejected"
    assert observed == [(expected, response.json()["items"][0]["message_id"])]
    spans = tracing[1].get_finished_spans()
    assert len(spans) == 6
    assert len({s.context.trace_id for s in spans}) == 1
    http = next(s for s in spans if s.kind == SpanKind.CLIENT)
    remote = next(s for s in spans if s.name == "GET /lookup")
    assert remote.parent.span_id == http.context.span_id
    assert remote.parent.is_remote
    assert await real_broker.queue.get(fail=False, timeout=5) is None


@pytest_asyncio.fixture
async def real_broker(tracing):
    """Crea risorse uniche del test e le elimina anche se restano messaggi."""
    suffix = uuid4().hex
    settings = Settings(
        exchange_name=f"lab.tests.{suffix}",
        queue_name=f"lab.tests.{suffix}.worker",
        cache_ttl_seconds=0,
    )
    async with open_broker(
        settings, "integration-test", tracer=tracing[0]["api"].get_tracer("test")
    ) as broker:
        try:
            yield broker
        finally:
            async with asyncio.timeout(settings.operation_timeout):
                await broker.queue.delete(
                    if_unused=False,
                    if_empty=False,
                    timeout=settings.operation_timeout,
                )
                await broker.exchange.delete(timeout=settings.operation_timeout)


@pytest_asyncio.fixture
async def real_client(monkeypatch: pytest.MonkeyPatch, real_broker: Broker, tracing):
    """Esegue il confine HTTP reale con le risorse AMQP isolate del test."""

    @asynccontextmanager
    async def shared_broker(settings, service, *, tracer):
        """Lascia al fixture esterno la chiusura della connessione di test."""
        yield real_broker

    monkeypatch.setattr(api, "open_broker", shared_broker)
    app = api.create_app(real_broker.settings, tracer_provider=tracing[0]["api"])

    class LifespanTransport(httpx.ASGITransport):
        """Separa le fasi con provider AMQP diversi nello stesso processo."""

        async def handle_async_request(self, request):
            """Avvia e chiude il lifespan API per la singola pubblicazione."""
            async with app.router.lifespan_context(app):
                return await super().handle_async_request(request)

    async with httpx.AsyncClient(
        transport=LifespanTransport(app=app), base_url="http://test"
    ) as client:
        yield client


async def test_http_to_broker_to_worker(
    real_broker: Broker, real_client, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Il messaggio attraversa tutti i confini e il worker completa l'ack."""
    acknowledged = asyncio.Event()
    observed = {}

    def record_event(logger, event, outcome, **fields) -> None:
        """Registra l'esito del consumer dopo l'ack, separato dal publish HTTP."""
        if event == "message_acked":
            observed.update(fields)
            acknowledged.set()

    monkeypatch.setattr(worker_module, "log_event", record_event)
    handler = AsyncMock()
    worker = Worker(real_broker, handler)
    await worker.start()
    try:
        response = await real_client.post("/checks", json={"codes": ["ABC123"]})
        assert response.status_code == 202
        await asyncio.wait_for(acknowledged.wait(), timeout=5)
        assert observed["message_id"] == response.json()["items"][0]["message_id"]
        assert observed["request_id"] == response.json()["request_id"]
        handler.assert_awaited_once_with(CheckRequested(code="ABC123"))
    finally:
        await worker.stop()
    assert await real_broker.queue.get(fail=False, timeout=5) is None


async def test_publication_with_worker_stopped(
    real_broker: Broker, real_client
) -> None:
    """Un 202 può precedere il consumo; il messaggio resta in coda e persistente."""
    response = await real_client.post("/checks", json={"codes": ["ABC123"]})
    assert response.status_code == 202
    message = await real_broker.queue.get(timeout=5)
    assert message.message_id == response.json()["items"][0]["message_id"]
    assert message.correlation_id == response.json()["request_id"]
    assert message.delivery_mode == aio_pika.DeliveryMode.PERSISTENT
    assert json.loads(message.body) == {"code": "ABC123"}
    assert "sent_at" in message.headers
    await message.ack()


async def test_unroutable_publish_is_503(real_broker: Broker, real_client) -> None:
    """Senza binding mandatory impedisce il 202 anche se arriva una conferma."""
    await real_broker.queue.unbind(
        real_broker.exchange, routing_key=real_broker.settings.routing_key, timeout=5
    )
    response = await real_client.post("/checks", json={"codes": ["ABC123"]})
    assert response.status_code == 503
    assert response.json()["items"][0]["reason"] == "unroutable"
    assert await real_broker.queue.get(fail=False, timeout=5) is None


async def test_invalid_message_is_discarded(
    real_broker: Broker, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Il JSON invalido viene scartato e la coda resta vuota."""
    rejected = asyncio.Event()

    def record_event(logger, event, outcome, **fields) -> None:
        """Segnala al test il completamento del reject manuale."""
        if event == "message_rejected":
            rejected.set()

    monkeypatch.setattr(worker_module, "log_event", record_event)
    handler = AsyncMock()
    worker = Worker(real_broker, handler)
    await worker.start()
    try:
        await real_broker.exchange.publish(
            aio_pika.Message(
                body=b"invalid-json", delivery_mode=aio_pika.DeliveryMode.PERSISTENT
            ),
            routing_key=real_broker.settings.routing_key,
            mandatory=True,
            timeout=5,
        )
        await asyncio.wait_for(rejected.wait(), timeout=5)
    finally:
        await worker.stop()
    handler.assert_not_awaited()
    assert await real_broker.queue.get(fail=False, timeout=5) is None


async def test_unacked_delivery_returns_after_connection_loss(
    real_broker: Broker,
) -> None:
    """La chiusura prima dell'ack riconsegna il messaggio con lo stesso ID."""
    message_id = str(uuid4())
    await real_broker.publish(CheckRequested(code="ABC123"), str(uuid4()), message_id)
    connection = await aio_pika.connect(
        real_broker.settings.amqp_url.get_secret_value(), timeout=5
    )
    try:
        channel = await connection.channel()
        queue = await channel.declare_queue(
            real_broker.settings.queue_name, passive=True, timeout=5
        )
        first_delivery = await queue.get(timeout=5)
        assert first_delivery.message_id == message_id
        assert not first_delivery.redelivered
        # La chiusura riaccoda la consegna non confermata; non è un retry applicativo.
    finally:
        await connection.close()
    # basic.get può rispondere subito QueueEmpty mentre il broker sta riaccodando.
    # Il consumer attende invece la riconsegna, con un limite esplicito.
    async with real_broker.queue.iterator(timeout=5) as messages:
        message = await anext(messages)
        assert message.message_id == message_id
        assert message.redelivered
        await message.ack()


@pytest.mark.parametrize("propagate", [True, False])
async def test_trace_context_crosses_real_broker(
    real_broker, real_client, tracing, monkeypatch, propagate
) -> None:
    """Due provider e connessioni distinti verificano gli header dopo RabbitMQ."""
    acknowledged = asyncio.Event()

    def record_event(logger, event, outcome, **fields):
        """Segnala il completamento effettivo dell'ack del worker."""
        if event == "message_acked":
            acknowledged.set()

    monkeypatch.setattr(worker_module, "log_event", record_event)
    if not propagate:
        monkeypatch.setattr(
            TraceContextTextMapPropagator, "inject", lambda *args, **kwargs: None
        )
    response = await real_client.post("/checks", json={"codes": ["ABC123"]})
    assert response.status_code == 202
    with instrument_amqp(tracing[0]["worker"]):
        async with open_broker(
            real_broker.settings,
            "integration-worker",
            tracer=tracing[0]["worker"].get_tracer("test"),
        ) as worker_broker:
            worker = Worker(worker_broker, AsyncMock())
            await worker.start()
            try:
                await asyncio.wait_for(acknowledged.wait(), timeout=5)
            finally:
                await worker.stop()

    spans = tracing[1].get_finished_spans()
    assert len(spans) == 4
    server = next(span for span in spans if span.kind == SpanKind.SERVER)
    producer = next(span for span in spans if span.kind == SpanKind.PRODUCER)
    consumer = next(span for span in spans if span.kind == SpanKind.CONSUMER)
    processing = next(span for span in spans if span.name == "process_check")
    assert producer.parent.span_id == server.context.span_id
    assert processing.parent.span_id == consumer.context.span_id
    assert producer.resource.attributes["service.name"] == "api"
    assert consumer.resource.attributes["service.name"] == "worker"
    if propagate:
        assert consumer.parent.span_id == producer.context.span_id
        assert consumer.parent.is_remote
        assert consumer.context.trace_id == producer.context.trace_id
    else:
        assert consumer.parent is None
        assert consumer.context.trace_id != producer.context.trace_id
    assert await real_broker.queue.get(fail=False, timeout=5) is None


@pytest.mark.parametrize(("prefetch", "concurrency"), [(1, 3), (4, 2)])
async def test_real_batch_limits_and_remote_branches(
    real_broker, real_client, tracing, remote_asgi, monkeypatch, prefetch, concurrency
):
    """Broker e semaforo impongono limiti distinti senza confondere i rami."""
    real_broker.settings.worker_prefetch = prefetch
    real_broker.settings.worker_concurrency = concurrency
    response = await real_client.post(
        "/checks", json={"codes": ["A", "B", "A", "C", "D", "E"]}
    )
    assert response.status_code == 202
    received, acked = [], []
    deliveries_ready, slots_busy, release, finished = (
        asyncio.Event() for _ in range(4)
    )
    active = maximum = 0

    def record_event(logger, event, outcome, **fields):
        """Conta consegne e settlement dei soli messaggi del test."""
        if event == "message_received":
            received.append(fields["message_id"])
            if len(received) == prefetch:
                deliveries_ready.set()
        if event == "message_acked":
            acked.append(fields["message_id"])
            if len(acked) == 6:
                finished.set()

    monkeypatch.setattr(worker_module, "log_event", record_event)
    app = upstream.create_app(
        Settings(_env_file=None, upstream_delay_ms=0),
        tracer_provider=tracing[0]["upstream"],
    )
    async with open_http_client(
        real_broker.settings,
        tracer_provider=tracing[0]["worker"],
        transport=remote_asgi(app),
    ) as client:

        async def handler(check):
            """Mantiene occupati gli slot prima di consultare upstream."""
            nonlocal active, maximum
            active += 1
            maximum = max(maximum, active)
            if active == min(prefetch, concurrency):
                slots_busy.set()
            try:
                await release.wait()
                await process_check(check, client=client, cache=None)
            finally:
                active -= 1

        with instrument_amqp(tracing[0]["worker"]):
            real_broker.tracer = tracing[0]["worker"].get_tracer("test")
            worker = Worker(real_broker, handler)
            await worker.start()
            try:
                await asyncio.wait_for(deliveries_ready.wait(), 5)
                await asyncio.wait_for(slots_busy.wait(), 5)
                assert len(received) == prefetch
                assert active == min(prefetch, concurrency)
                assert not acked
                release.set()
                await asyncio.wait_for(finished.wait(), 5)
            finally:
                release.set()
                await worker.stop()
    assert maximum == min(prefetch, concurrency)
    expected = {item["message_id"] for item in response.json()["items"]}
    assert set(acked) == expected and len(acked) == 6
    spans = tracing[1].get_finished_spans()
    assert len(spans) == 31
    assert len({span.context.trace_id for span in spans}) == 1
    root = next(span for span in spans if span.name == "POST /checks")
    for message_id in expected:
        producer = next(
            s
            for s in spans
            if s.kind == SpanKind.PRODUCER
            and s.attributes["messaging.message.id"] == message_id
        )
        consumed = next(
            s
            for s in spans
            if s.kind == SpanKind.CONSUMER
            and s.attributes["messaging.message.id"] == message_id
        )
        assert producer.parent.span_id == root.context.span_id
        assert consumed.parent.span_id == producer.context.span_id
        assert consumed.parent.is_remote
    assert await real_broker.queue.get(fail=False, timeout=5) is None


@pytest.mark.parametrize("scenario", ["miss", "invalid-utf8", "wrongtype", "unicode"])
async def test_real_redis_reuses_result_until_expiry(tracing, scenario):
    """Popola o ripara la voce Redis, poi verifica riuso e scadenza."""
    settings = Settings(cache_ttl_seconds=2)
    redis_url = str(settings.redis_url)
    url_option = {
        "invalid-utf8": "decode_responses=true",
        "unicode": "encoding=ascii",
    }.get(scenario)
    if url_option is not None:
        url = urlsplit(redis_url)
        query = "&".join(filter(None, (url_option, url.query)))
        settings = Settings(
            cache_ttl_seconds=2, redis_url=url._replace(query=query).geturl()
        )
    prefix = "IT-CAFFÈ" if scenario == "unicode" else "IT-CACHE"
    check = CheckRequested(code=f"{prefix}-{uuid4().hex}")
    key = cache_key(check.code).encode("utf-8")
    calls = []

    def lookup(request):
        """Restituisce un risultato valido e conta le richieste HTTP."""
        calls.append(request.url.params["code"])
        return httpx.Response(200, json={"code": check.code, "result": "ok"})

    tracer = tracing[0]["worker"].get_tracer("test")
    async with (
        Redis.from_url(
            redis_url, socket_timeout=1, socket_connect_timeout=1
        ) as observer,
        open_result_cache(settings, tracer) as cache,
        httpx.AsyncClient(
            base_url="http://upstream", transport=httpx.MockTransport(lookup)
        ) as client,
    ):
        try:
            if scenario == "invalid-utf8":
                await observer.set(key, b"\xff", ex=30)
            elif scenario == "wrongtype":
                await observer.rpush(key, "invalid")
            await process_check(check, client=client, cache=cache)
            assert json.loads(await observer.get(key)) == {
                "code": check.code,
                "result": "ok",
            }
            initial_ttl = await observer.pttl(key)
            assert 0 < initial_ttl <= 2000
            await process_check(check, client=client, cache=cache)
            assert calls == [check.code]
            assert 0 < await observer.pttl(key) <= initial_ttl
            async with asyncio.timeout(5):
                while await observer.exists(key):
                    await asyncio.sleep(0.05)
            await process_check(check, client=client, cache=cache)
            assert calls == [check.code, check.code]
            assert await observer.pttl(key) > 0
        finally:
            await observer.delete(key)


async def test_real_batch_can_be_partially_routed(
    real_broker, real_client, monkeypatch
):
    """La perdita del binding dopo il primo confirm non annulla il primo messaggio."""
    publish = real_broker.publish

    async def remove_binding_after_first(*args):
        """Interrompe il routing soltanto dopo una pubblicazione confermata."""
        await publish(*args)
        await real_broker.queue.unbind(
            real_broker.exchange,
            routing_key=real_broker.settings.routing_key,
            timeout=5,
        )

    monkeypatch.setattr(real_broker, "publish", remove_binding_after_first)
    response = await real_client.post("/checks", json={"codes": ["A", "B", "C"]})
    assert response.status_code == 503
    items = response.json()["items"]
    assert [item["status"] for item in items] == [
        "published",
        "failed",
        "not_attempted",
    ]
    assert items[1]["reason"] == "unroutable"
    delivery = await real_broker.queue.get(timeout=5)
    assert delivery.message_id == items[0]["message_id"]
    await delivery.ack()
    assert await real_broker.queue.get(fail=False, timeout=5) is None
