"""Confini reali HTTP/AMQP; ogni test usa nomi isolati sul broker locale."""

import asyncio
import json
import re
from contextlib import asynccontextmanager
from functools import partial
from unittest.mock import AsyncMock
from urllib.parse import quote, urlsplit
from uuid import uuid4

import aio_pika
import httpx
import pytest
import pytest_asyncio
from opentelemetry.trace import SpanKind, StatusCode
from opentelemetry.trace.propagation.tracecontext import TraceContextTextMapPropagator
from redis.asyncio import Redis

from observability_lab import api, upstream
from observability_lab import worker as worker_module
from observability_lab.broker_setup import configure_dead_letter_queue, open_management
from observability_lab.cache import cache_key, open_result_cache
from observability_lab.contracts import CheckRequested
from observability_lab.http_client import open_http_client
from observability_lab.messaging import Broker, open_broker
from observability_lab.settings import Settings
from observability_lab.tracing import instrument_amqp
from observability_lab.worker import Worker, process_check

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]


@pytest.mark.parametrize(
    ("status", "initial_failures", "attempts"), [(200, 0, 1), (200, 1, 2), (503, 0, 3)]
)
async def test_real_broker_to_http_upstream(
    real_broker,
    real_client,
    tracing,
    remote_asgi,
    monkeypatch,
    status,
    initial_failures,
    attempts,
):
    """Il risultato HTTP determina ack, recupero o inoltro alla DLQ reale."""
    settled = asyncio.Event()
    observed = []

    def record_event(logger, event, outcome, **fields):
        """Osserva il settlement dello specifico messaggio senza consumare la coda."""
        if event in ("message_acked", "message_rejected"):
            observed.append((event, fields["message_id"]))
            settled.set()

    monkeypatch.setattr(worker_module, "log_event", record_event)
    app = upstream.create_app(
        Settings(
            _env_file=None,
            upstream_delay_ms=0,
            upstream_status_code=status,
            upstream_fail_first_requests=initial_failures,
        ),
        tracer_provider=tracing[0]["upstream"],
    )
    response = await real_client.post("/checks", json={"codes": ["ABC123"]})
    assert response.status_code == 202
    assert (await real_broker.queue.declare(timeout=5)).message_count == 1
    await configure_dead_letter_queue(real_broker.settings)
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
    message_id = response.json()["items"][0]["message_id"]
    assert observed == [(expected, message_id)]
    spans = tracing[1].get_finished_spans()
    assert len(spans) == 3 + 3 * attempts
    assert len({s.context.trace_id for s in spans}) == 1
    consumer = next(s for s in spans if s.kind == SpanKind.CONSUMER)
    producer = next(s for s in spans if s.kind == SpanKind.PRODUCER)
    assert consumer.parent.span_id == producer.context.span_id
    assert consumer.attributes["lab.attempts"] == attempts
    assert consumer.attributes["lab.outcome"] == (
        "success" if status == 200 else "failure"
    )
    for index, processing in enumerate(
        (span for span in spans if span.name == "process_check"), start=1
    ):
        assert processing.parent.span_id == consumer.context.span_id
        assert processing.attributes["lab.attempt"] == index
        failed = status == 503 or index <= initial_failures
        assert (processing.status.status_code == StatusCode.ERROR) == failed
        http = next(s for s in spans if s.parent == processing.context)
        remote = next(
            s for s in spans if s.parent and s.parent.span_id == http.context.span_id
        )
        assert http.kind == SpanKind.CLIENT
        assert remote.name == "GET /lookup" and remote.parent.is_remote
    dead_letters = await real_broker.channel.get_queue(
        f"{real_broker.settings.queue_name}.dlq"
    )
    if status == 503:
        await assert_dead_letter(
            real_broker, message_id, response.json()["request_id"], b'{"code":"ABC123"}'
        )
    assert await dead_letters.get(fail=False, timeout=5) is None
    assert await real_broker.queue.get(fail=False, timeout=5) is None


async def assert_dead_letter(
    broker: Broker, message_id: str, request_id: str, body: bytes
):
    """Legge un singolo reject instradato dal broker conservando le identità."""
    queue_name = broker.settings.queue_name
    dead_letters = await broker.channel.get_queue(f"{queue_name}.dlq")
    async with dead_letters.iterator(timeout=5) as messages:
        delivery = await anext(messages)
        assert delivery.message_id == message_id
        assert delivery.correlation_id == request_id
        assert delivery.body == body
        assert delivery.delivery_mode == aio_pika.DeliveryMode.PERSISTENT
        (death,) = delivery.headers["x-death"]
        assert (death["queue"], death["reason"], death["count"]) == (
            queue_name,
            "rejected",
            1,
        )
        await delivery.ack()
    assert await dead_letters.get(fail=False, timeout=5) is None


async def test_dlq_setup_requires_routing_in_the_active_policy(real_broker):
    """Rileva la policy concorrente e conserva il messaggio già in coda."""
    settings = real_broker.settings
    policy_name = f"{settings.queue_name}.ttl"
    async with open_management(settings) as (client, vhost):
        policy_path = f"api/policies/{vhost}/{quote(policy_name, safe='')}"
        policy = {
            "pattern": f"^{re.escape(settings.queue_name)}$",
            "definition": {"message-ttl": 600_000},
            "priority": 20,
            "apply-to": "queues",
        }
        response = await client.put(policy_path, json=policy)
        response.raise_for_status()
        try:
            await real_broker.publish(
                CheckRequested(code="ABC123"), "request-policy", "message-policy"
            )
            with pytest.raises(RuntimeError, match=re.escape(policy_name)):
                await configure_dead_letter_queue(settings)
            assert (await real_broker.queue.declare(timeout=5)).message_count == 1

            policy["definition"].update(
                {
                    "dead-letter-exchange": "",
                    "dead-letter-routing-key": f"{settings.queue_name}.dlq",
                }
            )
            response = await client.put(policy_path, json=policy)
            response.raise_for_status()
            await configure_dead_letter_queue(settings)
            delivery = await real_broker.queue.get(timeout=5)
            assert delivery.message_id == "message-policy"
            await delivery.reject(requeue=False)
            await assert_dead_letter(
                real_broker, "message-policy", "request-policy", b'{"code":"ABC123"}'
            )
        finally:
            response = await client.delete(policy_path)
            response.raise_for_status()


@pytest_asyncio.fixture
async def real_broker(tracing):
    """Crea risorse uniche del test e le elimina anche se restano messaggi."""
    suffix = uuid4().hex
    settings = Settings(
        exchange_name=f"lab.tests.{suffix}",
        queue_name=f"lab.tests.{suffix}.worker",
        cache_ttl_seconds=0,
        worker_retry_delay_seconds=0.01,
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
                async with open_management(settings) as (client, vhost):
                    queue = quote(settings.queue_name, safe="")
                    for path in (
                        f"api/policies/{vhost}/{queue}.dead-letter",
                        f"api/queues/{vhost}/{queue}.dlq",
                    ):
                        response = await client.delete(path)
                        if response.status_code != 404:
                            response.raise_for_status()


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


async def test_invalid_message_is_dead_lettered(
    real_broker: Broker, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Il JSON invalido raggiunge la DLQ senza avviare un tentativo."""
    await configure_dead_letter_queue(real_broker.settings)
    rejected = asyncio.Event()

    def record_event(logger, event, outcome, **fields) -> None:
        """Segnala al test il completamento del reject manuale."""
        if event == "message_rejected":
            rejected.set()

    monkeypatch.setattr(worker_module, "log_event", record_event)
    handler = AsyncMock()
    worker = Worker(real_broker, handler)
    message_id, request_id = str(uuid4()), str(uuid4())
    await worker.start()
    try:
        await real_broker.exchange.publish(
            aio_pika.Message(
                body=b"invalid-json",
                delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
                message_id=message_id,
                correlation_id=request_id,
            ),
            routing_key=real_broker.settings.routing_key,
            mandatory=True,
            timeout=5,
        )
        await asyncio.wait_for(rejected.wait(), timeout=5)
    finally:
        await worker.stop()
    handler.assert_not_awaited()
    await assert_dead_letter(real_broker, message_id, request_id, b"invalid-json")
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


async def test_worker_stop_during_retry_opens_a_new_delivery(
    real_broker, real_client, tracing, monkeypatch
):
    """L'arresto interrompe il backoff e la riconsegna riparte dal tentativo uno."""
    await configure_dead_letter_queue(real_broker.settings)
    real_broker.settings.worker_retry_delay_seconds = 60
    real_broker.settings.shutdown_timeout = 0.1
    retry_scheduled, acknowledged = asyncio.Event(), asyncio.Event()
    deliveries = []

    def record_event(logger, event, outcome, **fields):
        """Distingue il backoff dalla conclusione della seconda consegna."""
        if event == "message_received":
            deliveries.append((fields["message_id"], fields["redelivered"]))
        if event == "retry_scheduled":
            retry_scheduled.set()
        if event == "message_acked":
            acknowledged.set()

    monkeypatch.setattr(worker_module, "log_event", record_event)
    response = await real_client.post("/checks", json={"codes": ["ABC123"]})
    assert response.status_code == 202
    message_id = response.json()["items"][0]["message_id"]
    handler = AsyncMock(side_effect=[httpx.ReadTimeout("lento"), None])
    tracer = tracing[0]["worker"].get_tracer("test")
    with instrument_amqp(tracing[0]["worker"]):
        for event in (retry_scheduled, acknowledged):
            async with open_broker(
                real_broker.settings, "integration-worker", tracer=tracer
            ) as broker:
                worker = Worker(broker, handler)
                await worker.start()
                try:
                    await asyncio.wait_for(event.wait(), 5)
                finally:
                    await worker.stop()

    assert handler.await_count == 2
    assert deliveries == [(message_id, False), (message_id, True)]
    spans = tracing[1].get_finished_spans()
    assert len({span.context.trace_id for span in spans}) == 1
    producer = next(span for span in spans if span.kind == SpanKind.PRODUCER)
    consumers = [span for span in spans if span.kind == SpanKind.CONSUMER]
    assert [span.attributes["lab.redelivered"] for span in consumers] == [False, True]
    assert all(
        span.parent and span.parent.span_id == producer.context.span_id
        for span in consumers
    )
    attempts = [span for span in spans if span.name == "process_check"]
    assert [span.attributes["lab.attempt"] for span in attempts] == [1, 1]
    assert [span.parent for span in attempts] == [span.context for span in consumers]
    dlq = await real_broker.channel.get_queue(f"{real_broker.settings.queue_name}.dlq")
    assert await dlq.get(fail=False, timeout=5) is None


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
