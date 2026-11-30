"""Collauda riuso, scadenza, guasto e recupero di Redis nei container.

Richiede coda vuota, un consumer, TTL di 30 secondi e upstream funzionante.
Ferma Redis durante la prova di guasto e lo riavvia prima di concludere.
"""

import json
from math import ceil
from time import monotonic
from uuid import uuid4

from opentelemetry.proto.trace.v1.trace_pb2 import Span
from verify_step1 import (
    API,
    compose,
    container_state,
    publish,
    queue_state,
    request_json,
    wait_empty,
    wait_until,
    wait_worker,
    was_acked,
)
from verify_step2 import (
    CONSUMER,
    HTTP_SERVER,
    JAEGER,
    PROCESSING,
    PRODUCER,
    SERVER,
    assert_http_chain,
    assert_log_context,
    assert_parent,
    attributes,
    find_trace,
    span_named,
)
from verify_step3 import assert_error, worker_events

from observability_lab.cache import cache_key

EXPECTED_TTL_SECONDS = 30
MAX_TTL_MEASUREMENT_MS = 5000


def publish_and_ack(code: str) -> str:
    """Aspetta l'ack di questa consegna prima di pubblicarne un'altra."""
    message_id = publish(code)
    wait_until(lambda: was_acked(message_id), f"ack del messaggio {message_id}")
    return message_id


def remaining_ttl(code: str) -> int:
    """Legge il TTL effettivo dal server; -2 indica una chiave assente."""
    return int(compose("exec", "-T", "redis", "redis-cli", "PTTL", cache_key(code)))


def assert_cache_failure_log(trace: dict, command: dict) -> None:
    """Collega il log del guasto allo span Redis corrente durante il comando."""
    events = [
        json.loads(line)
        for line in compose(
            "logs", "--no-color", "--no-log-prefix", "worker"
        ).splitlines()
        if line.startswith("{")
    ]
    failures = [
        event
        for event in events
        if event.get("event") == "cache_lookup"
        and event.get("trace_id") == trace["traceId"].zfill(32)
        and event.get("span_id") == command["spanId"].zfill(16)
    ]
    assert len(failures) == 1, failures
    assert failures[0]["cache_lookup"] == "error", failures
    assert failures[0]["error_type"] == attributes(command)["error.type"], failures


def verify_trace(message_id: str, expected: str) -> dict:
    """Verifica catena causale, comandi Redis, esito applicativo e settlement.

    Args:
        message_id: ID del messaggio già confermato dal worker.
        expected: Esito atteso della lettura Redis: ``miss``, ``hit`` o ``error``.

    Returns:
        Trace con gli span verificati, utile per la correlazione con altri segnali.
    """
    count = {"miss": 8, "hit": 5, "error": 7}[expected]
    operations = {SERVER, PRODUCER, CONSUMER, PROCESSING}
    if expected != "hit":
        operations.add(HTTP_SERVER)
    trace = find_trace(message_id, "api", operations, minimum_spans=count)
    assert len(trace["spans"]) == count, trace
    root, producer, consumer, processing = (
        span_named(trace, name) for name in (SERVER, PRODUCER, CONSUMER, PROCESSING)
    )
    assert_parent(producer, root)
    assert_parent(consumer, producer)
    assert_parent(processing, consumer)
    assert attributes(consumer)["messaging.message.id"] == message_id
    assert attributes(consumer)["lab.outcome"] == "success"
    assert attributes(processing)["lab.cache.lookup"] == expected

    commands = {}
    for span in trace["spans"]:
        metadata = attributes(span)
        if metadata.get("db.system.name") == "redis":
            assert span["service"] == "worker" and span["kind"] == Span.SPAN_KIND_CLIENT
            assert_parent(span, processing)
            operation = metadata["db.operation.name"]
            assert operation not in commands, trace
            commands[operation] = span
    assert commands.keys() == ({"GET", "SET"} if expected == "miss" else {"GET"})
    if expected != "hit":
        client, _ = assert_http_chain(trace, processing)
        assert int(commands["GET"]["endTimeUnixNano"]) <= int(
            client["startTimeUnixNano"]
        )
        if expected == "miss":
            assert int(client["endTimeUnixNano"]) <= int(
                commands["SET"]["startTimeUnixNano"]
            )
    if expected == "error":
        assert_error(commands["GET"])
        assert_cache_failure_log(trace, commands["GET"])
    if expected == "miss":
        assert attributes(processing)["lab.cache.store"] == "stored"
    else:
        assert "lab.cache.store" not in attributes(processing), processing
    assert_log_context(message_id, trace, consumer)
    settlements = [
        event["event"]
        for event in worker_events(message_id)
        if event["event"] in ("message_acked", "message_rejected")
    ]
    assert settlements == ["message_acked"], settlements
    print(f"OK cache {expected}, {count} span: {JAEGER}/trace/{trace['traceId']}")
    return trace


def verify_expiry() -> None:
    """Verifica durata della voce, riuso e nuovo miss dopo la scadenza."""
    code = f"STEP5-TTL-{uuid4().hex}"
    started_at = monotonic()
    first = publish_and_ack(code)
    ttl_ms = remaining_ttl(code)
    elapsed_ms = ceil((monotonic() - started_at) * 1000)
    assert elapsed_ms <= MAX_TTL_MEASUREMENT_MS, (
        f"Misura del TTL troppo lenta ({elapsed_ms} ms, "
        f"massimo {MAX_TTL_MEASUREMENT_MS} ms)"
    )
    expected_ms = EXPECTED_TTL_SECONDS * 1000
    # La scrittura cade tra invio e lettura. Un ms copre l'arrotondamento Redis.
    minimum_ms = expected_ms - elapsed_ms - 1
    assert minimum_ms <= ttl_ms <= expected_ms, (
        f"TTL residuo inatteso ({ttl_ms} ms, attesi da {minimum_ms} a {expected_ms} ms)"
    )
    print(f"OK TTL: {ttl_ms} ms residui dopo {elapsed_ms} ms dall'invio")
    second = publish_and_ack(code)
    wait_until(lambda: remaining_ttl(code) == -2, f"scadenza della chiave di {code}")
    third = publish_and_ack(code)
    for message_id, expected in ((first, "miss"), (second, "hit"), (third, "miss")):
        verify_trace(message_id, expected)


def verify_outage() -> None:
    """Verifica fallback e ripristino della cache sullo stesso worker."""
    before = container_state("worker")
    code = f"STEP5-OUTAGE-{uuid4().hex}"
    try:
        compose("stop", "redis")
        verify_trace(publish_and_ack(code), "error")
    finally:
        compose("up", "-d", "--no-deps", "--wait", "--wait-timeout", "30", "redis")
    recovered = publish_and_ack(code)
    reused = publish_and_ack(code)
    verify_trace(recovered, "miss")
    verify_trace(reused, "hit")
    after = container_state("worker")
    for key in ("id", "StartedAt"):
        assert before[key] == after[key], (before, after)


def main() -> None:
    """Controlla i prerequisiti e collauda Redis nel percorso completo."""
    config = json.loads(compose("config", "--format", "json"))["services"]
    assert (
        int(config["worker"]["environment"]["LAB_CACHE_TTL_SECONDS"])
        == EXPECTED_TTL_SECONDS
    )
    assert compose("exec", "-T", "redis", "redis-cli", "ping").strip() == "PONG"
    wait_until(lambda: request_json(API + "/openapi.json")[0] == 200, "API pronta")
    wait_worker()
    state = queue_state()
    assert state.get("messages") == 0 and state.get("consumers") == 1, state
    verify_expiry()
    verify_outage()
    wait_empty()


if __name__ == "__main__":
    main()
