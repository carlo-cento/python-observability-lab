"""Collauda retry, dead-lettering e riconsegna su uno stack Compose dedicato."""

import json
from itertools import pairwise
from uuid import uuid4

from verify_step1 import (
    API,
    compose,
    configure_worker,
    container_state,
    publish,
    queue_state,
    request_json,
    wait_empty,
    wait_until,
    wait_worker,
    worker_overrides,
)
from verify_step2 import (
    CONSUMER,
    HTTP_SERVER,
    PROCESSING,
    PRODUCER,
    SERVER,
    assert_http_chain,
    assert_log_context,
    assert_parent,
    attributes,
    find_trace,
    matches_operation,
    span_named,
)
from verify_step3 import (
    DLQ,
    UPSTREAM_SETTINGS,
    assert_error,
    configure_upstream,
    wait_dead_letter,
    worker_events,
)
from verify_step5 import publish_and_ack, verify_trace

OPERATIONS = {SERVER, PRODUCER, CONSUMER, PROCESSING, HTTP_SERVER}
WORKER_SCENARIO = {
    "LAB_CACHE_TTL_SECONDS": "0",
    "LAB_WORKER_MAX_ATTEMPTS": "3",
    "LAB_WORKER_RETRY_DELAY_SECONDS": "0.25",
    "LAB_SHUTDOWN_TIMEOUT": "5",
}


def scenario(*, status: int = 200, delay: int = 100, initial_failures: int = 0) -> None:
    """Ricrea upstream con uno scenario riproducibile e azzera il contatore."""
    configure_upstream(
        {
            "LAB_UPSTREAM_STATUS_CODE": str(status),
            "LAB_UPSTREAM_DELAY_MS": str(delay),
            "LAB_UPSTREAM_FAIL_FIRST_REQUESTS": str(initial_failures),
        }
    )


def settled_events(message_id: str, expected: str) -> list[dict]:
    """Attende il settlement dello specifico messaggio e richiede un solo esito."""
    wait_until(
        lambda: any(event["event"] == expected for event in worker_events(message_id)),
        f"{expected} per {message_id}",
    )
    wait_empty()
    events = worker_events(message_id)
    assert [
        event["event"]
        for event in events
        if event["event"] in ("message_acked", "message_rejected")
    ] == [expected], events
    return events


def verify_attempts(
    trace: dict, delivery: dict, outcomes: list[str], *, cache: bool = False
) -> None:
    """Controlla numero, esiti, parent e operazioni reali di ciascun tentativo."""
    attempts = sorted(
        (
            span
            for span in trace["spans"]
            if matches_operation(span, PROCESSING)
            and span.get("parentSpanId") == delivery["spanId"]
        ),
        key=lambda span: int(attributes(span)["lab.attempt"]),
    )
    assert [int(attributes(span)["lab.attempt"]) for span in attempts] == list(
        range(1, len(outcomes) + 1)
    ), attempts
    assert int(attributes(delivery)["lab.attempts"]) == len(outcomes), delivery
    for attempt, outcome in zip(attempts, outcomes, strict=True):
        assert_parent(attempt, delivery)
        client, _ = assert_http_chain(trace, attempt)
        assert attributes(attempt)["lab.outcome"] == outcome, attempt
        if outcome == "failure":
            assert_error(attempt)
            assert_error(client)
        commands = [
            span
            for span in trace["spans"]
            if span.get("parentSpanId") == attempt["spanId"]
            and attributes(span).get("db.system.name") == "redis"
        ]
        operations = [attributes(span)["db.operation.name"] for span in commands]
        expected = ["GET", "SET"] if outcome == "success" else ["GET"]
        assert sorted(operations) == (expected if cache else []), commands
        assert attributes(attempt)["lab.cache.lookup"] == (
            "miss" if cache else "disabled"
        )
        for command in commands:
            assert_parent(command, attempt)

    for index, (previous, current) in enumerate(pairwise(attempts), start=1):
        elapsed_ms = (
            int(current["startTimeUnixNano"]) - int(previous["endTimeUnixNano"])
        ) / 1e6
        assert elapsed_ms >= 250 * index - 10, elapsed_ms


def verify_retry(
    code: str, outcomes: list[str], error_type: str, *, cache=False
) -> None:
    """Verifica un recupero o un reject definitivo con i timer predefiniti."""
    message_id = publish(code)
    recovered = outcomes[-1] == "success"
    expected = "message_acked" if recovered else "message_rejected"
    events = settled_events(message_id, expected)
    assert [
        event["redelivered"] for event in events if event["event"] == "message_received"
    ] == [False]
    retries = [event for event in events if event["event"] == "retry_scheduled"]
    assert [event["attempt"] for event in retries] == list(range(1, len(outcomes)))
    assert [event["retry_delay_ms"] for event in retries] == [
        250 * index for index in range(1, len(outcomes))
    ]
    assert all(event["error_type"] == error_type for event in retries), retries
    if not recovered:
        failure = next(
            event for event in events if event["event"] == "processing_failed"
        )
        assert failure["error_type"] == error_type and failure["attempt"] == len(
            outcomes
        )
        wait_dead_letter(message_id, code)
    span_count = 3 + 3 * len(outcomes) + (len(outcomes) + 1 if cache else 0)
    trace = find_trace(message_id, "api", OPERATIONS, minimum_spans=span_count)
    assert len(trace["spans"]) == span_count, trace
    producer = span_named(trace, PRODUCER)
    delivery = span_named(trace, CONSUMER)
    assert_parent(producer, span_named(trace, SERVER))
    assert_parent(delivery, producer)
    assert attributes(delivery)["lab.outcome"] == outcomes[-1]
    assert all(
        event["trace_id"] == trace["traceId"].zfill(32)
        and event["span_id"] == delivery["spanId"].zfill(16)
        for event in retries
    ), retries
    verify_attempts(trace, delivery, outcomes, cache=cache)
    if recovered:
        assert_log_context(message_id, trace, delivery)
    print(
        f"OK {code}: {len(outcomes)} tentativi, {expected}, {span_count} span",
        flush=True,
    )


def verify_redelivery(code: str) -> None:
    """Interrompe il worker in backoff e segue la riconsegna dopo il riavvio."""
    scenario(initial_failures=1)
    configure_worker(
        {
            **WORKER_SCENARIO,
            "LAB_WORKER_RETRY_DELAY_SECONDS": "20",
            "LAB_SHUTDOWN_TIMEOUT": "0.25",
        }
    )
    message_id = publish(code)
    wait_until(
        lambda: any(e["event"] == "retry_scheduled" for e in worker_events(message_id)),
        f"backoff di {message_id}",
    )
    compose("stop", "worker")
    state = container_state("worker")
    assert not state["Running"] and state["ExitCode"] == 0, state
    wait_until(lambda: queue_state().get("messages_ready") == 1, "riconsegna in coda")
    compose("start", "worker")
    wait_worker()
    events = settled_events(message_id, "message_acked")
    deliveries = [event for event in events if event["event"] == "message_received"]
    assert [event["redelivered"] for event in deliveries] == [False, True], deliveries
    assert len({event["request_id"] for event in deliveries}) == 1, deliveries
    trace = find_trace(message_id, "api", OPERATIONS, minimum_spans=10)
    assert len(trace["spans"]) == 10, trace
    consumers = sorted(
        (span for span in trace["spans"] if matches_operation(span, CONSUMER)),
        key=lambda span: attributes(span)["lab.redelivered"],
    )
    first, second = consumers
    producer = span_named(trace, PRODUCER)
    assert_parent(first, producer)
    assert_parent(second, producer)
    assert [attributes(span)["lab.redelivered"] for span in consumers] == [False, True]
    assert any(event["name"] == "processing_cancelled" for event in first["events"])
    verify_attempts(trace, first, ["failure"])
    verify_attempts(trace, second, ["success"])
    assert_log_context(message_id, trace, second)
    print(f"OK riconsegna dopo interruzione del backoff: {message_id}", flush=True)


def main() -> None:
    """Esegue gli scenari e ripristina la configurazione Compose iniziale."""
    config = json.loads(compose("config", "--format", "json"))["services"]
    assert float(config["worker"]["environment"]["LAB_UPSTREAM_TIMEOUT"]) == 2
    initial = {
        key: str(config["upstream"]["environment"][key]) for key in UPSTREAM_SETTINGS
    }
    wait_until(lambda: request_json(API + "/openapi.json")[0] == 200, "API pronta")
    wait_worker()
    wait_empty()
    initial_dead_letters = queue_state(DLQ)["messages_ready"]
    run = uuid4().hex[:8]
    with worker_overrides(WORKER_SCENARIO):
        try:
            scenario(initial_failures=1)
            verify_retry(
                f"STEP6-RECOVERY-{run}", ["failure", "success"], "HTTPStatusError"
            )
            scenario(status=503)
            verify_retry(f"STEP6-503-{run}", ["failure"] * 3, "HTTPStatusError")
            scenario(delay=3500)
            verify_retry(f"STEP6-TIMEOUT-{run}", ["failure"] * 3, "ReadTimeout")
            verify_redelivery(f"STEP6-REDELIVERY-{run}")
            configure_worker({**WORKER_SCENARIO, "LAB_CACHE_TTL_SECONDS": "30"})
            scenario(initial_failures=1)
            code = f"STEP6-CACHE-{run}"
            verify_retry(code, ["failure", "success"], "HTTPStatusError", cache=True)
            verify_trace(publish_and_ack(code), "hit")
            assert queue_state(DLQ)["messages_ready"] == initial_dead_letters + 2
        finally:
            configure_upstream(initial)


if __name__ == "__main__":
    main()
