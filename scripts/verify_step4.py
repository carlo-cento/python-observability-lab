"""Collauda batch, concorrenza e attese nei container conservando il volume.

Interrompe e ricrea il worker e cambia temporaneamente lo scenario upstream.
Richiede coda vuota, un consumer, topologia e timeout HTTP predefiniti.
Ripristina la configurazione Compose iniziale senza modificare il file .env.
"""

import json
import time

from verify_step1 import (
    API,
    compose,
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
    matches_operation,
    span_named,
)
from verify_step3 import configure_upstream, worker_events


def configure_worker(environment: dict[str, str]) -> None:
    """Ricrea solo il worker e attende il consumer con i nuovi limiti."""
    compose(
        "up",
        "-d",
        "--no-deps",
        "--force-recreate",
        "worker",
        environment=environment,
    )
    wait_worker()


def maximum_overlap(spans: list[dict]) -> int:
    """Conta gli intervalli attivi, chiudendo prima quelli con estremi coincidenti."""
    endpoints = [
        (int(span[key]), change)
        for span in spans
        for key, change in (("startTimeUnixNano", 1), ("endTimeUnixNano", -1))
    ]
    active = maximum = 0
    for _, change in sorted(endpoints):
        active += change
        maximum = max(maximum, active)
    return maximum


def branch_span(trace: dict, operation: str, message_id: str) -> dict:
    """Trova uno span AMQP del messaggio, rilevando assenze e duplicazioni."""
    spans = [
        span
        for span in trace["spans"]
        if matches_operation(span, operation)
        and attributes(span).get("messaging.message.id") == message_id
    ]
    assert len(spans) == 1, (operation, message_id, spans)
    return spans[0]


def verify_batch(prefetch: int, concurrency: int) -> None:
    """Confronta elaborazione e attese per un backlog di sei messaggi.

    Args:
        prefetch: Limite delle consegne senza settlement.
        concurrency: Limite degli handler attivi nel worker.
    """
    compose("stop", "worker")
    wait_until(lambda: queue_state().get("consumers") == 0, "worker fermo")
    codes = [f"STEP4-{prefetch}-{concurrency}-{index}" for index in range(5)]
    codes.append(codes[0])
    status, body = request_json(API + "/checks", {"codes": codes})
    assert status == 202, (status, body)
    items = body["items"]
    assert len({item["message_id"] for item in items}) == 6, items
    assert [item["code"] for item in items] == codes
    assert all(item["status"] == "published" for item in items)
    # L'attesa nota si somma al trasporto e all'avvio del consumer.
    time.sleep(1)
    configure_worker(
        {
            "LAB_WORKER_PREFETCH": str(prefetch),
            "LAB_WORKER_CONCURRENCY": str(concurrency),
        }
    )
    ids = [item["message_id"] for item in items]
    wait_until(lambda: all(was_acked(mid) for mid in ids), "ack dell'intero batch")
    wait_empty()
    trace = find_trace(
        ids[0],
        "api",
        {SERVER, PRODUCER, CONSUMER, PROCESSING, HTTP_SERVER},
        minimum_spans=31,
    )
    assert len(trace["spans"]) == 31, trace
    root = span_named(trace, SERVER)
    handlers, waits, delivery_times = [], [], []
    for item in items:
        message_id = item["message_id"]
        producer = branch_span(trace, PRODUCER, message_id)
        consumer = branch_span(trace, CONSUMER, message_id)
        assert producer["service"] == "api" and consumer["service"] == "worker"
        assert_parent(producer, root)
        assert_parent(consumer, producer)
        processing = [
            span
            for span in trace["spans"]
            if span["name"] == PROCESSING
            and span.get("parentSpanId") == consumer["spanId"]
        ]
        assert len(processing) == 1, processing
        handler = processing[0]
        assert_parent(handler, consumer)
        assert attributes(handler)["lab.code"] == item["code"]
        assert_http_chain(trace, handler)
        assert_log_context(message_id, trace, consumer)
        metadata = attributes(consumer)
        assert metadata["lab.request_id"] == body["request_id"]
        assert metadata["lab.delivery_latency_ms"] >= 975
        waits.append(metadata["lab.worker_wait_ms"])
        delivery_times.append(metadata["lab.delivery_latency_ms"])
        handlers.append(handler)
        events = worker_events(message_id)
        assert sum(e["event"] == "message_received" for e in events) == 1, events
        settlements = [
            e["event"]
            for e in events
            if e["event"] in ("message_acked", "message_rejected")
        ]
        assert settlements == ["message_acked"], events
    peak = maximum_overlap(handlers)
    assert peak == min(prefetch, concurrency), (prefetch, concurrency, peak)
    if prefetch > concurrency:
        assert max(waits) >= 250, waits
    state = queue_state()
    assert state.get("messages") == 0 and state.get("consumers") == 1, state
    print(
        f"OK batch: prefetch={prefetch}, concorrenza={concurrency}, "
        f"handler sovrapposti={peak}, attesa worker max={max(waits):.0f} ms, "
        f"consegna max={max(delivery_times):.0f} ms\n"
        f"{JAEGER}/trace/{trace['traceId']}",
        flush=True,
    )


def main() -> None:
    """Verifica quattro configurazioni e ripristina upstream e worker iniziali."""
    config = json.loads(compose("config", "--format", "json"))["services"]
    assert float(config["worker"]["environment"]["LAB_UPSTREAM_TIMEOUT"]) == 2
    initial_upstream = {
        key: str(config["upstream"]["environment"][key])
        for key in ("LAB_UPSTREAM_DELAY_MS", "LAB_UPSTREAM_STATUS_CODE")
    }
    initial_worker = {
        key: str(config["worker"]["environment"][key])
        for key in ("LAB_WORKER_PREFETCH", "LAB_WORKER_CONCURRENCY")
    }
    wait_until(lambda: request_json(API + "/openapi.json")[0] == 200, "API pronta")
    wait_worker()
    state = queue_state()
    assert state.get("messages") == 0 and state.get("consumers") == 1, state
    try:
        configure_upstream(
            {"LAB_UPSTREAM_DELAY_MS": "500", "LAB_UPSTREAM_STATUS_CODE": "200"}
        )
        for prefetch, concurrency in ((1, 1), (4, 1), (4, 2), (2, 2)):
            verify_batch(prefetch, concurrency)
    finally:
        try:
            configure_upstream(initial_upstream)
        finally:
            configure_worker(initial_worker)
        wait_empty()


if __name__ == "__main__":
    main()
