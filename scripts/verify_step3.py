"""Collauda successo, errore HTTP e timeout del worker nei container.

Richiede coda vuota, un consumer, topologia e timeout predefiniti, senza
richieste concorrenti. Disattiva la cache nel worker, ricrea upstream per
cambiare scenario e ripristina i valori iniziali anche in caso di errore.
"""

import json
import os

from verify_step1 import (
    API,
    MANAGEMENT,
    QUEUE,
    compose,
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
    assert_parent,
    connected_trace,
    find_trace,
    span_named,
)

UPSTREAM = f"http://127.0.0.1:{os.getenv('LAB_UPSTREAM_PORT', '8001')}"
UPSTREAM_SETTINGS = (
    "LAB_UPSTREAM_DELAY_MS",
    "LAB_UPSTREAM_STATUS_CODE",
    "LAB_UPSTREAM_FAIL_FIRST_REQUESTS",
)
DLQ = QUEUE + ".dlq"


def worker_events(message_id: str) -> list[dict]:
    """Legge gli eventi JSON del messaggio senza consumare la coda."""
    events = []
    for line in compose("logs", "--no-color", "--no-log-prefix", "worker").splitlines():
        if line.startswith("{"):
            event = json.loads(line)
            if event.get("message_id") == message_id:
                events.append(event)
    return events


def configure_upstream(environment: dict[str, str]) -> None:
    """Ricrea solo upstream con gli override, senza riscrivere il file .env."""
    compose(
        "up",
        "-d",
        "--no-deps",
        "--force-recreate",
        "upstream",
        environment=environment,
    )
    wait_until(lambda: request_json(UPSTREAM + "/health")[0] == 200, "upstream pronto")


def assert_error(span: dict) -> None:
    """Richiede lo stato di errore nello span OTLP JSON restituito da Jaeger."""
    assert span.get("status", {}).get("code") in (2, "STATUS_CODE_ERROR"), span


def wait_dead_letter(message_id: str, code: str) -> None:
    """Ispeziona la copia del messaggio rifiutato, lasciandola nella DLQ."""
    request_id = worker_events(message_id)[0]["request_id"]

    def arrived() -> bool:
        """Attende l'inoltro del broker e verifica metadati e payload."""
        ready = queue_state(DLQ).get("messages_ready", 0)
        if not ready:
            return False
        status, messages = request_json(
            MANAGEMENT + DLQ + "/get",
            {"count": ready, "ackmode": "ack_requeue_true", "encoding": "auto"},
            authenticated=True,
        )
        assert status == 200 and isinstance(messages, list), (status, messages)
        matching = [
            m for m in messages if m["properties"].get("message_id") == message_id
        ]
        if not matching:
            return False
        (delivery,) = matching
        properties = delivery["properties"]
        assert properties["correlation_id"] == request_id, delivery
        assert properties["delivery_mode"] == 2, delivery
        assert json.loads(delivery["payload"]) == {"code": code}, delivery
        (death,) = properties["headers"]["x-death"]
        assert death["queue"] == "lab.checks.worker", death
        assert death["reason"] == "rejected" and death["count"] == 1, death
        return True

    wait_until(arrived, f"messaggio {message_id} in DLQ")


def verify_scenario(status: int, delay_ms: int, *, timeout: bool = False) -> None:
    """Pubblica un messaggio e ne verifica chiamata HTTP, trace e settlement.

    Args:
        status: Risposta configurata in upstream, 200 oppure 503.
        delay_ms: Latenza fissa prima della risposta.
        timeout: Attende ReadTimeout nel worker anziché una risposta HTTP.
    """
    configure_upstream(
        {
            "LAB_UPSTREAM_STATUS_CODE": str(status),
            "LAB_UPSTREAM_DELAY_MS": str(delay_ms),
            "LAB_UPSTREAM_FAIL_FIRST_REQUESTS": "0",
        }
    )
    code = f"STEP3-{status}-{delay_ms}"
    message_id = publish(code)
    if status == 200 and not timeout:
        trace = connected_trace(message_id)
    else:
        wait_until(
            lambda: any(
                e["event"] == "message_rejected" for e in worker_events(message_id)
            ),
            f"reject del messaggio {message_id}",
        )
        wait_empty()
        wait_dead_letter(message_id, code)
        trace = find_trace(
            message_id, "api", {SERVER, PRODUCER, CONSUMER, PROCESSING, HTTP_SERVER}
        )
        assert len(trace["spans"]) == 6, trace
        producer = span_named(trace, PRODUCER)
        consumer = span_named(trace, CONSUMER)
        processing = span_named(trace, PROCESSING)
        assert_parent(producer, span_named(trace, SERVER))
        assert_parent(consumer, producer)
        assert_parent(processing, consumer)
        client, server = assert_http_chain(trace, processing)
        for span in (client, processing, consumer):
            assert_error(span)
        if not timeout:
            assert_error(server)
        failed = next(
            e for e in worker_events(message_id) if e["event"] == "processing_failed"
        )
        assert failed["trace_id"] == trace["traceId"].zfill(32)
        assert failed["span_id"] == consumer["spanId"].zfill(16)
        if timeout:
            assert failed["error_type"] == "ReadTimeout", failed
        else:
            assert failed["http_status_code"] == 503, failed
    processing = span_named(trace, PROCESSING)
    client, server = assert_http_chain(trace, processing)
    duration_ms = (
        int(server["endTimeUnixNano"]) - int(server["startTimeUnixNano"])
    ) / 1e6
    assert duration_ms >= delay_ms - 25, duration_ms
    events = worker_events(message_id)
    expected = "message_rejected" if timeout or status == 503 else "message_acked"
    assert [e["event"] for e in events].count("message_received") == 1, events
    settlements = [
        e["event"]
        for e in events
        if e["event"] in ("message_acked", "message_rejected")
    ]
    assert settlements == [expected], events
    label = "timeout" if timeout else str(status)
    print(f"OK upstream {label}, {delay_ms} ms, un tentativo: {message_id}", flush=True)


def main() -> None:
    """Verifica tre scenari, il recupero e il ripristino dei valori iniziali."""
    config = json.loads(compose("config", "--format", "json"))["services"]
    assert float(config["worker"]["environment"]["LAB_UPSTREAM_TIMEOUT"]) == 2
    initial = {
        key: str(config["upstream"]["environment"][key]) for key in UPSTREAM_SETTINGS
    }
    wait_until(lambda: request_json(API + "/openapi.json")[0] == 200, "API pronta")
    wait_worker()
    state = queue_state()
    assert state.get("messages") == 0 and state.get("consumers") == 1, state
    with worker_overrides(
        {"LAB_CACHE_TTL_SECONDS": "0", "LAB_WORKER_MAX_ATTEMPTS": "1"}
    ):
        try:
            verify_scenario(200, 500)
            verify_scenario(503, 500)
            verify_scenario(200, 3500, timeout=True)
            verify_scenario(200, 500)
        finally:
            configure_upstream(initial)


if __name__ == "__main__":
    main()
