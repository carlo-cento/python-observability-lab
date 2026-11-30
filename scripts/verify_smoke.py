"""Segue una richiesta riuscita in uno stack Compose avviato con i default."""

from uuid import uuid4

from verify_step1 import (
    API,
    publish,
    request_json,
    wait_consumed,
    wait_empty,
    wait_until,
    wait_worker,
)
from verify_step2 import CONSUMER, JAEGER, span_named
from verify_step5 import verify_trace
from verify_step7 import GRAFANA, verify_grafana, wait_indexed_events


def main() -> None:
    """Verifica pubblicazione, ack, cache e correlazione con la trace Jaeger."""
    wait_until(lambda: request_json(API + "/openapi.json")[0] == 200, "API pronta")
    wait_until(
        lambda: request_json(GRAFANA + "/api/health")[0] == 200, "Grafana pronta"
    )
    wait_worker()
    wait_empty()

    message_id = publish(f"SMOKE-{uuid4().hex}")
    print(f"OK HTTP 202, message_id={message_id}")
    wait_consumed(message_id)
    print(f"OK ack, coda vuota, message_id={message_id}")

    trace = verify_trace(message_id, "miss")
    trace_id = trace["traceId"].zfill(32)
    consumer_id = span_named(trace, CONSUMER)["spanId"].zfill(16)
    (ack,) = wait_indexed_events("message_id", message_id, "message_acked")
    assert ack["TraceId"] == trace_id, ack
    assert ack["SpanId"] == consumer_id, ack
    assert ack["Resource.service.name"] == "worker", ack
    verify_grafana(message_id, trace_id, event="message_acked", level="INFO")
    print(f"OK ack correlato allo span consumer: {JAEGER}/trace/{trace_id}")


if __name__ == "__main__":
    main()
