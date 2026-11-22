"""Collauda trace, backlog e guasto del Collector conservando il volume AMQP.

Interrompe temporaneamente worker, Collector, API e upstream. Disattiva la
cache durante le prove e richiede coda vuota, topologia e timeout predefiniti.
"""

import argparse
import json
import os
import time
from datetime import datetime

from opentelemetry.proto.trace.v1.trace_pb2 import Span
from verify_step1 import (
    API,
    compose,
    container_state,
    publish,
    queue_state,
    request_json,
    wait_consumed,
    wait_until,
    wait_worker,
    without_cache,
)

JAEGER = f"http://127.0.0.1:{os.getenv('LAB_JAEGER_PORT', '16686')}"
SERVER = "POST /checks"
PRODUCER = "AMQP producer"
CONSUMER = "AMQP consumer"
PROCESSING = "process_check"
HTTP_SERVER = "GET /lookup"


def matches_operation(span: dict, operation: str) -> bool:
    """Riconosce AMQP da kind e sistema, indipendentemente dal nome dello span."""
    kinds = {PRODUCER: Span.SPAN_KIND_PRODUCER, CONSUMER: Span.SPAN_KIND_CONSUMER}
    if operation in kinds:
        return (
            span["kind"] == kinds[operation]
            and attributes(span).get("messaging.system") == "rabbitmq"
        )
    return span["name"] == operation


def attributes(span: dict) -> dict:
    """Legge gli attributi OTLP JSON, preservandone i valori scalari."""
    return {
        attribute["key"]: next(iter(attribute["value"].values()))
        for attribute in span.get("attributes", [])
    }


def log_context(message_id: str, service: str) -> dict:
    """Trova il contesto nei log dello specifico messaggio, senza cercare in Jaeger."""
    for line in compose("logs", "--no-color", "--no-log-prefix", service).splitlines():
        if line.startswith("{"):
            event = json.loads(line)
            if event.get("message_id") == message_id and "trace_id" in event:
                return event
    return {}


def find_trace(
    message_id: str, service: str, operations: set[str], *, minimum_spans: int = 0
) -> dict:
    """Attende gli span richiesti nella trace del messaggio specifico.

    L'API v3 restituisce OTLP JSON. Il trace ID viene dai log correlati;
    il polling tollera l'esportazione a batch senza usare attese fisse.

    Args:
        message_id: ID applicativo da cercare nei log correlati.
        service: Servizio da cui leggere il contesto nei log, ``api`` o ``worker``.
        operations: Nomi degli span che devono essere già disponibili.
        minimum_spans: Numero minimo di span prima di accettare una trace batch.

    Returns:
        Trace con span e identità dei servizi ricavati dall'OTLP JSON di Jaeger.
    """
    context = log_context(message_id, service)
    assert context, (message_id, service)
    trace_id = context["trace_id"]
    found = {}

    def available() -> bool:
        """Accetta solo una trace che contiene tutti gli span attesi."""
        status, body = request_json(f"{JAEGER}/api/v3/traces/{trace_id}")
        if status == 200:
            spans = [
                {**span, "service": attributes(resource["resource"])["service.name"]}
                for resource in body.get("result", {}).get("resourceSpans", [])
                for scope in resource.get("scopeSpans", [])
                for span in scope.get("spans", [])
            ]
            if len(spans) >= minimum_spans and all(
                any(matches_operation(span, operation) for span in spans)
                for operation in operations
            ):
                found.update(traceId=trace_id, spans=spans)
                return True
        return False

    wait_until(available, f"span {sorted(operations)} per {message_id}")
    return found


def span_named(trace: dict, name: str) -> dict:
    """Richiede uno span unico con il nome atteso, rilevando anche duplicazioni."""
    matches = [span for span in trace["spans"] if matches_operation(span, name)]
    assert len(matches) == 1, (name, len(matches))
    return matches[0]


def assert_parent(child: dict, parent: dict) -> None:
    """Verifica la relazione causale, non soltanto la presenza nella stessa trace."""
    assert child.get("parentSpanId") == parent["spanId"], child
    assert child["traceId"] == parent["traceId"]


def assert_http_chain(trace: dict, processing: dict) -> tuple[dict, dict]:
    """Verifica un solo span client worker e il relativo server upstream."""
    clients = [
        span
        for span in trace["spans"]
        if span["service"] == "worker"
        and span["kind"] == Span.SPAN_KIND_CLIENT
        and span.get("parentSpanId") == processing["spanId"]
        and {"http.method", "http.request.method"}.intersection(attributes(span))
    ]
    assert len(clients) == 1, trace
    client = clients[0]
    servers = [
        span
        for span in trace["spans"]
        if span["service"] == "upstream"
        and span["kind"] == Span.SPAN_KIND_SERVER
        and span.get("parentSpanId") == client["spanId"]
    ]
    assert len(clients) == len(servers) == 1, trace
    server = servers[0]
    assert_parent(client, processing)
    assert_parent(server, client)
    return client, server


def assert_log_context(message_id: str, trace: dict, consumer: dict) -> None:
    """Collega l'ack dello stesso messaggio alla trace e allo span di consumo."""
    for line in compose("logs", "--no-color", "--no-log-prefix", "worker").splitlines():
        if not line.startswith("{"):
            continue
        event = json.loads(line)
        if (
            event.get("event") == "message_acked"
            and event.get("message_id") == message_id
        ):
            assert event["trace_id"] == trace["traceId"].zfill(32)
            assert event["span_id"] == consumer["spanId"].zfill(16)
            return
    raise AssertionError(f"Ack correlato non trovato: {message_id}")


def connected_trace(message_id: str, *, minimum_delay_ms: float = 0) -> dict:
    """Verifica l'intera catena HTTP/AMQP e la stima del tempo di consegna.

    Args:
        message_id: Pubblicazione già confermata dall'API.
        minimum_delay_ms: Attesa minima accumulata con il worker fermo.

    Returns:
        Trace verificata, utile per aprirla nella UI.
    """
    wait_consumed(message_id)
    trace = find_trace(
        message_id, "api", {SERVER, PRODUCER, CONSUMER, PROCESSING, HTTP_SERVER}
    )
    server, producer, consumer, processing = (
        span_named(trace, name) for name in (SERVER, PRODUCER, CONSUMER, PROCESSING)
    )
    assert len(trace["spans"]) == 6, trace["spans"]
    assert_parent(producer, server)
    assert_parent(consumer, producer)
    assert_parent(processing, consumer)
    for span, service, kind in (
        (server, "api", Span.SPAN_KIND_SERVER),
        (producer, "api", Span.SPAN_KIND_PRODUCER),
        (consumer, "worker", Span.SPAN_KIND_CONSUMER),
    ):
        assert span["service"] == service
        assert span["kind"] == kind
    assert processing["service"] == "worker"
    assert_http_chain(trace, processing)
    metadata = attributes(consumer)
    assert metadata["messaging.message.id"] == message_id
    assert metadata["lab.delivery_latency_ms"] >= minimum_delay_ms
    sent = datetime.fromisoformat(metadata["lab.sent_at"])
    received = datetime.fromisoformat(metadata["lab.received_at"])
    calculated_ms = (received - sent).total_seconds() * 1000
    assert abs(calculated_ms - metadata["lab.delivery_latency_ms"]) < 1
    assert_log_context(message_id, trace, consumer)
    print(f"OK trace unica: {JAEGER}/trace/{trace['traceId']}")
    return trace


def disconnected_trace() -> None:
    """Verifica due trace con propagazione temporaneamente disabilitata nell'API."""
    message_id = publish("STEP2-NO-CONTEXT")
    wait_consumed(message_id)
    api_trace = find_trace(message_id, "api", {SERVER, PRODUCER})
    worker_trace = find_trace(message_id, "worker", {CONSUMER, PROCESSING, HTTP_SERVER})
    assert api_trace["traceId"] != worker_trace["traceId"]
    assert len(api_trace["spans"]) == 2
    assert len(worker_trace["spans"]) == 4
    assert_parent(span_named(api_trace, PRODUCER), span_named(api_trace, SERVER))
    consumer = span_named(worker_trace, CONSUMER)
    assert not consumer.get("parentSpanId"), consumer
    assert_parent(span_named(worker_trace, PROCESSING), consumer)
    assert_http_chain(worker_trace, span_named(worker_trace, PROCESSING))
    assert_log_context(message_id, worker_trace, consumer)
    print(f"OK trace API separata: {JAEGER}/trace/{api_trace['traceId']}")
    print(f"OK nuova trace worker: {JAEGER}/trace/{worker_trace['traceId']}")


def collector_outage() -> None:
    """Verifica flusso e arresto regolare anche con il Collector spento."""
    compose("stop", "otel-collector")
    try:
        wait_consumed(publish("STEP2-COLLECTOR-DOWN"))
        compose("stop", "api", "worker", "upstream")
        for service in ("api", "worker", "upstream"):
            state = container_state(service)
            assert state["ExitCode"] == 0, (service, state)
        print("OK Collector spento: pubblicazione, ack e arresto con codice 0")
    finally:
        compose("start", "otel-collector", "upstream", "api", "worker")
        wait_until(lambda: request_json(API + "/openapi.json")[0] == 200, "API pronta")
        wait_worker()


def main() -> None:
    """Esegue il collaudo completo oppure il solo controllo negativo guidato."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--expect-disconnected",
        action="store_true",
        help="attende due trace, con OTEL_PROPAGATORS=none nella sola API",
    )
    arguments = parser.parse_args()
    wait_until(lambda: request_json(API + "/openapi.json")[0] == 200, "API pronta")
    wait_worker()
    state = queue_state()
    assert state.get("messages") == 0 and state.get("consumers") == 1, state
    with without_cache():
        if arguments.expect_disconnected:
            disconnected_trace()
            return
        try:
            connected_trace(publish("STEP2-TRACE"))
            compose("stop", "worker")
            message_id = publish("STEP2-BACKLOG")
            time.sleep(5)
            compose("start", "worker")
            wait_worker()
            trace = connected_trace(message_id, minimum_delay_ms=5000)
            delay = attributes(span_named(trace, CONSUMER))["lab.delivery_latency_ms"]
            print(f"OK backlog: {delay:.0f} ms da invio a ricezione; un messaggio")
            collector_outage()
            connected_trace(publish("STEP2-RESTORED"))
        finally:
            compose("start", "otel-collector", "upstream", "api", "worker")


if __name__ == "__main__":
    main()
