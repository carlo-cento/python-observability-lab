"""Collauda log, trace e persistenza su uno stack Compose dedicato."""

import json
import os
from urllib.request import urlopen
from uuid import uuid4

from verify_step1 import (
    API,
    compose,
    container_state,
    publish,
    queue_state,
    request_json,
    wait_consumed,
    wait_empty,
    wait_until,
    wait_worker,
    worker_overrides,
)
from verify_step2 import CONSUMER, JAEGER, find_trace, span_named
from verify_step3 import DLQ, UPSTREAM_SETTINGS, configure_upstream, wait_dead_letter
from verify_step6 import OPERATIONS, WORKER_SCENARIO, scenario, settled_events

ELASTICSEARCH = f"http://127.0.0.1:{os.getenv('LAB_ELASTICSEARCH_PORT', '9200')}"
GRAFANA = f"http://127.0.0.1:{os.getenv('LAB_GRAFANA_PORT', '3000')}"
INDEX = "lab-application-logs"
DATASOURCE = "lab-logs"


def indexed_events(field: str, value: str, event: str) -> list[dict]:
    """Cerca eventi e identificativi con corrispondenza esatta nell'indice dei log."""
    status, result = request_json(
        f"{ELASTICSEARCH}/{INDEX}/_search",
        {
            "query": {
                "bool": {
                    "filter": [
                        {"term": {f"{field}.keyword": value}},
                        {"term": {"Body.keyword": event}},
                    ]
                }
            }
        },
    )
    if status in (404, 503):
        return []
    assert status == 200, (status, result)
    return [hit["_source"] for hit in result["hits"]["hits"]]


def wait_indexed_events(
    field: str, value: str, event: str, count: int = 1
) -> list[dict]:
    """Attende il batch e il refresh di Elasticsearch per gli eventi attesi."""
    events = []

    def available() -> bool:
        """Conserva l'ultimo risultato senza rieseguire la ricerca a fine attesa."""
        events[:] = indexed_events(field, value, event)
        return len(events) >= count

    wait_until(available, f"{count} log {event} con {field}={value}")
    assert len(events) == count, events
    return events


def verify_failure(code: str) -> tuple[str, str]:
    """Segue un reject terminale dal contratto HTTP allo span consumer indicizzato."""
    dlq_before = queue_state(DLQ)["messages_ready"]
    status, response = request_json(API + "/checks", {"codes": [code]})
    assert status == 202, (status, response)
    request_id = response["request_id"]
    message_id = response["items"][0]["message_id"]
    settled_events(message_id, "message_rejected")
    wait_dead_letter(message_id, code)
    assert queue_state(DLQ)["messages_ready"] == dlq_before + 1

    (failure,) = wait_indexed_events("message_id", message_id, "processing_failed")
    (published,) = wait_indexed_events("message_id", message_id, "message_published")
    (rejected,) = wait_indexed_events("message_id", message_id, "message_rejected")
    trace = find_trace(message_id, "api", OPERATIONS, minimum_spans=12)
    trace_id = trace["traceId"].zfill(32)
    consumer_id = span_named(trace, CONSUMER)["spanId"].zfill(16)
    for record in (published, failure, rejected):
        assert record["request_id"] == request_id, record
        assert record["TraceId"] == trace_id, record
    assert failure["code"] == code, failure
    assert failure["SpanId"] == rejected["SpanId"] == consumer_id
    assert failure["outcome"] == "failure" and failure["attempt"] == 3, failure
    assert failure["error_type"] == "HTTPStatusError", failure
    assert failure["Resource.service.name"] == "worker", failure
    assert published["Resource.service.name"] == "api", published
    lookups = wait_indexed_events("TraceId", trace_id, "lookup_completed", 3)
    assert all(
        event["http_status_code"] == 503
        and event["Resource.service.name"] == "upstream"
        for event in lookups
    ), lookups
    print(f"OK trace con tre tentativi e reject in DLQ: {JAEGER}/trace/{trace_id}")
    return message_id, trace_id


def verify_persistence(message_id: str, trace_id: str) -> None:
    """Ricrea i container e rilegge gli stessi dati dal volume Elasticsearch."""
    es_before = container_state("elasticsearch")["id"]
    jaeger_before = container_state("jaeger")["id"]
    compose("up", "-d", "--no-deps", "--force-recreate", "elasticsearch")
    wait_until(
        lambda: container_state("elasticsearch")["Health"]["Status"] == "healthy",
        "Elasticsearch pronto dopo la ricreazione",
    )
    compose("up", "-d", "--no-deps", "--force-recreate", "jaeger")
    assert container_state("elasticsearch")["id"] != es_before
    assert container_state("jaeger")["id"] != jaeger_before
    (failure,) = wait_indexed_events("message_id", message_id, "processing_failed")
    assert failure["TraceId"] == trace_id, failure
    trace = find_trace(message_id, "api", OPERATIONS, minimum_spans=12)
    assert trace["traceId"].zfill(32) == trace_id, trace
    assert failure["SpanId"] == span_named(trace, CONSUMER)["spanId"].zfill(16)
    print("OK log e trace conservati dopo la ricreazione di Elasticsearch e Jaeger")


def verify_grafana(message_id: str, trace_id: str, *, event: str, level: str) -> None:
    """Verifica via API Grafana un evento indicizzato e il suo link Jaeger.

    Args:
        message_id: ID che identifica la riga insieme al nome dell'evento.
        trace_id: ID esadecimale della trace attesa quando si segue il data link.
        event: Nome dell'evento da cercare nell'indice dei log.
        level: Livello atteso nel log e nel conteggio di Explore.
    """
    status, datasource = request_json(f"{GRAFANA}/api/datasources/uid/{DATASOURCE}")
    assert status == 200, (status, datasource)
    settings = datasource["jsonData"]
    (link,) = settings["dataLinks"]
    assert link["field"] == "TraceId", link
    assert link["urlDisplayLabel"] == "Apri in Jaeger", link

    query = f'message_id.keyword:"{message_id}" AND Body.keyword:"{event}"'
    base_query = {
        "datasource": {"type": "elasticsearch", "uid": DATASOURCE},
        "queryType": "logs",
        "query": query,
    }
    status, response = request_json(
        f"{GRAFANA}/api/ds/query",
        {
            "from": "now-1h",
            "to": "now",
            "queries": [
                {
                    **base_query,
                    "refId": "A",
                    "metrics": [{"id": "1", "type": "logs"}],
                    "bucketAggs": [],
                },
                {
                    **base_query,
                    "refId": "log-volume-A",
                    "metrics": [{"id": "1", "type": "count"}],
                    "bucketAggs": [
                        {
                            "id": "2",
                            "type": "terms",
                            "field": settings["logLevelField"],
                        },
                        {
                            "id": "3",
                            "type": "date_histogram",
                            "field": settings["timeField"],
                            "settings": {"interval": "auto"},
                        },
                    ],
                },
            ],
        },
    )
    assert status == 200, (status, response)
    (frame,) = response["results"]["A"]["frames"]
    columns = dict(
        zip(
            (field["name"] for field in frame["schema"]["fields"]),
            frame["data"]["values"],
            strict=True,
        )
    )
    assert columns["Body"] == [event], columns["Body"]
    assert columns["level"] == [level], columns["level"]
    assert columns["TraceId"] == [trace_id], columns["TraceId"]
    volume = response["results"]["log-volume-A"]
    assert volume["status"] == 200, volume
    counts_by_level = {
        series["schema"]["name"].casefold(): sum(series["data"]["values"][1])
        for series in volume["frames"]
    }
    assert counts_by_level.get(level.casefold()) == 1, counts_by_level
    url = link["url"].replace("${__value.raw}", columns["TraceId"][0])
    assert url == f"{JAEGER}/trace/{trace_id}", url
    with urlopen(url, timeout=7) as page:
        assert page.status == 200, page.status
    print(f"OK query Grafana Explore: {query}")


def verify_collector_outage(run: str) -> None:
    """Verifica l'ack su stdout e la ripresa di entrambi i segnali OTLP."""
    try:
        compose("stop", "otel-collector")
        wait_consumed(publish(f"STEP7-OFF-{run}"))
    finally:
        compose("start", "otel-collector")
    message_id = publish(f"STEP7-ON-{run}")
    wait_consumed(message_id)
    (ack,) = wait_indexed_events("message_id", message_id, "message_acked")
    trace = find_trace(message_id, "api", OPERATIONS, minimum_spans=6)
    assert ack["TraceId"] == trace["traceId"].zfill(32), ack
    assert ack["SpanId"] == span_named(trace, CONSUMER)["spanId"].zfill(16), ack
    print("OK ack su stdout durante il guasto e ripresa di log e trace dopo il riavvio")


def main() -> None:
    """Esegue gli scenari e ripristina le impostazioni di upstream e worker."""
    config = json.loads(compose("config", "--format", "json"))["services"]
    initial = {
        key: str(config["upstream"]["environment"][key]) for key in UPSTREAM_SETTINGS
    }
    wait_until(lambda: request_json(API + "/openapi.json")[0] == 200, "API pronta")
    wait_until(
        lambda: request_json(GRAFANA + "/api/health")[0] == 200, "Grafana pronta"
    )
    wait_worker()
    wait_empty()
    run = uuid4().hex[:8]
    with worker_overrides(WORKER_SCENARIO):
        try:
            scenario(status=503)
            message_id, trace_id = verify_failure("2026-01-02")
            verify_persistence(message_id, trace_id)
            verify_grafana(
                message_id, trace_id, event="processing_failed", level="WARNING"
            )
            scenario()
            verify_collector_outage(run)
        finally:
            configure_upstream(initial)


if __name__ == "__main__":
    main()
