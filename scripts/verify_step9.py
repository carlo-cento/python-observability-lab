"""Collauda le metriche del worker su uno stack Compose dedicato."""

import json
import os
from urllib.parse import urlencode
from uuid import uuid4

from verify_step1 import (
    compose,
    publish,
    request_json,
    wait_empty,
    wait_until,
    wait_worker,
)
from verify_step3 import UPSTREAM_SETTINGS, configure_upstream, wait_dead_letter
from verify_step6 import scenario, settled_events
from verify_step7 import GRAFANA

PROMETHEUS = f"http://127.0.0.1:{os.getenv('LAB_PROMETHEUS_PORT', '9090')}"
GRAFANA_PROXY = GRAFANA + "/api/datasources/proxy/uid/lab-prometheus"
SERIES = {
    ("lab_worker_deliveries_total", "ack"): "ack",
    ("lab_worker_deliveries_total", "reject"): "reject",
    ("lab_worker_retries_scheduled_total", ""): "retry",
    ("lab_worker_delivery_latency_seconds_count", ""): "delivery_latency",
    ("lab_worker_initial_wait_seconds_count", ""): "initial_wait",
    ("lab_worker_settlement_duration_seconds_count", ""): "settlement_duration",
}
METRIC_NAMES = "|".join(dict.fromkeys(name for name, _ in SERIES))


def query_prometheus(base_url: str, expression: str) -> list[dict]:
    """Interroga Prometheus direttamente o tramite il datasource di Grafana."""
    query = urlencode({"query": expression})
    status, result = request_json(f"{base_url}/api/v1/query?{query}")
    assert status == 200 and result["status"] == "success", (status, result)
    assert result["data"]["resultType"] == "vector", result
    return result["data"]["result"]


def wait_metrics_ready() -> dict:
    """Attende lo scrape del Collector e i contatori iniziali del worker.

    Returns:
        Dashboard delle metriche caricato da Grafana.
    """
    wait_until(
        lambda: any(
            sample["value"][1] == "1"
            for sample in query_prometheus(PROMETHEUS, 'up{job="lab-worker"}')
        ),
        "target Prometheus del worker attivo",
    )
    wait_until(
        lambda: bool(query_prometheus(GRAFANA_PROXY, "lab_worker_deliveries_total")),
        "contatori del worker consultabili in Grafana",
    )
    status, result = request_json(GRAFANA + "/api/dashboards/uid/lab-worker-metrics")
    assert status == 200 and result["dashboard"]["title"] == "Metriche del worker", (
        status,
        result,
    )
    return result["dashboard"]


def metric_counts() -> dict[str, int]:
    """Legge insieme contatori e conteggi degli istogrammi attraverso Grafana."""
    counts = dict.fromkeys(SERIES.values(), 0)
    for sample in query_prometheus(GRAFANA_PROXY, f'{{__name__=~"{METRIC_NAMES}"}}'):
        labels = sample["metric"]
        key = SERIES[(labels["__name__"], labels.get("outcome", ""))]
        value = float(sample["value"][1])
        assert value.is_integer() and value >= 0, sample
        counts[key] += int(value)
    return counts


def wait_metric_delta(
    before: dict[str, int], *, ack: int, reject: int = 0, retry: int = 0
) -> dict[str, int]:
    """Attende i delta esatti per consegne valide e senza altro traffico."""
    expected = {
        "ack": ack,
        "reject": reject,
        "retry": retry,
        "delivery_latency": ack + reject,
        "initial_wait": ack + reject,
        "settlement_duration": ack + reject,
    }
    current: dict[str, int] = {}

    def observed() -> bool:
        """Confronta letture cumulative indipendentemente dallo scrape iniziale."""
        nonlocal current
        current = metric_counts()
        return all(
            current[key] - before[key] == delta for key, delta in expected.items()
        )

    try:
        wait_until(observed, f"incrementi delle metriche {expected}")
    except AssertionError as exc:
        raise AssertionError(
            f"{exc}. Prima: {before}, ultima lettura: {current}"
        ) from exc
    return current


def main() -> None:
    """Confronta le metriche di successo, recupero e rifiuto terminale."""
    config = json.loads(compose("config", "--format", "json"))["services"]
    assert int(config["worker"]["environment"]["LAB_WORKER_MAX_ATTEMPTS"]) == 3
    initial = {
        key: str(config["upstream"]["environment"][key]) for key in UPSTREAM_SETTINGS
    }
    wait_worker()
    wait_empty()
    wait_metrics_ready()
    before = metric_counts()
    run = uuid4().hex[:8]
    try:
        scenario()
        settled_events(publish(f"STEP9-OK-{run}"), "message_acked")
        after_success = wait_metric_delta(before, ack=1)

        scenario(initial_failures=1)
        settled_events(publish(f"STEP9-RECOVERED-{run}"), "message_acked")
        after_recovery = wait_metric_delta(after_success, ack=1, retry=1)

        scenario(status=503)
        code = f"STEP9-REJECTED-{run}"
        message_id = publish(code)
        settled_events(message_id, "message_rejected")
        wait_dead_letter(message_id, code)
        wait_metric_delta(after_recovery, ack=0, reject=1, retry=2)
    finally:
        configure_upstream(initial)
    print(
        "OK metriche in Grafana: 2 ack, 1 reject, 3 retry e 3 osservazioni per durata"
    )


if __name__ == "__main__":
    main()
