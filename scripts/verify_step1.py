"""Collaudo dei container del passo 1: interrompe i servizi e conserva il volume."""

import base64
import json
import os
import subprocess
import time
from collections.abc import Callable, Iterator
from contextlib import AbstractContextManager, contextmanager
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parents[1]
load_dotenv(ROOT / ".env")
API = f"http://127.0.0.1:{os.getenv('LAB_API_PORT', '8000')}"
MANAGEMENT = f"http://127.0.0.1:{os.getenv('LAB_MANAGEMENT_PORT', '15672')}"
QUEUE = "/api/queues/%2F/lab.checks.worker"
CREDENTIALS = (
    f"{os.getenv('RABBITMQ_USER', 'lab')}:{os.getenv('RABBITMQ_PASSWORD', 'lab')}"
)
AUTH = base64.b64encode(CREDENTIALS.encode()).decode()


def compose(*arguments: str, environment: dict[str, str] | None = None) -> str:
    """Esegue Compose con limite di 45s ed eventuali override d'ambiente."""
    result = subprocess.run(
        ["docker", "compose", "--project-directory", str(ROOT), *arguments],
        capture_output=True,
        text=True,
        timeout=45,
        env=None if environment is None else {**os.environ, **environment},
    )
    if result.returncode:
        raise RuntimeError(result.stderr or result.stdout)
    return result.stdout


def request_json(
    url: str, body: dict | None = None, authenticated: bool = False
) -> tuple[int, dict]:
    """Legge JSON con timeout; restituisce anche le risposte HTTP di errore."""
    headers = {"Content-Type": "application/json"}
    if authenticated:
        headers["Authorization"] = f"Basic {AUTH}"
    request = Request(
        url,
        data=json.dumps(body).encode() if body is not None else None,
        headers=headers,
    )
    try:
        response = urlopen(request, timeout=7)
    except HTTPError as exc:
        response = exc
    with response:
        return response.status, json.load(response)


def wait_until(predicate: Callable[[], bool], description: str) -> None:
    """Attende fino a 45s, tollerando le disconnessioni dell'esperimento."""
    deadline = time.monotonic() + 45
    while time.monotonic() < deadline:
        try:
            if predicate():
                return
        except (URLError, ConnectionError, OSError):
            pass
        time.sleep(0.5)
    raise AssertionError(f"Timeout: {description}")


def queue_state(queue_path: str = QUEUE) -> dict:
    """Legge contatori e consumer dalla console HTTP senza consumare messaggi."""
    url = MANAGEMENT + queue_path
    # I totali interrogano la coda anche tra due campioni della console.
    status, totals = request_json(
        url + "?disable_stats=true&enable_queue_totals=true", authenticated=True
    )
    if status != 200 or not isinstance(totals, dict):
        return {}
    status, consumers = request_json(url + "?columns=consumers", authenticated=True)
    if status == 200 and isinstance(consumers, dict):
        totals.update(consumers)
    return totals


def wait_empty() -> None:
    """Attende che il broker abbia osservato sia consumo sia ack."""
    wait_until(
        lambda: queue_state().get("messages") == 0,
        "coda vuota dopo l'ack",
    )


def publish(code: str) -> str:
    """Invia il codice e restituisce il message_id solo con risposta 202."""
    status, body = request_json(API + "/checks", {"codes": [code]})
    assert status == 202, (status, body)
    return body["items"][0]["message_id"]


def was_acked(message_id: str) -> bool:
    """Trova nei log del worker l'ack del messaggio specifico, non un esito generico."""
    for line in compose("logs", "--no-color", "--no-log-prefix", "worker").splitlines():
        if line.startswith("{"):
            event = json.loads(line)
            if (
                event.get("event") == "message_acked"
                and event.get("message_id") == message_id
            ):
                return True
    return False


def wait_consumed(message_id: str) -> None:
    """Verifica il consumo dell'ID atteso e poi l'assenza di consegne pendenti."""
    wait_until(lambda: was_acked(message_id), f"ack del messaggio {message_id}")
    wait_empty()


def container_state(service: str) -> dict:
    """Legge stato, avvio e codice di uscita del container corrente del servizio."""
    container_id = compose("ps", "--all", "--quiet", service).strip()
    assert container_id, f"Container mancante: {service}"
    result = subprocess.run(
        ["docker", "inspect", container_id],
        capture_output=True,
        text=True,
        check=True,
        timeout=10,
    )
    info = json.loads(result.stdout)[0]
    return {"id": info["Id"], **info["State"]}


def wait_worker() -> None:
    """Attende il consumer effettivamente registrato, anche dopo una riconnessione."""
    wait_until(
        lambda: queue_state().get("consumers") == 1, "consumer del worker pronto"
    )


def configure_worker(environment: dict[str, str]) -> None:
    """Ricrea il solo worker con gli override e attende il consumer."""
    compose(
        "up",
        "-d",
        "--no-deps",
        "--force-recreate",
        "worker",
        environment=environment,
    )
    wait_worker()


@contextmanager
def worker_overrides(environment: dict[str, str]) -> Iterator[None]:
    """Configura il worker e ripristina i valori Compose anche dopo un errore."""
    config = json.loads(compose("config", "--format", "json"))
    settings = config["services"]["worker"]["environment"]
    initial = {key: str(settings[key]) for key in environment}
    try:
        configure_worker(environment)
        yield
    finally:
        configure_worker(initial)


def without_cache() -> AbstractContextManager[None]:
    """Disattiva Redis per il collaudo e ripristina il TTL risolto da Compose."""
    return worker_overrides({"LAB_CACHE_TTL_SECONDS": "0"})


def verify_persistence(recreate: bool) -> None:
    """Ferma il worker e verifica lo stesso ID dopo restart o ricreazione del broker."""
    compose("stop", "worker")
    wait_until(lambda: queue_state().get("consumers") == 0, "worker fermo")
    message_id = publish("PERSIST-RECREATE" if recreate else "PERSIST-RESTART")
    wait_until(lambda: queue_state().get("messages_ready") == 1, "messaggio in attesa")
    api_before = container_state("api")
    broker_before = container_state("rabbitmq")
    if recreate:
        compose("up", "--detach", "--no-deps", "--force-recreate", "rabbitmq")
    else:
        compose("restart", "rabbitmq")
    wait_until(
        lambda: queue_state().get("messages_ready") == 1,
        "messaggio conservato nel volume",
    )
    assert container_state("api")["StartedAt"] == api_before["StartedAt"]
    if recreate:
        assert container_state("rabbitmq")["id"] != broker_before["id"]
    compose("start", "worker")
    wait_consumed(message_id)
    label = "ricreazione del container" if recreate else "riavvio del broker"
    print(f"OK: persistenza dopo {label}; message_id={message_id}", flush=True)


def verify_reconnection() -> None:
    """Spegne il broker e verifica 503 e recupero mantenendo i processi applicativi."""
    wait_worker()
    before = {service: container_state(service) for service in ("api", "worker")}
    compose("stop", "rabbitmq")
    started = time.monotonic()
    status, body = request_json(API + "/checks", {"codes": ["BROKER-OFFLINE"]})
    assert status == 503, (status, body)
    assert time.monotonic() - started < 7
    compose("start", "rabbitmq")
    wait_worker()
    wait_consumed(publish("AFTER-RECONNECTION"))
    for service, previous in before.items():
        current = container_state(service)
        assert (current["id"], current["StartedAt"]) == (
            previous["id"],
            previous["StartedAt"],
        )
    print(
        "OK: 503 entro il timeout e riconnessione senza riavvio di API/worker",
        flush=True,
    )


def verify_shutdown() -> None:
    """Verifica l'uscita ordinata dei processi e poi li riavvia."""
    compose("stop", "api", "worker")
    for service in ("api", "worker"):
        state = container_state(service)
        assert not state["Running"] and state["ExitCode"] == 0, (service, state)
    compose("start", "api", "worker")
    wait_until(lambda: request_json(API + "/openapi.json")[0] == 200, "API pronta")
    wait_worker()
    print("OK: arresto ordinato e riavvio dei servizi", flush=True)


def main() -> None:
    """Collauda i container avviati, conserva il volume e ripristina i servizi."""
    wait_until(lambda: request_json(API + "/openapi.json")[0] == 200, "API pronta")
    wait_worker()
    wait_empty()
    try:
        wait_consumed(publish("SMOKE"))
        print("OK: richiesta HTTP consumata dal worker in container", flush=True)
        verify_persistence(recreate=False)
        verify_persistence(recreate=True)
        verify_reconnection()
        verify_shutdown()
    finally:
        compose("start", "rabbitmq", "api", "worker")


if __name__ == "__main__":
    main()
