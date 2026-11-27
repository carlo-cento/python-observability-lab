"""Configura il dead-lettering di RabbitMQ prima dell'avvio del worker."""

import asyncio
import re
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from urllib.parse import quote

import httpx
from aio_pika.connection import make_url

from observability_lab.settings import Settings


@asynccontextmanager
async def open_management(
    settings: Settings,
) -> AsyncIterator[tuple[httpx.AsyncClient, str]]:
    """Apre un client per l'API di gestione nel virtual host del laboratorio.

    Args:
        settings: URL di gestione, credenziali AMQP e timeout delle operazioni.

    Yields:
        Client autenticato e virtual host codificato per i percorsi HTTP.
    """
    amqp = make_url(settings.amqp_url.get_secret_value())
    vhost = amqp.path[1:].replace("%2F", "/") or "/"
    base_url = settings.broker_management_url or (
        f"http://127.0.0.1:{settings.management_port}"
    )
    async with httpx.AsyncClient(
        base_url=str(base_url),
        auth=(
            amqp.user or "guest",
            amqp.password if amqp.password is not None else "guest",
        ),
        timeout=settings.operation_timeout,
        trust_env=False,
    ) as client:
        yield client, quote(vhost, safe="")


async def _management_request(
    client: httpx.AsyncClient, method: str, path: str, *, payload: dict | None = None
) -> httpx.Response:
    """Ripete la richiesta sui guasti transitori entro il budget del chiamante."""
    while True:
        try:
            response = await client.request(method, path, json=payload)
        except (httpx.NetworkError, httpx.TimeoutException):
            pass
        else:
            if response.status_code not in (502, 503, 504):
                return response.raise_for_status()
        await asyncio.sleep(0.25)


async def configure_dead_letter_queue(settings: Settings) -> None:
    """Prepara le code e verifica la policy di dead-lettering attiva.

    La DLQ viene dichiarata prima di applicare la policy. Dichiarare anche
    la coda di lavoro consente di verificare la policy su un volume nuovo.
    Una dichiarazione equivalente conserva la coda esistente e i suoi messaggi.

    Args:
        settings: Nome della coda di lavoro e configurazione di gestione.

    Raises:
        TimeoutError: L'inizializzazione supera il budget di connessione.
        httpx.HTTPStatusError: RabbitMQ rifiuta la configurazione.
        RuntimeError: La policy attiva non instrada alla DLQ del laboratorio.
    """
    queue = settings.queue_name
    dlq = f"{queue}.dlq"
    policy_name = f"{queue}.dead-letter"
    routing = {"dead-letter-exchange": "", "dead-letter-routing-key": dlq}
    queue_definition = {
        "durable": True,
        "auto_delete": False,
        "arguments": {"x-queue-type": "classic"},
    }
    async with (
        asyncio.timeout(settings.connect_timeout),
        open_management(settings) as (
            client,
            vhost,
        ),
    ):
        queue_path = f"api/queues/{vhost}/{quote(queue, safe='')}"
        policies_path = f"api/policies/{vhost}"
        await _management_request(
            client, "PUT", f"{queue_path}.dlq", payload=queue_definition
        )
        await _management_request(
            client,
            "PUT",
            f"{policies_path}/{quote(policy_name, safe='')}",
            payload={
                "pattern": f"^{re.escape(queue)}$",
                "definition": routing,
                "priority": 10,
                "apply-to": "queues",
            },
        )
        await _management_request(client, "PUT", queue_path, payload=queue_definition)
        # Con i totali di coda, RabbitMQ legge la policy attiva dalla coda stessa.
        response = await _management_request(
            client, "GET", f"{queue_path}?disable_stats=true&enable_queue_totals=true"
        )
        active_policy = response.json().get("policy")
        if active_policy:
            response = await _management_request(
                client, "GET", f"{policies_path}/{quote(active_policy, safe='')}"
            )
            definition = response.json()["definition"]
            if all(definition.get(key) == value for key, value in routing.items()):
                return
        raise RuntimeError(
            f"Policy DLQ inattiva sulla coda {queue!r}. "
            f"Policy attiva {active_policy or 'nessuna'!r}. "
            f"Instradamento atteso verso {dlq!r} tramite l'exchange predefinito."
        )


def main() -> None:
    """Inizializza la topologia RabbitMQ dello stack Compose."""
    settings = Settings()
    asyncio.run(configure_dead_letter_queue(settings))
    print(f"Dead-letter queue pronta: {settings.queue_name}.dlq")


if __name__ == "__main__":
    main()
