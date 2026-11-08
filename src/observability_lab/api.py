"""Espone l'API HTTP per richiedere la consultazione di un codice.

La risposta 202 segue la conferma e l'instradamento AMQP; l'elaborazione
del worker avviene successivamente.
"""

import logging
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from typing import cast
from uuid import uuid4

from fastapi import FastAPI
from fastapi.responses import JSONResponse

from observability_lab.contracts import CheckAccepted, CheckRequested
from observability_lab.logging import configure_logging, log_event
from observability_lab.messaging import Broker, PublicationFailed, open_broker
from observability_lab.settings import Settings

logger = logging.getLogger(__name__)


def create_app(settings: Settings | None = None) -> FastAPI:
    """Crea l'applicazione senza aprire subito la connessione AMQP.

    Il lifespan apre una connessione condivisa all'avvio e la chiude allo
    shutdown. Una configurazione esplicita permette di isolare i test.

    Args:
        settings: Configurazione da usare, oppure valori letti dall'ambiente.

    Returns:
        Applicazione FastAPI con il percorso ``POST /checks`` registrato.
    """
    settings = settings or Settings()

    @asynccontextmanager
    async def lifespan(application: FastAPI) -> AsyncGenerator[None]:
        """Mantiene il broker disponibile per tutta la vita dell'API.

        Il codice prima di ``yield`` prepara il servizio; l'uscita dal
        contesto chiude la connessione anche se l'applicazione fallisce.

        Args:
            application: App in cui conservare il broker per gli endpoint.

        Yields:
            Il controllo a FastAPI mentre l'applicazione serve richieste.
        """
        configure_logging("api")
        async with open_broker(settings, "api") as broker:
            application.state.broker = broker
            yield

    application = FastAPI(title="Observability Lab", lifespan=lifespan)

    @application.post("/checks", status_code=202, response_model=CheckAccepted)
    async def request_check(check: CheckRequested) -> CheckAccepted | JSONResponse:
        """Pubblica il codice validato e restituisce l'esito HTTP.

        Una richiesta potrà produrre più messaggi: condividono il request ID,
        ma ciascuno ha un message ID proprio. Il 202 conferma la pubblicazione,
        non l'elaborazione del worker.

        Args:
            check: Codice già validato da inviare a RabbitMQ.

        Returns:
            Identificativi con stato 202 se il broker conferma e instrada;
            risposta 503 con la causa se la pubblicazione non è confermata.
        """
        request_id, message_id = uuid4(), uuid4()
        fields = {
            "request_id": str(request_id),
            "message_id": str(message_id),
            "code": check.code,
        }
        try:
            # State restituisce Any; il lifespan vi ha salvato un Broker.
            broker = cast(Broker, application.state.broker)
            await broker.publish(check, str(request_id), str(message_id))
        except PublicationFailed as exc:
            log_event(logger, "publish_failed", "failure", reason=exc.reason, **fields)
            return JSONResponse(
                status_code=503,
                content={
                    "detail": "Pubblicazione non confermata",
                    "reason": exc.reason,
                    "request_id": str(request_id),
                    "message_id": str(message_id),
                },
            )
        log_event(logger, "message_published", "success", **fields)
        return CheckAccepted(request_id=request_id, message_id=message_id)

    return application


app = create_app()
