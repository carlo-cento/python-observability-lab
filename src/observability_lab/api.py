"""Espone l'API HTTP per richiedere la consultazione di un codice.

La risposta 202 segue la conferma e l'instradamento AMQP e non attende
l'elaborazione del worker, che può iniziare prima della risposta HTTP.
"""

import logging
from collections.abc import AsyncGenerator
from contextlib import AsyncExitStack, asynccontextmanager
from typing import cast
from uuid import uuid4

from fastapi import FastAPI
from fastapi.responses import JSONResponse
from opentelemetry import trace
from opentelemetry.instrumentation.fastapi import FastAPIInstrumentor
from opentelemetry.trace import TracerProvider

from observability_lab.contracts import CheckAccepted, CheckRequested
from observability_lab.logging import configure_logging, log_event
from observability_lab.messaging import Broker, PublicationFailed, open_broker
from observability_lab.settings import Settings
from observability_lab.tracing import create_provider, export_traces

logger = logging.getLogger(__name__)


def create_app(
    settings: Settings | None = None, *, tracer_provider: TracerProvider | None = None
) -> FastAPI:
    """Crea l'applicazione senza aprire subito la connessione AMQP.

    Il lifespan apre una connessione condivisa all'avvio e la chiude allo
    shutdown. Una configurazione esplicita permette di isolare i test.

    Args:
        settings: Configurazione da usare, oppure valori letti dall'ambiente.
        tracer_provider: Provider esterno per i test; il chiamante ne gestisce
            processor e chiusura. Se omesso, il lifespan gestisce l'export OTLP.

    Returns:
        Applicazione FastAPI con il percorso ``POST /checks`` registrato.
    """
    settings = settings or Settings()
    provider = tracer_provider or create_provider("api")
    tracer = provider.get_tracer(__name__)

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
        async with AsyncExitStack() as stack:
            if tracer_provider is None:
                await stack.enter_async_context(export_traces(provider, settings))
            broker = await stack.enter_async_context(
                open_broker(settings, "api", tracer=tracer)
            )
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
        span = trace.get_current_span()
        span.set_attributes(
            {"lab.request_id": str(request_id), "messaging.message.id": str(message_id)}
        )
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

    FastAPIInstrumentor.instrument_app(
        application, tracer_provider=provider, exclude_spans=["send", "receive"]
    )
    return application


app = create_app()
