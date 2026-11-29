"""Espone l'API HTTP per richiedere un batch di consultazioni.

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

from observability_lab.contracts import (
    CheckPublication,
    CheckRequested,
    ChecksAccepted,
    ChecksFailed,
    ChecksRequested,
)
from observability_lab.logging import (
    ServiceLogging,
    ServiceLoggingMiddleware,
    export_logs,
    log_event,
)
from observability_lab.messaging import Broker, PublicationFailed, open_broker
from observability_lab.settings import Settings
from observability_lab.tracing import (
    create_provider,
    export_traces,
    instrument_amqp,
    record_failure,
)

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
    service_logging = ServiceLogging("api")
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
        async with AsyncExitStack() as stack:
            await stack.enter_async_context(export_logs(service_logging, settings))
            if tracer_provider is None:
                await stack.enter_async_context(export_traces(provider, settings))
            stack.enter_context(instrument_amqp(provider))
            broker = await stack.enter_async_context(
                open_broker(settings, "api", tracer=tracer)
            )
            application.state.broker = broker
            yield

    application = FastAPI(title="Observability Lab", lifespan=lifespan)
    application.add_middleware(ServiceLoggingMiddleware, service=service_logging)

    @application.post(
        "/checks",
        status_code=202,
        response_model=ChecksAccepted,
        response_model_exclude_none=True,
        responses={503: {"model": ChecksFailed}},
    )
    async def request_check(checks: ChecksRequested) -> ChecksAccepted | JSONResponse:
        """Pubblica in ordine fino al primo errore, senza rollback o retry.

        Il 202 richiede conferma e instradamento di ogni messaggio. Un 503
        conserva gli esiti parziali: ripetere la richiesta può duplicare lavoro.

        Args:
            checks: Batch interamente validato, con ordine e duplicati preservati.

        Returns:
            Esiti con stato 202 se tutti confermati, altrimenti riepilogo con 503.
        """
        request_id = uuid4()
        items = [
            CheckPublication(code=code, message_id=uuid4()) for code in checks.codes
        ]
        span = trace.get_current_span()
        span.set_attributes(
            {"lab.request_id": str(request_id), "lab.batch_size": len(items)}
        )
        broker = cast(Broker, application.state.broker)
        for item in items:
            fields = {
                "request_id": str(request_id),
                "message_id": str(item.message_id),
                "code": item.code,
            }
            try:
                await broker.publish(
                    CheckRequested(code=item.code),
                    str(request_id),
                    str(item.message_id),
                )
            except PublicationFailed as exc:
                item.status, item.reason = exc.outcome, exc.reason
                record_failure(span, exc)
                log_event(
                    logger,
                    "publish_failed",
                    "failure",
                    reason=exc.reason,
                    publication_status=exc.outcome,
                    **fields,
                )
                result = ChecksFailed(request_id=request_id, items=items)
                return JSONResponse(
                    status_code=503,
                    content=result.model_dump(mode="json", exclude_none=True),
                )
            item.status = "published"
            log_event(logger, "message_published", "success", **fields)
        return ChecksAccepted(request_id=request_id, items=items)

    FastAPIInstrumentor.instrument_app(
        application, tracer_provider=provider, exclude_spans=["send", "receive"]
    )
    return application


app = create_app()
