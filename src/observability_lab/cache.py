"""Conserva in Redis i risultati validati dal worker."""

import asyncio
import logging
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Literal

from opentelemetry.trace import SpanKind, Tracer
from redis.asyncio import Redis
from redis.asyncio.retry import Retry
from redis.backoff import NoBackoff
from redis.client import NEVER_DECODE
from redis.exceptions import RedisError, ResponseError

from observability_lab.contracts import CheckResult
from observability_lab.logging import log_event
from observability_lab.settings import Settings
from observability_lab.tracing import record_failure

logger = logging.getLogger(__name__)
LookupOutcome = Literal["hit", "miss", "invalid", "error"]
StoreOutcome = Literal["stored", "error"]


def cache_key(code: str) -> str:
    """Identifica una consultazione per codice normalizzato e versione del formato."""
    return f"lab:checks:v1:{code}"


class ResultCache:
    """Legge e scrive risultati con un client Redis condiviso."""

    def __init__(self, client: Redis, settings: Settings, tracer: Tracer) -> None:
        """Riceve il client aperto, i limiti delle operazioni e il tracer del worker."""
        self._client = client
        self._ttl = settings.cache_ttl_seconds
        self._timeout = settings.redis_timeout
        self._tracer = tracer

    async def lookup(self, code: str) -> tuple[LookupOutcome, CheckResult | None]:
        """Legge una voce e distingue assenza, valore invalido e guasto Redis.

        Args:
            code: Codice normalizzato richiesto dal messaggio.

        Returns:
            Esito della ricerca e risultato presente soltanto in caso di hit.
        """
        with self._tracer.start_as_current_span(
            "GET",
            kind=SpanKind.CLIENT,
            attributes={"db.system.name": "redis", "db.operation.name": "GET"},
        ) as span:
            try:
                async with asyncio.timeout(self._timeout):
                    # La validazione JSON gestisce anche sequenze UTF-8 invalide.
                    value = await self._client.execute_command(
                        "GET", cache_key(code).encode("utf-8"), **{NEVER_DECODE: True}
                    )
            except (RedisError, TimeoutError) as exc:
                record_failure(span, exc)
                outcome: LookupOutcome = "error"
                if (
                    isinstance(exc, ResponseError)
                    and str(exc).partition(" ")[0] == "WRONGTYPE"
                ):
                    # Un SET con TTL può sostituire la voce di tipo incompatibile.
                    outcome = "invalid"
                log_event(
                    logger,
                    "cache_lookup",
                    "failure",
                    code=code,
                    cache_lookup=outcome,
                    error_type=type(exc).__name__,
                )
                return outcome, None

        if value is None:
            log_event(logger, "cache_lookup", "success", code=code, cache_lookup="miss")
            return "miss", None
        try:
            result = CheckResult.model_validate_json(value)
            if result.code != code:
                raise ValueError("Il codice in cache non corrisponde alla richiesta")
        except ValueError as exc:
            log_event(
                logger,
                "cache_lookup",
                "failure",
                code=code,
                cache_lookup="invalid",
                error_type=type(exc).__name__,
            )
            return "invalid", None
        log_event(
            logger,
            "cache_lookup",
            "success",
            code=code,
            cache_lookup="hit",
            result=result.result,
        )
        return "hit", result

    async def store(self, result: CheckResult) -> StoreOutcome:
        """Salva un risultato validato e la sua scadenza in un unico comando.

        Args:
            result: Risultato riuscito con il codice corrispondente alla richiesta.

        Returns:
            Esito della scrittura, anche quando Redis non conferma il comando.
        """
        with self._tracer.start_as_current_span(
            "SET",
            kind=SpanKind.CLIENT,
            attributes={"db.system.name": "redis", "db.operation.name": "SET"},
        ) as span:
            try:
                async with asyncio.timeout(self._timeout):
                    await self._client.set(
                        cache_key(result.code).encode("utf-8"),
                        result.model_dump_json().encode("utf-8"),
                        ex=self._ttl,
                    )
            except (RedisError, TimeoutError) as exc:
                record_failure(span, exc)
                log_event(
                    logger,
                    "cache_store",
                    "failure",
                    code=result.code,
                    cache_store="error",
                    error_type=type(exc).__name__,
                )
                return "error"
            log_event(
                logger, "cache_store", "success", code=result.code, cache_store="stored"
            )
            return "stored"


@asynccontextmanager
async def open_result_cache(
    settings: Settings, tracer: Tracer
) -> AsyncIterator[ResultCache]:
    """Gestisce il pool Redis del worker con apertura delle connessioni su richiesta.

    Args:
        settings: Indirizzo, timeout e TTL positivo della cache attiva.
        tracer: Tracer del worker per i comandi Redis.

    Yields:
        Cache valida fino alla chiusura del contesto.
    """
    async with Redis.from_url(
        str(settings.redis_url),
        socket_connect_timeout=settings.redis_timeout,
        socket_timeout=settings.redis_timeout,
        retry=Retry(NoBackoff(), 0),
    ) as client:
        yield ResultCache(client, settings, tracer)
