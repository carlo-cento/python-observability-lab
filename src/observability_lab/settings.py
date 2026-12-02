"""Definisce la configurazione dei servizi del laboratorio.

I valori possono arrivare dall'ambiente, dal file ``.env`` o dai default
del modello; gli override seguono la precedenza di Pydantic Settings.
"""

from typing import Literal

from pydantic import Field, HttpUrl, RedisDsn, SecretStr, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Raccoglie parametri AMQP, Redis, HTTP ed esportazione OTLP.

    Le variabili ``LAB_`` sovrascrivono il file ``.env`` e i default.
    Le altre voci del file ``.env`` sono ignorate.

    Attributes:
        amqp_url: Indirizzo del broker, mascherato nelle rappresentazioni.
        broker_management_url: URL per inizializzare la DLQ, se diverso dal locale.
        management_port: Porta locale dell'API di gestione usata per la DLQ.
        exchange_name: Exchange su cui l'API pubblica i controlli.
        queue_name: Coda da cui il worker riceve i controlli.
        routing_key: Chiave che lega le pubblicazioni alla coda.
        connect_timeout: Tempo massimo per la connessione iniziale, in secondi.
        operation_timeout: Tempo massimo per le operazioni AMQP, in secondi.
        reconnect_interval: Intervallo tra i tentativi di recupero, in secondi.
        shutdown_timeout: Tempo concesso al worker per drenare, in secondi.
        worker_prefetch: Massimo numero di consegne senza settlement per consumer.
        worker_concurrency: Massimo numero di handler attivi nel worker.
        worker_max_attempts: Numero massimo di tentativi per una consegna.
        worker_retry_delay_seconds: Attesa base, moltiplicata per il tentativo fallito.
        otlp_traces_endpoint: URL HTTP completo del ricevitore OTLP delle trace.
        otlp_logs_endpoint: URL HTTP completo per i log. Assente per il solo stdout.
        otlp_metrics_endpoint: URL HTTP completo per le metriche, se abilitate.
        upstream_base_url: Indirizzo HTTP del servizio di consultazione.
        upstream_timeout: Timeout delle singole fasi HTTP, in secondi.
        upstream_delay_ms: Attesa simulata prima della risposta, in millisecondi.
        upstream_status_code: Stato simulato, successo 200 oppure errore 503.
        upstream_fail_first_requests: Prime richieste valide a cui rispondere con 503.
        redis_url: Indirizzo Redis, omesso dalla rappresentazione.
        redis_timeout: Tempo massimo di ciascuna operazione Redis, in secondi.
        cache_ttl_seconds: Durata di una voce dalla scrittura. Zero disattiva la cache.
    """

    model_config = SettingsConfigDict(
        env_prefix="LAB_", env_file=".env", extra="ignore"
    )

    amqp_url: SecretStr = SecretStr("amqp://lab:lab@127.0.0.1:5672/")
    broker_management_url: HttpUrl | None = None
    management_port: int = Field(default=15672, gt=0, le=65535)
    exchange_name: str = Field(default="lab.checks", min_length=1)
    queue_name: str = Field(default="lab.checks.worker", min_length=1)
    routing_key: str = Field(default="check.requested", min_length=1)
    connect_timeout: float = Field(default=10, gt=0)
    operation_timeout: float = Field(default=5, gt=0)
    reconnect_interval: float = Field(default=2, gt=0)
    shutdown_timeout: float = Field(default=5, gt=0)
    worker_prefetch: int = Field(default=4, gt=0, le=65535)
    worker_concurrency: int = Field(default=2, gt=0)
    worker_max_attempts: int = Field(default=3, ge=1)
    worker_retry_delay_seconds: float = Field(default=0.25, gt=0, allow_inf_nan=False)
    otlp_traces_endpoint: HttpUrl = HttpUrl("http://127.0.0.1:4318/v1/traces")
    otlp_logs_endpoint: HttpUrl | None = None
    otlp_metrics_endpoint: HttpUrl | None = None
    upstream_base_url: HttpUrl = HttpUrl("http://127.0.0.1:8001")
    upstream_timeout: float = Field(default=2, gt=0, allow_inf_nan=False)
    upstream_delay_ms: int = Field(default=500, ge=0)
    upstream_status_code: Literal[200, 503] = 200
    upstream_fail_first_requests: int = Field(default=0, ge=0)
    redis_url: RedisDsn = Field(
        default=RedisDsn("redis://127.0.0.1:6379/0"), repr=False
    )
    redis_timeout: float = Field(default=0.25, gt=0, allow_inf_nan=False)
    cache_ttl_seconds: int = Field(default=30, ge=0)

    @field_validator("upstream_status_code", mode="before")
    @classmethod
    def parse_upstream_status(cls, value: object) -> object:
        """Converte lo stato testuale dell'ambiente prima di validare i due valori."""
        return int(value) if isinstance(value, str) else value
