"""Definisce la configurazione dei servizi del laboratorio.

I valori possono arrivare dall'ambiente, dal file ``.env`` o dai default
del modello; gli override seguono la precedenza di Pydantic Settings.
"""

from typing import Literal

from pydantic import Field, HttpUrl, SecretStr, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Raccoglie parametri AMQP, HTTP ed esportazione delle trace.

    Le variabili ``LAB_`` sovrascrivono il file ``.env`` e i default.
    I nomi della topologia non possono essere vuoti e i tempi devono
    essere positivi. Le altre voci del file ``.env`` sono ignorate.

    Attributes:
        amqp_url: Indirizzo del broker, mascherato nelle rappresentazioni.
        exchange_name: Exchange su cui l'API pubblica i controlli.
        queue_name: Coda da cui il worker riceve i controlli.
        routing_key: Chiave che lega le pubblicazioni alla coda.
        connect_timeout: Tempo massimo per la connessione iniziale, in secondi.
        operation_timeout: Tempo massimo per le operazioni AMQP, in secondi.
        reconnect_interval: Intervallo tra i tentativi di recupero, in secondi.
        shutdown_timeout: Tempo concesso al worker per drenare, in secondi.
        worker_prefetch: Massimo numero di consegne senza settlement per consumer.
        worker_concurrency: Massimo numero di handler attivi nel worker.
        otlp_traces_endpoint: URL HTTP completo del ricevitore OTLP delle trace.
        upstream_base_url: Indirizzo HTTP del servizio di consultazione.
        upstream_timeout: Timeout delle singole fasi HTTP, in secondi.
        upstream_delay_ms: Attesa simulata prima della risposta, in millisecondi.
        upstream_status_code: Stato simulato, successo 200 oppure errore 503.
    """

    model_config = SettingsConfigDict(
        env_prefix="LAB_", env_file=".env", extra="ignore"
    )

    amqp_url: SecretStr = SecretStr("amqp://lab:lab@127.0.0.1:5672/")
    exchange_name: str = Field(default="lab.checks", min_length=1)
    queue_name: str = Field(default="lab.checks.worker", min_length=1)
    routing_key: str = Field(default="check.requested", min_length=1)
    connect_timeout: float = Field(default=10, gt=0)
    operation_timeout: float = Field(default=5, gt=0)
    reconnect_interval: float = Field(default=2, gt=0)
    shutdown_timeout: float = Field(default=5, gt=0)
    worker_prefetch: int = Field(default=4, gt=0, le=65535)
    worker_concurrency: int = Field(default=2, gt=0)
    otlp_traces_endpoint: HttpUrl = HttpUrl("http://127.0.0.1:4318/v1/traces")
    upstream_base_url: HttpUrl = HttpUrl("http://127.0.0.1:8001")
    upstream_timeout: float = Field(default=2, gt=0, allow_inf_nan=False)
    upstream_delay_ms: int = Field(default=500, ge=0)
    upstream_status_code: Literal[200, 503] = 200

    @field_validator("upstream_status_code", mode="before")
    @classmethod
    def parse_upstream_status(cls, value: object) -> object:
        """Converte lo stato testuale dell'ambiente prima di validare i due valori."""
        return int(value) if isinstance(value, str) else value
