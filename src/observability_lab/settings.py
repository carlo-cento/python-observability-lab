"""Definisce la configurazione comune di API e worker.

I valori possono arrivare dall'ambiente, dal file ``.env`` o dai default
del modello; gli override seguono la precedenza di Pydantic Settings.
"""

from pydantic import Field, HttpUrl, SecretStr
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Raccoglie i parametri per RabbitMQ e l'esportazione delle trace.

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
        otlp_traces_endpoint: URL HTTP completo del ricevitore OTLP delle trace.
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
    otlp_traces_endpoint: HttpUrl = HttpUrl("http://127.0.0.1:4318/v1/traces")
