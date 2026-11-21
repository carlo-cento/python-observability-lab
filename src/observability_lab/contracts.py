"""Definisce i dati scambiati ai confini HTTP e AMQP.

Il codice è validato sia all'ingresso dell'API sia alla ricezione del
messaggio; gli identificativi della pubblicazione restano nei metadati AMQP.
"""

from typing import Annotated, Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, StringConstraints

Code = Annotated[
    str, StringConstraints(strict=True, strip_whitespace=True, min_length=1)
]


class CheckRequested(BaseModel):
    """Rappresenta un codice nel messaggio AMQP e nella query upstream.

    Accetta solo una stringa non vuota dopo la rimozione degli spazi ai
    bordi e rifiuta campi aggiuntivi. Request ID e message ID non fanno
    parte del body: accompagnano il messaggio come proprietà AMQP.

    Attributes:
        code: Codice normalizzato da consultare nel worker.
    """

    model_config = ConfigDict(extra="forbid")

    code: Code


class ChecksRequested(BaseModel):
    """Valida l'intero batch HTTP prima di qualunque pubblicazione.

    Ordine e duplicati sono significativi: ogni posizione genera un lavoro.
    Il limite mantiene piccoli e leggibili gli esperimenti del laboratorio.
    """

    model_config = ConfigDict(extra="forbid")

    codes: list[Code] = Field(min_length=1, max_length=20)


class CheckPublication(BaseModel):
    """Descrive l'esito osservato per una posizione del batch.

    Attributes:
        code: Codice normalizzato, anche se compare in altre posizioni.
        message_id: ID assegnato prima del primo publish, anche ai lavori non tentati.
        status: Pubblicazione riuscita, fallita, incerta oppure non tentata.
        reason: Causa pubblica, presente soltanto per fallimento o incertezza.
    """

    code: str
    message_id: UUID
    status: Literal["published", "failed", "unknown", "not_attempted"] = "not_attempted"
    reason: str | None = None


class ChecksAccepted(BaseModel):
    """Espone richiesta condivisa ed esiti nell'ordine dei codici ricevuti."""

    request_id: UUID
    items: list[CheckPublication]


class ChecksFailed(ChecksAccepted):
    """Riporta anche il motivo per cui l'intero batch non è stato accettato."""

    detail: str = "Pubblicazione del batch non completata"


class CheckResult(CheckRequested):
    """Rappresenta il risultato dimostrativo restituito dall'upstream.

    Eredita i vincoli del codice e rifiuta campi aggiuntivi. Il risultato
    fisso permette di studiare tempi ed errori senza logica di dominio.

    Attributes:
        result: Esito dimostrativo di una consultazione riuscita.
    """

    result: Literal["ok"]
