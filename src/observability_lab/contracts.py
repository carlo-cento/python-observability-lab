"""Definisce i dati scambiati ai confini HTTP e AMQP.

Il codice è validato sia all'ingresso dell'API sia alla ricezione del
messaggio; gli identificativi della pubblicazione restano nei metadati AMQP.
"""

from typing import Annotated, Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, StringConstraints


class CheckRequested(BaseModel):
    """Rappresenta il codice richiesto nel corpo HTTP e AMQP.

    Accetta solo una stringa non vuota dopo la rimozione degli spazi ai
    bordi e rifiuta campi aggiuntivi. Request ID e message ID non fanno
    parte del body: accompagnano il messaggio come proprietà AMQP.

    Attributes:
        code: Codice normalizzato da consultare nel worker.
    """

    model_config = ConfigDict(extra="forbid")

    code: Annotated[
        str, StringConstraints(strict=True, strip_whitespace=True, min_length=1)
    ]


class CheckAccepted(BaseModel):
    """Espone gli identificativi di una pubblicazione confermata.

    Entrambi compaiono nella risposta 202 e nei log, così si può seguire
    il messaggio dalla richiesta HTTP fino al worker.

    Attributes:
        request_id: Richiesta HTTP che potrà generare più messaggi.
        message_id: Singolo messaggio pubblicato per questa richiesta.
    """

    request_id: UUID
    message_id: UUID


class CheckResult(CheckRequested):
    """Rappresenta il risultato dimostrativo restituito dall'upstream.

    Eredita i vincoli del codice e rifiuta campi aggiuntivi. Il risultato
    fisso permette di studiare tempi ed errori senza logica di dominio.

    Attributes:
        result: Esito dimostrativo di una consultazione riuscita.
    """

    result: Literal["ok"]
