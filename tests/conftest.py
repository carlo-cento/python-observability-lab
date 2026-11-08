"""Risorse simulate per verificare i confini senza un broker reale."""

from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from aiormq import spec

from observability_lab.messaging import Broker
from observability_lab.settings import Settings


@pytest.fixture
def broker() -> Broker:
    """Restituisce risorse AMQP simulate, con conferma positiva di default."""
    return Broker(
        connection=SimpleNamespace(),
        channel=SimpleNamespace(ready=AsyncMock(), set_qos=AsyncMock()),
        exchange=SimpleNamespace(publish=AsyncMock(return_value=spec.Basic.Ack())),
        queue=SimpleNamespace(
            consume=AsyncMock(return_value="test"), cancel=AsyncMock()
        ),
        settings=Settings(_env_file=None),
    )


@pytest.fixture
def message() -> SimpleNamespace:
    """Restituisce una consegna valida con ack e reject osservabili dai test."""
    return SimpleNamespace(
        body=b'{"code":"ABC123"}',
        correlation_id="request-1",
        message_id="message-1",
        redelivered=False,
        ack=AsyncMock(),
        reject=AsyncMock(),
    )
