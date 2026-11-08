"""Il confine HTTP e il worker devono interpretare lo stesso singolo codice."""

import pytest
from pydantic import ValidationError

from observability_lab.contracts import CheckRequested


@pytest.mark.parametrize("code", ["", "  ", None, 123, True, ["ABC123"]])
def test_invalid_code_is_rejected(code: object) -> None:
    """Un codice deve essere una stringa effettiva, non vuota dopo il trim."""
    with pytest.raises(ValidationError):
        CheckRequested(code=code)


def test_same_contract_survives_json_roundtrip() -> None:
    """Il consumer riceve il codice normalizzato senza metadati nel body."""
    check = CheckRequested(code="  abc-123  ")
    assert check.code == "abc-123"
    assert CheckRequested.model_validate_json(check.model_dump_json()) == check
    assert check.model_dump() == {"code": "abc-123"}
