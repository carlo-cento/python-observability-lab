"""Verifica la base installabile prima di aggiungere i servizi."""

from importlib import import_module
from importlib.metadata import distribution


def test_package_is_installed_and_importable() -> None:
    """Il pacchetto e i suoi metadati devono essere disponibili nell'ambiente."""
    package = import_module("observability_lab")
    installed = distribution("observability-lab")

    assert package.__file__ is not None
    assert installed.metadata["Name"] == "observability-lab"
