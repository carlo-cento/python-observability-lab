"""Gestisce l'attesa limitata per la chiusura dei provider OpenTelemetry."""

import asyncio
from collections.abc import Callable
from concurrent.futures import Future
from threading import Thread


async def wait_for_shutdown(shutdown: Callable[[], None], *, name: str) -> bool:
    """Attende lo shutdown del provider per un massimo di cinque secondi.

    Args:
        shutdown: Operazione sincrona che drena il provider e chiude l'exporter.
        name: Nome del thread dedicato al segnale.

    Returns:
        True se lo shutdown è terminato, False se il thread è ancora attivo.
        Le eccezioni di uno shutdown terminato raggiungono il chiamante.
    """
    result: Future[None] = Future()

    def close_provider() -> None:
        """Conserva l'esito dello shutdown eseguito nel thread daemon."""
        try:
            shutdown()
        except BaseException as exc:
            result.set_exception(exc)
        else:
            result.set_result(None)

    thread = Thread(target=close_provider, name=name, daemon=True)
    thread.start()
    # asyncio.run() attende il suo executor; gli affidiamo solo il join limitato.
    await asyncio.to_thread(thread.join, 5)
    if thread.is_alive():
        return False
    result.result()
    return True
