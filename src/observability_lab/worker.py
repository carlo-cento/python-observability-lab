"""Consuma messaggi AMQP con conferme manuali e arresto controllato.

Il worker conferma i messaggi dopo l'elaborazione; nel passo attuale
rifiuta gli errori senza richiedere una nuova consegna.
"""

import asyncio
import logging
import signal
from collections.abc import Awaitable, Callable

from aio_pika.abc import AbstractIncomingMessage

from observability_lab.contracts import CheckRequested
from observability_lab.logging import configure_logging, log_event
from observability_lab.messaging import TRANSPORT_ERRORS, Broker, open_broker
from observability_lab.settings import Settings

logger = logging.getLogger(__name__)
Handler = Callable[[CheckRequested], Awaitable[None]]


async def process_check(check: CheckRequested) -> None:
    """Esegue l'elaborazione minima prevista dal primo passo.

    Per ora il codice è già validato e viene solo registrato a livello debug;
    l'handler sarà esteso quando entreranno le dipendenze esterne.

    Args:
        check: Codice validato ricevuto dal messaggio AMQP.
    """
    logger.debug("Codice validato: %s", check.code)


class Worker:
    """Coordina consumo, conferme e arresto del worker.

    Usa un solo messaggio non confermato alla volta. L'handler è
    sostituibile per verificare gli esiti senza avviare il lavoro reale.

    Attributes:
        broker: Risorse AMQP condivise per la durata di questo worker.
        handler: Lavoro da completare prima di confermare il messaggio.
        consumer_tag: Identificativo del consumer da cancellare all'arresto.
        stopping: Impedisce di iniziare nuove elaborazioni durante la chiusura.
        tasks: Callback in corso da attendere prima di chiudere la connessione.
    """

    def __init__(self, broker: Broker, handler: Handler = process_check) -> None:
        """Prepara il consumer senza iniziare ancora a ricevere messaggi.

        Args:
            broker: Connessione, canale e coda già aperti da ``open_broker``.
            handler: Elaborazione asincrona; usa ``process_check`` se omessa.
        """
        self.broker = broker
        self.handler = handler
        self.consumer_tag: str | None = None
        self.stopping = False
        self.tasks: set[asyncio.Task] = set()

    async def start(self) -> None:
        """Registra il consumer con prefetch uno e conferme manuali.

        RabbitMQ consegna un nuovo messaggio solo dopo che il precedente
        è stato confermato o rifiutato; ``no_ack=False`` lascia questa
        decisione a ``handle_message``.
        """
        async with asyncio.timeout(self.broker.settings.connect_timeout):
            await self.broker.channel.set_qos(
                prefetch_count=1, timeout=self.broker.settings.operation_timeout
            )
            self.consumer_tag = await self.broker.queue.consume(
                self.handle_message,
                no_ack=False,
                timeout=self.broker.settings.operation_timeout,
            )
        log_event(logger, "worker_started", "success", prefetch=1)

    async def handle_message(self, message: AbstractIncomingMessage) -> None:
        """Valida ed elabora una consegna, poi ne comunica l'esito al broker.

        Un successo produce ``ack``. Un errore di validazione o dell'handler
        produce ``reject(requeue=False)``; senza una dead letter queue il
        messaggio viene scartato. Se il trasporto fallisce durante ack o
        reject, l'esito resta incerto e viene registrato nei log.

        Args:
            message: Consegna AMQP con body JSON e identificativi di trasporto.
        """
        if self.stopping:
            return
        task = asyncio.current_task()
        if task is not None:
            self.tasks.add(task)
        fields = {
            "request_id": message.correlation_id,
            "message_id": message.message_id,
            "redelivered": message.redelivered,
        }
        log_event(logger, "message_received", "success", **fields)
        try:
            try:
                check = CheckRequested.model_validate_json(message.body)
                fields["code"] = check.code
                await self.handler(check)
            except Exception as exc:
                log_event(
                    logger,
                    "processing_failed",
                    "failure",
                    error_type=type(exc).__name__,
                    **fields,
                )
                async with asyncio.timeout(self.broker.settings.operation_timeout):
                    await message.reject(requeue=False)
                log_event(logger, "message_rejected", "failure", **fields)
            else:
                log_event(logger, "message_processed", "success", **fields)
                async with asyncio.timeout(self.broker.settings.operation_timeout):
                    await message.ack()
                log_event(logger, "message_acked", "success", **fields)
        except TRANSPORT_ERRORS as exc:
            # Non si riusa il delivery tag su un nuovo canale: il broker riconsegnerà.
            log_event(
                logger,
                "settlement_uncertain",
                "failure",
                error_type=type(exc).__name__,
                **fields,
            )
        finally:
            if task is not None:
                self.tasks.discard(task)

    async def stop(self) -> None:
        """Ferma nuove consegne e attende i callback già avviati.

        L'attesa è limitata da ``shutdown_timeout``; le attività residue
        vengono cancellate. Alla chiusura della connessione, RabbitMQ
        rimette in coda le consegne rimaste senza ack.
        """
        self.stopping = True
        try:
            async with asyncio.timeout(self.broker.settings.shutdown_timeout):
                if self.consumer_tag is not None:
                    await self.broker.queue.cancel(
                        self.consumer_tag,
                        timeout=self.broker.settings.operation_timeout,
                    )
                if self.tasks:
                    await asyncio.gather(*self.tasks, return_exceptions=True)
        except TRANSPORT_ERRORS as exc:
            log_event(
                logger,
                "worker_drain_interrupted",
                "failure",
                error_type=type(exc).__name__,
            )
        finally:
            pending = tuple(self.tasks)
            for task in pending:
                task.cancel()
            if pending:
                await asyncio.wait(pending, timeout=1)
        log_event(logger, "worker_stopped", "success")


async def run_worker(
    settings: Settings | None = None, stop_event: asyncio.Event | None = None
) -> None:
    """Esegue il worker fino a una richiesta di arresto.

    Senza un evento fornito registra SIGINT e SIGTERM; nei test attende
    l'evento passato. Apre il broker una sola volta e chiude consumer e
    connessione anche se il ciclo di esecuzione fallisce.

    Args:
        settings: Configurazione esplicita, oppure valori letti dall'ambiente.
        stop_event: Evento esterno che sostituisce i segnali di processo.
    """
    settings = settings or Settings()
    configure_logging("worker")
    loop = asyncio.get_running_loop()
    signals = (signal.SIGINT, signal.SIGTERM) if stop_event is None else ()
    stop_event = stop_event or asyncio.Event()
    for signum in signals:
        loop.add_signal_handler(signum, stop_event.set)
    try:
        async with open_broker(settings, "worker") as broker:
            worker = Worker(broker)
            try:
                await worker.start()
                await stop_event.wait()
            finally:
                await worker.stop()
    finally:
        for signum in signals:
            loop.remove_signal_handler(signum)


def main() -> None:
    """Avvia il ciclo asincrono del worker come processo autonomo.

    Un errore nella connessione iniziale non viene assorbito e termina
    il processo, rendendo visibile il fallimento all'avvio.
    """
    asyncio.run(run_worker())


if __name__ == "__main__":
    main()
