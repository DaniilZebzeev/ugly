import asyncio
import logging
from datetime import datetime, timezone
from typing import TYPE_CHECKING

from sqlalchemy import select

from core.db import get_session
from models.outbox import OutboxEvent
from services.rabbit import get_producer

if TYPE_CHECKING:
    from services.rabbit import RabbitProducer

logger = logging.getLogger(__name__)

POLL_INTERVAL_SECONDS = 2
BATCH_SIZE = 50
MAX_ATTEMPTS = 5


class OutboxWorker:
    def __init__(self, producer: "RabbitProducer | None" = None) -> None:
        self._producer = producer or get_producer()
        self._running = False
        self._task: asyncio.Task[None] | None = None

    async def start(self) -> None:
        if self._task is not None and not self._task.done():
            return
        self._running = True
        self._task = asyncio.create_task(self.run_loop())

    async def stop(self) -> None:
        self._running = False
        task = self._task
        self._task = None
        if task is not None and task is not asyncio.current_task():
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass

    async def run_loop(self) -> None:
        self._running = True
        try:
            while self._running:
                try:
                    processed = await self.process_batch()
                except Exception:
                    logger.exception("outbox worker iteration failed")
                    processed = 0

                # A partial batch means either the queue is drained or at least
                # one publish failed. Sleeping here prevents hot retry loops.
                if processed < BATCH_SIZE:
                    await asyncio.sleep(POLL_INTERVAL_SECONDS)
        finally:
            self._running = False

    async def process_batch(self) -> int:
        return await _process_outbox_batch(self._producer)


async def _process_outbox_batch(producer: "RabbitProducer") -> int:
    sent_count = 0
    async with get_session() as session:
        async with session.begin():
            result = await session.execute(
                select(OutboxEvent)
                .where(OutboxEvent.status == "pending")
                .order_by(OutboxEvent.id)
                .limit(BATCH_SIZE)
                .with_for_update(skip_locked=True)
            )
            events = result.scalars().all()

            for event in events:
                try:
                    await producer.publish(event.routing_key, event.payload)
                except Exception:
                    logger.exception(
                        "failed to publish outbox event %s", event.event_id
                    )
                    event.attempts = (event.attempts or 0) + 1
                    if event.attempts >= MAX_ATTEMPTS:
                        event.status = "failed"
                    continue

                event.status = "sent"
                event.sent_at = datetime.now(timezone.utc)
                sent_count += 1

    return sent_count


async def process_outbox_batch() -> int:
    return await _process_outbox_batch(get_producer())


async def run_outbox_worker() -> None:
    worker = OutboxWorker()
    await worker.run_loop()
