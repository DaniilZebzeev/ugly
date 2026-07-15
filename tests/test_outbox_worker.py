import asyncio
from typing import Any

import pytest
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from models.outbox import OutboxEvent
from services.outbox_worker import MAX_ATTEMPTS, OutboxWorker


class RecordingProducer:
    def __init__(self) -> None:
        self.published: list[tuple[str, dict[str, Any]]] = []

    async def publish(self, routing_key: str, payload: dict[str, Any]) -> None:
        self.published.append((routing_key, payload))


class FailingProducer:
    async def publish(self, routing_key: str, payload: dict[str, Any]) -> None:
        raise RuntimeError("RabbitMQ is unavailable")


async def add_event(
    session_factory: async_sessionmaker[AsyncSession],
    *,
    attempts: int = 0,
) -> int:
    event = OutboxEvent(
        event_id=f"event-{attempts}",
        routing_key="disks",
        payload={"event_id": f"event-{attempts}", "value": 42},
        status="pending",
        attempts=attempts,
    )
    async with session_factory() as session:
        session.add(event)
        await session.commit()
    return event.id


@pytest.mark.asyncio
async def test_process_batch_publishes_dict_payload_and_marks_event_sent(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    event_id = await add_event(session_factory)
    producer = RecordingProducer()

    processed = await OutboxWorker(producer).process_batch()

    assert processed == 1
    assert producer.published == [("disks", {"event_id": "event-0", "value": 42})]
    assert isinstance(producer.published[0][1], dict)

    async with session_factory() as session:
        event = await session.get(OutboxEvent, event_id)

    assert event is not None
    assert event.status == "sent"
    assert event.attempts == 0
    assert event.sent_at is not None


@pytest.mark.asyncio
async def test_process_batch_increments_attempts_and_fails_at_limit(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    event_id = await add_event(session_factory, attempts=MAX_ATTEMPTS - 1)

    processed = await OutboxWorker(FailingProducer()).process_batch()

    assert processed == 0
    async with session_factory() as session:
        event = await session.get(OutboxEvent, event_id)

    assert event is not None
    assert event.attempts == MAX_ATTEMPTS
    assert event.status == "failed"
    assert event.sent_at is None


@pytest.mark.asyncio
async def test_worker_start_and_stop_are_idempotent(monkeypatch) -> None:
    worker = OutboxWorker(RecordingProducer())
    entered_loop = asyncio.Event()

    async def controlled_loop() -> None:
        entered_loop.set()
        try:
            await asyncio.Event().wait()
        finally:
            worker._running = False

    monkeypatch.setattr(worker, "run_loop", controlled_loop)

    await worker.start()
    first_task = worker._task
    assert first_task is not None
    await asyncio.wait_for(entered_loop.wait(), timeout=1)

    await worker.start()
    assert worker._task is first_task

    await worker.stop()
    assert first_task.done()
    assert worker._task is None
    assert worker._running is False

    await worker.stop()
    assert worker._task is None
    assert worker._running is False
