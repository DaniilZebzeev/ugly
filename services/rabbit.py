"""RabbitMQ publisher used by the transactional outbox worker."""

from __future__ import annotations

import asyncio
import json
from typing import Any

import aio_pika
from aio_pika import DeliveryMode, Message
from aio_pika.abc import AbstractChannel, AbstractRobustConnection

from core.config import RABBITMQ_URL


class RabbitProducer:
    """Lazily managed robust RabbitMQ connection and confirmed publisher."""

    def __init__(self, url: str = RABBITMQ_URL) -> None:
        self._url = url
        self._connection: AbstractRobustConnection | None = None
        self._channel: AbstractChannel | None = None
        self._connection_lock = asyncio.Lock()

    async def connect(self) -> None:
        """Ensure the producer has a live confirmed-publish channel."""

        await self._get_channel()

    async def _get_channel(self) -> AbstractChannel:
        channel = self._channel
        if channel is not None and not channel.is_closed:
            return channel

        async with self._connection_lock:
            channel = self._channel
            if channel is not None and not channel.is_closed:
                return channel

            connection = self._connection
            if connection is None or connection.is_closed:
                connection = await aio_pika.connect_robust(self._url)
                self._connection = connection

            channel = await connection.channel(
                publisher_confirms=True,
                on_return_raises=True,
            )
            self._channel = channel
            return channel

    async def publish(self, routing_key: str, payload: dict[str, Any]) -> None:
        """Publish a persistent JSON event to a durable named queue."""

        if not routing_key:
            raise ValueError("routing_key must not be empty")

        channel = await self._get_channel()
        await channel.declare_queue(routing_key, durable=True)

        event_id = payload.get("event_id")
        message = Message(
            json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode(
                "utf-8"
            ),
            content_type="application/json",
            delivery_mode=DeliveryMode.PERSISTENT,
            message_id=str(event_id) if event_id is not None else None,
        )
        await channel.default_exchange.publish(message, routing_key=routing_key)

    async def close(self) -> None:
        """Close channel and connection; safe to invoke repeatedly."""

        async with self._connection_lock:
            channel = self._channel
            connection = self._connection
            self._channel = None
            self._connection = None

            try:
                if channel is not None and not channel.is_closed:
                    await channel.close()
            finally:
                if connection is not None and not connection.is_closed:
                    await connection.close()


_producer: RabbitProducer | None = None


def get_producer() -> RabbitProducer:
    """Return the process-wide producer instance."""

    global _producer
    if _producer is None:
        _producer = RabbitProducer()
    return _producer


async def close_producer() -> None:
    """Close and forget the singleton producer, if one was created."""

    global _producer
    producer, _producer = _producer, None
    if producer is not None:
        await producer.close()
