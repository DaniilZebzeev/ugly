import json

import pytest
from aio_pika import DeliveryMode

import services.rabbit as rabbit


class FakeExchange:
    def __init__(self) -> None:
        self.published = []

    async def publish(self, message, *, routing_key: str) -> None:
        self.published.append((message, routing_key))


class FakeChannel:
    def __init__(self) -> None:
        self.is_closed = False
        self.default_exchange = FakeExchange()
        self.declared_queues: list[tuple[str, bool]] = []

    async def declare_queue(self, name: str, *, durable: bool) -> None:
        self.declared_queues.append((name, durable))

    async def close(self) -> None:
        self.is_closed = True


class FakeConnection:
    def __init__(self) -> None:
        self.is_closed = False
        self.channel_instance = FakeChannel()
        self.channel_kwargs = None

    async def channel(self, **kwargs):
        self.channel_kwargs = kwargs
        return self.channel_instance

    async def close(self) -> None:
        self.is_closed = True


@pytest.mark.asyncio
async def test_publish_uses_confirmed_persistent_json_message(monkeypatch) -> None:
    connection = FakeConnection()
    connected_urls: list[str] = []

    async def connect_robust(url: str):
        connected_urls.append(url)
        return connection

    monkeypatch.setattr(rabbit.aio_pika, "connect_robust", connect_robust)
    producer = rabbit.RabbitProducer("amqp://example/")

    await producer.publish("disks", {"event_id": "event-1", "value": "тест"})

    assert connected_urls == ["amqp://example/"]
    assert connection.channel_kwargs == {
        "publisher_confirms": True,
        "on_return_raises": True,
    }
    assert connection.channel_instance.declared_queues == [("disks", True)]
    message, routing_key = connection.channel_instance.default_exchange.published[0]
    assert routing_key == "disks"
    assert json.loads(message.body) == {"event_id": "event-1", "value": "тест"}
    assert message.content_type == "application/json"
    assert message.delivery_mode == DeliveryMode.PERSISTENT
    assert message.message_id == "event-1"

    await producer.close()
    await producer.close()
    assert connection.channel_instance.is_closed
    assert connection.is_closed
