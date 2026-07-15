import pytest
from fastapi import HTTPException, status
from pydantic import ValidationError
from sqlalchemy import func, select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

import api.vds as vds_api
from models.outbox import OutboxEvent
from models.vds import Disk, VDS
from schemas.vds import CreateVDSRequest


def request_data(**overrides: object) -> dict[str, object]:
    data: dict[str, object] = {
        "user_id": 101,
        "name": "primary",
        "cpu": 4,
        "ram": 8192,
        "disk_size_gb": 80,
    }
    data.update(overrides)
    return data


@pytest.mark.parametrize("field", ["user_id", "cpu", "ram", "disk_size_gb"])
def test_negative_numeric_values_are_rejected(field: str) -> None:
    with pytest.raises(ValidationError):
        CreateVDSRequest.model_validate(request_data(**{field: -1}))


def test_blank_name_is_rejected() -> None:
    with pytest.raises(ValidationError):
        CreateVDSRequest.model_validate(request_data(name=" \t\n "))


def test_name_is_trimmed_before_length_validation() -> None:
    name = "x" * 64

    request = CreateVDSRequest.model_validate(request_data(name=f"  {name}  "))

    assert request.name == name


@pytest.mark.parametrize("field", ["user_id", "cpu", "ram", "disk_size_gb"])
@pytest.mark.parametrize("value", [False, True])
def test_booleans_are_rejected_for_integer_fields(field: str, value: bool) -> None:
    with pytest.raises(ValidationError):
        CreateVDSRequest.model_validate(request_data(**{field: value}))


@pytest.mark.asyncio
async def test_create_vds_persists_vds_disk_and_outbox_atomically(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    req = CreateVDSRequest.model_validate(request_data())

    response = await vds_api.create_vds(req)

    assert response.name == "primary"
    assert response.status == "pending"
    assert response.disk.size_gb == 80
    assert response.disk.type == "ssd"
    assert response.disk.status == "pending"

    async with session_factory() as session:
        vds = await session.scalar(select(VDS))
        disk = await session.scalar(select(Disk))
        event = await session.scalar(select(OutboxEvent))

    assert vds is not None
    assert disk is not None
    assert event is not None
    assert vds.id == response.id
    assert disk.id == response.disk.id
    assert disk.vds_id == vds.id
    assert event.status == "pending"
    assert event.attempts == 0
    assert isinstance(event.payload, dict)
    assert event.payload["event_id"] == event.event_id
    assert event.payload["type"] == "disk.create_requested"
    assert event.payload["vds_id"] == vds.id
    assert event.payload["user_id"] == vds.user_id
    assert event.payload["size_gb"] == disk.size_gb


@pytest.mark.asyncio
async def test_duplicate_user_and_name_returns_409_without_extra_rows(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    req = CreateVDSRequest.model_validate(request_data())
    await vds_api.create_vds(req)

    with pytest.raises(HTTPException) as exc_info:
        await vds_api.create_vds(req)

    assert exc_info.value.status_code == status.HTTP_409_CONFLICT
    assert exc_info.value.detail == "vds already exists"

    async with session_factory() as session:
        vds_count = await session.scalar(select(func.count()).select_from(VDS))
        disk_count = await session.scalar(select(func.count()).select_from(Disk))
        event_count = await session.scalar(
            select(func.count()).select_from(OutboxEvent)
        )

    assert (vds_count, disk_count, event_count) == (1, 1, 1)


@pytest.mark.asyncio
async def test_same_user_can_create_vds_with_two_different_names(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    first = await vds_api.create_vds(
        CreateVDSRequest.model_validate(request_data(name="primary"))
    )
    second = await vds_api.create_vds(
        CreateVDSRequest.model_validate(request_data(name="secondary"))
    )

    assert first.id != second.id

    async with session_factory() as session:
        names = list(
            await session.scalars(
                select(VDS.name).where(VDS.user_id == 101).order_by(VDS.name)
            )
        )
        disk_count = await session.scalar(select(func.count()).select_from(Disk))
        event_count = await session.scalar(
            select(func.count()).select_from(OutboxEvent)
        )

    assert names == ["primary", "secondary"]
    assert disk_count == 2
    assert event_count == 2


@pytest.mark.asyncio
async def test_outbox_failure_rolls_back_the_whole_vds_transaction(
    session_factory: async_sessionmaker[AsyncSession],
    monkeypatch,
) -> None:
    monkeypatch.setattr(vds_api, "uuid4", lambda: "fixed-event-id")
    await vds_api.create_vds(
        CreateVDSRequest.model_validate(request_data(name="primary"))
    )

    with pytest.raises(IntegrityError):
        await vds_api.create_vds(
            CreateVDSRequest.model_validate(request_data(name="secondary"))
        )

    async with session_factory() as session:
        vds_count = await session.scalar(select(func.count()).select_from(VDS))
        disk_count = await session.scalar(select(func.count()).select_from(Disk))
        event_count = await session.scalar(
            select(func.count()).select_from(OutboxEvent)
        )

    assert (vds_count, disk_count, event_count) == (1, 1, 1)
