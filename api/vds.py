from datetime import datetime, timezone
from uuid import uuid4

from fastapi import APIRouter, HTTPException, status
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError

from core.db import get_session
from models.outbox import OutboxEvent
from models.vds import VDS, Disk
from schemas.vds import CreateVDSRequest, DiskResponse, VDSResponse

router = APIRouter()


@router.post("/vds", response_model=VDSResponse, status_code=status.HTTP_201_CREATED)
async def create_vds(req: CreateVDSRequest) -> VDSResponse:
    try:
        async with get_session() as session:
            async with session.begin():
                existing = await session.scalar(
                    select(VDS.id).where(
                        VDS.user_id == req.user_id,
                        VDS.name == req.name,
                    )
                )
                if existing is not None:
                    raise HTTPException(
                        status_code=status.HTTP_409_CONFLICT,
                        detail="vds already exists",
                    )

                vds = VDS(
                    user_id=req.user_id,
                    name=req.name,
                    cpu=req.cpu,
                    ram=req.ram,
                    status="pending",
                )
                session.add(vds)
                await session.flush()

                disk = Disk(
                    vds_id=vds.id,
                    size_gb=req.disk_size_gb,
                    type="ssd",
                    status="pending",
                )
                session.add(disk)
                await session.flush()

                event_payload = {
                    "event_id": str(uuid4()),
                    "type": "disk.create_requested",
                    "vds_id": vds.id,
                    "user_id": vds.user_id,
                    "size_gb": req.disk_size_gb,
                    "disk_type": "ssd",
                    "created_at": vds.created_at.isoformat(),
                    "ts": datetime.now(timezone.utc).isoformat(),
                }
                session.add(
                    OutboxEvent(
                        event_id=event_payload["event_id"],
                        routing_key="disks",
                        payload=event_payload,
                    )
                )

            return VDSResponse(
                id=vds.id,
                name=vds.name,
                status=vds.status,
                cpu=vds.cpu,
                ram=vds.ram,
                disk=DiskResponse(
                    id=disk.id,
                    size_gb=disk.size_gb,
                    type=disk.type,
                    status=disk.status,
                ),
            )
    except IntegrityError as exc:
        error_text = str(exc.orig).lower()
        duplicate_markers = (
            "uq_vds_user_id_name",
            "vds.user_id, vds.name",
        )
        if any(marker in error_text for marker in duplicate_markers):
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail="vds already exists",
            ) from exc
        raise
