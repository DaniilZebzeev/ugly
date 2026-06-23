from datetime import datetime
from uuid import uuid4

from fastapi import FastAPI, HTTPException
from pydantic import BaseModel
from sqlalchemy import Column, DateTime, ForeignKey, Integer, String, func, select
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import declarative_base

Base = declarative_base()


class VDS(Base):
    __tablename__ = "vds"

    id = Column(Integer, primary_key=True, autoincrement=True)
    user_id = Column(Integer, nullable=False, index=True)
    name = Column(String(64), nullable=False)
    cpu = Column(Integer, nullable=False)
    ram = Column(Integer, nullable=False)
    status = Column(String(32), nullable=False, default="pending")
    created_at = Column(DateTime, server_default=func.now())


class Disk(Base):
    __tablename__ = "disk"

    id = Column(Integer, primary_key=True, autoincrement=True)
    vds_id = Column(Integer, ForeignKey("vds.id"), nullable=False)
    size_gb = Column(Integer, nullable=False)
    type = Column(String(16), nullable=False)
    status = Column(String(32), nullable=False, default="pending")
    created_at = Column(DateTime, server_default=func.now())


class CreateVDSRequest(BaseModel):
    user_id: int
    name: str
    cpu: int
    ram: int
    disk_size_gb: int


class RabbitProducer:
    async def publish(self, routing_key: str, payload: dict) -> None: ...


def get_session() -> AsyncSession: ...
def get_producer() -> RabbitProducer: ...


app = FastAPI()


@app.post("/vds")
async def create_vds(req: CreateVDSRequest):
    session = get_session()
    producer = get_producer()

    if req.cpu <= 0 or req.cpu > 32:
        raise HTTPException(status_code=400, detail="bad cpu")
    if req.ram <= 0 or req.ram > 131072:
        raise HTTPException(status_code=400, detail="bad ram")
    if req.disk_size_gb < 10:
        raise HTTPException(status_code=400, detail="disk too small")
    if not req.name or len(req.name) > 64:
        raise HTTPException(status_code=400, detail="bad name")

    existing = await session.execute(
        select(VDS.id).where(VDS.user_id == req.user_id, VDS.name == req.name)
    )
    if existing.first() is not None:
        raise HTTPException(status_code=409, detail="vds already exists")

    vds = VDS(
        user_id=req.user_id,
        name=req.name,
        cpu=req.cpu,
        ram=req.ram,
        status="pending",
    )
    session.add(vds)
    await session.commit()

    event = {
        "event_id": str(uuid4()),
        "type": "disk.create_requested",
        "vds_id": vds.id,
        "user_id": vds.user_id,
        "size_gb": req.disk_size_gb,
        "disk_type": "ssd",
        "created_at": vds.created_at.isoformat(),
        "ts": datetime.utcnow().isoformat(),
    }
    await producer.publish("disks", event)

    disk = Disk(
        vds_id=vds.id,
        size_gb=req.disk_size_gb,
        type="ssd",
        status="pending",
    )
    session.add(disk)
    await session.commit()

    return {
        "id": vds.id,
        "name": vds.name,
        "status": vds.status,
        "cpu": vds.cpu,
        "ram": vds.ram,
        "disk": {
            "id": disk.id,
            "size_gb": disk.size_gb,
            "type": disk.type,
            "status": disk.status,
        },
    }