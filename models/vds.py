from datetime import datetime, timezone

from sqlalchemy import Column, DateTime, ForeignKey, Integer, String, UniqueConstraint

from core.db import Base


class VDS(Base):
    __tablename__ = "vds"
    __table_args__ = (UniqueConstraint("user_id", "name", name="uq_vds_user_id_name"),)

    id = Column(Integer, primary_key=True, autoincrement=True)
    user_id = Column(Integer, nullable=False, index=True)
    name = Column(String(64), nullable=False)
    cpu = Column(Integer, nullable=False)
    ram = Column(Integer, nullable=False)
    status = Column(String(32), nullable=False, default="pending")
    created_at = Column(
        DateTime(timezone=True),
        nullable=False,
        default=lambda: datetime.now(timezone.utc),
    )


class Disk(Base):
    __tablename__ = "disk"

    id = Column(Integer, primary_key=True, autoincrement=True)
    vds_id = Column(Integer, ForeignKey("vds.id", ondelete="CASCADE"), nullable=False)
    size_gb = Column(Integer, nullable=False)
    type = Column(String(16), nullable=False)
    status = Column(String(32), nullable=False, default="pending")
    created_at = Column(
        DateTime(timezone=True),
        nullable=False,
        default=lambda: datetime.now(timezone.utc),
    )
