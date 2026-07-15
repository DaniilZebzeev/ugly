from datetime import datetime, timezone

from sqlalchemy import JSON, Column, DateTime, Index, Integer, String, text

from core.db import Base


class OutboxEvent(Base):
    __tablename__ = "outbox_events"
    __table_args__ = (Index("ix_outbox_status_id", "status", "id"),)

    id = Column(Integer, primary_key=True, autoincrement=True)
    event_id = Column(String(36), nullable=False, unique=True)
    routing_key = Column(String(128), nullable=False)
    payload = Column(JSON, nullable=False)
    status = Column(
        String(16), nullable=False, default="pending", server_default="pending"
    )
    attempts = Column(Integer, nullable=False, default=0, server_default=text("0"))
    created_at = Column(
        DateTime(timezone=True),
        nullable=False,
        default=lambda: datetime.now(timezone.utc),
    )
    sent_at = Column(DateTime(timezone=True), nullable=True)
