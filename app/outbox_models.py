
from datetime import datetime
from uuid import UUID, uuid4

from sqlalchemy import (
    DateTime,
    ForeignKey,
    Integer,
    String,
    Text,
    UniqueConstraint,
    func,
    text
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from app.models import Base


class OutboxEvent(Base):
    __tablename__ = "outbox_events"

    __table_args__ = (
        UniqueConstraint(
            "event_key",
            name="uq_outbox_event_key",
        ),
    )

    event_id: Mapped[UUID] = mapped_column(
    primary_key=True,
    default=uuid4,
    server_default=text("gen_random_uuid()"),
    )

    job_id: Mapped[UUID] = mapped_column(
        ForeignKey("jobs.job_id"),
        nullable=False,
    )

    event_type: Mapped[str] = mapped_column(
        String(50),
        nullable=False,
    )

    status: Mapped[str] = mapped_column(
    String(20),
    nullable=False,
    default="PENDING",
    server_default=text("'PENDING'"),
    )

    payload: Mapped[dict] = mapped_column(
        JSONB,
        nullable=False,
    )

    claimed_by: Mapped[str | None] = mapped_column(Text)
    claim_token: Mapped[UUID | None] = mapped_column()
    lease_until: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True)
    )

    attempt_count: Mapped[int] = mapped_column(
    Integer,
    nullable=False,
    default=0,
    server_default=text("0"),
    )

    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
    )

    published_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True)
    )

    event_key: Mapped[str] = mapped_column(
        Text,
        nullable=False,
    )
