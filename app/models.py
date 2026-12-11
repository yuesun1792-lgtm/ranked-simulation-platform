
from datetime import datetime
from uuid import UUID, uuid4

from sqlalchemy import DateTime, Float, String, Text, func, Integer
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column
from sqlalchemy import CheckConstraint, text


class Base(DeclarativeBase):
    pass


class Job(Base):
    __tablename__ = "jobs"

    __table_args__ = (
        CheckConstraint(
            "status IN ('QUEUED', 'RUNNING', 'SUCCEEDED', "
            "'FAILED', 'CANCELLED')",
            name="ck_jobs_status",
        ),
        CheckConstraint(
            "progress BETWEEN 0 AND 1",
            name="ck_jobs_progress",
        ),
    )

    job_id: Mapped[UUID] = mapped_column(
    primary_key=True,
    default=uuid4,
    server_default=text("gen_random_uuid()"),
    )

    status: Mapped[str] = mapped_column(
    String(20),
    nullable=False,
    default="QUEUED",
    server_default=text("'QUEUED'"),
    )

    parameters: Mapped[dict] = mapped_column(
        JSONB,
        nullable=False,
    )

    progress: Mapped[float] = mapped_column(
    Float,
    nullable=False,
    default=0.0,
    server_default=text("0"),
    )

    result: Mapped[dict | None] = mapped_column(JSONB)
    error_message: Mapped[str | None] = mapped_column(Text)

    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
    )

    started_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True)
    )

    finished_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True)
    )

    attempt_id: Mapped[UUID | None] = mapped_column()
    attempt_number: Mapped[int] = mapped_column(
    Integer,
    nullable=False,
    default=0,
    server_default=text("0"),
    )
    worker_id: Mapped[str | None] = mapped_column(Text)
    lease_until: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True)
    )
    last_heartbeat_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True)
    )