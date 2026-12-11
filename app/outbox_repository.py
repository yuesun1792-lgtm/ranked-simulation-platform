
from uuid import UUID

from sqlalchemy.orm import Session
from app.outbox_models import OutboxEvent
from datetime import datetime, timedelta, timezone
from uuid import UUID, uuid4

from sqlalchemy import or_, select, update
from sqlalchemy.orm import Session

from app.outbox_models import OutboxEvent


def create_outbox_event(
    session: Session,
    job_id: UUID,
    event_type: str = "JOB_CREATED",
    event_key: str | None = None,
) -> UUID:
    if event_key is None:
        if event_type != "JOB_CREATED":
            raise ValueError(
                "Explicit event_key required for "
                "non-JOB_CREATED events"
            )
        event_key = f"JOB_CREATED:{job_id}"

    event = OutboxEvent(
        job_id=job_id,
        event_type=event_type,
        event_key=event_key,
        status="PENDING",
        payload={"job_id": str(job_id)},
    )

    session.add(event)
    session.flush()

    return event.event_id


def claim_outbox_events(
    session: Session,
    dispatcher_id: str,
    batch_size: int = 10,
    lease_seconds: int = 30,
) -> list[dict]:
    now = datetime.now(timezone.utc)

    stmt = (
        select(OutboxEvent)
        .where(
            or_(
                OutboxEvent.status == "PENDING",
                (
                    (OutboxEvent.status == "IN_PROGRESS")
                    & (OutboxEvent.lease_until < now)
                ),
            )
        )
        .order_by(OutboxEvent.created_at)
        .limit(batch_size)
        .with_for_update(skip_locked=True)
    )

    events = session.scalars(stmt).all()

    claimed = []

    for event in events:
        token = uuid4()

        event.status = "IN_PROGRESS"
        event.claimed_by = dispatcher_id
        event.claim_token = token
        event.lease_until = now + timedelta(
            seconds=lease_seconds
        )
        event.attempt_count += 1

        claimed.append({
            "event_id": event.event_id,
            "job_id": event.job_id,
            "event_type": event.event_type,
            "claim_token": token,
        })

    session.flush()
    return claimed


def mark_outbox_published(
    session: Session,
    event_id: UUID,
    claim_token: UUID,
) -> bool:
    stmt = (
        update(OutboxEvent)
        .where(
            OutboxEvent.event_id == event_id,
            OutboxEvent.status == "IN_PROGRESS",
            OutboxEvent.claim_token == claim_token,
        )
        .values(
            status="PUBLISHED",
            published_at=datetime.now(timezone.utc),
            claimed_by=None,
            claim_token=None,
            lease_until=None,
        )
        .returning(OutboxEvent.event_id)
    )

    return session.execute(stmt).scalar_one_or_none() is not None
