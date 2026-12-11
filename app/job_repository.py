
import os
import socket
from datetime import datetime, timezone, timedelta
from uuid import UUID, uuid4

from sqlalchemy import func, update
from sqlalchemy.orm import Session

from app.models import Job


def create_job(session: Session, parameters: dict) -> UUID:
    job = Job(
        parameters=parameters,
        status="QUEUED",
        progress=0.0,
    )
    session.add(job)
    session.flush()
    return job.job_id


def get_job(session: Session, job_id: UUID) -> Job | None:
    return session.get(Job, job_id)


def claim_job(session: Session, job_id: UUID) -> bool:
    statement = (
        update(Job)
        .where(
            Job.job_id == job_id,
            Job.status == "QUEUED",
        )
        .values(
            status="RUNNING",
            started_at=datetime.now(timezone.utc),
        )
        .returning(Job.job_id)
    )

    claimed_id = session.execute(statement).scalar_one_or_none()
    return claimed_id is not None


def finish_job(
    session: Session,
    job_id: UUID,
    result: dict,
) -> bool:
    statement = (
        update(Job)
        .where(
            Job.job_id == job_id,
            Job.status == "RUNNING",
        )
        .values(
            status="SUCCEEDED",
            progress=1.0,
            result=result,
            finished_at=datetime.now(timezone.utc),
        )
        .returning(Job.job_id)
    )

    return session.execute(statement).scalar_one_or_none() is not None


def fail_job(
    session: Session,
    job_id: UUID,
    error: str,
    expected_status: str = "RUNNING",
) -> bool:
    statement = (
        update(Job)
        .where(
            Job.job_id == job_id,
            Job.status == expected_status,
        )
        .values(
            status="FAILED",
            error_message=error[:1000],
            finished_at=datetime.now(timezone.utc),
        )
        .returning(Job.job_id)
    )

    return session.execute(statement).scalar_one_or_none() is not None


LEASE_SECONDS = 60


def claim_job_attempt(
    session: Session,
    job_id: UUID,
) -> UUID | None:
    """Claim a QUEUED job and create a new attempt."""
    new_attempt_id = uuid4()

    stmt = (
        update(Job)
        .where(
            Job.job_id == job_id,
            Job.status == "QUEUED",
        )
        .values(
            status="RUNNING",
            attempt_id=new_attempt_id,
            attempt_number=Job.attempt_number + 1,
            worker_id=f"{socket.gethostname()}:pid-{os.getpid()}",
            started_at=func.now(),
            last_heartbeat_at=func.now(),
            lease_until=func.now()
            + timedelta(seconds=LEASE_SECONDS),
            error_message=None,
        )
        .returning(Job.attempt_id)
    )

    return session.execute(stmt).scalar_one_or_none()


def finish_job_attempt(
    session: Session,
    job_id: UUID,
    attempt_id: UUID,
    result: dict,
) -> bool:
    """Persist result only for the current valid attempt."""
    stmt = (
        update(Job)
        .where(
            Job.job_id == job_id,
            Job.status == "RUNNING",
            Job.attempt_id == attempt_id,
            Job.lease_until > func.now(),
        )
        .values(
            status="SUCCEEDED",
            progress=1.0,
            result=result,
            finished_at=func.now(),
            lease_until=None,
        )
        .returning(Job.job_id)
    )

    return session.execute(stmt).scalar_one_or_none() is not None


def fail_job_attempt(
    session: Session,
    job_id: UUID,
    attempt_id: UUID,
    error: str,
) -> bool:
    """Record failure only for the current valid attempt."""
    stmt = (
        update(Job)
        .where(
            Job.job_id == job_id,
            Job.status == "RUNNING",
            Job.attempt_id == attempt_id,
            Job.lease_until > func.now(),
        )
        .values(
            status="FAILED",
            error_message=error[:1000],
            finished_at=func.now(),
            lease_until=None,
        )
        .returning(Job.job_id)
    )

    return session.execute(stmt).scalar_one_or_none() is not None

def renew_job_lease(
    session: Session,
    job_id: UUID,
    attempt_id: UUID,
    lease_seconds: int = 60,
) -> bool:
    """Renew the lease only for the current valid attempt."""

    stmt = (
        update(Job)
        .where(
            Job.job_id == job_id,
            Job.status == "RUNNING",
            Job.attempt_id == attempt_id,
            Job.lease_until > func.now(),
        )
        .values(
            last_heartbeat_at=func.now(),
            lease_until=func.now()
            + timedelta(seconds=lease_seconds),
        )
        .returning(Job.job_id)
    )

    return session.execute(
        stmt
    ).scalar_one_or_none() is not None


