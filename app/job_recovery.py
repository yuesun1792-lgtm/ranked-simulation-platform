
import logging
from dataclasses import dataclass
from datetime import datetime
from uuid import UUID

from sqlalchemy import func, select
from sqlalchemy.orm import Session

from app.models import Job
from app.outbox_repository import create_outbox_event

logger = logging.getLogger(__name__)

MAX_ATTEMPTS = 3


@dataclass
class RecoveryResult:
    requeued: list[UUID]
    failed: list[UUID]


def recover_expired_jobs(
    session: Session,
    batch_size: int = 10,
) -> RecoveryResult:
    """
    Find expired RUNNING jobs, then requeue or fail them.

    Caller owns the transaction and must commit it.
    """
    stmt = (
        select(Job)
        .where(
            Job.status == "RUNNING",
            Job.lease_until < func.now(),
        )
        .order_by(Job.lease_until)
        .limit(batch_size)
        .with_for_update(skip_locked=True)
    )

    jobs = session.scalars(stmt).all()

    requeued = []
    failed = []

    for job in jobs:
        old_attempt_number = job.attempt_number

        # Revoke the old attempt's execution rights.
        job.attempt_id = None
        job.worker_id = None
        job.lease_until = None
        job.last_heartbeat_at = None

        if old_attempt_number >= MAX_ATTEMPTS:
            job.status = "FAILED"
            job.finished_at = func.now()
            job.error_message = (
                f"Execution lease expired after "
                f"{old_attempt_number} attempts"
            )
            failed.append(job.job_id)

        else:
            job.status = "QUEUED"
            job.started_at = None
            job.finished_at = None
            job.progress = 0.0
            job.result = None
            job.error_message = None

            create_outbox_event(
                session,
                job_id=job.job_id,
                event_type="JOB_RETRY_REQUESTED",
                event_key=(
                    f"JOB_RETRY_REQUESTED:"
                    f"{job.job_id}:"
                    f"{old_attempt_number}"
                ),
            )

            requeued.append(job.job_id)

    session.flush()

    return RecoveryResult(
        requeued=requeued,
        failed=failed,
    )
