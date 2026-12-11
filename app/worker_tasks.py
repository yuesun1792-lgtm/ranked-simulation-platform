
import logging
from uuid import UUID

from app.database import SessionLocal
from app.job_heartbeat import JobHeartbeat
from app.job_repository import (
    claim_job_attempt,
    fail_job_attempt,
    finish_job_attempt,
)
from app.simulation import run_simulation

logger = logging.getLogger(__name__)


def run_persisted_job(
    job_id_text: str,
    seconds: int,
) -> None:
    job_id = UUID(job_id_text)

    # Transaction 1: claim the job.
    with SessionLocal.begin() as session:
        attempt_id = claim_job_attempt(
            session,
            job_id,
        )

    if attempt_id is None:
        logger.warning(
            "Job %s could not be claimed",
            job_id,
        )
        return

    heartbeat = JobHeartbeat(
        job_id=job_id,
        attempt_id=attempt_id,
        interval_seconds=5,
        lease_seconds=60,
    )

    heartbeat.start()

    try:
        # CPU computation without an open DB transaction.
        result = run_simulation(seconds)

    except Exception as exc:
        heartbeat.stop()

        with SessionLocal.begin() as session:
            saved = fail_job_attempt(
                session,
                job_id,
                attempt_id,
                str(exc),
            )

        if not saved:
            logger.warning(
                "Failed to record error: job=%s attempt=%s",
                job_id,
                attempt_id,
            )

        raise

    else:
        heartbeat.stop()

        with SessionLocal.begin() as session:
            saved = finish_job_attempt(
                session,
                job_id,
                attempt_id,
                result,
            )

        if not saved:
            logger.warning(
                "Result rejected: job=%s attempt=%s",
                job_id,
                attempt_id,
            )
            return

        logger.info(
            "Job completed: job=%s attempt=%s",
            job_id,
            attempt_id,
        )
