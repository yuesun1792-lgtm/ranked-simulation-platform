
import logging
from uuid import UUID
import time

from app.database import SessionLocal
from app.job_heartbeat import JobHeartbeat
from app.job_repository import (
    claim_job_attempt,
    fail_job_attempt,
    finish_job_attempt,
)
from app.simulation import run_simulation
from app.observability import log_event

logger = logging.getLogger(__name__)



def run_persisted_job(
    job_id_text: str,
    seconds: int,
) -> None:
    job_id = UUID(job_id_text)

    # 1. Claim the job in a short transaction.
    with SessionLocal.begin() as session:
        attempt_id = claim_job_attempt(session, job_id)

    if attempt_id is None:
        log_event(
            logger,
            event="job.claim_rejected",
            component="worker",
            job_id=str(job_id),
        )
        return

    # 2. Start the heartbeat.
    heartbeat = JobHeartbeat(
        job_id=job_id,
        attempt_id=attempt_id,
        interval_seconds=5,
        lease_seconds=60,
    )

    heartbeat.start()

    log_event(
        logger,
        event="job.started",
        component="worker",
        job_id=str(job_id),
        attempt_id=str(attempt_id),
    )

    # 3. Measure actual execution time.
    execution_started = time.perf_counter()

    try:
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

        if saved:
            log_event(
                logger,
                event="job.failed",
                component="worker",
                job_id=str(job_id),
                attempt_id=str(attempt_id),
                error_type=type(exc).__name__,
            )
        else:
            log_event(
                logger,
                event="job.failure_write_rejected",
                component="worker",
                job_id=str(job_id),
                attempt_id=str(attempt_id),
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
            log_event(
                logger,
                event="job.result_rejected",
                component="worker",
                job_id=str(job_id),
                attempt_id=str(attempt_id),
            )
            return

        log_event(
            logger,
            event="job.completed",
            component="worker",
            job_id=str(job_id),
            attempt_id=str(attempt_id),
            duration_seconds=round(
                time.perf_counter() - execution_started,
                3,
            ),
        )
