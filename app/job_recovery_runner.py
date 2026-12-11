
import logging
import time

from app.database import SessionLocal
from app.job_recovery import recover_expired_jobs
from app.observability import log_event


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
)

logger = logging.getLogger(__name__)


def recovery_once():
    # Database transaction.
    with SessionLocal.begin() as session:
        result = recover_expired_jobs(
            session,
            batch_size=10,
        )

    # Transaction committed successfully.
    # Only now emit structured logs.

    for event in result.requeued:
        log_event(
            logger,
            event="job.requeued",
            component="recovery",
            job_id=str(event.job_id),
            previous_attempt_number=(
                event.previous_attempt_number
            ),
            reason="lease_expired",
        )

    for event in result.failed:
        log_event(
            logger,
            event="job.retries_exhausted",
            component="recovery",
            job_id=str(event.job_id),
            previous_attempt_number=(
                event.previous_attempt_number
            ),
            reason="max_attempts_reached",
        )

    return result


def main():
    logger.info("Starting Job Recovery Process")

    try:
        while True:
            try:
                recovery_once()
            except Exception:
                logger.exception(
                    "Recovery iteration failed"
                )

            time.sleep(2)

    except KeyboardInterrupt:
        logger.info("Recovery stopped")


if __name__ == "__main__":
    main()
