
import logging
import time

from app.database import SessionLocal
from app.job_recovery import recover_expired_jobs

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
)

logger = logging.getLogger(__name__)


def recovery_once():
    with SessionLocal.begin() as session:
        result = recover_expired_jobs(
            session,
            batch_size=10,
        )

    # Commit has completed successfully.
    for job_id in result.requeued:
        logger.warning(
            "Recovered job=%s -> QUEUED",
            job_id,
        )

    for job_id in result.failed:
        logger.error(
            "Job=%s exhausted retry budget -> FAILED",
            job_id,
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
