
import logging
import os
import time

from app.database import SessionLocal
from app.outbox_repository import (
    claim_outbox_events,
    mark_outbox_published,
)
from app.celery_tasks import run_simulation_task
from app.observability import log_event


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
)
logger = logging.getLogger(__name__)

DISPATCHER_ID = f"dispatcher-{os.getpid()}"


def dispatch_once() -> int:
    # Step 1: Claim events in a short DB transaction.
    with SessionLocal.begin() as session:
        events = claim_outbox_events(
            session,
            dispatcher_id=DISPATCHER_ID,
            batch_size=5,
            lease_seconds=30,
        )

    # The DB transaction has committed.
    # The row locks are now released.
    for event in events:
        event_id = event["event_id"]
        job_id = event["job_id"]

        try:
            # Step 2: Publish to Redis.
            task = run_simulation_task.apply_async(
                args=(str(job_id),),
                retry=False,
            )

            logger.info(
                "Published event=%s job=%s celery_task=%s",
                event_id,
                job_id,
                task.id,
            )
            log_event(
                logger,
                event="job.published",
                component="dispatcher",
                job_id=str(job_id),
                event_id=str(event_id),
            )

        except Exception:
            logger.exception(
                "Publish failed for event=%s",
                event_id,
            )

            # Leave IN_PROGRESS untouched.
            # It can be reclaimed after lease expiry.
            continue

        # Step 3: Mark event as published.
        with SessionLocal.begin() as session:
            updated = mark_outbox_published(
                session,
                event_id=event_id,
                claim_token=event["claim_token"],
            )

        if not updated:
            logger.warning(
                "Stale claim for event=%s",
                event_id,
            )

    return len(events)


def main():
    logger.info("Starting dispatcher %s", DISPATCHER_ID)

    try:
        while True:
            dispatch_once()
            time.sleep(2)
    except KeyboardInterrupt:
        logger.info("Dispatcher stopped")


if __name__ == "__main__":
    main()
