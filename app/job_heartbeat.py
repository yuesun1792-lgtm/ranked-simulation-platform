
import logging
import threading
from uuid import UUID

from app.database import SessionLocal
from app.job_repository import renew_job_lease

logger = logging.getLogger(__name__)


class JobHeartbeat:
    def __init__(
        self,
        job_id: UUID,
        attempt_id: UUID,
        interval_seconds: int = 5,
        lease_seconds: int = 60,
    ):
        self.job_id = job_id
        self.attempt_id = attempt_id
        self.interval_seconds = interval_seconds
        self.lease_seconds = lease_seconds

        self.stop_event = threading.Event()

        self.thread = threading.Thread(
            target=self._run,
            name=f"heartbeat-{job_id}",
            daemon=True,
        )

    def _run(self):
        while not self.stop_event.wait(
            self.interval_seconds
        ):
            try:
                with SessionLocal.begin() as session:
                    renewed = renew_job_lease(
                        session,
                        self.job_id,
                        self.attempt_id,
                        self.lease_seconds,
                    )

                if not renewed:
                    logger.warning(
                        "Heartbeat rejected: job=%s attempt=%s",
                        self.job_id,
                        self.attempt_id,
                    )
                    break

                logger.info(
                    "Heartbeat renewed: job=%s attempt=%s",
                    self.job_id,
                    self.attempt_id,
                )

            except Exception:
                logger.exception(
                    "Heartbeat database error: job=%s",
                    self.job_id,
                )
                # Transient errors may recover on a later tick.
                # Lease expiry still prevents stale results.

    def start(self):
        self.thread.start()

    def stop(self):
        self.stop_event.set()
        self.thread.join()
