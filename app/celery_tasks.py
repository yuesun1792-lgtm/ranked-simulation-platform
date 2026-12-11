
import os
import time
from uuid import UUID

from app.celery_app import celery_app
from app.database import SessionLocal
from app.job_repository import get_job
from app.worker_tasks import run_persisted_job


@celery_app.task(name="simulation.test_task")
def test_task(seconds: int):
    print(
        f"START: Worker PID={os.getpid()}",
        flush=True,
    )

    time.sleep(seconds)

    print(
        f"FINISHED: Worker PID={os.getpid()}",
        flush=True,
    )

    return {"status": "completed"}

@celery_app.task(name="simulation.run_persisted")
def run_simulation_task(job_id_text: str):
    job_id = UUID(job_id_text)

    # Read authoritative parameters from PostgreSQL
    with SessionLocal() as session:
        job = get_job(session, job_id)

        if job is None:
            raise ValueError(f"Job {job_id} not found")

        seconds = job.parameters["seconds"]

    # Existing code manages claim, execution and result persistence.
    run_persisted_job(job_id_text, seconds)

