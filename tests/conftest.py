
import os

import pytest

# Safety guard: never use the development database.
database_url = os.environ.get("DATABASE_URL", "")

if not database_url.endswith("/ranked_sim_test"):
    raise RuntimeError(
        "Tests require DATABASE_URL ending in /ranked_sim_test"
    )

from sqlalchemy import delete

from app.database import SessionLocal
from app.models import Job
from app.outbox_models import OutboxEvent


@pytest.fixture
def job_tracker():
    """Track test jobs and clean them up after each test."""
    job_ids = []

    yield job_ids

    if job_ids:
        with SessionLocal.begin() as session:
            session.execute(
                delete(OutboxEvent).where(
                    OutboxEvent.job_id.in_(job_ids)
                )
            )
            session.execute(
                delete(Job).where(
                    Job.job_id.in_(job_ids)
                )
            )
