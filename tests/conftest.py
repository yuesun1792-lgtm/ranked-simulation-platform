
import os

import pytest

# Safety guard: never use the development database.
import os
from sqlalchemy.engine import make_url

database_url = os.environ.get("DATABASE_URL")

if not database_url:
    raise RuntimeError("DATABASE_URL is required")

database_name = make_url(database_url).database

ALLOWED_TEST_DATABASES = {
    "ranked_sim_test",
    "ranked_sim_ci_test",
}

if database_name not in ALLOWED_TEST_DATABASES:
    raise RuntimeError(
        f"Refusing to run tests on database: {database_name}"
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
