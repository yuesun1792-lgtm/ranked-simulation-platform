
import pytest

from sqlalchemy import select

from app.database import SessionLocal
from app.models import Job
from app.outbox_models import OutboxEvent
from app.job_repository import create_job
from app.outbox_repository import create_outbox_event


def test_job_and_outbox_rollback():
    job_id = None

    with pytest.raises(RuntimeError):
        with SessionLocal.begin() as session:
            job_id = create_job(
                session,
                {"seconds": 5},
            )

            create_outbox_event(
                session,
                job_id,
            )

            # Both INSERTs have been flushed.
            # Now simulate a failure before COMMIT.
            raise RuntimeError("Simulated failure")

    with SessionLocal() as session:
        job = session.get(Job, job_id)

        events = session.scalars(
            select(OutboxEvent).where(
                OutboxEvent.job_id == job_id
            )
        ).all()

    assert job is None
    assert len(events) == 0



from concurrent.futures import ThreadPoolExecutor
from threading import Barrier

from app.job_repository import claim_job_attempt


def test_only_one_worker_can_claim(job_tracker):
    with SessionLocal.begin() as session:
        job_id = create_job(
            session,
            {"seconds": 5},
        )

    job_tracker.append(job_id)

    barrier = Barrier(2)

    def try_claim():
        # Coordinate two threads to attempt the claim
        # at approximately the same time.
        barrier.wait(timeout=5)

        with SessionLocal.begin() as session:
            return claim_job_attempt(
                session,
                job_id,
            )

    with ThreadPoolExecutor(max_workers=2) as pool:
        futures = [
            pool.submit(try_claim)
            for _ in range(2)
        ]
        results = [
            future.result(timeout=10)
            for future in futures
        ]

    successful_attempts = [
        attempt_id
        for attempt_id in results
        if attempt_id is not None
    ]

    assert len(successful_attempts) == 1

    with SessionLocal() as session:
        job = session.get(Job, job_id)

        assert job.status == "RUNNING"
        assert job.attempt_number == 1



from uuid import uuid4

from app.job_repository import finish_job_attempt


def test_stale_attempt_cannot_finish(job_tracker):
    with SessionLocal.begin() as session:
        job_id = create_job(
            session,
            {"seconds": 5},
        )

    job_tracker.append(job_id)

    # Real worker claims the job.
    with SessionLocal.begin() as session:
        real_attempt_id = claim_job_attempt(
            session,
            job_id,
        )

    assert real_attempt_id is not None

    # An unrelated attempt tries to save a fake result.
    with SessionLocal.begin() as session:
        accepted = finish_job_attempt(
            session,
            job_id,
            uuid4(),
            {"fake_result": True},
        )

    assert accepted is False

    # The legitimate attempt should still be accepted.
    with SessionLocal.begin() as session:
        accepted = finish_job_attempt(
            session,
            job_id,
            real_attempt_id,
            {"checksum": 123},
        )

    assert accepted is True

    with SessionLocal() as session:
        job = session.get(Job, job_id)

        assert job.status == "SUCCEEDED"
        assert job.result == {"checksum": 123}
        assert job.progress == 1.0



from datetime import datetime, timedelta, timezone

from sqlalchemy import update

from app.job_recovery import recover_expired_jobs


def test_expired_job_creates_retry_event(job_tracker):
    # 1. Create a Job and its original Outbox Event.
    with SessionLocal.begin() as session:
        job_id = create_job(
            session,
            {"seconds": 5},
        )
        create_outbox_event(session, job_id)

    job_tracker.append(job_id)

    # 2. First worker claims the Job.
    with SessionLocal.begin() as session:
        first_attempt_id = claim_job_attempt(
            session,
            job_id,
        )

    assert first_attempt_id is not None

    # 3. Simulate a crashed worker by expiring its lease.
    expired_time = (
        datetime.now(timezone.utc)
        - timedelta(seconds=10)
    )

    with SessionLocal.begin() as session:
        session.execute(
            update(Job)
            .where(Job.job_id == job_id)
            .values(lease_until=expired_time)
        )

    # 4. Recovery should requeue the Job.
    with SessionLocal.begin() as session:
        result = recover_expired_jobs(session)

    assert job_id in recovered_job_ids(result.requeued)
    assert job_id not in recovered_job_ids(result.failed)

    with SessionLocal() as session:
        job = session.get(Job, job_id)

        assert job.status == "QUEUED"
        assert job.attempt_id is None
        assert job.attempt_number == 1

        events = session.scalars(
            select(OutboxEvent).where(
                OutboxEvent.job_id == job_id
            )
        ).all()

        assert len(events) == 2

        retry_events = [
            event for event in events
            if event.event_type == "JOB_RETRY_REQUESTED"
        ]

        assert len(retry_events) == 1
        assert retry_events[0].status == "PENDING"

    # 5. Recovery must not enqueue the same job again.
    with SessionLocal.begin() as session:
        second_result = recover_expired_jobs(session)

    assert job_id not in recovered_job_ids(second_result.requeued)

    # 6. A new worker can claim a fresh attempt.
    with SessionLocal.begin() as session:
        second_attempt_id = claim_job_attempt(
            session,
            job_id,
        )

    assert second_attempt_id is not None
    assert second_attempt_id != first_attempt_id

    with SessionLocal() as session:
        job = session.get(Job, job_id)
        assert job.attempt_number == 2

    # 7. The old worker cannot submit results.
    with SessionLocal.begin() as session:
        accepted = finish_job_attempt(
            session,
            job_id,
            first_attempt_id,
            {"stale": True},
        )

    assert accepted is False

    # 8. The current attempt can finish.
    with SessionLocal.begin() as session:
        accepted = finish_job_attempt(
            session,
            job_id,
            second_attempt_id,
            {"recovered": True},
        )

    assert accepted is True


 
def test_recovery_exhausts_retry_budget(job_tracker):
    with SessionLocal.begin() as session:
        job_id = create_job(session, {"seconds": 5})
        create_outbox_event(session, job_id)

    job_tracker.append(job_id)

    expired = datetime.now(timezone.utc) - timedelta(seconds=10)

    # Construct a RUNNING job whose third attempt expired.
    with SessionLocal.begin() as session:
        session.execute(
            update(Job)
            .where(Job.job_id == job_id)
            .values(
                status="RUNNING",
                attempt_id=uuid4(),
                attempt_number=3,
                lease_until=expired,
            )
        )

    with SessionLocal.begin() as session:
        result = recover_expired_jobs(session)

    assert job_id in recovered_job_ids(result.failed)
    assert job_id not in recovered_job_ids(result.requeued)

    with SessionLocal() as session:
        job = session.get(Job, job_id)

        events = session.scalars(
            select(OutboxEvent).where(
                OutboxEvent.job_id == job_id
            )
        ).all()

        assert job.status == "FAILED"
        assert job.attempt_number == 3
        assert job.finished_at is not None

        # No retry event should be created.
        assert len(events) == 1
        assert events[0].event_type == "JOB_CREATED"



def test_concurrent_recovery_only_requeues_once(job_tracker):
    with SessionLocal.begin() as session:
        job_id = create_job(session, {"seconds": 5})
        create_outbox_event(session, job_id)

    job_tracker.append(job_id)

    expired = datetime.now(timezone.utc) - timedelta(seconds=10)

    with SessionLocal.begin() as session:
        session.execute(
            update(Job)
            .where(Job.job_id == job_id)
            .values(
                status="RUNNING",
                attempt_id=uuid4(),
                attempt_number=1,
                lease_until=expired,
            )
        )

    barrier = Barrier(2)

    def recover_concurrently():
        barrier.wait(timeout=5)

        # Each thread uses an independent transaction.
        with SessionLocal.begin() as session:
            result = recover_expired_jobs(session)
            return job_id in recovered_job_ids(result.requeued)

    with ThreadPoolExecutor(max_workers=2) as pool:
        futures = [
            pool.submit(recover_concurrently)
            for _ in range(2)
        ]
        results = [
            future.result(timeout=10)
            for future in futures
        ]

    # Exactly one transaction should recover this job.
    assert sum(results) == 1

    with SessionLocal() as session:
        job = session.get(Job, job_id)

        retry_events = session.scalars(
            select(OutboxEvent).where(
                OutboxEvent.job_id == job_id,
                OutboxEvent.event_type == "JOB_RETRY_REQUESTED",
            )
        ).all()

        assert job.status == "QUEUED"
        assert len(retry_events) == 1

def recovered_job_ids(events):
    return {event.job_id for event in events}