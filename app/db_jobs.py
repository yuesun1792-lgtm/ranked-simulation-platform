
from uuid import UUID

from fastapi import APIRouter, HTTPException, Request, status
from pydantic import BaseModel, Field

from app.database import SessionLocal
from app.job_repository import create_job, fail_job, get_job
from app.worker_tasks import run_persisted_job
from app.celery_tasks import run_simulation_task
from app.outbox_repository import create_outbox_event

router = APIRouter(prefix="/db/jobs", tags=["Database Jobs"])


class JobCreateRequest(BaseModel):
    seconds: int = Field(ge=1, le=15)


@router.post("", status_code=status.HTTP_202_ACCEPTED)
def create_db_job(payload: JobCreateRequest, request: Request):
    # Commit the job record before submitting CPU work.
    with SessionLocal.begin() as session:
        job_id = create_job(
            session,
            parameters={"seconds": payload.seconds},
        )
        create_outbox_event(
            session,
            job_id=job_id,
        )

    # try:
    #     # request.app.state.executor.submit(
    #     #     run_persisted_job,
    #     #     str(job_id),
    #     #     payload.seconds,
    #     # )
    #     run_simulation_task.delay(str(job_id))
    # except Exception:
    #     with SessionLocal.begin() as session:
    #         fail_job(
    #             session,
    #             job_id,
    #             "Could not submit task to process pool",
    #             expected_status="QUEUED",
    #         )
    #     raise HTTPException(
    #         status_code=503,
    #         detail="Job executor unavailable",
    #     )

    return {
        "job_id": str(job_id),
        "status": "QUEUED",
    }


@router.get("/{job_id}")
def get_db_job(job_id: UUID):
    with SessionLocal() as session:
        job = get_job(session, job_id)

        if job is None:
            raise HTTPException(
                status_code=404,
                detail="Job not found",
            )

        return {
            "job_id": str(job.job_id),
            "status": job.status,
            "parameters": job.parameters,
            "progress": job.progress,
            "result": job.result,
            "error_message": job.error_message,
            "created_at": job.created_at,
            "started_at": job.started_at,
            "finished_at": job.finished_at,
        }
