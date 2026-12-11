
from concurrent.futures import Future, ProcessPoolExecutor
from contextlib import asynccontextmanager
from uuid import uuid4

from fastapi import FastAPI, HTTPException, Request, status
from pydantic import BaseModel, Field

from app.simulation import run_simulation
from app.db_jobs import router as db_jobs_router


class JobRequest(BaseModel):
    seconds: int = Field(ge=1, le=15)


@asynccontextmanager
async def lifespan(app: FastAPI):
    app.state.executor = ProcessPoolExecutor(max_workers=2)
    app.state.jobs: dict[str, Future] = {}

    yield

    app.state.executor.shutdown(wait=True, cancel_futures=True)


app = FastAPI(lifespan=lifespan)
app.include_router(db_jobs_router)


@app.post("/jobs", status_code=status.HTTP_202_ACCEPTED)
async def create_job(payload: JobRequest, request: Request):
    job_id = str(uuid4())

    future = request.app.state.executor.submit(
        run_simulation,
        payload.seconds,
    )

    request.app.state.jobs[job_id] = future

    return {
        "job_id": job_id,
        "status": "PENDING",
    }


@app.get("/jobs/{job_id}")
async def get_job(job_id: str, request: Request):
    future = request.app.state.jobs.get(job_id)

    if future is None:
        raise HTTPException(status_code=404, detail="Job not found")

    if future.cancelled():
        return {"job_id": job_id, "status": "CANCELLED"}

    if future.running():
        return {"job_id": job_id, "status": "RUNNING"}

    if not future.done():
        return {"job_id": job_id, "status": "PENDING"}

    try:
        result = future.result()
    except Exception as exc:
        return {
            "job_id": job_id,
            "status": "FAILED",
            "error": str(exc),
        }

    return {
        "job_id": job_id,
        "status": "SUCCEEDED",
        "result": result,
    }