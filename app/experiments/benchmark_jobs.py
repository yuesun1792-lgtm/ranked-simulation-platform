
import asyncio
import time

import httpx

BASE_URL = "http://127.0.0.1:8002"
NUM_JOBS = 5
SECONDS_PER_JOB = 5


async def main():
    async with httpx.AsyncClient(timeout=10.0) as client:
        start = time.perf_counter()

        # Concurrently submit all jobs
        responses = await asyncio.gather(
            *[
                client.post(
                    f"{BASE_URL}/jobs",
                    json={"seconds": SECONDS_PER_JOB},
                )
                for _ in range(NUM_JOBS)
            ]
        )

        for response in responses:
            response.raise_for_status()

        jobs = [response.json()["job_id"] for response in responses]
        print(f"Submitted {len(jobs)} jobs")

        finished = set()
        previous_states = {}

        while len(finished) < len(jobs):
            responses = await asyncio.gather(
                *[
                    client.get(f"{BASE_URL}/jobs/{job_id}")
                    for job_id in jobs
                ]
            )

            for response in responses:
                response.raise_for_status()

            for index, (job_id, response) in enumerate(zip(jobs, responses)):
                data = response.json()
                state = data["status"]

                if previous_states.get(job_id) != state:
                    elapsed = time.perf_counter() - start
                    print(
                        f"{elapsed:6.2f}s | "
                        f"Job {index + 1} | {state}"
                    )
                    previous_states[job_id] = state

                if state in {"SUCCEEDED", "FAILED", "CANCELLED"}:
                    finished.add(job_id)

            if len(finished) < len(jobs):
                await asyncio.sleep(0.5)

        total = time.perf_counter() - start
        print(f"\nAll jobs finished in {total:.2f}s")


if __name__ == "__main__":
    asyncio.run(main())
