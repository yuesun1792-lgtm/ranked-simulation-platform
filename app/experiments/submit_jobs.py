
import asyncio
import json
import urllib.request


def submit_job(seconds: int):
    body = json.dumps({"seconds": seconds}).encode()

    request = urllib.request.Request(
        "http://127.0.0.1:8002/jobs",
        data=body,
        headers={"Content-Type": "application/json"},
        method="POST",
    )

    with urllib.request.urlopen(request) as response:
        return json.load(response)


async def main():
    jobs = await asyncio.gather(
        *[asyncio.to_thread(submit_job, 5) for _ in range(3)]
    )

    for job in jobs:
        print(job)


asyncio.run(main())
