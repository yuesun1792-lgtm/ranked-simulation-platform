
import os
import time


def run_simulation(seconds: int) -> dict:
    pid = os.getpid()
    start = time.time()

    print(
        f"[Worker {pid}] START at {start:.2f}",
        flush=True,
    )

    start_perf = time.perf_counter()
    iterations = 0
    accumulator = 0

    while time.perf_counter() - start_perf < seconds:
        accumulator = (accumulator * 31 + iterations) % 1_000_000_007
        iterations += 1

    end = time.time()

    print(
        f"[Worker {pid}] END at {end:.2f}",
        flush=True,
    )

    return {
        "worker_pid": pid,
        "started_at": start,
        "finished_at": end,
        "elapsed_seconds": round(end - start, 2),
        "iterations": iterations,
        "checksum": accumulator,
    }