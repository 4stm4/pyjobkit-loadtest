"""Spawn-safe worker process entry (must not import web.py / uvicorn)."""

from __future__ import annotations


def main(credits, counter, concurrency: int) -> None:
    import asyncio

    from logger_cfg import setup_logging

    setup_logging()
    if isinstance(credits, tuple):
        from job_ring import SharedJobRing

        credits = SharedJobRing.attach(credits[0], credits[1])
    asyncio.run(_run(credits, counter, concurrency))


async def _run(credits, counter, concurrency: int) -> None:
    from app import worker_runner
    from memory_db import create_worker_engine

    engine = await create_worker_engine(credits, counter)
    await worker_runner(engine, concurrency)
