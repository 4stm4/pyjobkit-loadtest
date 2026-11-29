import asyncio
import os
import time
import multiprocessing as mp
import psutil
from collections import deque
from typing import Iterable, Tuple

from pyjobkit import Engine, Worker
from logger_cfg import logger, setup_logging
from memory_db import (
    create_engine,
    create_instrumented_executor,
    CreditBackend,
    RingBackend,
    SharedCounter,
    SharedCredits,
    set_shared_counter,
)

# Настраиваем логирование для чистого вывода
setup_logging()


class Metrics:
    processed: int = 0
    enqueued: int = 0
    last_processed: int = 0
    last_time: float = time.time()
    start_time: float = time.time()
    rps_history: deque = deque(maxlen=60)  # последние 60 секунд
    cpu_history: deque = deque(maxlen=60)  # CPU % за 60 секунд
    ram_history: deque = deque(maxlen=60)  # RAM MB за 60 секунд
    error_events: int = 0
    last_error: str | None = None
    # Memory profiling
    running_dict_size: int = 0  # Размер _running dict в FastQueueBackend
    queue_size: int = 0  # Размер очереди
    # Long-term history (per minute)
    rps_per_minute: deque = deque(maxlen=1440)  # 24 часа по минутам
    cpu_per_minute: deque = deque(maxlen=1440)  # CPU % по минутам
    ram_per_minute: deque = deque(maxlen=1440)  # RAM MB по минутам
    minute_samples: list = []  # Сэмплы RPS за текущую минуту
    cpu_samples: list = []  # Сэмплы CPU за текущую минуту
    ram_samples: list = []  # Сэмплы RAM за текущую минуту
    last_minute: int = 0  # Последняя обработанная минута


metrics = Metrics()


def load_settings() -> Tuple[int, int, int]:
    """Read configuration from the environment with safe defaults."""

    rate = int(os.getenv("ENQUEUE_RATE", "200"))
    concurrency = int(os.getenv("CONCURRENCY", "8"))
    processes = int(os.getenv("WORKER_PROCESSES", "0")) or (os.cpu_count() or 1)

    logger.info(
        "Запускаем memory backend, enqueue=%s/s, concurrency=%s, processes=%s",
        rate,
        concurrency,
        processes,
    )

    return rate, concurrency, processes


async def enqueuer(engine: Engine, rate: int):
    """Keep the packed ring full; sleep only when there is no room."""

    default_timeout_s = 3_000
    backend = engine.backend
    cap = getattr(getattr(backend, "_ring", None), "cap", None)
    if cap:
        batch_size = min(65536, max(1024, cap // 4))
        while True:
            try:
                n = backend.add_jobs(batch_size)
                metrics.enqueued += n
                if n < batch_size:
                    await asyncio.sleep(0.001)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                metrics.error_events += 1
                metrics.last_error = f"Не удалось поставить задачу: {exc}"
                await asyncio.sleep(0.1)
        return

    batch_size = max(1, rate // 100)
    interval = batch_size / rate if rate > 0 else 0.01
    max_queue = rate * 3

    while True:
        try:
            q = getattr(backend, "_queue", None)
            qsize = q.qsize() if q is not None and hasattr(q, "qsize") else (
                metrics.enqueued - metrics.processed
            )
            if qsize >= max_queue:
                await asyncio.sleep(0.001)
                continue

            want = min(batch_size, max_queue - qsize)
            if hasattr(backend, "add_jobs"):
                n = backend.add_jobs(want)
            else:
                n = len(
                    await backend.enqueue_many(
                        [{"kind": "hash", "payload": {}, "timeout_s": default_timeout_s}]
                        * want
                    )
                )
            metrics.enqueued += n
            await asyncio.sleep(interval)

        except asyncio.CancelledError:
            raise
        except Exception as exc:
            metrics.error_events += 1
            metrics.last_error = f"Не удалось поставить задачу: {exc}"
            await asyncio.sleep(0.1)

async def worker_runner(engine: Engine, concurrency: int):
    """Вспомогательный раннер с оптимизированными настройками."""

    # Оптимизированные параметры для максимального throughput:
    # - batch=32: берём по 32 задачи за раз
    # - poll_interval=0.01: минимальная задержка между polls
    # - lease_ttl=300: длинный lease чтобы не тратить время на extend
    while True:
        # Worker.run is single-shot on pyjobkit 1.0+; create a fresh
        # instance after a crash or unexpected return.
        worker = Worker(
            engine,
            max_concurrency=concurrency,
            batch=concurrency,
            poll_interval=0.001,
            lease_ttl=300,
            watch_leases=False,
            cancel_poll_s=0,
        )
        logger.info(
            "Запускаем воркер с concurrency=%s, batch=%s",
            concurrency,
            worker.batch,
        )
        try:
            await worker.run()
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            metrics.error_events += 1
            metrics.last_error = f"Сбой воркера: {exc}"
            logger.exception("Воркер упал, перезапуск...")
            await asyncio.sleep(0.1)


async def metrics_updater():
    process = psutil.Process()
    # Инициализируем cpu_percent для корректных измерений
    psutil.cpu_percent(interval=None)
    while True:
        await asyncio.sleep(1.0)
        now = time.time()
        try:
            from memory_db import _shared_counter, get_redis
            dsn = os.getenv("DSN", "")
            if _shared_counter is not None:
                metrics.processed = _shared_counter.get()
                if dsn.startswith("redis://"):
                    redis = await get_redis()
                    await redis.set("pyjobkit:processed", metrics.processed)
            elif dsn.startswith("redis://"):
                redis = await get_redis()
                val = await redis.get("pyjobkit:processed")
                if val is not None:
                    metrics.processed = int(val)
        except Exception:
            pass
        delta = metrics.processed - metrics.last_processed
        elapsed = now - metrics.last_time
        
        # RPS = задач за секунду (округляем до целого)
        rps = int(delta / elapsed) if elapsed > 0 else 0
        metrics.rps_history.append(rps)
        
        # CPU % (ВСЕЙ СИСТЕМЫ, не только процесса)
        cpu_percent = psutil.cpu_percent(interval=None)
        metrics.cpu_history.append(round(cpu_percent, 1))
        
        # RAM MB (текущий процесс)
        ram_mb = process.memory_info().rss / 1024 / 1024
        metrics.ram_history.append(round(ram_mb, 1))
        
        # Long-term: среднее RPS, CPU, RAM за минуту
        current_minute = int((now - metrics.start_time) // 60)
        if current_minute > metrics.last_minute and metrics.minute_samples:
            # Новая минута - сохраняем средние значения
            avg_rps = sum(metrics.minute_samples) // len(metrics.minute_samples)
            avg_cpu = round(sum(metrics.cpu_samples) / len(metrics.cpu_samples), 1) if metrics.cpu_samples else 0
            avg_ram = round(sum(metrics.ram_samples) / len(metrics.ram_samples), 1) if metrics.ram_samples else 0
            metrics.rps_per_minute.append(avg_rps)
            metrics.cpu_per_minute.append(avg_cpu)
            metrics.ram_per_minute.append(avg_ram)
            metrics.minute_samples = []
            metrics.cpu_samples = []
            metrics.ram_samples = []
            metrics.last_minute = current_minute
        metrics.minute_samples.append(rps)
        metrics.cpu_samples.append(cpu_percent)
        metrics.ram_samples.append(ram_mb)
        
        # Memory profiling: размер _running dict
        try:
            from memory_db import _global_engine
            if _global_engine and hasattr(_global_engine, 'backend'):
                backend = _global_engine.backend
                if hasattr(backend, '_running'):
                    metrics.running_dict_size = len(backend._running)
                if hasattr(backend, '_queue'):
                    q = backend._queue
                    metrics.queue_size = q.qsize() if hasattr(q, "qsize") else len(q)
        except:
            pass
        
        metrics.last_processed = metrics.processed
        metrics.last_time = now


async def start_benchmark(
    rate: int, concurrency: int, processes: int = 1
) -> Tuple[Engine, Iterable[asyncio.Task]]:
    metrics.start_time = time.time()
    metrics.last_time = metrics.start_time
    metrics.last_processed = metrics.processed
    metrics.error_events = 0
    metrics.last_error = None

    if processes <= 1:
        logger.info("Один процесс: FastQueueBackend")
        engine = await create_engine()
        tasks = (
            asyncio.create_task(enqueuer(engine, rate)),
            asyncio.create_task(worker_runner(engine, concurrency)),
            asyncio.create_task(metrics_updater()),
        )
        return engine, tasks

    import worker_proc
    import memory_db as _mdb

    ctx = mp.get_context("spawn")
    counter = SharedCounter(ctx)
    set_shared_counter(counter)
    worker_arg: object
    try:
        from job_ring import SharedJobRing, available as ring_available

        if not ring_available():
            raise RuntimeError("libjobring.so missing")
        ring = SharedJobRing()
        backend = RingBackend(ring)
        worker_arg = (ring.name, ring.size)
        logger.info(
            "MULTIPROCESS: %s worker processes, packed job ring cap=%s",
            processes,
            ring.cap,
        )
    except Exception as exc:
        logger.warning("packed ring unavailable (%s); falling back to credits", exc)
        credits = SharedCredits(ctx)
        backend = CreditBackend(credits)
        worker_arg = credits
        logger.info("MULTIPROCESS: %s worker processes, shared credits", processes)
    engine = Engine(backend=backend, executors=[])
    engine._job_ring = locals().get("ring")  # keep SharedMemory alive
    _mdb._global_engine = engine

    print(f"⚙️ spawning {processes} worker processes", flush=True)
    for i in range(processes):
        proc = ctx.Process(
            target=worker_proc.main,
            args=(worker_arg, counter, concurrency),
            name=f"pjk-worker-{i}",
            daemon=True,
        )
        proc.start()
        print(f"⚙️ spawned {proc.name} pid={proc.pid}", flush=True)

    tasks = (
        asyncio.create_task(enqueuer(engine, rate)),
        asyncio.create_task(metrics_updater()),
    )
    return engine, tasks


async def stop_tasks(tasks: Iterable[asyncio.Task]):
    for task in tasks:
        task.cancel()
    await asyncio.gather(*tasks, return_exceptions=True)


async def main():
    rate, concurrency, processes = load_settings()
    _engine, tasks = await start_benchmark(rate, concurrency, processes)
    await asyncio.gather(*tasks)
