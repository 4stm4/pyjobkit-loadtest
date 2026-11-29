import asyncio
import time
import os
from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI, Request
from fastapi.responses import HTMLResponse
from fastapi.templating import Jinja2Templates
import uvicorn

from app import (
    load_settings,
    metrics,
    start_benchmark,
    stop_tasks,
)
from logger_cfg import configure_logging, logger
from memory_db import get_redis

configure_logging()

# Используем абсолютный путь к templates
current_dir = Path(__file__).parent
templates_dir = current_dir / "templates"
templates = Jinja2Templates(directory=str(templates_dir))

def _hash_via() -> str:
    via = "hashlib"
    try:
        from sha256_native import available

        if available():
            via = "ARM SHA256H"
    except Exception:
        pass
    return via


def _queue_label() -> str:
    backend = getattr(engine, "backend", None)
    name = type(backend).__name__ if backend is not None else ""
    if name == "RingBackend":
        return "packed ring"
    if name in {"CreditBackend", "FastQueueBackend"}:
        return "shared memory"
    if name:
        return name
    return "in-process"


# Глобальные переменные для benchmark
benchmark_task = None
engine = None

async def init_benchmark():
    """Инициализация benchmark с memory backend"""
    global benchmark_task, engine
    
    if benchmark_task is None:
        rate, concurrency, processes = load_settings()
        
        # Сбрасываем Redis счётчик при старте (если используется Redis)
        dsn = os.getenv('DSN', '')
        if dsn.startswith('redis://'):
            try:
                redis = await get_redis()
                await redis.set("pyjobkit:processed", 0)
                logger.info("Redis счётчик сброшен на 0")
            except Exception as e:
                logger.warning(f"Не удалось сбросить Redis счётчик: {e}")
        
        try:
            engine, tasks = await start_benchmark(rate, concurrency, processes)
            # Создаем единую фоновую задачу
            benchmark_task = asyncio.gather(*tasks, return_exceptions=True)
            logger.info("Benchmark запущен успешно")
        except Exception as e:
            logger.error(f"Ошибка запуска benchmark: {e}")
            import traceback
            traceback.print_exc()
            # Не падаем - веб-интерфейс будет работать, показывая нули


@asynccontextmanager
async def lifespan(app: FastAPI):
    """Lifespan события для FastAPI"""
    # Startup
    try:
        await init_benchmark()
    except Exception as e:
        logger.error(f"Ошибка в lifespan: {e}")
    yield
    # Shutdown

app = FastAPI(title="pyjobkit Load Test Dashboard", lifespan=lifespan)

def _dashboard_ctx(
    *,
    rate: int,
    concurrency: int,
    processes: int,
    extra: dict,
) -> dict:
    ctx = {
        "current_rps": 0,
        "avg_rps": 0,
        "total_processed": 0,
        "queue_length": 0,
        "rps_history": [],
        "cpu_history": [],
        "ram_history": [],
        "rps_per_minute": [],
        "cpu_per_minute": [],
        "ram_per_minute": [],
        "current_cpu": 0,
        "current_ram": 0,
        "uptime_minutes": 0,
        "stalled": False,
        "error_events": 0,
        "last_error": None,
        "enqueue_rate": rate,
        "concurrency": concurrency,
        "processes": processes,
        "hash_iterations": int(os.getenv("HASH_ITERATIONS", "10")),
        "hash_via": _hash_via(),
        "queue_label": _queue_label(),
        "current_mhs": 0.0,
        "avg_mhs": 0.0,
    }
    ctx.update(extra)
    return ctx


@app.get("/", response_class=HTMLResponse)
async def dashboard(request: Request):
    rate, concurrency, processes = load_settings()
    try:
        backend = getattr(engine, "backend", None)
        if backend is not None and hasattr(backend, "qsize"):
            queue_length = int(backend.qsize())
        else:
            queue_length = max(metrics.enqueued - metrics.processed, 0)
        runtime_s = time.time() - metrics.start_time
        stalled = runtime_s > 5 and metrics.processed == 0
        rps_history = list(metrics.rps_history)
        current_rps = rps_history[-1] if rps_history else 0
        avg_rps = sum(rps_history) / len(rps_history) if rps_history else 0
        iters = int(os.getenv("HASH_ITERATIONS", "10"))
        return templates.TemplateResponse(
            request,
            "index.html",
            _dashboard_ctx(
                rate=rate,
                concurrency=concurrency,
                processes=processes,
                extra={
                    "current_rps": current_rps,
                    "avg_rps": avg_rps,
                    "current_mhs": current_rps * iters / 1_000_000,
                    "avg_mhs": avg_rps * iters / 1_000_000,
                    "total_processed": metrics.processed,
                    "queue_length": queue_length,
                    "rps_history": rps_history,
                    "cpu_history": list(metrics.cpu_history),
                    "ram_history": list(metrics.ram_history),
                    "rps_per_minute": list(metrics.rps_per_minute),
                    "cpu_per_minute": list(metrics.cpu_per_minute),
                    "ram_per_minute": list(metrics.ram_per_minute),
                    "current_cpu": metrics.cpu_history[-1] if metrics.cpu_history else 0,
                    "current_ram": metrics.ram_history[-1] if metrics.ram_history else 0,
                    "uptime_minutes": len(metrics.rps_per_minute),
                    "stalled": stalled,
                    "error_events": metrics.error_events,
                    "last_error": metrics.last_error,
                },
            ),
        )
    except Exception as e:
        import traceback
        traceback.print_exc()
        return templates.TemplateResponse(
            request,
            "index.html",
            _dashboard_ctx(
                rate=rate,
                concurrency=concurrency,
                processes=processes,
                extra={"last_error": f"Ошибка: {str(e)}"},
            ),
        )

if __name__ == "__main__":
    uvicorn.run(app, host="0.0.0.0", port=8888, log_level="info")
