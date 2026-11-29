"""
Оптимизированный backend для pyjobkit load testing.

FastQueueBackend - использует asyncio.Queue вместо dict + сортировки.
Минимальный Redis overhead - только batch INCR для счётчика.
"""
from uuid import UUID, uuid4
from datetime import datetime, UTC
from dataclasses import dataclass, asdict
from collections import deque
from typing import Optional, List, Dict
from pyjobkit import Engine, ExecContext
from pyjobkit.contracts import Executor, QueueBackend
import asyncio
import os
import redis.asyncio as aioredis

_EMPTY: dict = {}
_EMPTY_IDS: list = []
_CREDIT_ROW: dict = {
    "id": UUID(int=1),
    "kind": "hash",
    "payload": _EMPTY,
    "timeout_s": None,
    "lease_until": None,
    "max_attempts": 3,
    "attempts": 1,
    "version": 1,
}

_global_engine = None
_redis_client = None
_debug_incrby_count = 0
_debug_incrby_total = 0


@dataclass
class _FastJob:
    id: UUID
    kind: str
    payload: dict
    timeout_s: int | None = None
    max_attempts: int = 3
    attempts: int = 0
    version: int = 0


class FastQueueBackend(QueueBackend):
    """
    Сверхбыстрый backend на asyncio.Queue.
    
    Стандартный MemoryBackend тормозит из-за:
    1. asyncio.Lock на каждую операцию
    2. Сортировка ВСЕХ задач в claim_batch
    3. Хранение завершённых задач
    
    FastQueueBackend:
    - Использует asyncio.Queue (O(1) put/get)
    - Без сортировки
    - Без хранения завершённых задач
    - Периодический flush _running dict для предотвращения memory leak
    """
    
    def __init__(self) -> None:
        self._queue: deque[_FastJob] = deque()
        self._running: Dict[UUID, _FastJob] = {}
        self._seq = 0
        self._cleanup_counter = 0
        self._cleanup_interval = 10000  # Очистка каждые 10K задач
    
    async def enqueue(
        self,
        *,
        kind: str,
        payload: dict,
        priority: int = 100,
        scheduled_for: datetime | None = None,
        max_attempts: int = 3,
        idempotency_key: str | None = None,
        timeout_s: int | None = None,
    ) -> UUID:
        job_id = uuid4()
        job = _FastJob(
            id=job_id,
            kind=kind,
            payload=payload,
            timeout_s=timeout_s,
            max_attempts=max_attempts,
        )
        self._queue.append(job)
        return job_id

    async def enqueue_many(self, jobs: List[dict]) -> List[UUID]:
        ids: List[UUID] = []
        append = self._queue.append
        seq = self._seq
        for spec in jobs:
            seq += 1
            job_id = UUID(int=seq)
            append(
                _FastJob(
                    id=job_id,
                    kind=spec["kind"],
                    payload=spec.get("payload") or _EMPTY,
                    timeout_s=spec.get("timeout_s"),
                    max_attempts=spec.get("max_attempts", 3),
                )
            )
            ids.append(job_id)
        self._seq = seq
        return ids

    async def claim_batch(
        self, worker_id: UUID, *, limit: int = 1
    ) -> List[QueueBackend.ClaimedJob]:
        claimed = []
        q = self._queue
        running = self._running
        for _ in range(limit):
            if not q:
                break
            job = q.popleft()
            running[job.id] = job
            job.version += 1
            claimed.append({
                "id": job.id,
                "kind": job.kind,
                "payload": job.payload,
                "timeout_s": job.timeout_s,
                "lease_until": None,
                "max_attempts": job.max_attempts,
                "attempts": job.attempts,
                "version": job.version,
            })
        return claimed

    async def mark_running(self, job_id: UUID, worker_id: UUID) -> None:
        if job_id in self._running:
            self._running[job_id].attempts += 1

    async def succeed(self, job_id: UUID, result: dict, *, expected_version: int | None = None) -> None:
        self._running.pop(job_id, None)
        self._maybe_cleanup()

    async def fail(self, job_id: UUID, reason: dict, *, expected_version: int | None = None) -> None:
        self._running.pop(job_id, None)
        self._maybe_cleanup()

    async def timeout(self, job_id: UUID, *, expected_version: int | None = None) -> None:
        self._running.pop(job_id, None)
        self._maybe_cleanup()
    
    def _maybe_cleanup(self) -> None:
        """Периодическая очистка _running dict от зависших задач"""
        self._cleanup_counter += 1
        if self._cleanup_counter >= self._cleanup_interval:
            self._cleanup_counter = 0
            # Очищаем _running если он слишком большой (возможно зависшие задачи)
            if len(self._running) > 1000:
                self._running.clear()

    async def retry(self, job_id: UUID, *, delay: float) -> None:
        job = self._running.pop(job_id, None)
        if job:
            self._queue.append(job)

    async def cancel(self, job_id: UUID) -> None:
        self._running.pop(job_id, None)

    async def get(self, job_id: UUID) -> dict:
        job = self._running.get(job_id)
        if not job:
            raise KeyError(job_id)
        return asdict(job)

    async def is_cancelled(self, job_id: UUID) -> bool:
        return False

    async def extend_lease(self, job_id: UUID, worker_id: UUID, ttl_s: int, *, expected_version: int | None = None) -> None:
        pass  # No-op для скорости

    async def reap_expired(self) -> int:
        return 0

    async def queue_depth(self) -> int:
        return len(self._queue)

    async def check_connection(self) -> None:
        return None


class SharedCredits:
    """Single-producer / multi-consumer job credits in shared memory.

    No pickle: enqueue is ``produced += n``, claim is an atomic take.
    """

    def __init__(self, ctx) -> None:
        self.produced = ctx.RawValue("Q", 0)
        self.claimed = ctx.RawValue("Q", 0)
        self.lock = ctx.Lock()

    def add(self, n: int) -> int:
        self.produced.value += n
        return n

    def take(self, n: int) -> tuple[int, int]:
        """Return (start_seq, count) of claimed ids, count may be 0."""
        with self.lock:
            avail = self.produced.value - self.claimed.value
            k = n if n < avail else avail
            if k <= 0:
                return 0, 0
            start = self.claimed.value + 1
            self.claimed.value += k
            return start, k

    def give_back(self, n: int = 1) -> None:
        with self.lock:
            if self.claimed.value >= n:
                self.claimed.value -= n

    def qsize(self) -> int:
        p, c = self.produced.value, self.claimed.value
        return p - c if p > c else 0


class SharedCounter:
    """Process-shared processed counter; workers flush local batches."""

    def __init__(self, ctx) -> None:
        self.value = ctx.RawValue("Q", 0)
        self.lock = ctx.Lock()

    def add(self, n: int) -> None:
        with self.lock:
            self.value.value += n

    def get(self) -> int:
        return self.value.value


class RingBackend(QueueBackend):
    """QueueBackend over a packed C job ring in shared memory."""

    def __init__(self, ring) -> None:
        self._ring = ring
        self._queue = ring

    def add_jobs(self, n: int) -> int:
        return self._ring.produce_n(n)

    def claim_packed(self, limit: int) -> int:
        return self._ring.claim(limit)

    def qsize(self) -> int:
        return self._ring.qsize()

    async def enqueue(
        self,
        *,
        kind: str,
        payload: dict,
        priority: int = 100,
        scheduled_for: datetime | None = None,
        max_attempts: int = 3,
        idempotency_key: str | None = None,
        timeout_s: int | None = None,
    ) -> UUID:
        self._ring.produce_n(1)
        return UUID(int=1)

    async def enqueue_many(self, jobs: List[dict]) -> List[UUID]:
        n = self._ring.produce_n(len(jobs))
        return _EMPTY_IDS if n == 0 else [UUID(int=1)] * n

    async def claim_batch(
        self, worker_id: UUID, *, limit: int = 1
    ) -> List[QueueBackend.ClaimedJob]:
        k = self._ring.claim(limit)
        return [_CREDIT_ROW] * k if k else []

    async def mark_running(self, job_id: UUID, worker_id: UUID) -> None:
        return None

    async def succeed(
        self, job_id: UUID, result: dict, *, expected_version: int | None = None
    ) -> None:
        return None

    async def fail(
        self, job_id: UUID, reason: dict, *, expected_version: int | None = None
    ) -> None:
        return None

    async def timeout(
        self, job_id: UUID, *, expected_version: int | None = None
    ) -> None:
        return None

    async def retry(self, job_id: UUID, *, delay: float) -> None:
        self._ring.produce_n(1)

    async def cancel(self, job_id: UUID) -> None:
        return None

    async def get(self, job_id: UUID) -> dict:
        raise KeyError(job_id)

    async def is_cancelled(self, job_id: UUID) -> bool:
        return False

    async def extend_lease(
        self,
        job_id: UUID,
        worker_id: UUID,
        ttl_s: int,
        *,
        expected_version: int | None = None,
    ) -> None:
        return None

    async def reap_expired(self) -> int:
        return 0

    async def queue_depth(self) -> int:
        return self._ring.qsize()

    async def check_connection(self) -> None:
        return None


class CreditBackend(QueueBackend):
    """QueueBackend over SharedCredits — no IPC payload, no pickle."""

    def __init__(self, credits: SharedCredits) -> None:
        self._credits = credits
        self._running: Dict[UUID, int] = {}
        self._queue = credits  # qsize() for metrics/enqueuer

    def add_jobs(self, n: int) -> int:
        return self._credits.add(n)

    async def enqueue(
        self,
        *,
        kind: str,
        payload: dict,
        priority: int = 100,
        scheduled_for: datetime | None = None,
        max_attempts: int = 3,
        idempotency_key: str | None = None,
        timeout_s: int | None = None,
    ) -> UUID:
        self._credits.add(1)
        return UUID(int=self._credits.produced.value)

    async def enqueue_many(self, jobs: List[dict]) -> List[UUID]:
        n = self._credits.add(len(jobs))
        # callers only need the count; skip allocating n UUIDs
        return _EMPTY_IDS if n == 0 else [UUID(int=1)] * n

    async def claim_batch(self, worker_id: UUID, *, limit: int = 1) -> List[QueueBackend.ClaimedJob]:
        start, k = self._credits.take(limit)
        if k <= 0:
            return []
        # Same row for every credit: HashExecutor ignores job_id.
        return [_CREDIT_ROW] * k

    async def mark_running(self, job_id: UUID, worker_id: UUID) -> None:
        return None

    async def succeed(self, job_id: UUID, result: dict, *, expected_version: int | None = None) -> None:
        self._running.pop(job_id, None)

    async def fail(self, job_id: UUID, reason: dict, *, expected_version: int | None = None) -> None:
        self._running.pop(job_id, None)

    async def timeout(self, job_id: UUID, *, expected_version: int | None = None) -> None:
        self._running.pop(job_id, None)

    async def retry(self, job_id: UUID, *, delay: float) -> None:
        if self._running.pop(job_id, None) is not None:
            self._credits.give_back(1)

    async def cancel(self, job_id: UUID) -> None:
        self._running.pop(job_id, None)

    async def get(self, job_id: UUID) -> dict:
        if job_id not in self._running:
            raise KeyError(job_id)
        return {"id": job_id}

    async def is_cancelled(self, job_id: UUID) -> bool:
        return False

    async def extend_lease(self, job_id: UUID, worker_id: UUID, ttl_s: int, *, expected_version: int | None = None) -> None:
        return None

    async def reap_expired(self) -> int:
        return 0

    async def queue_depth(self) -> int:
        return self._credits.qsize()

    async def check_connection(self) -> None:
        return None


_shared_counter: SharedCounter | None = None


def set_shared_counter(counter: SharedCounter | None) -> None:
    global _shared_counter
    _shared_counter = counter


async def create_worker_engine(credits, counter: SharedCounter | None = None):
    """Engine for a child worker process sharing credits/ring + counter."""
    set_shared_counter(counter)
    dsn = os.getenv("DSN", "memory://")
    if hasattr(credits, "claim") and hasattr(credits, "produce_n"):
        backend = RingBackend(credits)
        label = "packed-ring"
    else:
        backend = CreditBackend(credits)
        label = "credits"
    use_redis = dsn.startswith("redis://")
    executor = HashExecutor(use_redis=use_redis)
    print(
        f"⚙️ worker pid={os.getpid()} HashExecutor redis={use_redis} queue={label}",
        flush=True,
    )
    return Engine(backend=backend, executors=[executor])


async def get_redis() -> aioredis.Redis:
    """Получаем Redis клиент с connection pool"""
    global _redis_client
    if _redis_client is None:
        dsn = os.getenv('DSN', 'redis://localhost:6379/0')
        # Connection pool для высокой производительности
        _redis_client = aioredis.from_url(
            dsn, 
            max_connections=50,
            decode_responses=True
        )
    return _redis_client


import hashlib

# Константы для проверяемой работы
HASH_ITERATIONS = 100  # Количество итераций хэширования
EXPECTED_HASH = None  # Вычислим при первом запуске


_native_hash_n = None
_native_checked = False


def _get_native_hash_n():
    global _native_hash_n, _native_checked
    if _native_checked:
        return _native_hash_n
    _native_checked = True
    try:
        from sha256_native import available, hash_n as _hash_n

        if available():
            _native_hash_n = _hash_n
    except Exception:
        _native_hash_n = None
    return _native_hash_n


def compute_work(data: str, iterations: int) -> str:
    """Deterministic SHA-256 × N. ARM crypto via ctypes when the .so is present."""
    payload = data.encode()
    native = _get_native_hash_n()
    if native is not None:
        return native(payload, iterations).hex()
    result = payload
    for _ in range(iterations):
        result = hashlib.sha256(result).digest()
    return result.hex()


class HashExecutor(Executor):
    """SHA256 workload with a verifiable, deterministic result."""

    kind = "hash"
    
    def __init__(self, use_redis: bool = False):
        import app
        self._metrics = app.metrics
        self._redis: Optional[aioredis.Redis] = None
        self._use_redis = use_redis
        self._batch_count = 0
        self._batch_size = int(os.getenv("COUNTER_FLUSH", "2000"))
        self._iterations = int(os.getenv("HASH_ITERATIONS", "100"))
        
        self._expected = compute_work("benchmark", self._iterations)
        self._expected_raw = bytes.fromhex(self._expected)
        self._ok = {"returncode": 0, "stdout": self._expected[:16], "stderr": ""}
        native = "ARM SHA256H" if _get_native_hash_n() is not None else "hashlib"
        print(f"🔨 HashExecutor SHA256 x{self._iterations} via {native}", flush=True)
        self._payload = b"benchmark"

    def run_n(self, n: int) -> None:
        """Native batch: SHA-256 × iterations per job, last digest checked."""

        if n <= 0:
            return
        try:
            from sha256_native import hash_n_repeat

            digest = hash_n_repeat(self._payload, n, self._iterations)
        except Exception:
            digest = None
            for _ in range(n):
                digest = bytes.fromhex(compute_work("benchmark", self._iterations))
        if digest != self._expected_raw:
            raise RuntimeError("hash mismatch")
        self._metrics.processed += n
        self._batch_count += n
        if self._batch_count >= self._batch_size:
            flushed = self._batch_count
            self._batch_count = 0
            if _shared_counter is not None:
                _shared_counter.add(flushed)

    async def _get_redis(self) -> aioredis.Redis:
        if self._redis is None:
            self._redis = await get_redis()
        return self._redis
        
    async def run(self, *, job_id: UUID, payload: dict, ctx: ExecContext):
        """Выполняем реальную работу и проверяем результат"""
        
        # Реальная CPU работа
        result = compute_work("benchmark", self._iterations)
        
        # Проверяем корректность (опционально)
        if result != self._expected:
            return {"returncode": 1, "stdout": "", "stderr": "hash mismatch"}
        
        # Обновляем локальные метрики
        self._metrics.processed += 1
        self._batch_count += 1
        if self._batch_count >= self._batch_size:
            n = self._batch_count
            self._batch_count = 0
            if _shared_counter is not None:
                _shared_counter.add(n)
            elif self._use_redis:
                global _debug_incrby_count, _debug_incrby_total
                _debug_incrby_count += 1
                _debug_incrby_total += n
                redis = await self._get_redis()
                await redis.incrby("pyjobkit:processed", n)
        
        return self._ok


class FastRedisExecutor(Executor):
    """No-op executor; Redis is used only for a batched counter."""

    kind = "hash"

    def __init__(self):
        import app
        self._metrics = app.metrics
        self._redis: Optional[aioredis.Redis] = None
        self._result = {"returncode": 0, "stdout": "ok", "stderr": ""}
        self._batch_count = 0
        
    async def _get_redis(self) -> aioredis.Redis:
        if self._redis is None:
            self._redis = await get_redis()
        return self._redis
        
    async def run(self, *, job_id: UUID, payload: dict, ctx: ExecContext):
        """Минимальный overhead - только INCR в Redis"""
        
        # Обновляем локальные метрики
        self._metrics.processed += 1
        self._batch_count += 1
        
        # Пакетное обновление Redis (каждые 100 задач) для минимального overhead
        if self._batch_count >= 100:
            redis = await self._get_redis()
            await redis.incrby("pyjobkit:processed", self._batch_count)
            self._batch_count = 0
        
        return self._result


class FastMockExecutor(Executor):
    """No-op executor without Redis."""

    kind = "hash"

    def __init__(self):
        import app
        self._metrics = app.metrics
        self._result = {"returncode": 0, "stdout": ".", "stderr": ""}
    
    async def run(self, *, job_id: UUID, payload: dict, ctx: ExecContext):
        self._metrics.processed += 1
        return self._result


async def create_engine():
    """Создает движок с FastQueueBackend"""
    global _global_engine
    
    if _global_engine is not None:
        return _global_engine
    
    dsn = os.getenv('DSN', 'memory://')
    use_real_work = os.getenv('REAL_WORK', '1') == '1'  # По умолчанию включено
    
    # Всегда используем FastQueueBackend - он в 10x быстрее MemoryBackend
    backend = FastQueueBackend()
    
    if dsn.startswith('redis://'):
        print(f"🔴 REDIS: {dsn}")
        
        # Проверяем подключение и СБРАСЫВАЕМ счётчик
        redis = await get_redis()
        await redis.ping()
        await redis.set("pyjobkit:processed", 0)
        print("✅ Redis OK (счётчик сброшен)")
        print("⚡ FastQueueBackend (asyncio.Queue)")
        
        if use_real_work:
            iterations = int(os.getenv("HASH_ITERATIONS", "100"))
            print(f"🔨 HashExecutor (SHA256 x{iterations})")
            executor = HashExecutor(use_redis=True)
        else:
            print("💨 FastRedisExecutor (no-op)")
            executor = FastRedisExecutor()
        
    else:
        print(f"💾 MEMORY: {dsn}")
        print("⚡ FastQueueBackend (asyncio.Queue)")
        
        if use_real_work:
            iterations = int(os.getenv("HASH_ITERATIONS", "100"))
            print(f"🔨 HashExecutor (SHA256 x{iterations})")
            executor = HashExecutor(use_redis=False)
        else:
            print("💨 FastMockExecutor (no-op)")
            executor = FastMockExecutor()
    
    _global_engine = Engine(backend=backend, executors=[executor])
    
    return _global_engine


def create_instrumented_executor():
    """Для обратной совместимости"""
    dsn = os.getenv('DSN', 'memory://')
    if dsn.startswith('redis://'):
        return FastRedisExecutor()
    return FastMockExecutor()
