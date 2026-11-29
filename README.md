# pyjobkit-loadtest

Load testing benchmark for [pyjobkit](https://github.com/4stm4/pyjobkit)
with a live web dashboard.

Measured on a **Raspberry Pi 5** (4× Cortex-A76): **~270–310k jobs/s**
at 100% CPU, ~87 MB RAM, SHA-256 × 10 per job.

## Features

- Live dashboard: RPS, CPU, RAM
- Multiprocess workers (GIL bypass) over shared-memory credits
- SHA-256 workload with a verifiable digest
- Optional ARM SHA-256 hardware (`SHA256H` / `H2` / `SU0` / `SU1`)
- Packed in-process job ring and dual-issue SHA256H on Raspberry Pi 5
- Redis used only as a batched counter, not as the queue

## What We Measure

Each job hashes the string `benchmark` `HASH_ITERATIONS` times
(SHA-256). The digest is checked against a precomputed expected value.

On Cortex-A76 the loop runs in `benchmark/native/sha256_arm.c`
(`libsha256_hw.so`) so Python crosses into C once per job. Fallback is
`hashlib` (OpenSSL, also hardware SHA on this chip).

This is not a no-op benchmark. It is also not a SQL/Redis broker
benchmark: the queue is in-process credits, and the worker runs
pyjobkit's unwatched path (`watch_leases=False`, `cancel_poll_s=0`).

## Quick Start

### With Docker Compose (recommended)

```bash
docker compose up --build
```

Open the dashboard: [http://localhost:8888](http://localhost:8888)

On a Raspberry Pi, compile the ARM SHA library on the host first:

```bash
gcc -shared -fPIC -O3 -march=armv8-a+crypto \
  -o benchmark/native/libsha256_hw.so \
  benchmark/native/sha256_arm.c benchmark/native/sha256_x2.c
```

The compose file mounts `./benchmark` into the container, so the `.so`
is picked up automatically.

### Locally

1. Install dependencies:

```bash
cd pyjobkit-loadtest
python3 -m venv venv
source venv/bin/activate
pip install fastapi uvicorn psutil redis "pyjobkit==1.0.0b2" jinja2
```

2. Start Redis:

```bash
docker run -d -p 6379:6379 redis:7-alpine
```

3. Run the benchmark:

```bash
cd benchmark
DSN=redis://localhost:6379/0 ENQUEUE_RATE=500000 CONCURRENCY=16 \
  HASH_ITERATIONS=10 WORKER_PROCESSES=4 python web.py
```

4. Open [http://localhost:8888](http://localhost:8888)

## Configuration

| Variable | Default | Description |
|----------|---------|-------------|
| `DSN` | `redis://localhost:6379/0` | Redis URL for the counter |
| `ENQUEUE_RATE` | `500000` | Target enqueue rate per second |
| `CONCURRENCY` | `16` | Async slots per worker process |
| `WORKER_PROCESSES` | CPU count | Worker processes (bypasses the GIL) |
| `HASH_ITERATIONS` | `10` | SHA-256 iterations per job |

> Redis is only `INCRBY` / `SET` for the processed counter. Jobs live
> in shared-memory credits (`CreditBackend`), not in Redis lists.

## Architecture

```
┌─────────────┐    ┌──────────────┐    ┌──────────────────┐
│  Enqueuer   │───▶│ SharedCredits│───▶│ 4 × Worker procs │
│ (rate/sec)  │    │ (no pickle)  │    │ slot pool × 16   │
└─────────────┘    └──────────────┘    └────────┬─────────┘
                                                │
                                                ▼
                                         ┌─────────────┐
                                         │    Redis    │
                                         │ (counter)   │
                                         └─────────────┘
```

- **CreditBackend** — atomic take/add in shared memory; no per-job pickle
- **Unwatched Worker** — `max_concurrency` long-lived slots, no lease Task
- **HashExecutor** — SHA-256 × N, ARM crypto `.so` when present
- **Metrics** — RPS / CPU / RAM, 60-second and per-minute history

## Performance

Raspberry Pi 5, 4 cores, `CONCURRENCY=16`, `WORKER_PROCESSES=4`,
`HASH_ITERATIONS=10`, pyjobkit unwatched worker:

| Stage | avg RPS | Notes |
|-------|---------|--------|
| hashlib only, 4 processes, shared counter | ~56–60k | OpenSSL already uses HW SHA |
| ARM `SHA256H` loop (one FFI / job) | ~64k | Same hardware, less Python |
| Slot pool + no `mark_running` / dict copies | **~270–310k** | Remaining cost is CPython per job |

CPU sits at 100% of the board; RSS ~87 MB.

Published Redis no-op benches on a MacBook Pro M2 Pro
([Steven Yue](https://stevenyue.com/blogs/exploring-python-task-queue-libraries-with-load-test)):
Dramatiq ~4.9k/s, Celery ~1.7k/s, RQ ~0.4k/s. Different machine,
different broker — see
[pyjobkit comparison](https://github.com/4stm4/pyjobkit/blob/main/docs/comparison.md).

Older Mac Mini M1 numbers (single process, FastQueueBackend) are kept
only as a historical snapshot:

| HASH_ITERATIONS | RPS | CPU |
|-----------------|-----|-----|
| 1 | ~5,400 | ~40% |
| 10 | ~4,600 | ~60% |
| 100 | ~3,500 | ~92% |
| 1000 | ~800 | ~95% |

## Screenshot

![Dashboard](docs/screenshot.png)

## Requirements

- Python 3.13+
- pyjobkit 1.0.0b2 (local checkout via compose, or the PyPI wheel)
- Redis 7+ (optional; counter only)
- `gcc` with `-march=armv8-a+crypto` for the ARM SHA `.so`

`docker compose up --build` mounts this repo and the sibling `../pyjobkit`
tree so the benchmark runs against the local checkout. To pin the
published wheel instead, drop the `/pyjobkit` volume and install
`pyjobkit==1.0.0b2` from PyPI.
