# Distributed Task Processing Engine

An asynchronous, distributed task queue and worker processing backend built with **Python 3.12**, **FastAPI**, **Redis Streams**, and **Docker**.

## System Architecture

```text
  [ Client / Ingestion API ] ───( XADD )───► [ Redis Stream ]
                                                    │
                                                    │ Consumer Group (XREADGROUP)
                      ┌─────────────────────────────┴─────────────────────────────┐
                      ▼                                                           ▼
            [ Worker Node 1 ]                                           [ Worker Node 2 ]
      - Process job & HSET state                                  - Process job & HSET state
      - Route to DLQ on failure                                   - Reclaim stalled tasks (XAUTOCLAIM)
                      │                                                           │
                      └─────────────────────────────┬─────────────────────────────┘
                                                    ▼
                                        [ Redis Result Store ]
```

## Key Engineering Features

* **At-Least-Once Delivery & PEL Tracking:** Manages worker acknowledgments via `XACK` and monitors the Pending Entries List (PEL).
* **Automatic Stalled Task Reclaiming:** Background workers run `XAUTOCLAIM` to steal and recover stranded tasks from crashed or stalled worker nodes.
* **Dead Letter Queue (DLQ):** Poison-pill payloads exceeding `max_retries` are isolated into a dedicated `task_dlq_stream` for auditability.
* **Atomic State Updates:** Multi-command transactional pipelines guarantee atomic consistency between Stream ingestion and Redis Hash state records.
* **Multi-Worker Concurrency:** Runs parallel containerized worker nodes with graceful shutdown hooks (`SIGINT`/`SIGTERM`).

## Quickstart

### Running with Docker Compose

```bash
docker compose up --build
```

### Local Development

1. Install dependencies:
```bash
uv sync --all-extras --dev
```

2. Run test suite:
```bash
uv run pytest -v
```

3. Start API locally:
```bash
uv run uvicorn task_engine.main:app --reload --port 8000
```