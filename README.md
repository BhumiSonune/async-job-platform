# Scalable Asynchronous Job Processing Platform

Production-style local CloudOps platform for reliable background job processing built with **FastAPI**, **RabbitMQ**, **Celery**, **PostgreSQL 16**, **Prometheus**, and **Grafana**.

## Architecture

```text
Client ---> FastAPI Producer (:8000) ---> PostgreSQL 16 (jobs + job_executions)
                 |
                 +---> RabbitMQ (:5672) ---> jobs_exchange ---> jobs_queue ---> Celery Worker
                                                                    |
                                                      (retries exhausted)
                                                                    v
                                                                 jobs_dlx ---> jobs_dlq

PostgreSQL (:5432) ---> Custom Exporter (:9855) ---+
RabbitMQ (:15692) ---------------------------------+---> Prometheus (:9090) ---> Grafana (:3000)
```

## Key Engineering Features
- **At-Least-Once Delivery with Late ACKs:** Celery workers run with `task_acks_late=True`, `task_reject_on_worker_lost=True`, and `worker_prefetch_multiplier=1` so unacknowledged tasks are automatically requeued if a worker crashes mid-execution.
- **Database-Backed Idempotency:** Enforced at three layers—API `ON CONFLICT (idempotency_key) DO NOTHING`, worker row-level `SELECT ... FOR UPDATE` state checks, and a `UNIQUE` constraint on `job_executions(idempotency_key)`.
- **Exponential Backoff & Dead Letter Queue (`jobs_dlq`):** Transient errors retry with exponential countdowns ($2^n$ seconds); jobs exceeding `max_retries` are rejected (`requeue=False`) and routed via `jobs_dlx` into `jobs_dlq`.
- **Full Observability:** Combines RabbitMQ's native Prometheus plugin (`:15692`) with a custom PostgreSQL job metrics exporter (`:9855`) visualized on a pre-provisioned Grafana dashboard.

## Verified Reliability Benchmarks

| Capability | Verified Result |
| :--- | :--- |
| **Completed / Unique Executed Jobs** | 13 completed / 13 unique `job_executions` (0 duplicate side effects) |
| **Worker Crash (`docker kill`) Recovery** | Automatic broker redelivery and completion with 0 lost jobs |
| **Broker Restart Durability** | 100% persistent message retention across `async-rabbitmq` restart |
| **Dead Letter Queue Isolation** | Failed jobs isolated in `jobs_dlq` without blocking `jobs_queue` |

Full test scenarios and verification data are documented in [docs/RELIABILITY-TEST-REPORT.md](docs/RELIABILITY-TEST-REPORT.md).

## Quick Start

1. Copy the environment template and set your local passwords:
```bash
cp .env.example .env
```
2. Start the platform:
```bash
docker compose up -d --build
```
3. Initialize the PostgreSQL schema and enable RabbitMQ Prometheus metrics:
```bash
cat db/init.sql | docker exec -i async-postgres psql -U jobuser -d jobsdb
docker exec async-rabbitmq rabbitmq-plugins enable rabbitmq_prometheus
```
4. Submit and inspect a job:
```bash
curl -X POST http://localhost:8000/jobs \
  -H "Content-Type: application/json" \
  -d '{"task_name":"process_order","payload":{"order_id":1001,"amount":249.50},"idempotency_key":"order-1001"}'
```
5. Access the interfaces:
   - **FastAPI Docs (Swagger UI):** http://localhost:8000/docs
   - **RabbitMQ Management UI:** http://localhost:15672
   - **Grafana Dashboard:** http://localhost:3000 (Dashboards -> CloudOps Async Platform -> Asynchronous Job Processing Platform Overview)
   - **Prometheus:** http://localhost:9090

## Repository Structure

```text
async-job-platform/
├── docker-compose.yml
├── .env.example
├── .gitignore
├── README.md
├── api/
│   ├── Dockerfile
│   ├── main.py
│   └── requirements.txt
├── worker/
│   ├── Dockerfile
│   ├── tasks.py
│   └── requirements.txt
├── db/
│   └── init.sql
├── monitoring/
│   ├── exporter.py
│   ├── prometheus.yml
│   └── grafana/
│       ├── dashboards/async-jobs-dashboard.json
│       └── provisioning/
└── docs/
    └── RELIABILITY-TEST-REPORT.md
```