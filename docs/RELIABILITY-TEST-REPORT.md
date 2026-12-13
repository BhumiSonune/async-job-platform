# Reliability, Idempotency & Failure Recovery Test Report

## Test Environment
- **API Producer:** FastAPI + Uvicorn (Python 3.12, port `8000`)
- **Message Broker:** RabbitMQ 3 Management Alpine (durable `jobs_exchange`, `jobs_queue`, `jobs_dlx`, and `jobs_dlq`)
- **Worker Engine:** Celery 5.4 (`task_acks_late=True`, `task_reject_on_worker_lost=True`, `worker_prefetch_multiplier=1`)
- **State Store:** PostgreSQL 16.16 (`jobs` and `job_executions` tables with `UNIQUE` idempotency constraints and `FOR UPDATE` row locks)
- **Observability:** Custom PostgreSQL Metrics Exporter (`:9855`), RabbitMQ Prometheus Plugin (`:15692`), Prometheus (`:9090`), Grafana (`:3000`)

## Test Results Summary

| Test Scenario | Validation Method | Measured Outcome |
| :--- | :--- | :--- |
| **Transient Failure & Exponential Retry** | Submitted `flaky_job` configured to fail on attempt 1 and succeed on attempt 2 | Recovered automatically on attempt 2; final status `COMPLETED`, `attempt_count = 2` |
| **Permanent Failure & Dead Letter Routing** | Submitted `always_fail` with `max_retries = 2` | Exhausted 3 total attempts, marked `DEAD_LETTERED` in PostgreSQL, and routed to `jobs_dlq` (`messages_ready = 1`) |
| **Sequential & 5-Way Concurrent Idempotency** | Sent duplicate sequential requests (`idem-seq-1`) and 5 simultaneous parallel requests (`idem-race-1`) | Created exactly 1 database job per key (`duplicate = True` on repeats) and committed 1 row in `job_executions` |
| **Forced Broker Redelivery** | Published a duplicate `tasks.execute_job` task for already-completed `idem-seq-1` | Worker detected `COMPLETED` state under `FOR UPDATE` lock in `0.07s` and returned `ALREADY_COMPLETED` without re-executing |
| **Abrupt Worker Crash (`docker kill`)** | Submitted 10s `slow_job` (`crash-worker-1`), waited until `RUNNING`, and ran `docker kill async-worker` | RabbitMQ requeued unacknowledged message on TCP drop; restarted worker completed `attempt_count = 2` with `1` row in `job_executions` |
| **RabbitMQ Broker Restart Durability** | Stopped worker, queued 3 persistent jobs (`delivery_mode=2`), restarted `async-rabbitmq` | All queued messages survived broker restart (`0` lost) and drained to `COMPLETED` once worker resumed |

## Live Prometheus Metrics Snapshot (`:9855/metrics`)
- `async_jobs_total{status="COMPLETED"}`: `13`
- `async_jobs_total{status="DEAD_LETTERED"}`: `1`
- `async_job_executions_total`: `13` (exact 1:1 ratio with completed jobs across all retries and crash redeliveries)
- `async_job_retries_total`: `4`