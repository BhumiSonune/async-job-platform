import json
import os
import socket
import time
import uuid

import psycopg
from celery import Celery
from celery.exceptions import Reject
from kombu import Exchange, Queue

DATABASE_URL = os.environ["DATABASE_URL"]
RABBITMQ_URL = os.environ["RABBITMQ_URL"]
WORKER_NAME = os.environ.get("WORKER_NAME", socket.gethostname())

jobs_exchange = Exchange("jobs_exchange", type="direct", durable=True)
jobs_dlx = Exchange("jobs_dlx", type="direct", durable=True)

task_queues = (
    Queue(
        "jobs_queue",
        exchange=jobs_exchange,
        routing_key="jobs.execute",
        durable=True,
        queue_arguments={
            "x-dead-letter-exchange": "jobs_dlx",
            "x-dead-letter-routing-key": "jobs.dead",
        },
    ),
    Queue(
        "jobs_dlq",
        exchange=jobs_dlx,
        routing_key="jobs.dead",
        durable=True,
    ),
)

app = Celery("job_worker", broker=RABBITMQ_URL)
app.conf.update(
    task_queues=task_queues,
    task_default_exchange="jobs_exchange",
    task_default_routing_key="jobs.execute",
    task_default_delivery_mode="persistent",
    task_serializer="json",
    accept_content=["json"],
    task_acks_late=True,
    task_reject_on_worker_lost=True,
    worker_prefetch_multiplier=1,
)


def get_db_conn():
    return psycopg.connect(DATABASE_URL)


def run_business_logic(task_name: str, payload: dict, attempt: int) -> dict:
    if task_name == "process_order":
        time.sleep(0.5)
        return {
            "processed": True,
            "order_id": payload.get("order_id"),
            "charged_amount": payload.get("amount", 0),
            "worker": WORKER_NAME,
        }

    if task_name == "slow_job":
        duration = float(payload.get("sleep_seconds", 8))
        time.sleep(duration)
        return {
            "processed": True,
            "slept_seconds": duration,
            "worker": WORKER_NAME,
        }

    if task_name == "flaky_job":
        succeed_on = int(payload.get("succeed_on_attempt", 2))
        if attempt < succeed_on:
            raise RuntimeError(f"Simulated transient upstream timeout on attempt {attempt}")
        return {
            "processed": True,
            "recovered_on_attempt": attempt,
            "worker": WORKER_NAME,
        }

    if task_name == "always_fail":
        raise ValueError("Permanent validation failure: invalid account payload")

    time.sleep(0.2)
    return {"processed": True, "task_name": task_name, "worker": WORKER_NAME}


@app.task(bind=True, name="tasks.execute_job")
def execute_job(self, job_id: str):
    parsed_id = uuid.UUID(job_id)

    with get_db_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT idempotency_key, task_name, payload, status, attempt_count, max_retries
                FROM jobs
                WHERE job_id = %s
                FOR UPDATE;
                """,
                (parsed_id,),
            )
            row = cur.fetchone()
            if row is None:
                raise Reject(f"Unknown job_id {job_id}", requeue=False)

            idem_key, task_name, payload, status, attempt_count, max_retries = row

            if status == "COMPLETED":
                conn.commit()
                return {"job_id": job_id, "status": "ALREADY_COMPLETED"}

            current_attempt = attempt_count + 1
            cur.execute(
                """
                UPDATE jobs
                SET status = 'RUNNING',
                    attempt_count = %s,
                    started_at = COALESCE(started_at, NOW())
                WHERE job_id = %s;
                """,
                (current_attempt, parsed_id),
            )
        conn.commit()

    try:
        result = run_business_logic(task_name, payload or {}, current_attempt)

        with get_db_conn() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO job_executions (job_id, idempotency_key, executed_by_worker)
                    VALUES (%s, %s, %s)
                    ON CONFLICT (idempotency_key) DO NOTHING;
                    """,
                    (parsed_id, idem_key, WORKER_NAME),
                )
                cur.execute(
                    """
                    UPDATE jobs
                    SET status = 'COMPLETED',
                        result = %s::jsonb,
                        error_message = NULL,
                        completed_at = NOW()
                    WHERE job_id = %s;
                    """,
                    (json.dumps(result), parsed_id),
                )
            conn.commit()

        return {"job_id": job_id, "status": "COMPLETED", "attempt": current_attempt}

    except Exception as exc:
        err_msg = f"{type(exc).__name__}: {exc}"

        if current_attempt <= max_retries:
            backoff_seconds = 2 ** current_attempt
            with get_db_conn() as conn:
                with conn.cursor() as cur:
                    cur.execute(
                        """
                        UPDATE jobs
                        SET status = 'RETRYING',
                            error_message = %s
                        WHERE job_id = %s;
                        """,
                        (err_msg, parsed_id),
                    )
                conn.commit()
            raise self.retry(exc=exc, countdown=backoff_seconds)

        with get_db_conn() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    UPDATE jobs
                    SET status = 'DEAD_LETTERED',
                        error_message = %s,
                        completed_at = NOW()
                    WHERE job_id = %s;
                    """,
                    (err_msg, parsed_id),
                )
            conn.commit()

        raise Reject(err_msg, requeue=False)