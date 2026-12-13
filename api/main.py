import json
import os
import uuid
from typing import Any, Dict, Optional

import psycopg
from celery import Celery
from fastapi import FastAPI, HTTPException
from kombu import Exchange, Queue
from pydantic import BaseModel, Field

DATABASE_URL = os.environ["DATABASE_URL"]
RABBITMQ_URL = os.environ["RABBITMQ_URL"]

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

celery_client = Celery("job_producer", broker=RABBITMQ_URL)
celery_client.conf.update(
    task_queues=task_queues,
    task_default_exchange="jobs_exchange",
    task_default_routing_key="jobs.execute",
    task_default_delivery_mode="persistent",
    task_serializer="json",
    accept_content=["json"],
)

app = FastAPI(title="Asynchronous Job Processing Platform", version="1.0.0")


class JobCreateRequest(BaseModel):
    task_name: str = Field(..., examples=["process_order"])
    payload: Dict[str, Any] = Field(default_factory=dict)
    idempotency_key: Optional[str] = Field(default=None)
    max_retries: int = Field(default=3, ge=0, le=10)


def get_db_conn():
    return psycopg.connect(DATABASE_URL)


@app.on_event("startup")
def declare_rabbit_topology():
    with celery_client.connection_for_write() as conn:
        channel = conn.channel()
        for q in task_queues:
            q.maybe_bind(channel)
            q.declare()


@app.get("/health")
def health():
    with get_db_conn() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT 1;")
    return {"status": "ok"}


@app.post("/jobs", status_code=202)
def submit_job(req: JobCreateRequest):
    job_id = uuid.uuid4()
    idem_key = req.idempotency_key or f"auto-{job_id}"

    with get_db_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO jobs (job_id, idempotency_key, task_name, payload, status, max_retries)
                VALUES (%s, %s, %s, %s::jsonb, 'QUEUED', %s)
                ON CONFLICT (idempotency_key) DO NOTHING
                RETURNING job_id, status, created_at;
                """,
                (job_id, idem_key, req.task_name, json.dumps(req.payload), req.max_retries),
            )
            inserted = cur.fetchone()

            if inserted is None:
                cur.execute(
                    """
                    SELECT job_id, status, attempt_count, created_at
                    FROM jobs
                    WHERE idempotency_key = %s;
                    """,
                    (idem_key,),
                )
                existing = cur.fetchone()
                return {
                    "job_id": str(existing[0]),
                    "idempotency_key": idem_key,
                    "status": existing[1],
                    "attempt_count": existing[2],
                    "duplicate": True,
                }
        conn.commit()

    celery_client.send_task(
        "tasks.execute_job",
        args=[str(job_id)],
        queue="jobs_queue",
        routing_key="jobs.execute",
        delivery_mode=2,
    )

    return {
        "job_id": str(job_id),
        "idempotency_key": idem_key,
        "status": "QUEUED",
        "duplicate": False,
    }


@app.get("/jobs/{job_id}")
def get_job(job_id: str):
    try:
        parsed_id = uuid.UUID(job_id)
    except ValueError:
        raise HTTPException(status_code=400, detail="Invalid UUID format")

    with get_db_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT job_id, idempotency_key, task_name, payload, status,
                       attempt_count, max_retries, result, error_message,
                       created_at, started_at, completed_at
                FROM jobs
                WHERE job_id = %s;
                """,
                (parsed_id,),
            )
            row = cur.fetchone()

    if row is None:
        raise HTTPException(status_code=404, detail="Job not found")

    return {
        "job_id": str(row[0]),
        "idempotency_key": row[1],
        "task_name": row[2],
        "payload": row[3],
        "status": row[4],
        "attempt_count": row[5],
        "max_retries": row[6],
        "result": row[7],
        "error_message": row[8],
        "created_at": row[9].isoformat() if row[9] else None,
        "started_at": row[10].isoformat() if row[10] else None,
        "completed_at": row[11].isoformat() if row[11] else None,
    }


@app.get("/jobs")
def list_jobs():
    with get_db_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT status, COUNT(*)
                FROM jobs
                GROUP BY status;
                """
            )
            counts = {row[0]: row[1] for row in cur.fetchall()}

            cur.execute(
                """
                SELECT job_id, task_name, status, attempt_count, created_at
                FROM jobs
                ORDER BY created_at DESC
                LIMIT 20;
                """
            )
            recent = [
                {
                    "job_id": str(r[0]),
                    "task_name": r[1],
                    "status": r[2],
                    "attempt_count": r[3],
                    "created_at": r[4].isoformat(),
                }
                for r in cur.fetchall()
            ]
    return {"counts_by_status": counts, "recent_jobs": recent}