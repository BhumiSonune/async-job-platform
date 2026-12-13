CREATE TABLE IF NOT EXISTS jobs (
    job_id UUID PRIMARY KEY,
    idempotency_key TEXT UNIQUE NOT NULL,
    task_name TEXT NOT NULL,
    payload JSONB NOT NULL DEFAULT '{}'::jsonb,
    status TEXT NOT NULL DEFAULT 'QUEUED',
    attempt_count INT NOT NULL DEFAULT 0,
    max_retries INT NOT NULL DEFAULT 3,
    result JSONB,
    error_message TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    started_at TIMESTAMPTZ,
    completed_at TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS idx_jobs_status ON jobs(status);
CREATE INDEX IF NOT EXISTS idx_jobs_created_at ON jobs(created_at DESC);

CREATE TABLE IF NOT EXISTS job_executions (
    execution_id SERIAL PRIMARY KEY,
    job_id UUID NOT NULL REFERENCES jobs(job_id),
    idempotency_key TEXT UNIQUE NOT NULL,
    executed_by_worker TEXT NOT NULL,
    executed_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);