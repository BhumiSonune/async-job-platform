import os
import time
from http.server import BaseHTTPRequestHandler, HTTPServer

import psycopg

DATABASE_URL = os.environ["DATABASE_URL"]


def collect_metrics() -> str:
    lines = []
    statuses = ["QUEUED", "RUNNING", "RETRYING", "COMPLETED", "DEAD_LETTERED"]
    counts_by_status = {s: 0 for s in statuses}
    counts_by_task = []
    unique_executions = 0
    total_retries = 0
    avg_exec_sec = 0.0
    max_exec_sec = 0.0
    avg_wait_sec = 0.0

    with psycopg.connect(DATABASE_URL) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT status, COUNT(*) FROM jobs GROUP BY status;")
            for status, cnt in cur.fetchall():
                counts_by_status[status] = cnt

            cur.execute("SELECT task_name, status, COUNT(*) FROM jobs GROUP BY task_name, status;")
            counts_by_task = cur.fetchall()

            cur.execute("SELECT COUNT(*) FROM job_executions;")
            unique_executions = cur.fetchone()[0]

            cur.execute("SELECT COALESCE(SUM(GREATEST(attempt_count - 1, 0)), 0) FROM jobs;")
            total_retries = cur.fetchone()[0]

            cur.execute(
                """
                SELECT
                    COALESCE(AVG(EXTRACT(EPOCH FROM (completed_at - started_at))), 0),
                    COALESCE(MAX(EXTRACT(EPOCH FROM (completed_at - started_at))), 0)
                FROM jobs
                WHERE status = 'COMPLETED' AND started_at IS NOT NULL AND completed_at IS NOT NULL;
                """
            )
            row = cur.fetchone()
            avg_exec_sec = float(row[0])
            max_exec_sec = float(row[1])

            cur.execute(
                """
                SELECT COALESCE(AVG(EXTRACT(EPOCH FROM (started_at - created_at))), 0)
                FROM jobs
                WHERE started_at IS NOT NULL;
                """
            )
            avg_wait_sec = float(cur.fetchone()[0])

    lines.append("# HELP async_jobs_total Total jobs in PostgreSQL by status")
    lines.append("# TYPE async_jobs_total gauge")
    for status, cnt in counts_by_status.items():
        lines.append(f'async_jobs_total{{status="{status}"}} {cnt}')

    lines.append("# HELP async_jobs_by_task_total Total jobs grouped by task_name and status")
    lines.append("# TYPE async_jobs_by_task_total gauge")
    for task_name, status, cnt in counts_by_task:
        lines.append(f'async_jobs_by_task_total{{task_name="{task_name}",status="{status}"}} {cnt}')

    lines.append("# HELP async_job_executions_total Total unique idempotent business executions committed")
    lines.append("# TYPE async_job_executions_total counter")
    lines.append(f"async_job_executions_total {unique_executions}")

    lines.append("# HELP async_job_retries_total Total retry and redelivery attempts across all jobs")
    lines.append("# TYPE async_job_retries_total counter")
    lines.append(f"async_job_retries_total {total_retries}")

    lines.append("# HELP async_job_duration_seconds_avg Average execution duration of completed jobs in seconds")
    lines.append("# TYPE async_job_duration_seconds_avg gauge")
    lines.append(f"async_job_duration_seconds_avg {avg_exec_sec:.4f}")

    lines.append("# HELP async_job_duration_seconds_max Maximum execution duration of completed jobs in seconds")
    lines.append("# TYPE async_job_duration_seconds_max gauge")
    lines.append(f"async_job_duration_seconds_max {max_exec_sec:.4f}")

    lines.append("# HELP async_job_queue_wait_seconds_avg Average queue wait time before execution in seconds")
    lines.append("# TYPE async_job_queue_wait_seconds_avg gauge")
    lines.append(f"async_job_queue_wait_seconds_avg {avg_wait_sec:.4f}")

    return "\n".join(lines) + "\n"


class MetricsHandler(BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path == "/metrics":
            payload = collect_metrics().encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)
        elif self.path == "/health":
            self.send_response(200)
            self.end_headers()
            self.wfile.write(b"ok\n")
        else:
            self.send_response(404)
            self.end_headers()

    def log_message(self, format, *args):
        pass


if __name__ == "__main__":
    server = HTTPServer(("0.0.0.0", 9855), MetricsHandler)
    print("Async job metrics exporter listening on :9855", flush=True)
    server.serve_forever()