import json
import time
import unittest

import jobsys.handlers  # noqa: F401
from jobsys.db import get_connection
from jobsys.queue import submit_job
from jobsys.registry import job_handler
from jobsys.worker_pool import WorkerPool
from tests.base import JobsysTestCase


@job_handler("slow_add")
def handle_slow_add(payload):
    """Handle 'add' with a small artificial delay standing in for real I/O-bound work."""
    time.sleep(0.02)
    return {"sum": payload["a"] + payload["b"]}


class TestWorkerPool(JobsysTestCase):
    def test_multiple_workers_process_all_jobs_exactly_once(self):
        JOB_COUNTS = 30
        NUM_WORKERS = 5
        POLL_INTERVAL = 0.05
        conn = get_connection(self.db_path)
        job_ids = [
            submit_job(conn, "slow_add", json.dumps({"a": i, "b": 1}))
            for i in range(JOB_COUNTS)
        ]
        conn.close()

        pool = WorkerPool(self.db_path, num_workers=NUM_WORKERS, poll_interval=POLL_INTERVAL)
        pool.start()
        time.sleep(JOB_COUNTS * POLL_INTERVAL)  # give the pool time to drain the queue
        still_running = pool.stop()

        self.assertEqual(still_running, [], f"Workers did not stop cleanly: {still_running}")

        check_conn = get_connection(self.db_path)
        rows = check_conn.execute(
            "SELECT id, status, locked_by, attempts, result FROM jobs"
        ).fetchall()
        check_conn.close()

        self.assertEqual(len(rows), JOB_COUNTS)

        claimed_ids = {row["id"] for row in rows}
        self.assertEqual(claimed_ids, set(job_ids))  # nothing missing, nothing extra

        for row in rows:
            self.assertEqual(row["status"], "done")
            self.assertEqual(row["attempts"], 1)  # claimed and completed on the FIRST try
            self.assertIsNotNone(row["locked_by"])

        workers_used = {row["locked_by"] for row in rows}
        print(f"[info] jobs were processed by {len(workers_used)} distinct worker(s): {workers_used}")

    def test_pool_stops_cleanly_with_no_jobs(self):
        pool = WorkerPool(self.db_path, num_workers=3, poll_interval=0.05)
        pool.start()
        time.sleep(0.3)
        still_running = pool.stop()
        self.assertEqual(still_running, [])

    def test_stress_multiple_workers_high_concurrency(self):
        """Stress test to verify zero double-execution with high job volumes."""
        JOB_COUNTS = 1000
        NUM_WORKERS = 10
        POLL_INTERVAL = 0.05
        
        conn = get_connection(self.db_path)
        job_ids = [
            submit_job(conn, "slow_add", json.dumps({"a": i, "b": 1}))
            for i in range(JOB_COUNTS)
        ]
        conn.close()

        pool = WorkerPool(self.db_path, num_workers=NUM_WORKERS, poll_interval=POLL_INTERVAL)
        pool.start()

        timeout_seconds = 30.0
        start_time = time.time()
        while time.time() - start_time < timeout_seconds:
            check_conn = get_connection(self.db_path)
            done_rows = check_conn.execute(
                "SELECT id FROM jobs WHERE status = 'done'"
            ).fetchall()
            check_conn.close()
            
            if len(done_rows) == JOB_COUNTS:
                break  # All jobs are finished, break out of the sleep loop early
            
            time.sleep(0.5)  # Briefly yield so workers can do their jobs

        still_running = pool.stop()
        self.assertEqual(still_running, [], f"Workers did not stop cleanly: {still_running}")

        check_conn = get_connection(self.db_path)
        rows = check_conn.execute(
            "SELECT id, status, locked_by, attempts, result FROM jobs"
        ).fetchall()
        check_conn.close()

        self.assertEqual(len(rows), JOB_COUNTS, "Total jobs in database changed unexpectedly.")

        claimed_ids = {row["id"] for row in rows}
        self.assertEqual(claimed_ids, set(job_ids), "Missing or extra jobs detected.")

        for row in rows:
            self.assertEqual(row["status"], "done", f"Job {row['id']} was not completed.")
            self.assertEqual(row["attempts"], 1, f"Job {row['id']} executed more than once!")
            self.assertIsNotNone(row["locked_by"], f"Job {row['id']} lacks a worker lock identity.")

        workers_used = {row["locked_by"] for row in rows}
        print(f"[info] {JOB_COUNTS} jobs were processed by {len(workers_used)} distinct worker(s): {workers_used}")


if __name__ == "__main__":
    unittest.main()