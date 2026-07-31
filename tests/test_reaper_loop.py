import threading
import time

from jobsys.queue import submit_job, claim_next_job
from jobsys.reaper_loop import run_reaper
from tests.base import JobsysTestCase


class TestReaperLoop(JobsysTestCase):
    def test_reaper_loop_automatically_reaps_stuck_jobs(self):
        conn = self._open_conn()
        job_id = submit_job(conn, "noop", "{}")
        claim_next_job(conn, "worker-1")

        long_ago = time.time() - 9999
        conn.execute("UPDATE jobs SET locked_at = ? WHERE id = ?", (long_ago, job_id))
        conn.commit()
        conn.close()

        stop_event = threading.Event()
        t = threading.Thread(
            target=run_reaper,
            args=(self.db_path, 300),  # stuck_timeout_seconds=300
            kwargs={"check_interval": 0.1, "stop_event": stop_event},
        )
        t.start()
        time.sleep(0.3)
        stop_event.set()
        t.join(timeout=2)

        self.assertFalse(t.is_alive(), "reaper loop did not stop cleanly")

        check_conn = self._open_conn()
        row = check_conn.execute("SELECT status FROM jobs WHERE id = ?", (job_id,)).fetchone()
        self.assertEqual(row["status"], "pending")  # reaped automatically, no manual call
        check_conn.close()

    def test_reaper_loop_leaves_healthy_jobs_alone(self):
        conn = self._open_conn()
        job_id = submit_job(conn, "noop", "{}")
        claim_next_job(conn, "worker-1")
        conn.close()

        stop_event = threading.Event()
        t = threading.Thread(
            target=run_reaper,
            args=(self.db_path, 300),
            kwargs={"check_interval": 0.1, "stop_event": stop_event},
        )
        t.start()
        time.sleep(0.3)
        stop_event.set()
        t.join(timeout=2)

        check_conn = self._open_conn()
        row = check_conn.execute("SELECT status FROM jobs WHERE id = ?", (job_id,)).fetchone()
        self.assertEqual(row["status"], "running")  # untouched
        check_conn.close()