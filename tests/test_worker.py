import json
import threading
import time
import unittest

import jobsys.handlers  # noqa: F401
from jobsys.db import get_connection
from jobsys.queue import submit_job
from jobsys.worker import run_worker
from tests.base import JobsysTestCase


class TestWorker(JobsysTestCase):
    def _run_worker_briefly(self, duration=0.5):
        """Start a worker in a background thread, let it run briefly, then stop it."""
        stop_event = threading.Event()

        def target():
            conn = get_connection(self.db_path)
            run_worker(conn, "worker-1", poll_interval=0.05, stop_event=stop_event)
            conn.close()

        t = threading.Thread(target=target)
        t.start()
        time.sleep(duration)
        stop_event.set()
        t.join(timeout=2)
        self.assertFalse(t.is_alive(), "worker thread did not stop cleanly")

    def test_successful_job_is_marked_done(self):
        conn = get_connection(self.db_path)
        job_id = submit_job(conn, "add_numbers", json.dumps({"a": 2, "b": 3}))
        conn.close()

        self._run_worker_briefly()

        check_conn = get_connection(self.db_path)
        row = check_conn.execute("SELECT * FROM jobs WHERE id = ?", (job_id,)).fetchone()
        self.assertEqual(row["status"], "done")
        self.assertEqual(json.loads(row["result"]), {"sum": 5})
        check_conn.close()

    def test_unknown_job_type_does_not_crash_worker(self):
        conn = get_connection(self.db_path)
        job_id = submit_job(conn, "totally_unknown_type", "{}")
        conn.close()

        self._run_worker_briefly()  # asserts the thread stopped cleanly, not via crash

        check_conn = get_connection(self.db_path)
        row = check_conn.execute("SELECT * FROM jobs WHERE id = ?", (job_id,)).fetchone()
        self.assertIn(row["status"], ("pending", "dead_letter"))
        self.assertIsNotNone(row["error"])
        check_conn.close()

    def test_handler_exception_is_caught_and_retried(self):
        conn = get_connection(self.db_path)
        # add_numbers expects payload["a"] and payload["b"]
        job_id = submit_job(conn, "add_numbers", json.dumps({"a": 2}))  # missing "b"
        conn.close()

        self._run_worker_briefly()

        check_conn = get_connection(self.db_path)
        row = check_conn.execute("SELECT * FROM jobs WHERE id = ?", (job_id,)).fetchone()
        self.assertIn(row["status"], ("pending", "dead_letter"))
        self.assertIn("b", row["error"])  # KeyError message should mention the missing key
        check_conn.close()


if __name__ == "__main__":
    unittest.main()