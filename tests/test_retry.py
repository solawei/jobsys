import os
import tempfile
import unittest

from jobsys.db import get_connection, init_db
from jobsys.queue import submit_job, claim_next_job, mark_done, mark_failed, compute_backoff


class TestMarkDone(unittest.TestCase):
    def setUp(self):
        fd, self.db_path = tempfile.mkstemp(suffix=".db")
        os.close(fd)
        os.remove(self.db_path)
        init_db(self.db_path)
        self.conn = get_connection(self.db_path)

    def tearDown(self):
        self.conn.close()
        for suffix in ("", "-wal", "-shm"):
            path = self.db_path + suffix
            if os.path.exists(path):
                os.remove(path)

    def test_mark_done_sets_status_and_result(self):
        job_id = submit_job(self.conn, "noop", "{}")
        claimed = claim_next_job(self.conn, "worker-1")
        self.assertEqual(claimed["id"], job_id)

        mark_done(self.conn, job_id, '{"ok": true}')

        row = self.conn.execute("SELECT * FROM jobs WHERE id = ?", (job_id,)).fetchone()
        self.assertEqual(row["status"], "done")
        self.assertEqual(row["result"], '{"ok": true}')

        # A done job must never be claimable again
        second_claim = claim_next_job(self.conn, "worker-2")
        self.assertIsNone(second_claim)


class TestComputeBackoff(unittest.TestCase):
    def test_backoff_increases_with_attempts(self):
        d1 = compute_backoff(1)
        d2 = compute_backoff(2)
        d3 = compute_backoff(3)
        self.assertLess(d1, d2)
        self.assertLess(d2, d3)

    def test_backoff_is_capped(self):
        # A huge attempt count should still be capped at max_delay
        self.assertEqual(compute_backoff(50, base_delay=2, max_delay=300), 300)


class TestMarkFailed(unittest.TestCase):
    def setUp(self):
        fd, self.db_path = tempfile.mkstemp(suffix=".db")
        os.close(fd)
        os.remove(self.db_path)
        init_db(self.db_path)
        self.conn = get_connection(self.db_path)

    def tearDown(self):
        self.conn.close()
        for suffix in ("", "-wal", "-shm"):
            path = self.db_path + suffix
            if os.path.exists(path):
                os.remove(path)

    def test_retry_then_eventually_dead_letters(self):
        job_id = submit_job(self.conn, "flaky", "{}", max_attempts=3)

        # --- Attempt 1: claim, fail, expect it goes back to pending ---
        claimed = claim_next_job(self.conn, "worker-1")
        self.assertEqual(claimed["attempts"], 1)
        mark_failed(self.conn, job_id, "boom 1")

        row = self.conn.execute("SELECT * FROM jobs WHERE id = ?", (job_id,)).fetchone()
        self.assertEqual(row["status"], "pending")
        self.assertGreater(row["next_run_at"], row["updated_at"])  # scheduled into the future

        # Force it eligible now, to simulate time passing (real system would just wait)
        self.conn.execute("UPDATE jobs SET next_run_at = 0 WHERE id = ?", (job_id,))
        self.conn.commit()

        # --- Attempt 2: claim, fail again, still under max_attempts ---
        claimed = claim_next_job(self.conn, "worker-1")
        self.assertEqual(claimed["attempts"], 2)
        mark_failed(self.conn, job_id, "boom 2")

        row = self.conn.execute("SELECT * FROM jobs WHERE id = ?", (job_id,)).fetchone()
        self.assertEqual(row["status"], "pending")

        self.conn.execute("UPDATE jobs SET next_run_at = 0 WHERE id = ?", (job_id,))
        self.conn.commit()

        # --- Attempt 3: claim, fail again -- this hits max_attempts, should dead-letter ---
        claimed = claim_next_job(self.conn, "worker-1")
        self.assertEqual(claimed["attempts"], 3)
        mark_failed(self.conn, job_id, "boom 3")

        row = self.conn.execute("SELECT * FROM jobs WHERE id = ?", (job_id,)).fetchone()
        self.assertEqual(row["status"], "dead_letter")
        self.assertEqual(row["error"], "boom 3")

        # A dead-lettered job must never be claimable again, no matter next_run_at
        self.conn.execute("UPDATE jobs SET next_run_at = 0 WHERE id = ?", (job_id,))
        self.conn.commit()
        never_claimed = claim_next_job(self.conn, "worker-2")
        self.assertIsNone(never_claimed)


if __name__ == "__main__":
    unittest.main()