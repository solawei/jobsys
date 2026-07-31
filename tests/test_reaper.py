import time

from jobsys.queue import submit_job, claim_next_job
from jobsys.reaper import reap_stuck_jobs
from tests.base import JobsysTestCase


class TestReaper(JobsysTestCase):
    def test_recently_claimed_job_is_not_reaped(self):
        conn = self._open_conn()
        job_id = submit_job(conn, "noop", "{}")
        claim_next_job(conn, "worker-1")  # claims it "right now"

        reaped = reap_stuck_jobs(conn, stuck_timeout_seconds=300)  # 5 min timeout

        self.assertEqual(reaped, [])  # nothing should be reaped

        row = conn.execute("SELECT status FROM jobs WHERE id = ?", (job_id,)).fetchone()
        self.assertEqual(row["status"], "running")  # untouched
        conn.close()

    def test_old_stuck_job_is_reaped_and_becomes_pending(self):
        conn = self._open_conn()
        job_id = submit_job(conn, "noop", "{}", max_attempts=5)
        claim_next_job(conn, "worker-1")

        long_ago = time.time() - 9999 # simulate time passing
        conn.execute("UPDATE jobs SET locked_at = ? WHERE id = ?", (long_ago, job_id))
        conn.commit()

        reaped = reap_stuck_jobs(conn, stuck_timeout_seconds=300)

        self.assertEqual(reaped, [job_id])

        row = conn.execute("SELECT * FROM jobs WHERE id = ?", (job_id,)).fetchone()
        self.assertEqual(row["status"], "pending")  # back in the queue
        self.assertIn("reaped", row["error"])
        conn.close()

    def test_reaped_job_can_be_reclaimed_by_a_different_worker(self):
        conn = self._open_conn()
        job_id = submit_job(conn, "noop", "{}")
        claim_next_job(conn, "worker-1")  # worker-1 "crashes" after this

        long_ago = time.time() - 9999
        conn.execute("UPDATE jobs SET locked_at = ? WHERE id = ?", (long_ago, job_id))
        conn.commit()

        reap_stuck_jobs(conn, stuck_timeout_seconds=300)

        conn.execute("UPDATE jobs SET next_run_at = 0 WHERE id = ?", (job_id,))
        conn.commit()

        reclaimed = claim_next_job(conn, "worker-2")
        self.assertIsNotNone(reclaimed)
        self.assertEqual(reclaimed["id"], job_id)
        self.assertEqual(reclaimed["locked_by"], "worker-2")
        conn.close()

    def test_stuck_job_past_max_attempts_dead_letters_instead_of_retrying(self):
        conn = self._open_conn()
        # max_attempts=1: the single claim below already uses up the only attempt
        job_id = submit_job(conn, "noop", "{}", max_attempts=1)
        claim_next_job(conn, "worker-1")

        long_ago = time.time() - 9999
        conn.execute("UPDATE jobs SET locked_at = ? WHERE id = ?", (long_ago, job_id))
        conn.commit()

        reap_stuck_jobs(conn, stuck_timeout_seconds=300)

        row = conn.execute("SELECT status FROM jobs WHERE id = ?", (job_id,)).fetchone()
        self.assertEqual(row["status"], "dead_letter")
        conn.close()