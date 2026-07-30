import unittest

from jobsys.queue import submit_job, claim_next_job, mark_done, mark_failed
from jobsys.observability import get_status_counts, ALL_STATUSES
from tests.base import JobsysTestCase


class TestStatusCounts(JobsysTestCase):
    def setUp(self):
        super().setUp()
        self.conn = self._open_conn()

    def tearDown(self):
        self.conn.close()
        super().tearDown()

    def test_empty_db_shows_all_statuses_at_zero(self):
        counts = get_status_counts(self.conn)
        self.assertEqual(set(counts.keys()), set(ALL_STATUSES))
        self.assertTrue(all(v == 0 for v in counts.values()))

    def test_counts_reflect_real_job_states(self):
        pending_id_1 = submit_job(self.conn, "noop", "{}")
        pending_id_2 = submit_job(self.conn, "noop", "{}")
        running_id = submit_job(self.conn, "noop", "{}")
        done_id = submit_job(self.conn, "noop", "{}")
        dead_id = submit_job(self.conn, "noop", "{}", max_attempts=1)

        claimed = claim_next_job(self.conn, "worker-1")
        self.assertEqual(claimed["id"], pending_id_1)
        mark_failed(self.conn, claimed["id"], "will retry")  # goes back to pending

        claimed = claim_next_job(self.conn, "worker-1")
        self.assertEqual(claimed["id"], pending_id_2)
        mark_failed(self.conn, claimed["id"], "will retry")

        claimed = claim_next_job(self.conn, "worker-1")
        self.assertEqual(claimed["id"], running_id)
        # leave this one running

        claimed = claim_next_job(self.conn, "worker-1")
        self.assertEqual(claimed["id"], done_id)
        mark_done(self.conn, claimed["id"], "{}")

        claimed = claim_next_job(self.conn, "worker-1")
        self.assertEqual(claimed["id"], dead_id)
        mark_failed(self.conn, claimed["id"], "boom")  # max_attempts=1 -> dead_letter

        counts = get_status_counts(self.conn)
        self.assertEqual(counts["pending"], 2)
        self.assertEqual(counts["running"], 1)
        self.assertEqual(counts["done"], 1)
        self.assertEqual(counts["dead_letter"], 1)
        self.assertEqual(counts["failed"], 0)


if __name__ == "__main__":
    unittest.main()