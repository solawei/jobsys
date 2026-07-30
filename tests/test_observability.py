import os
import tempfile
import unittest

from jobsys.db import get_connection, init_db
from jobsys.queue import submit_job, claim_next_job, mark_done, mark_failed
from jobsys.observability import get_status_counts, ALL_STATUSES


class TestStatusCounts(unittest.TestCase):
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
        mark_failed(self.conn, claimed["id"], "will retry")

        claimed = claim_next_job(self.conn, "worker-1")
        self.assertEqual(claimed["id"], pending_id_2)
        mark_failed(self.conn, claimed["id"], "will retry")

        claimed = claim_next_job(self.conn, "worker-1")
        self.assertEqual(claimed["id"], running_id)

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