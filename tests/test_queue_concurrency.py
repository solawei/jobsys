import os
import tempfile
import threading
import unittest

from jobsys.db import get_connection, init_db
from jobsys.queue import submit_job, claim_next_job


class TestNoDoubleClaim(unittest.TestCase):
    def setUp(self):
        # Fresh temp file per test, so tests never interfere with each other
        fd, self.db_path = tempfile.mkstemp(suffix=".db")
        os.close(fd)
        os.remove(self.db_path)  # init_db will create it fresh
        init_db(self.db_path)

    def tearDown(self):
        for suffix in ("", "-wal", "-shm"):
            path = self.db_path + suffix
            if os.path.exists(path):
                os.remove(path)

    def test_no_double_claim(self):
        NUM_JOBS = 100
        NUM_WORKERS = 10

        # --- Setup: insert NUM_JOBS pending jobs ---
        setup_conn = get_connection(self.db_path)
        for i in range(NUM_JOBS):
            submit_job(setup_conn, "noop", '{"n": %d}' % i, priority=i % 5)
        setup_conn.close()

        # --- Each thread claims jobs in a loop until none remain ---
        results = [[] for _ in range(NUM_WORKERS)]

        def worker_loop(worker_id, claimed_ids):
            conn = get_connection(self.db_path)
            while True:
                job = claim_next_job(conn, worker_id)
                if job is None:
                    break
                claimed_ids.append(job["id"])
            conn.close()

        threads = [
            threading.Thread(target=worker_loop, args=(f"worker-{i}", results[i]))
            for i in range(NUM_WORKERS)
        ]

        for t in threads:
            t.start()
        for t in threads:
            t.join()

        # --- Assertions ---
        all_claimed = [job_id for worker_list in results for job_id in worker_list]

        # Property 1: every job was claimed exactly once (no duplicates)
        self.assertEqual(
            len(all_claimed), len(set(all_claimed)),
            "A job was claimed more than once!"
        )

        # Property 2: every job got claimed (none left behind)
        self.assertEqual(len(all_claimed), NUM_JOBS)

        # Property 3 (sanity): the database agrees -- all jobs are now 'running'
        check_conn = get_connection(self.db_path)
        remaining_pending = check_conn.execute(
            "SELECT COUNT(*) as c FROM jobs WHERE status = 'pending'"
        ).fetchone()["c"]
        self.assertEqual(remaining_pending, 0)
        check_conn.close()


if __name__ == "__main__":
    unittest.main()