import threading
import unittest

from jobsys.db import get_connection
from jobsys.queue import submit_job, claim_next_job
from tests.base import JobsysTestCase


class TestNoDoubleClaim(JobsysTestCase):
    def test_no_double_claim(self):
        NUM_JOBS = 100
        NUM_WORKERS = 10

        # Setup: insert NUM_JOBS pending jobs
        setup_conn = get_connection(self.db_path)
        for i in range(NUM_JOBS):
            submit_job(setup_conn, "noop", '{"n": %d}' % i, priority=i % 5)
        setup_conn.close()

        # Each thread claims jobs in a loop until none remain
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

        # Assertions
        all_claimed = [job_id for worker_list in results for job_id in worker_list]

        # Every job was claimed exactly once (no duplicates)
        self.assertEqual(
            len(all_claimed), len(set(all_claimed)),
            "A job was claimed more than once!"
        )

        # Every job got claimed (none left behind)
        self.assertEqual(len(all_claimed), NUM_JOBS)

        # All jobs should be running now
        check_conn = get_connection(self.db_path)
        remaining_pending = check_conn.execute(
            "SELECT COUNT(*) as c FROM jobs WHERE status = 'pending'"
        ).fetchone()["c"]
        self.assertEqual(remaining_pending, 0)
        check_conn.close()


if __name__ == "__main__":
    unittest.main()