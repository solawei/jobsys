import threading

from jobsys.db import get_connection
from jobsys.worker import run_worker


class WorkerPool:
    """
    Manages a group of worker threads, all pulling from the same job queue.
    """

    def __init__(self, db_path, num_workers=4, poll_interval=0.5):
        self.db_path = db_path
        self.num_workers = num_workers
        self.poll_interval = poll_interval
        self.stop_event = threading.Event()
        self.threads = []

    def start(self):
        for i in range(self.num_workers):
            worker_id = f"worker-{i}"
            t = threading.Thread(target=self._run_one, args=(worker_id,), daemon=True)
            t.start()
            self.threads.append(t)

    def _run_one(self, worker_id):
        conn = get_connection(self.db_path)
        run_worker(conn, worker_id, poll_interval=self.poll_interval, stop_event=self.stop_event)
        conn.close()

    def stop(self, timeout=5):
        """Signal all workers to stop, wait for them, and report any that didn't."""
        self.stop_event.set()
        still_running = []
        for t in self.threads:
            t.join(timeout=timeout)
            if t.is_alive():
                still_running.append(t.name)
        return still_running  # empty list == clean shutdown