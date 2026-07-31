import json
import time
import threading

from jobsys.queue import claim_next_job, mark_done, mark_failed
from jobsys.registry import get_handler


def run_worker(conn, worker_id, poll_interval=0.5, stop_event=None):
    if stop_event is None:
        stop_event = threading.Event()

    while not stop_event.is_set():
        job = claim_next_job(conn, worker_id)

        if job is None:
            stop_event.wait(poll_interval)
            continue

        try:
            handler = get_handler(job["type"])
            result = handler(json.loads(job["payload"]))
            mark_done(conn, job["id"], json.dumps(result))
        except Exception as e:
            mark_failed(conn, job["id"], str(e))