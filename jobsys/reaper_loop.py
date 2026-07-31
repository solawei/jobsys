import time
import threading

from jobsys.db import get_connection
from jobsys.reaper import reap_stuck_jobs


def run_reaper(db_path, stuck_timeout_seconds, check_interval=60, stop_event=None):
    conn = get_connection(db_path)

    if stop_event is None:
        stop_event = threading.Event()

    while not stop_event.is_set():
        reaped_ids = reap_stuck_jobs(conn, stuck_timeout_seconds)
        if reaped_ids:
            print(f"[reaper] reaped {len(reaped_ids)} stuck job(s): {reaped_ids}")

        stop_event.wait(check_interval)

    conn.close()