import time

from jobsys.queue import mark_failed
from jobsys.db import get_connection



def reap_stuck_jobs(conn, stuck_timeout_seconds):
    """
    Find jobs that have been 'running' for longer than stuck_timeout_seconds and treat them as failed. 
    Returns the list of job ids that were reaped, for logging/testing.
    """
    cutoff = time.time() - stuck_timeout_seconds

    rows = conn.execute(
        """
        SELECT id FROM jobs
        WHERE status = 'running' AND locked_at < ?
        """,
        (cutoff,),
    ).fetchall()

    reaped_ids = [row["id"] for row in rows]

    for job_id in reaped_ids:
        mark_failed(conn, job_id, "reaped: worker presumed dead (locked_at exceeded timeout)")

    return reaped_ids
