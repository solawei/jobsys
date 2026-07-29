import time


def submit_job(conn, job_type, payload_json, priority=0, max_attempts=5):
    """Insert a new pending job. payload_json must already be a JSON string."""
    now = time.time()
    cursor = conn.execute(
        """
        INSERT INTO jobs (type, payload, priority, max_attempts, next_run_at, created_at, updated_at)
        VALUES (?, ?, ?, ?, ?, ?, ?)
        """,
        (job_type, payload_json, priority, max_attempts, now, now, now),
    )
    conn.commit()
    return cursor.lastrowid


def claim_next_job(conn, worker_id):
    """
    Atomically claim the single highest-priority eligible pending job.
    Returns a sqlite3.Row, or None if nothing is eligible right now.
    """
    now = time.time()

    cursor = conn.execute(
        """
        UPDATE jobs
        SET status = 'running',
            locked_by = ?,
            locked_at = ?,
            attempts = attempts + 1,
            updated_at = ?
        WHERE id = (
            SELECT id FROM jobs
            WHERE status = 'pending' AND next_run_at <= ?
            ORDER BY priority DESC, created_at ASC
            LIMIT 1
        )
        RETURNING *;
        """,
        (worker_id, now, now, now),
    )

    row = cursor.fetchone()
    conn.commit()

    return row