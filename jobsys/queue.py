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


def mark_done(conn, job_id, result_json):
    """Mark a claimed job as successfully completed."""
    now = time.time()
    conn.execute(
        """
        UPDATE jobs
        SET status = 'done', result = ?, updated_at = ?
        WHERE id = ?
        """,
        (result_json, now, job_id),
    )
    conn.commit()


def compute_backoff(attempts, base_delay=2, max_delay=300):
    """Exponential backoff: delay doubles each attempt, capped at max_delay seconds."""
    return min(base_delay * (2 ** attempts), max_delay)


def mark_failed(conn, job_id, error_message):
    """
    Mark a claimed job as failed. If attempts remain, schedule a retry with
    exponential backoff (status -> pending, next_run_at pushed into the future).
    If attempts are exhausted, dead-letter it (status -> dead_letter, never retried).
    """
    now = time.time()
    row = conn.execute(
        "SELECT attempts, max_attempts FROM jobs WHERE id = ?", (job_id,)
    ).fetchone()

    if row["attempts"] >= row["max_attempts"]:
        conn.execute(
            """
            UPDATE jobs
            SET status = 'dead_letter', error = ?, updated_at = ?
            WHERE id = ?
            """,
            (error_message, now, job_id),
        )
    else:
        delay = compute_backoff(row["attempts"])
        conn.execute(
            """
            UPDATE jobs
            SET status = 'pending', error = ?, next_run_at = ?, updated_at = ?
            WHERE id = ?
            """,
            (error_message, now + delay, now, job_id),
        )

    conn.commit()