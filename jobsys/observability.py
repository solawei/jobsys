ALL_STATUSES = ["pending", "running", "done", "failed", "dead_letter"]



def get_status_counts(conn):
    """
    Get the current statuses of all jobs. 
    Returns a dict like {"pending": 3, "running": 1, "done": 12, "failed": 0, "dead_letter": 0}.
    """

    cursor = conn.execute(
        """
        SELECT status, COUNT(*) as count FROM jobs GROUP BY status
        """
    )

    rows = cursor.fetchall()
    counts = {status: 0 for status in ALL_STATUSES}
    for row in rows:
        counts[row["status"]] = row["count"]

    return counts