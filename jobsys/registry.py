JOB_HANDLERS = {}


def job_handler(job_type):
    """
    Decorator that registers a function as the handler for a given job type.

    Usage:
        @job_handler("send_email")
        def handle_send_email(payload):
            ...
            return {"sent": True}

    Registration happens once, at import time. The worker loop never needs
    to know which job types exist -- it just looks up JOB_HANDLERS[job.type].
    """
    def decorator(fn):
        if job_type in JOB_HANDLERS:
            raise ValueError(f"Duplicate handler registered for job type '{job_type}'")
        JOB_HANDLERS[job_type] = fn
        return fn
    return decorator


def get_handler(job_type):
    """Look up the handler for a job type, raising a clear error if none is registered."""
    if job_type not in JOB_HANDLERS:
        raise KeyError(
            f"No handler registered for job type '{job_type}'. "
            f"Known types: {list(JOB_HANDLERS.keys())}"
        )
    return JOB_HANDLERS[job_type]