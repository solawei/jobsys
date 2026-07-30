from jobsys.registry import job_handler


@job_handler("noop")
def handle_noop(payload):
    """A trivial handler, mostly useful for tests -- does nothing, echoes payload back."""
    return {"echo": payload}


@job_handler("add_numbers")
def handle_add_numbers(payload):
    """Example handler with real logic: adds two numbers from the payload."""
    a = payload["a"]
    b = payload["b"]
    return {"sum": a + b}