import argparse
import json
import signal
import sys
import threading

import jobsys.handlers  # noqa: F401
from jobsys.db import get_connection, init_db, DB_PATH
from jobsys.queue import submit_job
from jobsys.observability import get_status_counts
from jobsys.worker_pool import WorkerPool
from jobsys.reaper_loop import run_reaper


def cmd_submit(args):
    init_db(args.db)
    conn = get_connection(args.db)

    try:
        json.loads(args.payload)
    except json.JSONDecodeError as e:
        print(f"Error: --payload is not valid JSON: {e}", file=sys.stderr)
        sys.exit(1)

    job_id = submit_job(
        conn, args.type, args.payload,
        priority=args.priority, max_attempts=args.max_attempts,
    )
    conn.close()
    print(f"Submitted job {job_id} (type={args.type}, priority={args.priority})")


def cmd_status(args):
    init_db(args.db)
    conn = get_connection(args.db)
    counts = get_status_counts(conn)
    conn.close()

    print("Job status:")
    for status, count in counts.items():
        print(f"  {status:<12} {count}")


def cmd_run_worker(args):
    init_db(args.db)
    print(f"Starting {args.num_workers} worker(s) against {args.db}")
    print(f"Reaper checking every {args.reaper_interval}s, "
          f"stuck timeout {args.stuck_timeout}s")
    print("Press Ctrl+C to stop.")

    pool = WorkerPool(args.db, num_workers=args.num_workers, poll_interval=args.poll_interval)
    pool.start()

    reaper_stop = threading.Event()
    reaper_thread = threading.Thread(
        target=run_reaper,
        args=(args.db, args.stuck_timeout),
        kwargs={"check_interval": args.reaper_interval, "stop_event": reaper_stop},
        daemon=True,
    )
    reaper_thread.start()

    def handle_shutdown(signum, frame):
        print("\nShutting down...")
        pool.stop()
        reaper_stop.set()
        reaper_thread.join(timeout=5)
        print("Stopped cleanly.")
        sys.exit(0)

    signal.signal(signal.SIGINT, handle_shutdown)

    # Keep the main thread alive; the real work happens in the pool/reaper threads.
    signal.pause()


def build_parser():
    parser = argparse.ArgumentParser(prog="jobsys")
    parser.add_argument("--db", default=DB_PATH, help=f"Path to the SQLite database (default: {DB_PATH})")
    subparsers = parser.add_subparsers(dest="command", required=True)

    p_submit = subparsers.add_parser("submit", help="Submit a new job")
    p_submit.add_argument("--type", required=True, help="Job type (must have a registered handler)")
    p_submit.add_argument("--payload", required=True, help="JSON string payload")
    p_submit.add_argument("--priority", type=int, default=0, help="Higher runs first (default: 0)")
    p_submit.add_argument("--max-attempts", type=int, default=5, dest="max_attempts")
    p_submit.set_defaults(func=cmd_submit)

    p_status = subparsers.add_parser("status", help="Show job status counts")
    p_status.set_defaults(func=cmd_status)

    p_worker = subparsers.add_parser("run-worker", help="Start worker pool + reaper")
    p_worker.add_argument("--num-workers", type=int, default=4, dest="num_workers")
    p_worker.add_argument("--poll-interval", type=float, default=0.5, dest="poll_interval")
    p_worker.add_argument("--reaper-interval", type=float, default=60, dest="reaper_interval")
    p_worker.add_argument("--stuck-timeout", type=float, default=300, dest="stuck_timeout")
    p_worker.set_defaults(func=cmd_run_worker)

    return parser


def main():
    parser = build_parser()
    args = parser.parse_args()
    args.func(args)


if __name__ == "__main__":
    main()