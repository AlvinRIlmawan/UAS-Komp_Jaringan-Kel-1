"""Launcher worker Celery berdasarkan role queue."""
from __future__ import annotations

import argparse
import subprocess
import sys


def main() -> None:
    parser = argparse.ArgumentParser(description="Jalankan Celery worker untuk ETL")
    parser.add_argument("--queue", choices=["extract", "transform", "load", "benchmark", "events", "all"], default="all")
    parser.add_argument("--concurrency", type=int, default=2)
    parser.add_argument("--loglevel", default="INFO")
    args = parser.parse_args()
    queues = (
        "extract,transform,load,benchmark,topic_all_events,topic_completed_events,fanout_audit,fanout_dashboard,fanout_alerts"
        if args.queue == "all" else
        "topic_all_events,topic_completed_events,fanout_audit,fanout_dashboard,fanout_alerts"
        if args.queue == "events" else args.queue
    )
    command = [
        sys.executable, "-m", "celery", "-A", "celery_app:app", "worker",
        "--loglevel", args.loglevel, "--queues", queues,
        "--concurrency", str(args.concurrency),
        "--hostname", f"{args.queue}@%h",
    ]
    print("Menjalankan:", " ".join(command), flush=True)
    raise SystemExit(subprocess.call(command))


if __name__ == "__main__":
    main()
