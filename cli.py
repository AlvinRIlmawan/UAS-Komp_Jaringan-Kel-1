"""Command-line controller untuk menjalankan pipeline ETL."""
from __future__ import annotations

import argparse
import json
import sys
import time
from typing import Sequence

from database import get_batch_status, get_stats, init_db
from tasks import extract_provider


def dispatch(providers: Sequence[str], wait: bool = False, timeout: int = 90) -> list[dict]:
    jobs = []
    for provider in providers:
        async_result = extract_provider.apply_async(
            args=[provider],
            queue="extract",
            exchange="etl.topic",
            routing_key=f"extract.{provider}",
        )
        jobs.append({"provider": provider, "task_id": async_result.id, "result": async_result})
        print(f"[QUEUED] provider={provider} task_id={async_result.id}")

    summaries = []
    for job in jobs:
        item = {"provider": job["provider"], "task_id": job["task_id"]}
        if wait:
            try:
                extract_result = job["result"].get(timeout=timeout, propagate=True)
                item["extract"] = extract_result
                batch_id = extract_result.get("batch_id")
                if batch_id:
                    deadline = time.monotonic() + timeout
                    batch_status = None
                    while time.monotonic() < deadline:
                        batch_status = get_batch_status(batch_id)
                        if batch_status and batch_status.get("status") in {"LOADED", "EMPTY"}:
                            break
                        time.sleep(1)
                    item["pipeline_status"] = batch_status
            except Exception as exc:  # outputkan error task kepada operator
                item["error"] = str(exc)
        summaries.append(item)
    return summaries


def print_stats() -> None:
    stats = get_stats()
    print(json.dumps(stats, indent=2, ensure_ascii=False))


def main() -> None:
    parser = argparse.ArgumentParser(description="ETL Aggregator Kebencanaan berbasis Celery + RabbitMQ")
    sub = parser.add_subparsers(dest="command", required=True)

    run_parser = sub.add_parser("run-once", help="Ekstraksi provider nyata satu kali")
    run_parser.add_argument("--providers", nargs="+", choices=["bmkg", "usgs", "gdelt"],
                            default=["bmkg", "usgs", "gdelt"])
    run_parser.add_argument("--wait", action="store_true", help="Tunggu ekstraksi dan pantau hasil load")
    run_parser.add_argument("--timeout", type=int, default=90)

    demo_parser = sub.add_parser("demo", help="Jalankan fixture sintetis offline")
    demo_parser.add_argument("--wait", action="store_true", help="Tunggu hingga data masuk database")
    demo_parser.add_argument("--timeout", type=int, default=90)

    sub.add_parser("stats", help="Lihat ringkasan data pada SQLite")
    sub.add_parser("init-db", help="Buat tabel database jika belum ada")

    bench_parser = sub.add_parser("benchmark", help="Bandingkan transform sinkron dan Celery/RabbitMQ")
    bench_parser.add_argument("--records", type=int, default=2000)
    bench_parser.add_argument("--batch-size", type=int, default=200)
    bench_parser.add_argument("--timeout", type=int, default=180)

    args = parser.parse_args()
    if args.command == "run-once":
        result = dispatch(args.providers, args.wait, args.timeout)
        print(json.dumps(result, indent=2, ensure_ascii=False))
    elif args.command == "demo":
        result = dispatch(["demo"], args.wait, args.timeout)
        print(json.dumps(result, indent=2, ensure_ascii=False))
    elif args.command == "stats":
        print_stats()
    elif args.command == "init-db":
        init_db()
        print("Database dan tabel berhasil diinisialisasi.")
    elif args.command == "benchmark":
        from benchmark import run_benchmark
        result = run_benchmark(args.records, args.batch_size, args.timeout)
        print(json.dumps(result, indent=2, ensure_ascii=False))


if __name__ == "__main__":
    main()
