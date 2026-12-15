"""Benchmark transform sinkron vs distribusi task melalui Celery/RabbitMQ."""
from __future__ import annotations

import json
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

from celery import group

from celery_app import app
from config import DATA_DIR
from tasks import benchmark_transform
from transform import transform_records


def build_synthetic_dataset(total: int) -> list[dict]:
    categories = [
        ("Gempa bumi M4.5 di Pacitan Jawa Timur", "earthquake", "Pacitan"),
        ("Banjir melanda Semarang setelah hujan lebat", "flood", "Semarang"),
        ("Longsor terjadi di Garut Jawa Barat", "landslide", "Garut"),
        ("Aktivitas erupsi gunung berapi di Yogyakarta", "volcano", "Yogyakarta"),
        ("Peringatan tsunami di pesisir Bengkulu", "tsunami", "Bengkulu"),
        ("Badai dan angin kencang di Manado", "storm", "Manado"),
    ]
    now = datetime.now(timezone.utc)
    records = []
    for i in range(total):
        title, _, location = categories[i % len(categories)]
        records.append({
            "provider": "BENCHMARK",
            "source_id": f"bench-{i:08d}",
            "event_time": (now - timedelta(minutes=i)).isoformat(),
            "title": f"{title} - record {i}",
            "description": "Synthetic benchmark record for ETL preprocessing throughput measurement.",
            "location": location,
            "latitude": None,
            "longitude": None,
            "magnitude": 4.5 if i % len(categories) == 0 else None,
            "source_url": "",
            "data_kind": "synthetic_text_and_metadata",
            "raw_payload": {"synthetic": True, "index": i},
        })
    return records


def run_benchmark(total: int = 2000, batch_size: int = 200, timeout: int = 180) -> dict:
    if total < 1 or batch_size < 1:
        raise ValueError("total dan batch_size harus lebih besar dari 0")
    data = build_synthetic_dataset(total)

    started = time.perf_counter()
    local_result = transform_records(data)
    sequential_seconds = time.perf_counter() - started

    chunks = [data[i:i + batch_size] for i in range(0, len(data), batch_size)]
    started = time.perf_counter()
    job = group(benchmark_transform.s(chunk) for chunk in chunks).apply_async(
        queue="benchmark", exchange="etl.topic", routing_key="benchmark.transform"
    )
    distributed_results = job.get(timeout=timeout, propagate=True)
    celery_seconds = time.perf_counter() - started
    distributed_count = sum(item["processed"] for item in distributed_results)

    result = {
        "dataset_records": total,
        "batch_size": batch_size,
        "parallel_batches": len(chunks),
        "sequential_seconds": round(sequential_seconds, 4),
        "celery_rabbitmq_seconds": round(celery_seconds, 4),
        "sequential_throughput_records_per_second": round(total / max(sequential_seconds, 1e-9), 2),
        "celery_throughput_records_per_second": round(distributed_count / max(celery_seconds, 1e-9), 2),
        "speedup_ratio": round(sequential_seconds / max(celery_seconds, 1e-9), 3),
        "sequential_processed": len(local_result),
        "celery_processed": distributed_count,
        "note": "Hasil aktual bergantung pada jumlah worker, CPU, jaringan, broker, dan ukuran batch.",
    }
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    output = DATA_DIR / "benchmark_result.json"
    output.write_text(json.dumps(result, indent=2, ensure_ascii=False), encoding="utf-8")
    result["saved_to"] = str(output)
    return result
