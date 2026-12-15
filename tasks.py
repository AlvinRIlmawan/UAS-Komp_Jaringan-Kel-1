"""Celery tasks: Extract -> Transform -> Load."""
from __future__ import annotations

import uuid

import requests

from celery_app import app
from database import register_batch, save_records, update_batch_status
from providers import extract
from transform import transform_records


def _publish_topic_event(stage: str, batch_id: str, details: dict) -> None:
    """Kirim event pipeline ke Topic Exchange untuk subscriber wildcard."""
    app.send_task(
        "tasks.pipeline_event",
        args=[{"stage": stage, "status": "completed", "batch_id": batch_id, "details": details}],
        queue="topic_all_events",
        routing_key=f"pipeline.{stage}.completed",
    )


@app.task(
    bind=True,
    name="tasks.extract_provider",
    autoretry_for=(requests.RequestException,),
    retry_backoff=True,
    retry_jitter=True,
    max_retries=3,
)
def extract_provider(self, provider: str) -> dict:
    """EXTRACT: ambil data provider dan teruskan payload ke queue transform."""
    batch_id = str(uuid.uuid4())
    raw_records = extract(provider)
    register_batch(batch_id, provider, len(raw_records), "EXTRACTED" if raw_records else "EMPTY")
    if not raw_records:
        return {"status": "EMPTY", "provider": provider, "batch_id": batch_id, "raw_count": 0}

    next_task = transform_batch.apply_async(
        args=[provider, batch_id, raw_records],
        queue="transform",
        exchange="etl.topic",
        routing_key="transform.records",
    )
    _publish_topic_event("extract", batch_id, {"provider": provider, "raw_count": len(raw_records)})
    return {
        "status": "EXTRACTED",
        "provider": provider,
        "batch_id": batch_id,
        "raw_count": len(raw_records),
        "transform_task_id": next_task.id,
    }


@app.task(name="tasks.transform_batch")
def transform_batch(provider: str, batch_id: str, raw_records: list[dict]) -> dict:
    """TRANSFORM: standarisasi, NLP sederhana, klasifikasi dan deduplikasi batch."""
    transformed = transform_records(raw_records)
    update_batch_status(batch_id, "TRANSFORMED", transformed_count=len(transformed))
    next_task = load_batch.apply_async(
        args=[batch_id, transformed],
        queue="load",
        exchange="etl.topic",
        routing_key="load.records",
    )
    _publish_topic_event("transform", batch_id, {"provider": provider, "transformed_count": len(transformed)})
    return {
        "status": "TRANSFORMED",
        "provider": provider,
        "batch_id": batch_id,
        "raw_count": len(raw_records),
        "transformed_count": len(transformed),
        "load_task_id": next_task.id,
    }


@app.task(name="tasks.load_batch")
def load_batch(batch_id: str, transformed_records: list[dict]) -> dict:
    """LOAD: simpan hasil transform ke RDBMS SQLite dan lakukan entity grouping."""
    result = save_records(transformed_records, batch_id)
    result["status"] = "LOADED"
    update_batch_status(batch_id, "LOADED", transformed_count=len(transformed_records), load_summary=result)
    _publish_topic_event("load", batch_id, result)
    # Fan-Out: satu notifikasi disalin RabbitMQ ke tiga subscriber queue.
    app.send_task(
        "tasks.pipeline_event",
        args=[{"stage": "load", "status": "completed", "batch_id": batch_id,
               "details": result, "pattern": "fanout"}],
        queue="fanout_audit",
    )
    return result


@app.task(name="tasks.pipeline_event")
def pipeline_event(event: dict) -> dict:
    """Subscriber event: pesan dapat diterima banyak queue melalui Fan-Out/Topic."""
    print(f"[PIPELINE EVENT] {event}", flush=True)
    return {"received": True, "batch_id": event.get("batch_id"), "stage": event.get("stage")}


@app.task(name="tasks.benchmark_transform")
def benchmark_transform(records: list[dict]) -> dict:
    """Task khusus benchmark untuk mengukur overhead dan paralelisme queue."""
    transformed = transform_records(records)
    return {"processed": len(transformed), "checksum": sum(len(x["clean_text"]) for x in transformed)}
