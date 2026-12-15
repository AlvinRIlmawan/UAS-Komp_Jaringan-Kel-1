"""Inisialisasi Celery dan definisi kanal RabbitMQ Topic Exchange."""
from celery import Celery
from celery.schedules import crontab
from kombu import Exchange, Queue

from config import (
    BMKG_INTERVAL_MINUTES,
    GDELT_INTERVAL_MINUTES,
    RABBITMQ_URL,
)

# Seluruh antrean diikat ke satu Topic Exchange.
etl_exchange = Exchange("etl.topic", type="topic", durable=True)
fanout_exchange = Exchange("etl.fanout", type="fanout", durable=True)

app = Celery("disaster_aggregator", broker=RABBITMQ_URL, include=["tasks"])

app.conf.update(
    broker_url=RABBITMQ_URL,
    result_backend="rpc://",
    task_serializer="json",
    result_serializer="json",
    accept_content=["json"],
    timezone="Asia/Jakarta",
    enable_utc=True,
    task_default_queue="extract",
    task_default_exchange="etl.topic",
    task_default_exchange_type="topic",
    task_default_routing_key="extract.manual",
    task_queues=(
        # Binding memakai pola topic: extract.#, transform.#, dan load.#.
        Queue("extract", exchange=etl_exchange, routing_key="extract.#", durable=True),
        Queue("transform", exchange=etl_exchange, routing_key="transform.#", durable=True),
        Queue("load", exchange=etl_exchange, routing_key="load.#", durable=True),
        Queue("benchmark", exchange=etl_exchange, routing_key="benchmark.#", durable=True),
        # Wildcard observers: # cocok dengan beberapa segmen; * tepat satu segmen.
        Queue("topic_all_events", exchange=etl_exchange, routing_key="pipeline.#", durable=True),
        Queue("topic_completed_events", exchange=etl_exchange, routing_key="pipeline.*.completed", durable=True),
        # Tiga queue berikut terikat ke Fanout Exchange; setiap pesan disalin ke semuanya.
        Queue("fanout_audit", exchange=fanout_exchange, routing_key="", durable=True),
        Queue("fanout_dashboard", exchange=fanout_exchange, routing_key="", durable=True),
        Queue("fanout_alerts", exchange=fanout_exchange, routing_key="", durable=True),
    ),
    # Seluruh producer mengisi queue dan routing_key secara eksplisit pada apply_async/send_task.
    task_create_missing_queues=False,
    task_track_started=True,
    task_send_sent_event=True,
    worker_send_task_events=True,
    task_acks_late=True,
    task_reject_on_worker_lost=True,
    worker_prefetch_multiplier=1,
    broker_connection_retry_on_startup=True,
    result_expires=3600,
    beat_schedule={
        "extract-bmkg-periodically": {
            "task": "tasks.extract_provider",
            "schedule": crontab(minute=f"*/{max(1, BMKG_INTERVAL_MINUTES)}"),
            "args": ("bmkg",),
            "options": {"queue": "extract", "routing_key": "extract.bmkg"},
        },
        "extract-usgs-every-six-hours": {
            "task": "tasks.extract_provider",
            "schedule": crontab(minute=0, hour="*/6"),
            "args": ("usgs",),
            "options": {"queue": "extract", "routing_key": "extract.usgs"},
        },
        "extract-gdelt-periodically": {
            "task": "tasks.extract_provider",
            "schedule": crontab(minute=f"*/{max(1, GDELT_INTERVAL_MINUTES)}"),
            "args": ("gdelt",),
            "options": {"queue": "extract", "routing_key": "extract.gdelt"},
        },
    },
)


if __name__ == "__main__":
    print("Celery app siap.")
    print("Broker:", RABBITMQ_URL)
    print("Exchange: etl.topic (topic)")
    print("Queues: extract, transform, load, benchmark, topic observers, fanout subscribers")
