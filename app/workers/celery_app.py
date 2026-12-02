from celery import Celery
from celery.signals import setup_logging as celery_setup_logging

from app.config import settings
from app.core.logging import setup_logging

celery_app = Celery("imperion", broker=settings.REDIS_URL, include=["app.workers.tasks"])
celery_app.conf.update(
    # Safe serialization: JSON only, never pickle.
    task_serializer="json",
    accept_content=["json"],
    result_serializer="json",
    task_ignore_result=True,
    # At-least-once: ack after the task finishes; requeue if the worker process dies mid-task.
    task_acks_late=True,
    task_reject_on_worker_lost=True,
    worker_prefetch_multiplier=1,
    # Explicit limits: soft raises inside the task, hard kills the process.
    task_soft_time_limit=60,
    task_time_limit=90,
    # Unacked messages reappear after this; must exceed the longest task + countdown.
    broker_transport_options={"visibility_timeout": 300},
    broker_connection_retry_on_startup=True,
    worker_hijack_root_logger=False,
    beat_schedule={
        "reconcile-outbox": {
            "task": "outbox.reconcile",
            "schedule": settings.RECONCILE_INTERVAL_SECONDS,
        }
    },
)


@celery_setup_logging.connect
def _json_logging(**_: object) -> None:
    setup_logging(settings.LOG_LEVEL)
