import os

from celery import Celery

BROKER_URL = os.getenv(
    "CELERY_BROKER_URL",
    "redis://127.0.0.1:6379/0",
)

celery_app = Celery(
    "ranked_simulation",
    broker=BROKER_URL,
    include=["app.celery_tasks"],
)

