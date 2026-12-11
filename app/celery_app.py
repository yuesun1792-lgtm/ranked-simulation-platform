
from celery import Celery

celery_app = Celery(
    "ranked_simulation",
    broker="redis://127.0.0.1:6379/0",
    include=["app.celery_tasks"],
)
