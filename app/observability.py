
import json
import logging
from datetime import datetime, timezone
from typing import Any


def log_event(
    logger: logging.Logger,
    event: str,
    component: str,
    **fields: Any,
) -> None:
    record = {
        "timestamp": datetime.now(
            timezone.utc
        ).isoformat(),
        "event": event,
        "component": component,
        **fields,
    }

    logger.info(
        json.dumps(
            record,
            default=str,
            ensure_ascii=False,
        )
    )
