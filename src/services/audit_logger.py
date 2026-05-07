import logging
import time
from typing import Any, Dict, Optional

logger = logging.getLogger(__name__)


def log_event(
    event_type: str,
    interaction_id: str,
    customer_id: str = "",
    campaign_id: str = "",
    job_id: str = "",
    **extra: Any,
) -> None:
    logger.info(
        event_type,
        extra={
            "event_type": event_type,
            "interaction_id": interaction_id,
            "customer_id": customer_id,
            "campaign_id": campaign_id,
            "job_id": job_id,
            "ts": time.time(),
            **extra,
        },
    )


def log_error(
    event_type: str,
    interaction_id: str,
    error: str,
    customer_id: str = "",
    campaign_id: str = "",
    job_id: str = "",
    **extra: Any,
) -> None:
    logger.error(
        event_type,
        extra={
            "event_type": event_type,
            "interaction_id": interaction_id,
            "customer_id": customer_id,
            "campaign_id": campaign_id,
            "job_id": job_id,
            "error": error,
            "ts": time.time(),
            **extra,
        },
    )
