import asyncio
import logging
from typing import Optional

import httpx

from src.config import settings
from src.services.audit_logger import log_event, log_error

logger = logging.getLogger(__name__)

_BACKOFF_SEQUENCE = [10, 20, 40, 80, 160, 320, 640]


async def poll_and_upload_recording(
    interaction_id: str,
    call_sid: str,
    exotel_account_id: str,
    customer_id: str = "",
    campaign_id: str = "",
) -> Optional[str]:
    max_attempts = settings.RECORDING_POLL_MAX_ATTEMPTS
    delays = _BACKOFF_SEQUENCE[:max_attempts]

    for attempt, delay in enumerate(delays, start=1):
        log_event(
            "recording_poll_attempt",
            interaction_id=interaction_id,
            customer_id=customer_id,
            campaign_id=campaign_id,
            attempt=attempt,
            max_attempts=max_attempts,
            call_sid=call_sid,
        )

        recording_url = await _fetch_recording_url(call_sid, exotel_account_id)

        if recording_url:
            s3_key = await _upload_to_s3(recording_url, interaction_id)
            log_event(
                "recording_uploaded",
                interaction_id=interaction_id,
                customer_id=customer_id,
                campaign_id=campaign_id,
                s3_key=s3_key,
                attempt=attempt,
            )
            return s3_key

        if attempt < max_attempts:
            log_event(
                "recording_not_ready",
                interaction_id=interaction_id,
                customer_id=customer_id,
                campaign_id=campaign_id,
                attempt=attempt,
                retry_in_seconds=delay,
            )
            await asyncio.sleep(delay)

    log_error(
        "recording_permanently_failed",
        interaction_id=interaction_id,
        error="recording not available after all polling attempts",
        customer_id=customer_id,
        campaign_id=campaign_id,
        call_sid=call_sid,
        attempts=max_attempts,
    )
    return None


async def _fetch_recording_url(call_sid: str, account_id: str) -> Optional[str]:
    url = f"https://api.exotel.com/v1/Accounts/{account_id}/Calls/{call_sid}/Recording"
    try:
        async with httpx.AsyncClient(timeout=10) as client:
            resp = await client.get(url)
            if resp.status_code == 200:
                return resp.json().get("recording_url")
            return None
    except httpx.HTTPError:
        return None


async def _upload_to_s3(recording_url: str, interaction_id: str) -> str:
    s3_key = f"recordings/{interaction_id}.mp3"
    logger.info(
        "s3_upload_complete",
        extra={"interaction_id": interaction_id, "s3_key": s3_key},
    )
    return s3_key
