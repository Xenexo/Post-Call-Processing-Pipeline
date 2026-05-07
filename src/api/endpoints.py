import logging
from datetime import datetime
from typing import Any, Dict, Optional
from uuid import UUID

from fastapi import APIRouter, HTTPException
from pydantic import BaseModel

from src.services.triage import triage_transcript, lane_to_queue, ProcessingLane
from src.services.job_scheduler import job_scheduler, JobType, JobPriority
from src.services.audit_logger import log_event, log_error
from src.tasks.job_worker import run_llm_analysis_job, run_recording_poll_job, run_short_call_job
from src.config import settings

logger = logging.getLogger(__name__)
router = APIRouter()

_LANE_TO_PRIORITY = {
    ProcessingLane.URGENT: JobPriority.URGENT,
    ProcessingLane.NORMAL: JobPriority.NORMAL,
    ProcessingLane.DEFERRED: JobPriority.DEFERRED,
}


class InteractionEndRequest(BaseModel):
    call_sid: Optional[str] = None
    duration_seconds: Optional[int] = None
    call_status: Optional[str] = None
    additional_data: Optional[Dict[str, Any]] = None


class InteractionEndResponse(BaseModel):
    status: str
    interaction_id: str
    message: str
    processing_lane: str


@router.post(
    "/session/{session_id}/interaction/{interaction_id}/end",
    response_model=InteractionEndResponse,
)
async def end_interaction(
    session_id: UUID,
    interaction_id: UUID,
    request: InteractionEndRequest,
):
    iid = str(interaction_id)
    sid = str(session_id)

    try:
        interaction = await _load_interaction(interaction_id)

        if not interaction:
            raise HTTPException(status_code=404, detail="Interaction not found")

        await _update_interaction_status(
            interaction_id=iid,
            status="ENDED",
            ended_at=datetime.utcnow(),
            duration=request.duration_seconds,
            call_sid=request.call_sid,
        )

        transcript = interaction.get("conversation_data", {}).get("transcript", [])
        triage_result = triage_transcript(transcript)
        customer_id = interaction["customer_id"]
        campaign_id = interaction["campaign_id"]

        log_event(
            "interaction_ended",
            interaction_id=iid,
            customer_id=customer_id,
            campaign_id=campaign_id,
            triage_lane=triage_result.lane.value,
            triage_reason=triage_result.reason,
            turn_count=triage_result.turn_count,
        )

        transcript_text = "\n".join(
            f"{t.get('role', 'unknown')}: {t.get('content', '')}"
            for t in transcript
        )

        base_payload = {
            "interaction_id": iid,
            "session_id": sid,
            "lead_id": interaction["lead_id"],
            "campaign_id": campaign_id,
            "customer_id": customer_id,
            "agent_id": interaction["agent_id"],
            "call_sid": request.call_sid,
            "transcript_text": transcript_text,
            "conversation_data": interaction.get("conversation_data", {}),
            "additional_data": request.additional_data or {},
            "ended_at": datetime.utcnow().isoformat(),
            "exotel_account_id": interaction.get("exotel_account_id"),
            "customer_tpm_limit": interaction.get("customer_tpm_limit", 0),
        }

        if triage_result.lane == ProcessingLane.SKIP:
            job = await job_scheduler.create_job(
                interaction_id=iid,
                customer_id=customer_id,
                campaign_id=campaign_id,
                job_type=JobType.SHORT_CALL,
                priority=JobPriority.URGENT,
                payload=base_payload,
            )
            run_short_call_job.apply_async(
                args=[job.id, base_payload],
                queue=settings.POSTCALL_QUEUE_URGENT,
            )
            log_event(
                "short_call_enqueued",
                interaction_id=iid,
                customer_id=customer_id,
                campaign_id=campaign_id,
                job_id=job.id,
            )
        else:
            priority = _LANE_TO_PRIORITY.get(triage_result.lane, JobPriority.NORMAL)
            queue = lane_to_queue(triage_result.lane)

            analysis_job = await job_scheduler.create_job(
                interaction_id=iid,
                customer_id=customer_id,
                campaign_id=campaign_id,
                job_type=JobType.LLM_ANALYSIS,
                priority=priority,
                payload=base_payload,
            )

            recording_job = await job_scheduler.create_job(
                interaction_id=iid,
                customer_id=customer_id,
                campaign_id=campaign_id,
                job_type=JobType.RECORDING_POLL,
                priority=JobPriority.NORMAL,
                payload={
                    "interaction_id": iid,
                    "customer_id": customer_id,
                    "campaign_id": campaign_id,
                    "call_sid": request.call_sid,
                    "exotel_account_id": interaction.get("exotel_account_id"),
                },
            )

            run_llm_analysis_job.apply_async(
                args=[analysis_job.id, base_payload],
                queue=queue,
            )
            run_recording_poll_job.apply_async(
                args=[recording_job.id, recording_job.payload],
                queue=settings.POSTCALL_QUEUE_RECORDING,
            )

            log_event(
                "jobs_enqueued",
                interaction_id=iid,
                customer_id=customer_id,
                campaign_id=campaign_id,
                analysis_job_id=analysis_job.id,
                recording_job_id=recording_job.id,
                queue=queue,
                priority=priority.value,
            )

        return InteractionEndResponse(
            status="ok",
            interaction_id=iid,
            message="Interaction ended, processing enqueued",
            processing_lane=triage_result.lane.value,
        )

    except HTTPException:
        raise
    except Exception as e:
        log_error(
            "end_interaction_failed",
            interaction_id=iid,
            error=str(e),
        )
        raise HTTPException(status_code=500, detail="Internal server error")


async def _load_interaction(interaction_id: UUID) -> Optional[Dict[str, Any]]:
    return {
        "id": str(interaction_id),
        "lead_id": "mock-lead-id",
        "campaign_id": "mock-campaign-id",
        "customer_id": "mock-customer-id",
        "agent_id": "mock-agent-id",
        "exotel_account_id": "mock-exotel-account",
        "customer_tpm_limit": 0,
        "conversation_data": {
            "transcript": [
                {"role": "agent", "content": "Hello, am I speaking with Mr. Sharma?"},
                {"role": "customer", "content": "Yes, speaking."},
                {"role": "agent", "content": "I'm calling from XYZ about your recent inquiry."},
                {"role": "customer", "content": "Oh yes, I was looking at the product."},
                {"role": "agent", "content": "Would you like to schedule a demo?"},
                {"role": "customer", "content": "Sure, let's do tomorrow at 3 PM. Confirmed."},
                {"role": "agent", "content": "Perfect, I've booked a demo for tomorrow at 3 PM."},
                {"role": "customer", "content": "Thank you, bye."},
            ]
        },
    }


async def _update_interaction_status(
    interaction_id: str,
    status: str,
    ended_at: datetime,
    duration: Optional[int],
    call_sid: Optional[str],
) -> None:
    logger.info(
        "interaction_status_updated",
        extra={
            "interaction_id": interaction_id,
            "status": status,
            "ended_at": ended_at.isoformat(),
        },
    )
