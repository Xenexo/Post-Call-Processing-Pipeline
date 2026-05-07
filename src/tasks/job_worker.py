import asyncio
import logging
import socket
from datetime import datetime, timedelta, timezone
from typing import Any, Dict

from src.tasks.celery_app import celery_app
from src.services.post_call_processor import PostCallProcessor, PostCallContext
from src.services.recording_poller import poll_and_upload_recording
from src.services.signal_jobs import trigger_signal_jobs, update_lead_stage
from src.services.token_budget import token_budget
from src.services.job_scheduler import job_scheduler, JobStatus, JobPriority
from src.services.audit_logger import log_event, log_error
from src.config import settings

logger = logging.getLogger(__name__)
_WORKER_ID = socket.gethostname()


@celery_app.task(
    name="run_llm_analysis_job",
    bind=True,
    acks_late=True,
    reject_on_worker_lost=True,
)
def run_llm_analysis_job(self, job_id: str, payload: Dict[str, Any]):
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    try:
        loop.run_until_complete(_run_llm_analysis(job_id, payload))
    finally:
        loop.close()


@celery_app.task(
    name="run_recording_poll_job",
    bind=True,
    acks_late=True,
    reject_on_worker_lost=True,
)
def run_recording_poll_job(self, job_id: str, payload: Dict[str, Any]):
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    try:
        loop.run_until_complete(_run_recording_poll(job_id, payload))
    finally:
        loop.close()


@celery_app.task(name="run_short_call_job", bind=True, acks_late=True)
def run_short_call_job(self, job_id: str, payload: Dict[str, Any]):
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    try:
        loop.run_until_complete(_run_short_call(job_id, payload))
    finally:
        loop.close()


@celery_app.task(name="reconcile_orphaned_jobs")
def reconcile_orphaned_jobs():
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    try:
        loop.run_until_complete(_reconcile())
    finally:
        loop.close()


async def _run_llm_analysis(job_id: str, payload: Dict[str, Any]) -> None:
    interaction_id = payload["interaction_id"]
    customer_id = payload["customer_id"]
    campaign_id = payload["campaign_id"]

    claimed = await job_scheduler.claim_job(job_id, _WORKER_ID)
    if not claimed:
        return

    estimated_tokens = settings.LLM_AVG_TOKENS_PER_CALL
    customer_tpm_limit = payload.get("customer_tpm_limit", 0)

    budget_result = await token_budget.reserve(
        customer_id=customer_id,
        estimated_tokens=estimated_tokens,
        customer_tpm_limit=customer_tpm_limit,
    )

    if not budget_result.approved:
        await job_scheduler.defer_rate_limited_job(job_id, retry_after_seconds=30)
        log_event(
            "job_deferred_budget",
            interaction_id=interaction_id,
            customer_id=customer_id,
            campaign_id=campaign_id,
            job_id=job_id,
            reason=budget_result.decision.value,
            global_tpm_used=budget_result.global_tpm_used,
            global_tpm_limit=budget_result.global_tpm_limit,
        )
        return

    log_event(
        "llm_analysis_started",
        interaction_id=interaction_id,
        customer_id=customer_id,
        campaign_id=campaign_id,
        job_id=job_id,
        estimated_tokens=estimated_tokens,
    )

    ctx = PostCallContext(
        interaction_id=interaction_id,
        session_id=payload["session_id"],
        lead_id=payload["lead_id"],
        campaign_id=campaign_id,
        customer_id=customer_id,
        agent_id=payload["agent_id"],
        call_sid=payload.get("call_sid", ""),
        transcript_text=payload.get("transcript_text", ""),
        conversation_data=payload.get("conversation_data", {}),
        additional_data=payload.get("additional_data", {}),
        ended_at=datetime.fromisoformat(payload["ended_at"]),
        exotel_account_id=payload.get("exotel_account_id"),
    )

    processor = PostCallProcessor()
    actual_tokens = estimated_tokens

    try:
        result = await processor.process_post_call(ctx, single_prompt=True)
        actual_tokens = result.tokens_used

        log_event(
            "llm_analysis_complete",
            interaction_id=interaction_id,
            customer_id=customer_id,
            campaign_id=campaign_id,
            job_id=job_id,
            call_stage=result.call_stage,
            tokens_used=actual_tokens,
            latency_ms=result.latency_ms,
        )

        await trigger_signal_jobs(
            interaction_id=ctx.interaction_id,
            session_id=ctx.session_id,
            campaign_id=ctx.campaign_id,
            analysis_result=result.raw_response,
        )

        await update_lead_stage(
            lead_id=ctx.lead_id,
            interaction_id=ctx.interaction_id,
            call_stage=result.call_stage,
        )

        await job_scheduler.complete_job(job_id)

    except Exception as e:
        log_error(
            "llm_analysis_failed",
            interaction_id=interaction_id,
            error=str(e),
            customer_id=customer_id,
            campaign_id=campaign_id,
            job_id=job_id,
        )
        status = await job_scheduler.fail_job(job_id, str(e))
        if status == JobStatus.DEAD_LETTER:
            log_error(
                "interaction_permanently_failed",
                interaction_id=interaction_id,
                error=str(e),
                customer_id=customer_id,
                campaign_id=campaign_id,
                job_id=job_id,
            )
        raise

    finally:
        await token_budget.adjust(customer_id, estimated_tokens, actual_tokens)
        await token_budget.increment_rpm()


async def _run_recording_poll(job_id: str, payload: Dict[str, Any]) -> None:
    interaction_id = payload["interaction_id"]
    customer_id = payload.get("customer_id", "")
    campaign_id = payload.get("campaign_id", "")

    claimed = await job_scheduler.claim_job(job_id, _WORKER_ID)
    if not claimed:
        return

    try:
        s3_key = await poll_and_upload_recording(
            interaction_id=interaction_id,
            call_sid=payload.get("call_sid", ""),
            exotel_account_id=payload.get("exotel_account_id", ""),
            customer_id=customer_id,
            campaign_id=campaign_id,
        )

        if s3_key:
            await job_scheduler.complete_job(job_id)
        else:
            status = await job_scheduler.fail_job(job_id, "recording not available")
            if status == JobStatus.DEAD_LETTER:
                log_error(
                    "recording_dead_letter",
                    interaction_id=interaction_id,
                    error="recording permanently unavailable",
                    customer_id=customer_id,
                    campaign_id=campaign_id,
                    job_id=job_id,
                )

    except Exception as e:
        log_error(
            "recording_job_error",
            interaction_id=interaction_id,
            error=str(e),
            customer_id=customer_id,
            campaign_id=campaign_id,
            job_id=job_id,
        )
        await job_scheduler.fail_job(job_id, str(e))
        raise


async def _run_short_call(job_id: str, payload: Dict[str, Any]) -> None:
    interaction_id = payload["interaction_id"]
    customer_id = payload.get("customer_id", "")
    campaign_id = payload.get("campaign_id", "")

    claimed = await job_scheduler.claim_job(job_id, _WORKER_ID)
    if not claimed:
        return

    try:
        await update_lead_stage(
            lead_id=payload["lead_id"],
            interaction_id=interaction_id,
            call_stage="short_call",
        )

        await trigger_signal_jobs(
            interaction_id=interaction_id,
            session_id=payload["session_id"],
            campaign_id=campaign_id,
            analysis_result={"call_stage": "short_call"},
        )

        log_event(
            "short_call_processed",
            interaction_id=interaction_id,
            customer_id=customer_id,
            campaign_id=campaign_id,
            job_id=job_id,
        )

        await job_scheduler.complete_job(job_id)

    except Exception as e:
        log_error(
            "short_call_job_failed",
            interaction_id=interaction_id,
            error=str(e),
            customer_id=customer_id,
            campaign_id=campaign_id,
            job_id=job_id,
        )
        await job_scheduler.fail_job(job_id, str(e))
        raise


async def _reconcile() -> None:
    now = datetime.now(timezone.utc)
    timeout = timedelta(seconds=settings.JOB_ORPHAN_TIMEOUT_SECONDS)

    for job in list(job_scheduler._jobs.values()):
        if job.status != JobStatus.IN_PROGRESS:
            continue
        if not job.locked_at:
            continue
        if now - job.locked_at <= timeout:
            continue

        job.status = JobStatus.PENDING
        job.locked_at = None

        log_event(
            "job_orphan_recovered",
            interaction_id=job.interaction_id,
            customer_id=job.customer_id,
            campaign_id=job.campaign_id,
            job_id=job.id,
            job_type=job.job_type.value,
            attempt_count=job.attempt_count,
        )
