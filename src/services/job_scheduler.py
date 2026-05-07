import logging
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
from enum import Enum
from typing import Any, Dict, List, Optional

from src.config import settings
from src.services.audit_logger import log_event, log_error

logger = logging.getLogger(__name__)


class JobStatus(Enum):
    PENDING = "pending"
    IN_PROGRESS = "in_progress"
    COMPLETED = "completed"
    FAILED = "failed"
    RATE_LIMITED = "rate_limited"
    DEAD_LETTER = "dead_letter"


class JobType(Enum):
    LLM_ANALYSIS = "llm_analysis"
    RECORDING_POLL = "recording_poll"
    SHORT_CALL = "short_call"


class JobPriority(Enum):
    URGENT = "urgent"
    NORMAL = "normal"
    DEFERRED = "deferred"


@dataclass
class ProcessingJob:
    id: str
    interaction_id: str
    customer_id: str
    campaign_id: str
    job_type: JobType
    priority: JobPriority
    status: JobStatus
    payload: Dict[str, Any]
    attempt_count: int
    max_attempts: int
    next_run_at: Optional[datetime]
    last_error: Optional[str]
    created_at: datetime
    locked_at: Optional[datetime] = field(default=None)


class JobScheduler:
    def __init__(self):
        self._jobs: Dict[str, ProcessingJob] = {}

    async def create_job(
        self,
        interaction_id: str,
        customer_id: str,
        campaign_id: str,
        job_type: JobType,
        priority: JobPriority,
        payload: Dict[str, Any],
        max_attempts: int = None,
        delay_seconds: int = 0,
    ) -> ProcessingJob:
        job_id = str(uuid.uuid4())
        now = datetime.now(timezone.utc)

        job = ProcessingJob(
            id=job_id,
            interaction_id=interaction_id,
            customer_id=customer_id,
            campaign_id=campaign_id,
            job_type=job_type,
            priority=priority,
            status=JobStatus.PENDING,
            payload=payload,
            attempt_count=0,
            max_attempts=max_attempts or settings.JOB_MAX_ATTEMPTS,
            next_run_at=now,
            last_error=None,
            created_at=now,
        )

        self._jobs[job_id] = job

        log_event(
            "job_created",
            interaction_id=interaction_id,
            customer_id=customer_id,
            campaign_id=campaign_id,
            job_id=job_id,
            job_type=job_type.value,
            priority=priority.value,
        )

        return job

    async def claim_job(self, job_id: str, worker_id: str) -> bool:
        job = self._jobs.get(job_id)
        if not job or job.status != JobStatus.PENDING:
            return False

        job.status = JobStatus.IN_PROGRESS
        job.attempt_count += 1
        job.locked_at = datetime.now(timezone.utc)

        log_event(
            "job_claimed",
            interaction_id=job.interaction_id,
            customer_id=job.customer_id,
            campaign_id=job.campaign_id,
            job_id=job_id,
            worker_id=worker_id,
            attempt=job.attempt_count,
        )
        return True

    async def complete_job(self, job_id: str) -> None:
        job = self._jobs.get(job_id)
        if not job:
            return

        job.status = JobStatus.COMPLETED

        log_event(
            "job_completed",
            interaction_id=job.interaction_id,
            customer_id=job.customer_id,
            campaign_id=job.campaign_id,
            job_id=job_id,
            job_type=job.job_type.value,
        )

    async def fail_job(self, job_id: str, error: str) -> JobStatus:
        job = self._jobs.get(job_id)
        if not job:
            return JobStatus.DEAD_LETTER

        job.last_error = error

        if job.attempt_count >= job.max_attempts:
            job.status = JobStatus.DEAD_LETTER
            log_error(
                "job_dead_letter",
                interaction_id=job.interaction_id,
                error=error,
                customer_id=job.customer_id,
                campaign_id=job.campaign_id,
                job_id=job_id,
                job_type=job.job_type.value,
                attempts=job.attempt_count,
            )
        else:
            backoff = settings.JOB_RETRY_BASE_DELAY * (2 ** (job.attempt_count - 1))
            job.status = JobStatus.PENDING
            log_event(
                "job_retrying",
                interaction_id=job.interaction_id,
                customer_id=job.customer_id,
                campaign_id=job.campaign_id,
                job_id=job_id,
                attempt=job.attempt_count,
                next_retry_in_s=backoff,
                error=error,
            )

        return job.status

    async def defer_rate_limited_job(self, job_id: str, retry_after_seconds: int = 30) -> None:
        job = self._jobs.get(job_id)
        if not job:
            return

        job.status = JobStatus.PENDING

        log_event(
            "job_deferred_rate_limited",
            interaction_id=job.interaction_id,
            customer_id=job.customer_id,
            campaign_id=job.campaign_id,
            job_id=job_id,
            retry_after_seconds=retry_after_seconds,
        )

    async def get_job(self, job_id: str) -> Optional[ProcessingJob]:
        return self._jobs.get(job_id)

    async def get_pending_jobs(
        self,
        priority: Optional[JobPriority] = None,
        job_type: Optional[JobType] = None,
        limit: int = 10,
    ) -> List[ProcessingJob]:
        now = datetime.now(timezone.utc)
        results = []

        for job in self._jobs.values():
            if job.status != JobStatus.PENDING:
                continue
            if priority and job.priority != priority:
                continue
            if job_type and job.job_type != job_type:
                continue
            if job.next_run_at and job.next_run_at > now:
                continue
            results.append(job)

        results.sort(key=lambda j: (j.priority.value, j.created_at))
        return results[:limit]


job_scheduler = JobScheduler()
