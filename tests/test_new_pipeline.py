"""
Tests for the redesigned post-call processing pipeline.
Each test references the acceptance criterion it validates (AC1–AC8).
"""

import asyncio
import pytest
from datetime import datetime
from unittest.mock import AsyncMock, patch, MagicMock

from src.services.token_budget import TokenBudgetManager, BudgetDecision
from src.services.triage import triage_transcript, ProcessingLane
from src.services.job_scheduler import JobScheduler, JobType, JobPriority, JobStatus
from src.services.recording_poller import poll_and_upload_recording
from src.services.post_call_processor import PostCallProcessor, PostCallContext


# ── Helpers ───────────────────────────────────────────────────────────────────

def _make_redis_mock(global_tpm: int = 0, customer_tpm: int = 0):
    redis = AsyncMock()

    async def _eval(script, num_keys, *args):
        g_limit = int(args[2])
        c_limit = int(args[3])
        tokens = int(args[4])
        g_used = global_tpm
        c_used = customer_tpm

        if g_used + tokens > g_limit:
            return [-1, g_used, c_used]
        if c_limit > 0 and c_used + tokens > c_limit:
            return [-2, g_used, c_used]
        new_g = g_used + tokens
        new_c = c_used + tokens
        return [1, new_g, new_c]

    redis.eval = AsyncMock(side_effect=_eval)
    redis.get = AsyncMock(return_value=str(global_tpm))
    redis.incr = AsyncMock(return_value=global_tpm + 1)
    redis.expire = AsyncMock()
    return redis


def _make_context(transcript_key="rebook_confirmed") -> PostCallContext:
    transcripts = {
        "rebook_confirmed": [
            {"role": "agent", "content": "Hello, is this Mr. Sharma?"},
            {"role": "customer", "content": "Yes."},
            {"role": "agent", "content": "Can we reschedule your appointment?"},
            {"role": "customer", "content": "Yes, tomorrow 3 PM. Confirmed."},
            {"role": "agent", "content": "Great, booked for tomorrow."},
            {"role": "customer", "content": "Thanks, bye."},
        ],
        "not_interested": [
            {"role": "agent", "content": "Hello."},
            {"role": "customer", "content": "Not interested, don't call again."},
            {"role": "agent", "content": "Sorry, goodbye."},
            {"role": "customer", "content": "Bye."},
        ],
        "short": [
            {"role": "agent", "content": "Hello—"},
            {"role": "customer", "content": "Wrong number."},
        ],
    }
    t = transcripts[transcript_key]
    return PostCallContext(
        interaction_id=f"test-{transcript_key}",
        session_id="test-session",
        lead_id="test-lead",
        campaign_id="test-campaign",
        customer_id="test-customer",
        agent_id="test-agent",
        call_sid="test-call",
        transcript_text="\n".join(f"{x['role']}: {x['content']}" for x in t),
        conversation_data={"transcript": t},
        additional_data={},
        ended_at=datetime.utcnow(),
    )


# ── AC1: No 429s surfaced — rate limit enforced before LLM call ───────────────

@pytest.mark.asyncio
async def test_ac1_global_rate_limit_blocks_llm_call():
    """AC1: When global TPM is at limit, budget.reserve() denies and no LLM call is made."""
    redis = _make_redis_mock(global_tpm=90000)

    with patch("src.services.token_budget.redis_client", redis):
        budget = TokenBudgetManager(global_tpm_limit=90000)
        result = await budget.reserve("customer-a", estimated_tokens=1500, customer_tpm_limit=0)

    assert not result.approved
    assert result.decision == BudgetDecision.GLOBAL_LIMIT_HIT


@pytest.mark.asyncio
async def test_ac1_burst_of_calls_never_exceeds_global_limit():
    """AC1: Simulate 1000 simultaneous reserve calls; only floor(90000/1500)=60 approved."""
    approved = 0
    denied = 0
    tpm_used = 0
    limit = 90000
    tokens_per_call = 1500

    for _ in range(1000):
        redis = _make_redis_mock(global_tpm=tpm_used)
        with patch("src.services.token_budget.redis_client", redis):
            budget = TokenBudgetManager(global_tpm_limit=limit)
            result = await budget.reserve("customer-a", estimated_tokens=tokens_per_call)
        if result.approved:
            approved += 1
            tpm_used += tokens_per_call
        else:
            denied += 1

    assert approved == 60
    assert denied == 940
    assert tpm_used <= limit


# ── AC2: Per-customer budget — Customer A exhaustion doesn't affect Customer B ─

@pytest.mark.asyncio
async def test_ac2_customer_a_exhaustion_does_not_block_customer_b():
    """AC2: Customer A exhausts their 20-token budget; Customer B still gets approved."""
    customer_a_limit = 20
    tokens = 25
    global_limit = 1000

    redis_a = _make_redis_mock(global_tpm=0, customer_tpm=customer_a_limit)
    with patch("src.services.token_budget.redis_client", redis_a):
        budget = TokenBudgetManager(global_tpm_limit=global_limit)
        result_a = await budget.reserve("customer-a", tokens, customer_tpm_limit=customer_a_limit)

    redis_b = _make_redis_mock(global_tpm=0, customer_tpm=0)
    with patch("src.services.token_budget.redis_client", redis_b):
        budget = TokenBudgetManager(global_tpm_limit=global_limit)
        result_b = await budget.reserve("customer-b", tokens, customer_tpm_limit=0)

    assert not result_a.approved
    assert result_a.decision == BudgetDecision.CUSTOMER_LIMIT_HIT
    assert result_b.approved


@pytest.mark.asyncio
async def test_ac2_customer_with_allocation_gets_guaranteed_floor():
    """AC2: Customer with 20k allocation is approved even when global is 80% full."""
    global_used = 72000
    global_limit = 90000
    customer_limit = 20000
    customer_used = 0
    tokens = 1500

    redis = _make_redis_mock(global_tpm=global_used, customer_tpm=customer_used)
    with patch("src.services.token_budget.redis_client", redis):
        budget = TokenBudgetManager(global_tpm_limit=global_limit)
        result = await budget.reserve("customer-a", tokens, customer_tpm_limit=customer_limit)

    assert result.approved


# ── AC3: No permanent task loss on Redis/Celery restart ───────────────────────

@pytest.mark.asyncio
async def test_ac3_failed_job_retries_up_to_max_attempts():
    """AC3: Job fails and retries; after max_attempts it becomes dead_letter, never silently dropped."""
    scheduler = JobScheduler()
    job = await scheduler.create_job(
        interaction_id="test-001",
        customer_id="c-001",
        campaign_id="camp-001",
        job_type=JobType.LLM_ANALYSIS,
        priority=JobPriority.NORMAL,
        payload={},
        max_attempts=3,
    )

    for _ in range(3):
        await scheduler.claim_job(job.id, "worker-1")
        status = await scheduler.fail_job(job.id, "transient error")

    assert status == JobStatus.DEAD_LETTER
    final_job = await scheduler.get_job(job.id)
    assert final_job.status == JobStatus.DEAD_LETTER
    assert final_job.last_error == "transient error"


@pytest.mark.asyncio
async def test_ac3_job_state_persists_in_scheduler():
    """AC3: Job created in scheduler is retrievable by ID — durable state not in Celery."""
    scheduler = JobScheduler()
    job = await scheduler.create_job(
        interaction_id="iid-999",
        customer_id="c-999",
        campaign_id="camp-999",
        job_type=JobType.LLM_ANALYSIS,
        priority=JobPriority.URGENT,
        payload={"interaction_id": "iid-999"},
    )

    retrieved = await scheduler.get_job(job.id)
    assert retrieved is not None
    assert retrieved.interaction_id == "iid-999"
    assert retrieved.status == JobStatus.PENDING


# ── AC4: Recording poller retries with backoff; never silently skips ──────────

@pytest.mark.asyncio
async def test_ac4_recording_retries_and_eventually_succeeds():
    """AC4: Recording not ready on first two attempts; succeeds on third."""
    call_count = 0

    async def flaky_fetch(call_sid, account_id):
        nonlocal call_count
        call_count += 1
        if call_count < 3:
            return None
        return "https://exotel.com/recording.mp3"

    with patch("src.services.recording_poller._fetch_recording_url", side_effect=flaky_fetch), \
         patch("src.services.recording_poller._upload_to_s3", new_callable=AsyncMock, return_value="recordings/test.mp3"), \
         patch("asyncio.sleep", new_callable=AsyncMock):
        result = await poll_and_upload_recording(
            interaction_id="test-001",
            call_sid="call-001",
            exotel_account_id="acct-001",
        )

    assert result == "recordings/test.mp3"
    assert call_count == 3


@pytest.mark.asyncio
async def test_ac4_recording_exhausts_retries_and_logs_failure(caplog):
    """AC4: Recording never arrives; all attempts exhausted; failure event logged."""
    import logging

    async def always_none(call_sid, account_id):
        return None

    with patch("src.services.recording_poller._fetch_recording_url", side_effect=always_none), \
         patch("asyncio.sleep", new_callable=AsyncMock), \
         caplog.at_level(logging.ERROR):
        result = await poll_and_upload_recording(
            interaction_id="test-002",
            call_sid="call-002",
            exotel_account_id="acct-001",
        )

    assert result is None
    assert any("recording_permanently_failed" in r.message for r in caplog.records)


# ── AC5 & AC6: Audit trail and structured logs ────────────────────────────────

@pytest.mark.asyncio
async def test_ac5_ac6_job_lifecycle_emits_structured_events(caplog):
    """AC5 & AC6: Every job state transition emits a structured log with interaction_id."""
    import logging

    scheduler = JobScheduler()

    with caplog.at_level(logging.INFO):
        job = await scheduler.create_job(
            interaction_id="audit-iid",
            customer_id="audit-cid",
            campaign_id="audit-camp",
            job_type=JobType.LLM_ANALYSIS,
            priority=JobPriority.URGENT,
            payload={},
        )
        await scheduler.claim_job(job.id, "worker-1")
        await scheduler.complete_job(job.id)

    messages = [r.message for r in caplog.records]
    assert any("job_created" in m for m in messages)
    assert any("job_claimed" in m for m in messages)
    assert any("job_completed" in m for m in messages)

    for record in caplog.records:
        if hasattr(record, "interaction_id"):
            assert record.interaction_id == "audit-iid"


# ── AC7: Dialler backpressure is proportional, not binary ────────────────────

@pytest.mark.asyncio
async def test_ac7_backpressure_is_proportional():
    """AC7: Backpressure factor increases smoothly from 0 at 70% to 0.95 at 90%+."""
    limit = 90000

    # Backpressure formula: (utilization - 0.70) / (0.90 - 0.70) * 0.90
    # 70000 → 77.8% util → factor ≈ 0.35
    # 75000 → 83.3% util → factor ≈ 0.60
    # At >= 90% (81000+) → factor = 0.95 (cap)
    for tpm_used, expected_range in [
        (0, (0.0, 0.0)),
        (63000, (0.0, 0.0)),
        (70000, (0.3, 0.5)),
        (75000, (0.55, 0.75)),
        (90000, (0.94, 0.96)),
    ]:
        redis = _make_redis_mock(global_tpm=tpm_used)
        redis.get = AsyncMock(return_value=str(tpm_used))

        with patch("src.services.token_budget.redis_client", redis):
            budget = TokenBudgetManager(global_tpm_limit=limit)
            factor = await budget.get_backpressure_factor()

        lo, hi = expected_range
        assert lo <= factor <= hi, f"At {tpm_used} TPM, backpressure {factor} not in [{lo}, {hi}]"


def test_ac7_no_hard_freeze_in_config():
    import inspect
    from src.tasks import job_worker
    source = inspect.getsource(job_worker)
    assert "circuit_breaker" not in source
    assert "freeze_until" not in source
    assert "FREEZE_SECONDS" not in source


# ── AC8: Short transcripts skip LLM ──────────────────────────────────────────

def test_ac8_short_transcript_routed_to_skip_lane():
    """AC8: Transcript with < 4 turns is triaged to SKIP; no LLM call issued."""
    transcript = [
        {"role": "agent", "content": "Hello—"},
        {"role": "customer", "content": "Wrong number."},
    ]
    result = triage_transcript(transcript)
    assert result.lane == ProcessingLane.SKIP


@pytest.mark.asyncio
async def test_ac8_short_call_job_does_not_call_llm():
    """AC8: Short call job updates lead stage without calling LLM."""
    from src.tasks.job_worker import _run_short_call

    scheduler = JobScheduler()
    job = await scheduler.create_job(
        interaction_id="short-001",
        customer_id="c-001",
        campaign_id="camp-001",
        job_type=JobType.SHORT_CALL,
        priority=JobPriority.URGENT,
        payload={
            "interaction_id": "short-001",
            "session_id": "s-001",
            "lead_id": "l-001",
            "campaign_id": "camp-001",
            "customer_id": "c-001",
        },
    )

    with patch("src.tasks.job_worker.job_scheduler", scheduler), \
         patch("src.tasks.job_worker.update_lead_stage", new_callable=AsyncMock) as mock_stage, \
         patch("src.tasks.job_worker.trigger_signal_jobs", new_callable=AsyncMock) as mock_signals, \
         patch("src.tasks.job_worker.PostCallProcessor") as mock_processor_cls:

        await _run_short_call(job.id, job.payload)

        mock_processor_cls.assert_not_called()
        mock_stage.assert_called_once()
        assert mock_stage.call_args.kwargs["call_stage"] == "short_call"


# ── Triage correctness ────────────────────────────────────────────────────────

def test_triage_hot_transcript_urgent():
    transcript = [
        {"role": "agent", "content": "Can we reschedule?"},
        {"role": "customer", "content": "Yes, confirmed, book me for tomorrow."},
        {"role": "agent", "content": "Booked for tomorrow."},
        {"role": "customer", "content": "Thank you."},
    ]
    result = triage_transcript(transcript)
    assert result.lane == ProcessingLane.URGENT


def test_triage_cold_transcript_deferred():
    transcript = [
        {"role": "agent", "content": "Hello."},
        {"role": "customer", "content": "Not interested, don't call again."},
        {"role": "agent", "content": "Understood, goodbye."},
        {"role": "customer", "content": "Bye."},
    ]
    result = triage_transcript(transcript)
    assert result.lane == ProcessingLane.DEFERRED


def test_triage_ambiguous_transcript_normal():
    transcript = [
        {"role": "agent", "content": "Hello, how are you?"},
        {"role": "customer", "content": "I'm thinking about it."},
        {"role": "agent", "content": "Let me know if you have questions."},
        {"role": "customer", "content": "Will do."},
    ]
    result = triage_transcript(transcript)
    assert result.lane == ProcessingLane.NORMAL


# ── Token budget adjustment ───────────────────────────────────────────────────

@pytest.mark.asyncio
async def test_token_budget_adjustment_reconciles_actual_vs_estimated():
    """After LLM call, actual token delta is reconciled with the reserved amount."""
    adjusted_delta = None

    async def capture_eval(script, num_keys, *args):
        nonlocal adjusted_delta
        # args: global_key, customer_key, delta, ttl
        adjusted_delta = int(args[2])
        return 1

    redis = AsyncMock()
    redis.eval = AsyncMock(side_effect=capture_eval)

    with patch("src.services.token_budget.redis_client", redis):
        budget = TokenBudgetManager(global_tpm_limit=90000)
        await budget.adjust("c-001", estimated_tokens=1500, actual_tokens=2000)

    assert adjusted_delta == 500
