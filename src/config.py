import os


class Settings:
    DATABASE_URL: str = os.getenv(
        "DATABASE_URL", "postgresql+asyncpg://postgres:postgres@localhost:5432/voicebot"
    )
    REDIS_URL: str = os.getenv("REDIS_URL", "redis://localhost:6379/0")

    CELERY_BROKER_URL: str = os.getenv("CELERY_BROKER_URL", "redis://localhost:6379/1")
    CELERY_RESULT_BACKEND: str = os.getenv(
        "CELERY_RESULT_BACKEND", "redis://localhost:6379/2"
    )

    # ── LLM ───────────────────────────────────────────────────────────────────
    LLM_PROVIDER: str = os.getenv("LLM_PROVIDER", "openai")
    LLM_MODEL: str = os.getenv("LLM_MODEL", "gpt-4o")
    LLM_API_KEY: str = os.getenv("LLM_API_KEY", "sk-mock-key-for-assessment")
    LLM_TOKENS_PER_MINUTE: int = int(os.getenv("LLM_TOKENS_PER_MINUTE", "90000"))
    LLM_REQUESTS_PER_MINUTE: int = int(os.getenv("LLM_REQUESTS_PER_MINUTE", "500"))
    LLM_AVG_TOKENS_PER_CALL: int = int(os.getenv("LLM_AVG_TOKENS_PER_CALL", "1500"))

    # ── Recording ─────────────────────────────────────────────────────────────
    # Polling-based: 7 attempts with exponential backoff (10s, 20s, 40s, 80s, 160s, 320s, 640s)
    # covers ~21 minutes total. Every attempt is logged; exhaustion emits an alertable event.
    RECORDING_POLL_INITIAL_DELAY: int = int(os.getenv("RECORDING_POLL_INITIAL_DELAY", "10"))
    RECORDING_POLL_MAX_ATTEMPTS: int = int(os.getenv("RECORDING_POLL_MAX_ATTEMPTS", "7"))
    S3_BUCKET: str = os.getenv("S3_BUCKET", "voicebot-recordings")

    # ── Job Scheduler ─────────────────────────────────────────────────────────
    # How long a job can be in_progress before the reconciler treats it as orphaned
    JOB_ORPHAN_TIMEOUT_SECONDS: int = int(os.getenv("JOB_ORPHAN_TIMEOUT_SECONDS", "600"))
    JOB_MAX_ATTEMPTS: int = int(os.getenv("JOB_MAX_ATTEMPTS", "5"))
    # Exponential backoff base for failed jobs (seconds)
    JOB_RETRY_BASE_DELAY: int = int(os.getenv("JOB_RETRY_BASE_DELAY", "60"))

    # ── Rate limit alerting ────────────────────────────────────────────────────
    # Emit a warning log when per-minute utilization crosses these thresholds
    RATE_LIMIT_WARN_THRESHOLD: float = float(os.getenv("RATE_LIMIT_WARN_THRESHOLD", "0.70"))
    RATE_LIMIT_CRITICAL_THRESHOLD: float = float(os.getenv("RATE_LIMIT_CRITICAL_THRESHOLD", "0.90"))

    # ── Post-call processing ──────────────────────────────────────────────────
    # Three queues: urgent (hot lane), normal, deferred (cold lane)
    POSTCALL_QUEUE_URGENT: str = "postcall_urgent"
    POSTCALL_QUEUE_NORMAL: str = "postcall_normal"
    POSTCALL_QUEUE_DEFERRED: str = "postcall_deferred"
    POSTCALL_QUEUE_RECORDING: str = "postcall_recording"

    # Minimum turns for full LLM analysis. Below this, use fast-path.
    SHORT_TRANSCRIPT_THRESHOLD: int = int(os.getenv("SHORT_TRANSCRIPT_THRESHOLD", "4"))

    # ── Legacy ────────────────────────────────────────────────────────────────
    # Kept for backwards compat; no longer used for control flow.
    POSTCALL_CELERY_QUEUE: str = "postcall_processing"
    POSTCALL_MAX_RETRIES: int = 3
    POSTCALL_RETRY_DELAY: int = 60
    CIRCUIT_BREAKER_CAPACITY_THRESHOLD: float = 0.90
    CIRCUIT_BREAKER_FREEZE_SECONDS: int = 1800
    RECORDING_WAIT_SECONDS: int = 45


settings = Settings()
