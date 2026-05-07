-- Migration 001: durable job queue, per-customer budget config, audit log

CREATE TYPE job_status AS ENUM (
    'pending', 'in_progress', 'completed', 'failed', 'rate_limited', 'dead_letter'
);

CREATE TYPE job_type AS ENUM (
    'llm_analysis', 'recording_poll', 'short_call'
);

CREATE TYPE job_priority AS ENUM (
    'urgent', 'normal', 'deferred'
);

CREATE TABLE processing_jobs (
    id              UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    interaction_id  UUID NOT NULL REFERENCES interactions(id),
    customer_id     UUID NOT NULL,
    campaign_id     UUID NOT NULL,
    job_type        job_type NOT NULL,
    priority        job_priority NOT NULL DEFAULT 'normal',
    status          job_status NOT NULL DEFAULT 'pending',
    payload         JSONB NOT NULL DEFAULT '{}',
    attempt_count   INTEGER NOT NULL DEFAULT 0,
    max_attempts    INTEGER NOT NULL DEFAULT 5,
    next_run_at     TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    last_error      TEXT,
    worker_id       VARCHAR(255),
    locked_at       TIMESTAMPTZ,
    completed_at    TIMESTAMPTZ,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_jobs_pending_priority
    ON processing_jobs (priority, next_run_at)
    WHERE status = 'pending';

CREATE INDEX idx_jobs_interaction
    ON processing_jobs (interaction_id);

CREATE INDEX idx_jobs_customer
    ON processing_jobs (customer_id);

CREATE INDEX idx_jobs_in_progress_locked
    ON processing_jobs (locked_at)
    WHERE status = 'in_progress';

CREATE TABLE processing_events (
    id             UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    interaction_id UUID NOT NULL,
    job_id         UUID REFERENCES processing_jobs(id),
    customer_id    UUID NOT NULL,
    campaign_id    UUID NOT NULL,
    event_type     VARCHAR(100) NOT NULL,
    event_data     JSONB NOT NULL DEFAULT '{}',
    created_at     TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_events_interaction ON processing_events (interaction_id, created_at);
CREATE INDEX idx_events_customer    ON processing_events (customer_id, created_at);
CREATE INDEX idx_events_type        ON processing_events (event_type, created_at);

CREATE TABLE customer_llm_config (
    customer_id         UUID PRIMARY KEY,
    tpm_allocation      INTEGER NOT NULL DEFAULT 0,
    rpm_allocation      INTEGER NOT NULL DEFAULT 0,
    burst_multiplier    FLOAT NOT NULL DEFAULT 1.5,
    priority_tier       VARCHAR(20) NOT NULL DEFAULT 'standard',
    config              JSONB NOT NULL DEFAULT '{}',
    created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

ALTER TABLE interactions
    ADD COLUMN IF NOT EXISTS processing_lane VARCHAR(20),
    ADD COLUMN IF NOT EXISTS triage_reason   VARCHAR(100),
    ADD COLUMN IF NOT EXISTS analysis_job_id UUID REFERENCES processing_jobs(id),
    ADD COLUMN IF NOT EXISTS recording_job_id UUID REFERENCES processing_jobs(id),
    ADD COLUMN IF NOT EXISTS tokens_used     INTEGER;

CREATE INDEX idx_interactions_lane ON interactions(processing_lane)
    WHERE processing_lane IS NOT NULL;
