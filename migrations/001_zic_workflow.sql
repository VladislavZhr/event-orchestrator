-- 001_zic_workflow.sql

CREATE TABLE IF NOT EXISTS zic_workflow (
                                            application_id  text PRIMARY KEY,
                                            correlation_id  text NOT NULL,
                                            stage           text NOT NULL,
                                            stage_version   bigint NOT NULL DEFAULT 0,
                                            created_at      timestamptz NOT NULL DEFAULT now(),
    updated_at      timestamptz NOT NULL DEFAULT now()
    );

-- Optional: швидкий пошук по correlation_id
CREATE INDEX IF NOT EXISTS idx_zic_workflow_correlation_id
    ON zic_workflow (correlation_id);

-- Optional: якщо будеш шукати по stage
CREATE INDEX IF NOT EXISTS idx_zic_workflow_stage
    ON zic_workflow (stage);
