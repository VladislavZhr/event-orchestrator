-- 003_zic_outbox.sql

DO $$
BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_type WHERE typname = 'zic_outbox_status') THEN
CREATE TYPE zic_outbox_status AS ENUM ('NEW', 'SENT', 'FAILED');
END IF;
END $$;

CREATE TABLE IF NOT EXISTS zic_outbox (
                                          id            bigserial PRIMARY KEY,

                                          event_id      text NOT NULL,
                                          topic         text NOT NULL,
                                          key           text NOT NULL,

                                          headers       jsonb NOT NULL DEFAULT '{}'::jsonb,
                                          payload       bytea NOT NULL,

                                          status        zic_outbox_status NOT NULL DEFAULT 'NEW',
                                          attempts      integer NOT NULL DEFAULT 0,
                                          next_retry_at timestamptz NULL,

                                          created_at    timestamptz NOT NULL DEFAULT now(),
    updated_at    timestamptz NOT NULL DEFAULT now(),

    CONSTRAINT uq_zic_outbox_event_id UNIQUE (event_id)
    );

-- Для LockBatchForPublish:
-- WHERE status='NEW' OR (status='FAILED' AND (next_retry_at IS NULL OR next_retry_at <= $1))
-- ORDER BY id
-- LIMIT $2
-- FOR UPDATE SKIP LOCKED

CREATE INDEX IF NOT EXISTS idx_zic_outbox_status_id
    ON zic_outbox (status, id);

CREATE INDEX IF NOT EXISTS idx_zic_outbox_failed_retry
    ON zic_outbox (status, next_retry_at, id)
    WHERE status = 'FAILED';

-- Optional: якщо будеш розбирати інциденти/аудит
CREATE INDEX IF NOT EXISTS idx_zic_outbox_created_at
    ON zic_outbox (created_at);
