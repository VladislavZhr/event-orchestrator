-- 002_zic_case_block.sql

CREATE TABLE IF NOT EXISTS zic_case_block (
                                              application_id  text NOT NULL,
                                              block_type      text NOT NULL,

                                              payload_bytes   bytea NOT NULL,
                                              payload_format  text NOT NULL,

                                              created_at      timestamptz NOT NULL DEFAULT now(),
    updated_at      timestamptz NOT NULL DEFAULT now(),

    PRIMARY KEY (application_id, block_type)
    );

-- Optional: якщо будеш читати “всі блоки по application_id”
CREATE INDEX IF NOT EXISTS idx_zic_case_block_application_id
    ON zic_case_block (application_id);
