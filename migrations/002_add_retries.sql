ALTER TABLE jobs
    ADD COLUMN max_attempts INT NOT NULL DEFAULT 3
        CHECK (max_attempts > 0),
    ADD COLUMN run_after TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    ADD COLUMN last_error TEXT;

