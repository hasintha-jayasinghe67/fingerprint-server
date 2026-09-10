-- ============================================================
-- Migration: house prefect batches
-- ============================================================
-- Run in Supabase SQL Editor against an existing database.
-- Idempotent where possible.

-- Groups of house prefects with a shared morning sign-in time.
-- When `extended` is true, members must meet that deadline even
-- on days with no gate assignment.
CREATE TABLE IF NOT EXISTS batches (
    id                   BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    name                 TEXT NOT NULL,
    morning_signin_time  TEXT NOT NULL DEFAULT '07:30',
    extended             BOOLEAN NOT NULL DEFAULT FALSE,
    created_at           TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- One batch per prefect (nullable). Deleting a batch clears membership.
ALTER TABLE prefects ADD COLUMN IF NOT EXISTS batch_id BIGINT
    REFERENCES batches(id) ON DELETE SET NULL;

CREATE INDEX IF NOT EXISTS idx_prefects_batch ON prefects(batch_id);

ALTER TABLE batches ENABLE ROW LEVEL SECURITY;

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_policies
        WHERE schemaname = 'public'
          AND tablename = 'batches'
          AND policyname = 'Allow all for service_role'
    ) THEN
        CREATE POLICY "Allow all for service_role" ON batches
            FOR ALL USING (auth.role() = 'service_role');
    END IF;
END $$;
