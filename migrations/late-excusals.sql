-- ============================================================
-- Migration: on-the-spot late excusals
-- ============================================================
-- Run in Supabase SQL Editor against an existing database.
-- Idempotent: safe to run multiple times.

-- One row = this prefect's late morning sign-in on this date was
-- excused, so the app no longer reports it as late.
CREATE TABLE IF NOT EXISTS late_excusals (
    id          BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    prefect_id  BIGINT NOT NULL REFERENCES prefects(id) ON DELETE CASCADE,
    date        TEXT NOT NULL,                     -- 'YYYY-MM-DD'
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (prefect_id, date)
);

CREATE INDEX IF NOT EXISTS idx_late_excusals_date ON late_excusals(date);

ALTER TABLE late_excusals ENABLE ROW LEVEL SECURITY;

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_policies
        WHERE schemaname = 'public'
          AND tablename = 'late_excusals'
          AND policyname = 'Allow all for service_role'
    ) THEN
        CREATE POLICY "Allow all for service_role" ON late_excusals
            FOR ALL USING (auth.role() = 'service_role');
    END IF;
END $$;
