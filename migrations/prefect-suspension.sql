-- ============================================================
-- Migration: house prefect suspensions (date ranges)
-- ============================================================
-- Run in Supabase SQL Editor against an existing database.
-- Idempotent: safe to run multiple times.
--
-- Replaces the earlier prefects.suspended flag. Anyone flagged as
-- suspended is carried over as an ongoing suspension starting today
-- (Sri Lanka date), then the flag column is dropped.

CREATE TABLE IF NOT EXISTS prefect_suspensions (
    id          BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    prefect_id  BIGINT NOT NULL REFERENCES prefects(id) ON DELETE CASCADE,
    start_date  TEXT NOT NULL,                     -- 'YYYY-MM-DD'
    end_date    TEXT,                              -- 'YYYY-MM-DD', NULL = ongoing
    reason      TEXT,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT prefect_suspensions_range_check
        CHECK (end_date IS NULL OR end_date >= start_date)
);

CREATE INDEX IF NOT EXISTS idx_prefect_suspensions_prefect
    ON prefect_suspensions(prefect_id);

ALTER TABLE prefect_suspensions ENABLE ROW LEVEL SECURITY;

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_policies
        WHERE schemaname = 'public'
          AND tablename = 'prefect_suspensions'
          AND policyname = 'Allow all for service_role'
    ) THEN
        CREATE POLICY "Allow all for service_role" ON prefect_suspensions
            FOR ALL USING (auth.role() = 'service_role');
    END IF;
END $$;

-- Carry over the old boolean flag, if it was ever added.
DO $$
BEGIN
    IF EXISTS (
        SELECT 1 FROM information_schema.columns
        WHERE table_schema = 'public'
          AND table_name = 'prefects'
          AND column_name = 'suspended'
    ) THEN
        INSERT INTO prefect_suspensions (prefect_id, start_date)
        SELECT p.id, to_char(NOW() AT TIME ZONE 'Asia/Colombo', 'YYYY-MM-DD')
        FROM prefects p
        WHERE p.suspended
          AND NOT EXISTS (
              SELECT 1 FROM prefect_suspensions s WHERE s.prefect_id = p.id
          );

        ALTER TABLE prefects DROP COLUMN suspended;
    END IF;
END $$;
