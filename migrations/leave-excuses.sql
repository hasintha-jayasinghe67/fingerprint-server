-- ============================================================
-- Migration: multi-day leave excuses (ES / EG / both)
-- ============================================================
-- Run in Supabase SQL Editor against an existing database.
-- Idempotent: safe to run multiple times.
--
-- Staff log leave excuses with a type and date range; the app
-- auto-applies them to gate_attendance ES/EG for overlapping
-- saved days.

CREATE TABLE IF NOT EXISTS leave_excuses (
    id           BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    excuse_type  TEXT NOT NULL CONSTRAINT leave_excuses_type_check
                 CHECK (excuse_type IN ('es', 'eg', 'both')),
    start_date   TEXT NOT NULL,                     -- 'YYYY-MM-DD'
    end_date     TEXT NOT NULL,                     -- 'YYYY-MM-DD'
    reason       TEXT,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT leave_excuses_range_check
        CHECK (end_date >= start_date)
);

CREATE INDEX IF NOT EXISTS idx_leave_excuses_dates
    ON leave_excuses(start_date, end_date);

CREATE TABLE IF NOT EXISTS leave_excuse_prefects (
    id               BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    leave_excuse_id  BIGINT NOT NULL REFERENCES leave_excuses(id) ON DELETE CASCADE,
    prefect_id       BIGINT NOT NULL REFERENCES prefects(id) ON DELETE CASCADE,
    UNIQUE (leave_excuse_id, prefect_id)
);

CREATE INDEX IF NOT EXISTS idx_leave_excuse_prefects_excuse
    ON leave_excuse_prefects(leave_excuse_id);

CREATE INDEX IF NOT EXISTS idx_leave_excuse_prefects_prefect
    ON leave_excuse_prefects(prefect_id);

ALTER TABLE leave_excuses ENABLE ROW LEVEL SECURITY;
ALTER TABLE leave_excuse_prefects ENABLE ROW LEVEL SECURITY;

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_policies
        WHERE schemaname = 'public'
          AND tablename = 'leave_excuses'
          AND policyname = 'Allow all for service_role'
    ) THEN
        CREATE POLICY "Allow all for service_role" ON leave_excuses
            FOR ALL USING (auth.role() = 'service_role');
    END IF;
END $$;

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_policies
        WHERE schemaname = 'public'
          AND tablename = 'leave_excuse_prefects'
          AND policyname = 'Allow all for service_role'
    ) THEN
        CREATE POLICY "Allow all for service_role" ON leave_excuse_prefects
            FOR ALL USING (auth.role() = 'service_role');
    END IF;
END $$;
