-- ============================================================
-- Migration: tie duties
-- ============================================================
-- Run in Supabase SQL Editor against an existing database.
-- Idempotent: safe to run multiple times.

-- One row per "Assign" click: the day of the duty, how many prefects
-- were picked and from which batches. batch_names is a snapshot so
-- history still reads correctly after a batch is renamed or deleted.
CREATE TABLE IF NOT EXISTS tie_duties (
    id             BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    duty_date      TEXT NOT NULL,                  -- 'YYYY-MM-DD'
    prefect_count  INTEGER NOT NULL CHECK (prefect_count > 0),
    batch_ids      BIGINT[] NOT NULL DEFAULT '{}',
    batch_names    TEXT[] NOT NULL DEFAULT '{}',
    created_at     TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_tie_duties_date ON tie_duties(duty_date);

-- The prefects randomly selected for a tie duty. Prefect details are
-- snapshotted; prefect_id is cleared (not cascaded) if the prefect is
-- deleted so the record is kept.
CREATE TABLE IF NOT EXISTS tie_duty_members (
    id             BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    tie_duty_id    BIGINT NOT NULL REFERENCES tie_duties(id) ON DELETE CASCADE,
    prefect_id     BIGINT REFERENCES prefects(id) ON DELETE SET NULL,
    prefect_name   TEXT NOT NULL,
    prefect_pin    TEXT NOT NULL,
    prefect_code   TEXT,
    prefect_class  TEXT,
    batch_name     TEXT,
    was_suspended  BOOLEAN NOT NULL DEFAULT FALSE, -- included automatically
    UNIQUE (tie_duty_id, prefect_id)
);

-- For databases where the table was created before was_suspended existed.
ALTER TABLE tie_duty_members
    ADD COLUMN IF NOT EXISTS was_suspended BOOLEAN NOT NULL DEFAULT FALSE;

CREATE INDEX IF NOT EXISTS idx_tie_duty_members_duty
    ON tie_duty_members(tie_duty_id);

ALTER TABLE tie_duties ENABLE ROW LEVEL SECURITY;
ALTER TABLE tie_duty_members ENABLE ROW LEVEL SECURITY;

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_policies
        WHERE schemaname = 'public'
          AND tablename = 'tie_duties'
          AND policyname = 'Allow all for service_role'
    ) THEN
        CREATE POLICY "Allow all for service_role" ON tie_duties
            FOR ALL USING (auth.role() = 'service_role');
    END IF;

    IF NOT EXISTS (
        SELECT 1 FROM pg_policies
        WHERE schemaname = 'public'
          AND tablename = 'tie_duty_members'
          AND policyname = 'Allow all for service_role'
    ) THEN
        CREATE POLICY "Allow all for service_role" ON tie_duty_members
            FOR ALL USING (auth.role() = 'service_role');
    END IF;
END $$;
