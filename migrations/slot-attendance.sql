-- ============================================================
-- Migration: slot attendance (11:15 / 1:30 Present|Absent)
-- ============================================================
-- Run in Supabase SQL Editor against an existing database.
-- Idempotent where possible.

-- One row per prefect per date per daily slot (second = 11:15, third = 1:30).
-- A row only exists after attendance has been SAVED from the web app;
-- 'saved' makes that slot view-only (further changes need force=true).
CREATE TABLE IF NOT EXISTS slot_attendance (
    id          BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    date        TEXT NOT NULL,                     -- 'YYYY-MM-DD'
    slot        TEXT NOT NULL CONSTRAINT slot_attendance_slot_check
                CHECK (slot IN ('second', 'third')),
    prefect_id  BIGINT NOT NULL REFERENCES prefects(id) ON DELETE CASCADE,
    status      TEXT NOT NULL CONSTRAINT slot_attendance_status_check
                CHECK (status IN ('Present', 'Absent')),
    saved       BOOLEAN NOT NULL DEFAULT FALSE,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (date, slot, prefect_id)
);

CREATE INDEX IF NOT EXISTS idx_slot_attendance_date
    ON slot_attendance(date);

CREATE INDEX IF NOT EXISTS idx_slot_attendance_date_slot
    ON slot_attendance(date, slot);

ALTER TABLE slot_attendance ENABLE ROW LEVEL SECURITY;

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_policies
        WHERE schemaname = 'public'
          AND tablename = 'slot_attendance'
          AND policyname = 'Allow all for service_role'
    ) THEN
        CREATE POLICY "Allow all for service_role" ON slot_attendance
            FOR ALL USING (auth.role() = 'service_role');
    END IF;
END $$;
