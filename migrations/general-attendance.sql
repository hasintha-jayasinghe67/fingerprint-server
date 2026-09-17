-- ============================================================
-- Migration: general attendance (off-site / special duties)
-- ============================================================
-- Run in Supabase SQL Editor against an existing database.
-- Idempotent where possible.

-- Named attendance records when the fingerprint device is
-- inaccessible. Identified by a name plus a date (YYYY-MM-DD).
CREATE TABLE IF NOT EXISTS general_attendance (
    id          BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    name        TEXT NOT NULL,
    date        TEXT NOT NULL,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_general_attendance_date ON general_attendance(date);

CREATE TABLE IF NOT EXISTS general_attendance_entries (
    id          BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    record_id   BIGINT NOT NULL REFERENCES general_attendance(id) ON DELETE CASCADE,
    prefect_id  BIGINT NOT NULL REFERENCES prefects(id) ON DELETE CASCADE,
    status      TEXT NOT NULL CONSTRAINT general_attendance_entries_status_check
                CHECK (status IN ('Present', 'Absent', 'Late', 'EG', 'ES', 'Traitor', 'To be marked')),
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (record_id, prefect_id)
);

CREATE INDEX IF NOT EXISTS idx_general_attendance_entries_record
    ON general_attendance_entries(record_id);

ALTER TABLE general_attendance ENABLE ROW LEVEL SECURITY;
ALTER TABLE general_attendance_entries ENABLE ROW LEVEL SECURITY;

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_policies
        WHERE schemaname = 'public'
          AND tablename = 'general_attendance'
          AND policyname = 'Allow all for service_role'
    ) THEN
        CREATE POLICY "Allow all for service_role" ON general_attendance
            FOR ALL USING (auth.role() = 'service_role');
    END IF;
END $$;

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_policies
        WHERE schemaname = 'public'
          AND tablename = 'general_attendance_entries'
          AND policyname = 'Allow all for service_role'
    ) THEN
        CREATE POLICY "Allow all for service_role" ON general_attendance_entries
            FOR ALL USING (auth.role() = 'service_role');
    END IF;
END $$;
