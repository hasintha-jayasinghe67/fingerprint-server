-- ============================================================
-- House Prefect Attendance – Supabase (PostgreSQL) Schema
-- ============================================================
-- Run this in the Supabase SQL Editor (Dashboard → SQL Editor).
-- Idempotent: safe to run multiple times against an existing DB.
--
-- Tables:
--   prefects            House prefects (name, class, code, PIN, batch)
--   batches             Groups of house prefects with a morning
--                       sign-in time and optional Extended flag
--   attendance_records  Raw fingerprint/attendance events pushed by
--                       the ZKTeco K40 Pro via ADMS
--   settings            Key/value app settings (legacy; morning times
--                       now live on batches)
--   gate_attendance     Saved gate-attendance statuses per prefect
--                       per date (Present / Absent / Late / EG / ES /
--                       Traitor / To be marked)
--   gate_sheet          Weekly gate-duty roster: which day (Mon-Fri)
--                       each prefect is assigned to the gate
--                       (MG = Morning Gate, PG = Post Gate, PBG = ?)
--   general_attendance  Named off-site / special-duty attendance
--                       records (name + date), independent of the
--                       fingerprint device
--   general_attendance_entries  Per-prefect status on a general
--                       attendance record
--   slot_attendance     Saved Present/Absent for 11:15 (second) and
--                       1:30 (third) sign-in sessions per prefect/date

-- -----------------------------------------------------------
-- prefects
-- -----------------------------------------------------------
-- PIN maps 1:1 to the ZKTeco device user id (primary key of the
-- prefect, so the prefect "id" is the fingerprint id on device).
-- registered is only set to true once the device CONFIRMS the
-- fingerprint template (OPERLOG FP event), never optimistically.

CREATE TABLE IF NOT EXISTS prefects (
    id          BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    name        TEXT NOT NULL,
    class       TEXT,
    code        TEXT,
    pin         TEXT UNIQUE NOT NULL,
    registered  BOOLEAN NOT NULL DEFAULT FALSE,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Older installs: add the class column without dropping data.
ALTER TABLE prefects ADD COLUMN IF NOT EXISTS class TEXT;

-- -----------------------------------------------------------
-- batches
-- -----------------------------------------------------------
-- Groups of house prefects. Each batch has its own morning
-- sign-in deadline. When `extended` is true, members must meet
-- that deadline even on days with no gate assignment.
-- A prefect belongs to at most one batch (prefects.batch_id).

CREATE TABLE IF NOT EXISTS batches (
    id                   BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    name                 TEXT NOT NULL,
    morning_signin_time  TEXT NOT NULL DEFAULT '07:30',
    extended             BOOLEAN NOT NULL DEFAULT FALSE,
    created_at           TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Prefects → batch (nullable; ON DELETE SET NULL clears membership).
ALTER TABLE prefects ADD COLUMN IF NOT EXISTS batch_id BIGINT
    REFERENCES batches(id) ON DELETE SET NULL;

CREATE INDEX IF NOT EXISTS idx_prefects_batch ON prefects(batch_id);

-- -----------------------------------------------------------
-- attendance_records
-- -----------------------------------------------------------
-- Raw sign-in events pushed by the device. The three daily
-- sign-in slots (morning / 11:15 / 1:30) are derived from the
-- scan time at read time, so rule changes never rewrite history.

CREATE TABLE IF NOT EXISTS attendance_records (
    id          BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    pin         TEXT NOT NULL,
    name        TEXT,
    timestamp   TEXT NOT NULL,   -- 'YYYY-MM-DD HH:MM:SS' (Sri Lanka)
    date        TEXT NOT NULL,   -- 'YYYY-MM-DD'
    time        TEXT NOT NULL,   -- 'HH:MM:SS'
    status      TEXT NOT NULL,
    verify_mode TEXT NOT NULL,
    device_sn   TEXT NOT NULL,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_attendance_date ON attendance_records(date);
CREATE INDEX IF NOT EXISTS idx_attendance_pin  ON attendance_records(pin);

-- Deduplicate before the unique index (keeps the lowest id per punch).
-- Safe to re-run: DELETE affects 0 rows when already clean.
DELETE FROM attendance_records a
    USING attendance_records b
    WHERE a.pin = b.pin
      AND a.timestamp = b.timestamp
      AND a.device_sn = b.device_sn
      AND a.id > b.id;

-- Same punch must not be stored twice when the device re-uploads ATTLOG.
CREATE UNIQUE INDEX IF NOT EXISTS idx_attendance_dedupe
    ON attendance_records(pin, timestamp, device_sn);

-- -----------------------------------------------------------
-- settings
-- -----------------------------------------------------------
-- App-wide key/value settings (legacy table). Morning sign-in
-- deadlines now live on `batches.morning_signin_time`. The old
-- `morning_signin_time` key is unused by the app.

CREATE TABLE IF NOT EXISTS settings (
    key        TEXT PRIMARY KEY,
    value      TEXT NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- -----------------------------------------------------------
-- gate_attendance
-- -----------------------------------------------------------
-- One row per prefect per date. A row only exists after the gate
-- attendance has been SAVED from the web app; 'saved' makes the
-- date view-only (the server rejects further changes).
-- Status values: Present | Absent | Late | EG | ES | Traitor | To be marked

CREATE TABLE IF NOT EXISTS gate_attendance (
    id          BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    date        TEXT NOT NULL,                     -- 'YYYY-MM-DD'
    prefect_id  BIGINT NOT NULL REFERENCES prefects(id) ON DELETE CASCADE,
    status      TEXT NOT NULL CONSTRAINT gate_attendance_status_check
                CHECK (status IN ('Present', 'Absent', 'Late', 'EG', 'ES', 'Traitor', 'To be marked')),
    saved       BOOLEAN NOT NULL DEFAULT FALSE,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (date, prefect_id)
);

CREATE INDEX IF NOT EXISTS idx_gate_date ON gate_attendance(date);

-- Upgrade existing databases: replace the status CHECK constraint with the
-- current allowed set (includes Traitor and To be marked).
ALTER TABLE gate_attendance DROP CONSTRAINT IF EXISTS gate_attendance_status_check;
ALTER TABLE gate_attendance ADD CONSTRAINT gate_attendance_status_check
    CHECK (status IN ('Present', 'Absent', 'Late', 'EG', 'ES', 'Traitor', 'To be marked'));

-- -----------------------------------------------------------
-- gate_sheet
-- -----------------------------------------------------------
-- The weekly gate-duty roster. One row per prefect per weekday
-- (1 = Monday ... 5 = Friday). 'assignment' is the duty the
-- prefect is assigned to on that day: MG, PG or PBG.
-- Saving the sheet from the web app replaces the rows for the
-- prefects being saved (delete + insert), so a cell that is
-- cleared simply has no row.

CREATE TABLE IF NOT EXISTS gate_sheet (
    prefect_id  BIGINT NOT NULL REFERENCES prefects(id) ON DELETE CASCADE,
    day_of_week SMALLINT NOT NULL CHECK (day_of_week BETWEEN 1 AND 5),
    assignment  TEXT NOT NULL CHECK (assignment IN ('MG', 'PG', 'PBG')),
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (prefect_id, day_of_week)
);

CREATE INDEX IF NOT EXISTS idx_gate_sheet_prefect ON gate_sheet(prefect_id);

-- -----------------------------------------------------------
-- general_attendance
-- -----------------------------------------------------------
-- Named attendance for special / off-site duties when the
-- fingerprint device is not available. Identified by a name
-- plus a date (YYYY-MM-DD); not tied to daily gate sheets.

CREATE TABLE IF NOT EXISTS general_attendance (
    id          BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    name        TEXT NOT NULL,
    date        TEXT NOT NULL,                     -- 'YYYY-MM-DD'
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_general_attendance_date ON general_attendance(date);

-- One status per prefect per general-attendance record.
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

-- -----------------------------------------------------------
-- slot_attendance
-- -----------------------------------------------------------
-- Present / Absent for the 11:15 (second) and 1:30 (third) daily
-- sessions. One row per prefect per date per slot; rows exist only
-- after a save from the web app.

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

-- -----------------------------------------------------------
-- (Optional) Row-level security policies
-- -----------------------------------------------------------
-- The service_role key bypasses RLS, so these are only needed
-- if you later switch to the anon key for the frontend.

ALTER TABLE prefects ENABLE ROW LEVEL SECURITY;
ALTER TABLE batches ENABLE ROW LEVEL SECURITY;
ALTER TABLE attendance_records ENABLE ROW LEVEL SECURITY;
ALTER TABLE settings ENABLE ROW LEVEL SECURITY;
ALTER TABLE gate_attendance ENABLE ROW LEVEL SECURITY;
ALTER TABLE gate_sheet ENABLE ROW LEVEL SECURITY;
ALTER TABLE general_attendance ENABLE ROW LEVEL SECURITY;
ALTER TABLE general_attendance_entries ENABLE ROW LEVEL SECURITY;
ALTER TABLE slot_attendance ENABLE ROW LEVEL SECURITY;

CREATE POLICY "Allow all for service_role" ON prefects
    FOR ALL USING (auth.role() = 'service_role');

CREATE POLICY "Allow all for service_role" ON batches
    FOR ALL USING (auth.role() = 'service_role');

CREATE POLICY "Allow all for service_role" ON attendance_records
    FOR ALL USING (auth.role() = 'service_role');

CREATE POLICY "Allow all for service_role" ON settings
    FOR ALL USING (auth.role() = 'service_role');

CREATE POLICY "Allow all for service_role" ON gate_attendance
    FOR ALL USING (auth.role() = 'service_role');

CREATE POLICY "Allow all for service_role" ON gate_sheet
    FOR ALL USING (auth.role() = 'service_role');

CREATE POLICY "Allow all for service_role" ON general_attendance
    FOR ALL USING (auth.role() = 'service_role');

CREATE POLICY "Allow all for service_role" ON general_attendance_entries
    FOR ALL USING (auth.role() = 'service_role');

CREATE POLICY "Allow all for service_role" ON slot_attendance
    FOR ALL USING (auth.role() = 'service_role');
