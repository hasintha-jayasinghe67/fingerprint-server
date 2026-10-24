-- ============================================================
-- House Prefect Attendance – Supabase (PostgreSQL) Schema
-- ============================================================
-- Run this in the Supabase SQL Editor (Dashboard → SQL Editor).
-- Idempotent: safe to run multiple times against an existing DB.
--
-- Tables:
--   prefects            House prefects (name, class, code, PIN, batch)
--   prefect_suspensions Date ranges during which a prefect is
--                       suspended (must sign in 15 min early)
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
--   late_excusals       Late morning sign-ins excused on the spot
--                       (one per prefect per date)
--   leave_excuses       Multi-day leave (ES / EG / both) logged from
--                       email excuses; auto-applied to gate attendance
--   leave_excuse_prefects  Prefects covered by each leave_excuses row
--   tie_duties          Tie-duty assignments (duty date, count,
--                       source batches)
--   tie_duty_members    Prefects randomly selected for each tie duty
--   special_events      Named fingerprint sign-in windows; scans in
--                       the window count for the event, not daily attendance
--   special_event_entries  Saved roll after a window closes (Present,
--                       EG, ES, Traitor) once excuses are applied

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
-- prefect_suspensions
-- -----------------------------------------------------------
-- A prefect is suspended on date D when start_date <= D and
-- (end_date IS NULL OR end_date >= D). Both dates are inclusive;
-- NULL end_date means ongoing. While suspended, the morning
-- sign-in deadline is 15 minutes earlier. Ranges for the same
-- prefect must not overlap (enforced by the server).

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
-- late_excusals
-- -----------------------------------------------------------
-- A late morning sign-in excused on the spot from the daily
-- attendance log. While a row exists, that prefect's scans on
-- that date are reported with late = false.

CREATE TABLE IF NOT EXISTS late_excusals (
    id          BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    prefect_id  BIGINT NOT NULL REFERENCES prefects(id) ON DELETE CASCADE,
    date        TEXT NOT NULL,                     -- 'YYYY-MM-DD'
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (prefect_id, date)
);

CREATE INDEX IF NOT EXISTS idx_late_excusals_date ON late_excusals(date);

-- -----------------------------------------------------------
-- leave_excuses / leave_excuse_prefects
-- -----------------------------------------------------------
-- Logged leave from email excuses: type (es | eg | both), inclusive
-- date range, optional reason, and the prefects covered. The server
-- auto-applies these to gate_attendance for saved days in the range.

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

-- -----------------------------------------------------------
-- tie_duties / tie_duty_members
-- -----------------------------------------------------------
-- One tie_duties row per "Assign" click on the Tie Duties page;
-- tie_duty_members holds the selected prefects: everyone suspended on
-- duty_date (was_suspended = TRUE) plus random picks. Batch and
-- prefect details are snapshotted so history survives renames and
-- deletions (prefect_id is set to NULL when a prefect is deleted).

CREATE TABLE IF NOT EXISTS tie_duties (
    id             BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    duty_date      TEXT NOT NULL,                  -- 'YYYY-MM-DD'
    prefect_count  INTEGER NOT NULL CHECK (prefect_count > 0),
    batch_ids      BIGINT[] NOT NULL DEFAULT '{}',
    batch_names    TEXT[] NOT NULL DEFAULT '{}',
    created_at     TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_tie_duties_date ON tie_duties(duty_date);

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

ALTER TABLE tie_duty_members
    ADD COLUMN IF NOT EXISTS was_suspended BOOLEAN NOT NULL DEFAULT FALSE;

CREATE INDEX IF NOT EXISTS idx_tie_duty_members_duty
    ON tie_duty_members(tie_duty_id);

-- -----------------------------------------------------------
-- special_events
-- -----------------------------------------------------------
-- Fingerprint sign-in windows. Punches whose timestamp falls in
-- [start_at, end_at] (Sri Lanka wall clock, inclusive) are present
-- for that event and are omitted from daily attendance reads.

CREATE TABLE IF NOT EXISTS special_events (
    id                   BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    name                 TEXT NOT NULL,
    start_at             TEXT NOT NULL,  -- 'YYYY-MM-DD HH:MM:SS' (Sri Lanka)
    end_at               TEXT NOT NULL,
    attendance_saved_at  TIMESTAMPTZ,
    excuses_applied_at   TIMESTAMPTZ,
    created_at           TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at           TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT special_events_window_check CHECK (end_at > start_at)
);

CREATE INDEX IF NOT EXISTS idx_special_events_window
    ON special_events (start_at, end_at);

-- Frozen sign-ins (Present) are written when the window ends.
-- Excuses fill in EG and Traitor for everyone else.
CREATE TABLE IF NOT EXISTS special_event_entries (
    id            BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    event_id      BIGINT NOT NULL REFERENCES special_events(id) ON DELETE CASCADE,
    prefect_id    BIGINT NOT NULL REFERENCES prefects(id) ON DELETE CASCADE,
    status        TEXT NOT NULL CHECK (status IN ('Present', 'EG', 'ES', 'Traitor')),
    signed_in_at  TEXT,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (event_id, prefect_id)
);

CREATE INDEX IF NOT EXISTS idx_special_event_entries_event
    ON special_event_entries (event_id);

-- -----------------------------------------------------------
-- (Optional) Row-level security policies
-- -----------------------------------------------------------
-- The service_role key bypasses RLS, so these are only needed
-- if you later switch to the anon key for the frontend.

ALTER TABLE prefects ENABLE ROW LEVEL SECURITY;
ALTER TABLE batches ENABLE ROW LEVEL SECURITY;
ALTER TABLE prefect_suspensions ENABLE ROW LEVEL SECURITY;
ALTER TABLE attendance_records ENABLE ROW LEVEL SECURITY;
ALTER TABLE settings ENABLE ROW LEVEL SECURITY;
ALTER TABLE gate_attendance ENABLE ROW LEVEL SECURITY;
ALTER TABLE gate_sheet ENABLE ROW LEVEL SECURITY;
ALTER TABLE general_attendance ENABLE ROW LEVEL SECURITY;
ALTER TABLE general_attendance_entries ENABLE ROW LEVEL SECURITY;
ALTER TABLE slot_attendance ENABLE ROW LEVEL SECURITY;
ALTER TABLE late_excusals ENABLE ROW LEVEL SECURITY;
ALTER TABLE leave_excuses ENABLE ROW LEVEL SECURITY;
ALTER TABLE leave_excuse_prefects ENABLE ROW LEVEL SECURITY;
ALTER TABLE tie_duties ENABLE ROW LEVEL SECURITY;
ALTER TABLE tie_duty_members ENABLE ROW LEVEL SECURITY;
ALTER TABLE special_events ENABLE ROW LEVEL SECURITY;
ALTER TABLE special_event_entries ENABLE ROW LEVEL SECURITY;

CREATE POLICY "Allow all for service_role" ON prefects
    FOR ALL USING (auth.role() = 'service_role');

CREATE POLICY "Allow all for service_role" ON batches
    FOR ALL USING (auth.role() = 'service_role');

CREATE POLICY "Allow all for service_role" ON prefect_suspensions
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

CREATE POLICY "Allow all for service_role" ON late_excusals
    FOR ALL USING (auth.role() = 'service_role');

CREATE POLICY "Allow all for service_role" ON leave_excuses
    FOR ALL USING (auth.role() = 'service_role');

CREATE POLICY "Allow all for service_role" ON leave_excuse_prefects
    FOR ALL USING (auth.role() = 'service_role');

CREATE POLICY "Allow all for service_role" ON tie_duties
    FOR ALL USING (auth.role() = 'service_role');

CREATE POLICY "Allow all for service_role" ON tie_duty_members
    FOR ALL USING (auth.role() = 'service_role');

CREATE POLICY "Allow all for service_role" ON special_events
    FOR ALL USING (auth.role() = 'service_role');

CREATE POLICY "Allow all for service_role" ON special_event_entries
    FOR ALL USING (auth.role() = 'service_role');
