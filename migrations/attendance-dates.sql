-- =============================================================
-- Attendance dates summary
-- Run once in the Supabase SQL editor.
--
-- The Attendance page used to download every attendance_records row
-- to build its list of dates. This does the same work in Postgres and
-- returns one row per date. Until it is applied, the server falls back
-- to the old (slow) method.
-- =============================================================

CREATE OR REPLACE FUNCTION public.attendance_dates()
RETURNS TABLE (date TEXT, prefect_count BIGINT, total_records BIGINT, has_gate BOOLEAN)
LANGUAGE sql
STABLE
SET search_path = public
AS $$
  WITH scans AS (
    -- Punches inside a special event window are not daily attendance.
    SELECT r.date, p.id AS prefect_id
    FROM attendance_records r
    JOIN prefects p ON p.pin = r.pin
    WHERE NOT EXISTS (
      SELECT 1 FROM special_events e
      WHERE r.timestamp COLLATE "C" >= e.start_at COLLATE "C"
        AND r.timestamp COLLATE "C" <= e.end_at COLLATE "C"
    )
  ),
  marks AS (
    SELECT s.date, s.prefect_id, 1 AS scan, FALSE AS gate FROM scans s
    UNION ALL
    SELECT g.date, g.prefect_id, 0, TRUE FROM gate_attendance g WHERE g.saved
    UNION ALL
    SELECT s.date, s.prefect_id, 0, TRUE FROM slot_attendance s WHERE s.saved
  )
  SELECT m.date, COUNT(DISTINCT m.prefect_id), SUM(m.scan)::BIGINT, BOOL_OR(m.gate)
  FROM marks m
  GROUP BY m.date
  ORDER BY m.date DESC;
$$;

REVOKE ALL ON FUNCTION public.attendance_dates() FROM PUBLIC, anon, authenticated;
GRANT EXECUTE ON FUNCTION public.attendance_dates() TO service_role;

-- Special event pages filter punches by timestamp; there was no index for it.
CREATE INDEX IF NOT EXISTS idx_attendance_timestamp ON attendance_records(timestamp);

NOTIFY pgrst, 'reload schema';
