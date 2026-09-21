-- ============================================================
-- Clean poisoned attendance for one day
-- ============================================================
-- Keeps ONE punch per house prefect per sign-in slot (earliest time):
--   morning – before 10:50
--   11:15   – 10:50 inclusive through before 13:15
--   1:30    – 13:15 onwards
--
-- Deletes every other prefect punch on that date.
-- Non-prefect rows are left untouched.
--
-- Slots match fingerprint-server/server.ts (SECOND_SLOT_AT / THIRD_SLOT_AT).
--
-- NOTE: If poisoned rows all share the same receive-time window, they may
-- all fall in one slot — this cannot invent real 11:15 / 1:30 times. After
-- cleaning, restart the server so the device can re-upload with real scan
-- times (dedupe will ignore exact duplicates).
-- ============================================================

-- >>> EDIT THIS DATE ONLY <<<
DROP TABLE IF EXISTS _clean_poisoned_day;
CREATE TEMP TABLE _clean_poisoned_day AS
SELECT '2026-09-15'::text AS target_date;

-- Optional preview (comment out if you only want the DELETE):
WITH classified AS (
    SELECT
        ar.id,
        ar.pin,
        ar.name,
        ar.time,
        ar.timestamp,
        CASE
            WHEN ar.time >= '13:15:00' THEN 'third'    -- 1:30 session
            WHEN ar.time >= '10:50:00' THEN 'second'   -- 11:15 session
            ELSE 'morning'
        END AS slot
    FROM attendance_records ar
    INNER JOIN prefects p ON p.pin = ar.pin
    CROSS JOIN _clean_poisoned_day d
    WHERE ar.date = d.target_date
),
ranked AS (
    SELECT
        *,
        ROW_NUMBER() OVER (
            PARTITION BY pin, slot
            ORDER BY time ASC, id ASC
        ) AS rn
    FROM classified
)
SELECT
    pin,
    name,
    slot,
    time,
    timestamp,
    id AS keep_id
FROM ranked
WHERE rn = 1
ORDER BY pin, slot;

-- Delete duplicates within each prefect × slot
WITH classified AS (
    SELECT
        ar.id,
        ar.pin,
        CASE
            WHEN ar.time >= '13:15:00' THEN 'third'
            WHEN ar.time >= '10:50:00' THEN 'second'
            ELSE 'morning'
        END AS slot,
        ar.time
    FROM attendance_records ar
    INNER JOIN prefects p ON p.pin = ar.pin
    CROSS JOIN _clean_poisoned_day d
    WHERE ar.date = d.target_date
),
ranked AS (
    SELECT
        id,
        ROW_NUMBER() OVER (
            PARTITION BY pin, slot
            ORDER BY time ASC, id ASC
        ) AS rn
    FROM classified
),
to_delete AS (
    SELECT id FROM ranked WHERE rn > 1
)
DELETE FROM attendance_records ar
USING to_delete t
WHERE ar.id = t.id;
