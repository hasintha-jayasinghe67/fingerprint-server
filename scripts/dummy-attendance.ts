/**
 * Seed / cleanup dummy attendance + gate-attendance for UI testing.
 *
 *   npx tsx scripts/dummy-attendance.ts seed
 *   npx tsx scripts/dummy-attendance.ts cleanup
 *
 * Fingerprint rows are tagged device_sn = 'DUMMY-DEV-001'.
 * Gate rows are only written for the dates listed in DUMMY_DATES.
 */

import "dotenv/config";
import { createClient } from "@supabase/supabase-js";

const DUMMY_DEVICE_SN = "DUMMY-DEV-001";

/** Dates used for dummy gate_attendance (cleanup deletes these dates only). */
const DUMMY_DATES = ["2026-09-08", "2026-09-09"] as const;

type GateStatus =
    | "Present"
    | "Absent"
    | "Late"
    | "EG"
    | "ES"
    | "Traitor"
    | "To be marked";

const supabaseUrl = process.env.SUPABASE_URL!;
const supabaseKey = process.env.SUPABASE_SERVICE_ROLE_KEY!;

if (!supabaseUrl || !supabaseKey) {
    console.error("Missing SUPABASE_URL or SUPABASE_SERVICE_ROLE_KEY");
    process.exit(1);
}

const supabase = createClient(supabaseUrl, supabaseKey);

function pad2(n: number): string {
    return String(n).padStart(2, "0");
}

/** Deterministic HH:MM:SS from pin + slot offset so re-seeds stay stable. */
function timeFor(pin: string, baseH: number, baseM: number, late = false): string {
    const n = Number(pin) || 0;
    const m = (baseM + (n % 7)) % 60;
    const h = late ? baseH + 1 : baseH;
    const s = (n * 3) % 60;
    return `${pad2(h)}:${pad2(m)}:${pad2(s)}`;
}

async function cleanup(): Promise<void> {
    const { error: attErr, count: attCount } = await supabase
        .from("attendance_records")
        .delete({ count: "exact" })
        .eq("device_sn", DUMMY_DEVICE_SN);

    if (attErr) throw new Error(`attendance cleanup: ${attErr.message}`);

    const { error: gateErr, count: gateCount } = await supabase
        .from("gate_attendance")
        .delete({ count: "exact" })
        .in("date", [...DUMMY_DATES]);

    if (gateErr) throw new Error(`gate cleanup: ${gateErr.message}`);

    console.log(
        `Cleaned up ${attCount ?? 0} attendance_records (device_sn=${DUMMY_DEVICE_SN}) ` +
            `and ${gateCount ?? 0} gate_attendance rows (dates ${DUMMY_DATES.join(", ")}).`
    );
}

async function seed(): Promise<void> {
    // Idempotent: wipe previous dummy rows first
    await cleanup();

    const { data: prefects, error: prefErr } = await supabase
        .from("prefects")
        .select("id, name, pin")
        .order("id", { ascending: true });

    if (prefErr) throw new Error(prefErr.message);
    if (!prefects?.length) {
        console.error("No prefects found — add prefects before seeding.");
        process.exit(1);
    }

    const attendanceRows: Array<{
        pin: string;
        name: string;
        timestamp: string;
        date: string;
        time: string;
        status: string;
        verify_mode: string;
        device_sn: string;
    }> = [];

    // --- 2026-09-08 (Tue): full day of scans across all three slots ---
    const dateA = "2026-09-08";
    for (let i = 0; i < prefects.length; i++) {
        const p = prefects[i];
        // ~80% morning; every 5th is late (> 07:30)
        if (i % 5 !== 4) {
            const late = i % 5 === 3;
            const t = late
                ? timeFor(p.pin, 7, 35, false) // after 07:30
                : timeFor(p.pin, 7, 5, false);
            attendanceRows.push({
                pin: p.pin,
                name: p.name,
                timestamp: `${dateA} ${t}`,
                date: dateA,
                time: t,
                status: "0",
                verify_mode: "1",
                device_sn: DUMMY_DEVICE_SN,
            });
        }
        // ~half second slot
        if (i % 2 === 0) {
            const t = timeFor(p.pin, 11, 10, false);
            attendanceRows.push({
                pin: p.pin,
                name: p.name,
                timestamp: `${dateA} ${t}`,
                date: dateA,
                time: t,
                status: "0",
                verify_mode: "1",
                device_sn: DUMMY_DEVICE_SN,
            });
        }
        // ~1/3 third slot
        if (i % 3 === 0) {
            const t = timeFor(p.pin, 13, 25, false);
            attendanceRows.push({
                pin: p.pin,
                name: p.name,
                timestamp: `${dateA} ${t}`,
                date: dateA,
                time: t,
                status: "0",
                verify_mode: "1",
                device_sn: DUMMY_DEVICE_SN,
            });
        }
    }

    // --- 2026-09-09 (Wed / today): morning + a few later scans; no saved gate ---
    const dateB = "2026-09-09";
    for (let i = 0; i < prefects.length; i++) {
        const p = prefects[i];
        if (i % 4 === 3) continue; // leave some unsigned for gate testing
        const late = i % 4 === 2;
        const t = late ? timeFor(p.pin, 7, 40, false) : timeFor(p.pin, 7, 8, false);
        attendanceRows.push({
            pin: p.pin,
            name: p.name,
            timestamp: `${dateB} ${t}`,
            date: dateB,
            time: t,
            status: "0",
            verify_mode: "1",
            device_sn: DUMMY_DEVICE_SN,
        });
        if (i % 3 === 1) {
            const t2 = timeFor(p.pin, 11, 15, false);
            attendanceRows.push({
                pin: p.pin,
                name: p.name,
                timestamp: `${dateB} ${t2}`,
                date: dateB,
                time: t2,
                status: "0",
                verify_mode: "1",
                device_sn: DUMMY_DEVICE_SN,
            });
        }
    }

    // Insert attendance in chunks (Supabase payload limits)
    const chunk = 200;
    for (let i = 0; i < attendanceRows.length; i += chunk) {
        const slice = attendanceRows.slice(i, i + chunk);
        const { error } = await supabase.from("attendance_records").insert(slice);
        if (error) throw new Error(`attendance insert: ${error.message}`);
    }

    // --- Saved gate attendance for 2026-09-08 only (mixed statuses) ---
    const statuses: GateStatus[] = [
        "Present",
        "Present",
        "Present",
        "Late",
        "Absent",
        "EG",
        "ES",
        "Present",
        "Traitor",
        "To be marked",
    ];

    const gateRows = prefects.map((p, i) => ({
        date: dateA,
        prefect_id: p.id,
        status: statuses[i % statuses.length],
        saved: true,
    }));

    const { error: gateErr } = await supabase.from("gate_attendance").insert(gateRows);
    if (gateErr) throw new Error(`gate insert: ${gateErr.message}`);

    console.log(
        `Seeded ${attendanceRows.length} attendance_records (device_sn=${DUMMY_DEVICE_SN}) ` +
            `across ${DUMMY_DATES.join(" & ")}, ` +
            `and ${gateRows.length} saved gate_attendance rows for ${dateA}.`
    );
    console.log(
        `Open /attendance/${dateA} (morning + saved gate) and /attendance/${dateB} (scans, unsaved gate).`
    );
    console.log(`Cleanup: npx tsx scripts/dummy-attendance.ts cleanup`);
}

async function main(): Promise<void> {
    const cmd = process.argv[2];
    if (cmd === "seed") await seed();
    else if (cmd === "cleanup") await cleanup();
    else {
        console.error("Usage: tsx scripts/dummy-attendance.ts <seed|cleanup>");
        process.exit(1);
    }
}

main().catch((err) => {
    console.error(err);
    process.exit(1);
});
