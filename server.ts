import dotenv from "dotenv";
dotenv.config();

import express, { Request, Response } from "express";
import { randomInt } from "crypto";
import { createClient } from "@supabase/supabase-js";

const SECRET_KEYS = new Set([
    "password",
    "confirmPassword",
    "currentPassword",
    "newPassword",
    "confirm",
]);

const MAX_TEXT = 20_000;
const MAX_SECRET = 1_024;

function sanitizeText(value: string): string {
    let text = value.replace(/\u0000/g, "");
    text = text.replace(/[\u0001-\u0008\u000B\u000C\u000E-\u001F\u007F]/g, "");
    text = text.replace(/[\u200B-\u200D\uFEFF\u202A-\u202E\u2066-\u2069]/g, "");
    text = text.normalize("NFKC");
    text = text.replace(/<\/?[a-z][^>\n]*>/gi, "");
    text = text.trim();
    if (text.length > MAX_TEXT) text = text.slice(0, MAX_TEXT);
    return text;
}

function sanitizeSecret(value: string): string {
    let text = value.replace(/\u0000/g, "");
    text = text.replace(/[\u0001-\u0008\u000B\u000C\u000E-\u001F\u007F]/g, "");
    if (text.length > MAX_SECRET) text = text.slice(0, MAX_SECRET);
    return text;
}

function sanitizeData(value: unknown, key?: string): unknown {
    if (typeof value === "string") {
        return key && SECRET_KEYS.has(key) ? sanitizeSecret(value) : sanitizeText(value);
    }
    if (Array.isArray(value)) {
        return value.map((item) => sanitizeData(item));
    }
    if (value && typeof value === "object") {
        const out: Record<string, unknown> = {};
        for (const [childKey, nested] of Object.entries(value as Record<string, unknown>)) {
            out[childKey] = sanitizeData(nested, childKey);
        }
        return out;
    }
    return value;
}

const app = express();

const PORT = 8088;

// ---------------------------------------------------------
// Supabase Client
// ---------------------------------------------------------

const supabaseUrl = process.env.SUPABASE_URL!;
const supabaseKey = process.env.SUPABASE_SECRET_KEY!;

if (!supabaseUrl || !supabaseKey) {
    console.error("Missing SUPABASE_URL or SUPABASE_SECRET_KEY environment variables");
    process.exit(1);
}

const supabase = createClient(supabaseUrl, supabaseKey);

// ---------------------------------------------------------
// Middleware
// ---------------------------------------------------------

app.use(express.urlencoded({ extended: true }));
app.use(express.json());

// Text body parser applied ONLY to ZKTeco ADMS routes.
// Must come after express.json() so that JSON requests
// (e.g. from the Next.js frontend) are not consumed as text.
const admsTextParser = express.text({ type: "*/*" });
app.use("/iclock", admsTextParser);

// ---------------------------------------------------------
// CORS – allow the Next.js frontend to call our REST API
// ---------------------------------------------------------

app.use((req: Request, res: Response, next) => {
    res.header("Access-Control-Allow-Origin", "*");
    res.header("Access-Control-Allow-Methods", "GET, POST, PUT, DELETE, OPTIONS");
    res.header("Access-Control-Allow-Headers", "Content-Type");

    if (req.method === "OPTIONS") {
        res.sendStatus(204);
        return;
    }

    next();
});

// Clean every field on /api before a route reads it. Device traffic
// on /iclock is left alone.
app.use((req: Request, _res: Response, next) => {
    const original = req.originalUrl || req.url;
    if (!original.startsWith("/api")) {
        next();
        return;
    }

    const queryAt = original.indexOf("?");
    if (queryAt !== -1) {
        const path = original.slice(0, queryAt);
        const params = new URLSearchParams(original.slice(queryAt + 1));
        const cleaned = new URLSearchParams();
        for (const [key, value] of params) {
            cleaned.append(sanitizeText(key), sanitizeText(value));
        }
        const search = cleaned.toString();
        req.url = search ? `${path}?${search}` : path;
    }

    if (req.body && typeof req.body === "object") {
        req.body = sanitizeData(req.body);
    }

    next();
});

// ---------------------------------------------------------
// Types
// ---------------------------------------------------------

interface ZKUser {
    PIN: string;
    Name?: string;
    Pri?: string;
    Privilege?: string;
    Passwd?: string;
    Card?: string;
    Grp?: string;
    TZ?: string;
    Verify?: string;
    ViceCard?: string;

    // Additional fields that some firmware versions may send
    [key: string]: string | undefined;
}

interface AttendanceEvent {
    PIN: string;
    timestamp: string;
    status: string;
    verifyMode: string;
    workCode?: string;
    deviceSN: string;
}

// ---------------------------------------------------------
// In-memory storage
// ---------------------------------------------------------

/**
 * Users indexed by their PIN.
 *
 * Example:
 *
 * users.get("1001")
 *
 * {
 *     PIN: "1001",
 *     Name: "John Smith",
 *     Pri: "0",
 *     Card: "",
 *     ...
 * }
 */
const users = new Map<string, ZKUser>();

/**
 * Devices that have contacted this server.
 */
const devices = new Map<string, {
    serialNumber: string;
    lastSeen: Date;
    ip?: string;
}>();

/** One ADMS command waiting for the device's next /iclock/getrequest poll. */
type QueuedCommand = {
    id: number;
    command: string;
};

/**
 * Commands waiting to be sent to devices.
 * IDs are assigned at queue time so /iclock/devicecmd results can be correlated.
 */
const commandQueues = new Map<string, QueuedCommand[]>();

/** Commands already handed to a device but not yet acknowledged via /iclock/devicecmd. */
const pendingCommandById = new Map<
    number,
    { deviceSN: string; command: string; queuedAt: string }
>();

/**
 * PINs that must be deleted from the ZKTeco device.
 * Survives offline devices and server restarts via the settings table.
 * Cleared once the DELETE USERINFO command is handed to the device.
 */
const PENDING_DEVICE_DELETES_KEY = "pending_device_deletes";
const pendingDeviceDeletes = new Set<string>();

const SMS_UID_SETTINGS_KEY = "adms_sms_uid_counter";

/**
 * Auto-incrementing command ID counter.
 * ZKTeco devices require simple integer IDs.
 */
let commandIdCounter = 0;

/**
 * Auto-incrementing short-message (SMS) ID.
 * The ZKTeco PUSH SDK uses UID as the *message* ID, not a user ID.
 * Persisted so restarts do not reuse IDs the device still holds.
 */
let smsIdCounter = 0;

/**
 * Results the devices reported back for queued commands
 * (POST /iclock/devicecmd). Kept so we can verify that a command
 * was actually accepted (Return=0) instead of silently dropped.
 */
const deviceCommandResults: {
    deviceSN: string;
    id: string;
    command: string;
    /** Original queued command text when known (e.g. DATA UPDATE SMS …). */
    queuedCommand?: string;
    returnCode: string;
    cmd: string;
    body?: string;
    at: string;
}[] = [];

/**
 * Attendance log entries for REST API consumption (in-memory cache).
 */
const attendanceLog: AttendanceEvent[] = [];

/**
 * USERINFO records pushed by devices after a DATA QUERY USERINFO command.
 * Used to collect the device's full user list for CSV export.
 */
const deviceUserUploads: {
    deviceSN: string;
    at: number;
    user: ZKUser;
}[] = [];

/** Devices with a user export waiting for device data. */
const userExportInProgress = new Set<string>();

/**
 * Last ATTLOGStamp acknowledged per device SN.
 * Persisted in `settings` so reconnects only push new punches.
 */
const deviceAttlogStamps = new Map<string, string>();

const DEVICE_TIMESTAMP_RE =
    /^(\d{4}-\d{2}-\d{2})[ T](\d{2}:\d{2}:\d{2})$/;

/** PostgREST / Supabase default page size. */
const SUPABASE_PAGE_SIZE = 1000;

// ---------------------------------------------------------
// Supabase helpers
// ---------------------------------------------------------

// Auto-increment PIN: find max existing PIN and increment.
// pin is TEXT — never ORDER BY pin (lexicographic: "9" > "10"), which
// reused existing PINs and tripped prefects_pin_key once double-digit pins existed.
async function nextPin(): Promise<string> {
    // PINs to skip: 2 is used by an existing on-device user
    const SKIP_PINS = new Set([2]);

    const { data, error } = await supabase
        .from("prefects")
        .select("pin");

    const used = new Set<number>();
    let max = 0;
    if (data && !error) {
        for (const row of data) {
            const n = Number(row.pin);
            if (!Number.isFinite(n)) continue;
            used.add(n);
            if (n > max) max = n;
        }
    }

    let next = max + 1;
    while (SKIP_PINS.has(next) || used.has(next)) next++;
    return String(next);
}

// ---------------------------------------------------------
// Utility functions
// ---------------------------------------------------------

function parseKeyValueFields(line: string): Record<string, string> {
    const result: Record<string, string> = {};

    const fields = line
        .trim()
        .split("\t")
        .filter(Boolean);

    for (const field of fields) {
        const separator = field.indexOf("=");

        if (separator === -1) {
            continue;
        }

        const key = field.substring(0, separator).trim();
        const value = field.substring(separator + 1).trim();

        result[key] = value;
    }

    return result;
}

// ---------------------------------------------------------
// Sign-in slot helpers
// ---------------------------------------------------------

/**
 * The three daily sign-in slots:
 *   morning – any scan before 10:50 (target time depends on gate duty)
 *   11:15   – anyone who scans after 10:50 falls under the 11:15 sign-in
 *   1:30    – anyone who scans after 1:00pm (13:00) falls under the 1:30 sign-in
 *
 * Morning late rules:
 *   - In a batch + extended → late after that batch's morning_signin_time
 *   - In a batch + gate-assigned that day → late after that batch's time
 *   - Otherwise (no batch, or batch not extended and no gate) → late after 07:00
 *   - Suspended prefects → the applicable cutoff above, minus 15 minutes
 *
 * Times are zero-padded 'HH:MM:SS' strings from the device (Sri Lanka time),
 * so plain lexicographic comparison is correct.
 */

const SECOND_SLOT_AT = "10:50:00";
const THIRD_SLOT_AT = "13:00:00";
/** Morning late cutoff when batch time does not apply. */
const NON_GATE_MORNING_THRESHOLD = "07:00:00";
/** Suspended prefects must sign in this many minutes before their cutoff. */
const SUSPENDED_EARLY_MINUTES = 15;

const TIME_HHMM_RE = /^([01]\d|2[0-3]):[0-5]\d$/;

const GATE_STATUS_SET = new Set([
    "Present",
    "Absent",
    "Late",
    "EG",
    "ES",
    "Traitor",
    "To be marked",
]);

const SLOT_ATTENDANCE_STATUS_SET = new Set(["Present", "Absent"]);
const SLOT_ATTENDANCE_SLOTS = new Set(["second", "third"]);

type SignInSlot = "morning" | "second" | "third";
type AttendanceSlot = "second" | "third";

type BatchLateInfo = {
    morningSigninTime: string;
    extended: boolean;
};

function classifySignInSlot(time: string): SignInSlot {
    const t = String(time || "00:00:00");
    if (t >= THIRD_SLOT_AT) return "third";
    if (t >= SECOND_SLOT_AT) return "second";
    return "morning";
}

function morningThreshold(morningSigninTime: string): string {
    const t = String(morningSigninTime || "07:30").trim();
    // "07:30" -> "07:30:00"
    return t.length === 5 ? `${t}:00` : t;
}

/** Subtract minutes from an 'HH:MM:SS' time, clamping at midnight. */
function subtractMinutes(time: string, minutes: number): string {
    const [h, m, s] = time.split(":").map(Number);
    const total = Math.max(0, h * 3600 + m * 60 + (s || 0) - minutes * 60);
    const pad = (n: number) => String(n).padStart(2, "0");
    return `${pad(Math.floor(total / 3600))}:${pad(Math.floor((total % 3600) / 60))}:${pad(total % 60)}`;
}

/**
 * Late cutoff for a morning scan.
 * Batch time applies when the batch is extended, or the prefect has gate
 * duty that day. Unbatched prefects (and non-extended without gate) use 07:00.
 * Suspended prefects must beat that cutoff by SUSPENDED_EARLY_MINUTES.
 */
function morningLateThreshold(
    hasGateAssignment: boolean,
    batch: BatchLateInfo | null,
    suspended = false
): string {
    const base =
        batch && (batch.extended || hasGateAssignment)
            ? morningThreshold(batch.morningSigninTime)
            : NON_GATE_MORNING_THRESHOLD;
    return suspended ? subtractMinutes(base, SUSPENDED_EARLY_MINUTES) : base;
}

/** Calendar weekday 1=Mon ... 7=Sun for a 'YYYY-MM-DD' date (local). */
function dayOfWeekForDate(date: string): number {
    const [y, m, d] = date.split("-").map(Number);
    const jsDow = new Date(y, m - 1, d).getDay(); // 0 = Sun
    return jsDow === 0 ? 7 : jsDow;
}

/** Whether a morning-slot scan is late under the batch / gate rules. */
function isMorningScanLate(
    time: string,
    hasGateAssignment: boolean,
    batch: BatchLateInfo | null,
    suspended = false
): boolean {
    const t = String(time || "00:00:00");
    if (classifySignInSlot(t) !== "morning") return false;
    return t > morningLateThreshold(hasGateAssignment, batch, suspended);
}

/** Load all batches keyed by id for late-cutoff lookups. */
async function loadBatchMap(): Promise<Map<number, BatchLateInfo>> {
    const { data, error } = await supabase
        .from("batches")
        .select("id, morning_signin_time, extended");

    const map = new Map<number, BatchLateInfo>();
    if (error || !data) return map;

    for (const row of data) {
        map.set(row.id, {
            morningSigninTime: row.morning_signin_time || "07:30",
            extended: !!row.extended,
        });
    }
    return map;
}

function batchForPrefect(
    prefect: { batch_id?: number | null },
    batchMap: Map<number, BatchLateInfo>
): BatchLateInfo | null {
    const id = prefect.batch_id;
    if (id == null) return null;
    return batchMap.get(id) ?? null;
}

const DATE_YMD_RE = /^\d{4}-\d{2}-\d{2}$/;

/** Inclusive date range; a null endDate means the suspension is ongoing. */
type SuspensionRange = { startDate: string; endDate: string | null };

/**
 * Load every suspension keyed by prefect id.
 * Soft-fails to an empty map if prefect_suspensions isn't migrated yet, so
 * attendance pages keep working (nobody is treated as suspended).
 */
async function loadSuspensionMap(): Promise<Map<number, SuspensionRange[]>> {
    const map = new Map<number, SuspensionRange[]>();
    const { data, error } = await supabase
        .from("prefect_suspensions")
        .select("prefect_id, start_date, end_date");

    if (error) {
        console.error(
            "prefect_suspensions query failed (is the migration applied?):",
            error.message
        );
        return map;
    }

    for (const row of data || []) {
        const list = map.get(row.prefect_id) || [];
        list.push({ startDate: row.start_date, endDate: row.end_date ?? null });
        map.set(row.prefect_id, list);
    }
    return map;
}

function isSuspendedOn(
    prefectId: number,
    date: string,
    suspensionMap: Map<number, SuspensionRange[]>
): boolean {
    return (suspensionMap.get(prefectId) || []).some(
        (s) => s.startDate <= date && (s.endDate === null || s.endDate >= date)
    );
}

/**
 * Late excusals granted on the spot, as a set of "prefectId:YYYY-MM-DD".
 * Pass a date to load just that day. Soft-fails to an empty set if
 * late_excusals isn't migrated yet.
 */
async function loadLateExcusals(date?: string): Promise<Set<string>> {
    let query = supabase.from("late_excusals").select("prefect_id, date");
    if (date) query = query.eq("date", date);

    const { data, error } = await query;
    if (error) {
        console.error(
            "late_excusals query failed (is the migration applied?):",
            error.message
        );
        return new Set();
    }
    return new Set((data || []).map((r: any) => `${r.prefect_id}:${r.date}`));
}

function rangesOverlap(a: SuspensionRange, b: SuspensionRange): boolean {
    return (
        a.startDate <= (b.endDate ?? "9999-12-31") &&
        b.startDate <= (a.endDate ?? "9999-12-31")
    );
}

/** Normalize and validate a list of prefect ids from a request body. */
function parsePrefectIds(raw: unknown): number[] | null {
    if (!Array.isArray(raw)) return null;
    const ids: number[] = [];
    const seen = new Set<number>();
    for (const item of raw) {
        const n = Number(item);
        if (!Number.isInteger(n) || n <= 0 || seen.has(n)) continue;
        seen.add(n);
        ids.push(n);
    }
    return ids;
}

/**
 * Assign prefects exclusively to a batch: clear batch_id for anyone
 * currently in this batch but not in prefectIds, then set batch_id for
 * the new member set (moving them off any other batch).
 */
async function setBatchMembers(
    batchId: number,
    prefectIds: number[]
): Promise<string | null> {
    if (prefectIds.length > 0) {
        const { data: found, error: findErr } = await supabase
            .from("prefects")
            .select("id")
            .in("id", prefectIds);
        if (findErr) return findErr.message;
        if ((found || []).length !== prefectIds.length) {
            return "One or more prefect ids were not found";
        }
    }

    const { error: clearErr } = await supabase
        .from("prefects")
        .update({ batch_id: null })
        .eq("batch_id", batchId);
    if (clearErr) return clearErr.message;

    if (prefectIds.length === 0) return null;

    const { error: assignErr } = await supabase
        .from("prefects")
        .update({ batch_id: batchId })
        .in("id", prefectIds);
    if (assignErr) return assignErr.message;

    return null;
}

async function fetchBatchWithMembers(batchId: number): Promise<any | null> {
    const { data: batch, error } = await supabase
        .from("batches")
        .select("*")
        .eq("id", batchId)
        .maybeSingle();
    if (error || !batch) return null;

    const { data: members } = await supabase
        .from("prefects")
        .select("id, name, class, code, pin, registered, batch_id, created_at")
        .eq("batch_id", batchId)
        .order("name", { ascending: true });

    return serializeBatch(batch, members || []);
}

function serializeBatch(batch: any, members: any[] = []) {
    return {
        id: batch.id,
        name: batch.name,
        morningSigninTime: batch.morning_signin_time,
        extended: !!batch.extended,
        createdAt: batch.created_at,
        members,
        memberCount: members.length,
    };
}

// ---------------------------------------------------------
// Device registration / handshake
// ---------------------------------------------------------

/**
 * Remember (or refresh) a device that contacted us.
 *
 * The device only sends its full handshake (GET /iclock/cdata?options=all)
 * when it boots, so a server restart would otherwise leave the device
 * "unknown" until the next reboot. The device polls /iclock/getrequest
 * every few seconds, so we also register it there.
 */
function registerDevice(req: Request, sn: string) {
    if (!sn) return;

    devices.set(sn, {
        serialNumber: sn,
        lastSeen: new Date(),
        ip: req.ip
    });
}

app.all("/iclock/cdata", async (req: Request, res: Response) => {
    const sn = String(req.query.SN || "");
    const table = String(req.query.table || "");

    console.log("\n========================================");
    console.log("ZKTECO REQUEST");
    console.log("========================================");
    console.log("Method :", req.method);
    console.log("Device :", sn);
    console.log("Table  :", table);
    console.log("URL    :", req.originalUrl);
    console.log("IP     :", req.ip);

    registerDevice(req, sn);

    // -----------------------------------------------------
    // Device time sync
    //
    // The device asks for the correct time with
    //   GET /iclock/cdata?SN=...&type=time
    // whenever it (re)connects and then periodically at the
    // SyncTime interval we advertise in the options handshake.
    // The answer must be Time=<YYYY-MM-DDThh:mm:ss><±hh:mm>.
    //
    // TimeZone in the handshake (minutes east of UTC) must match
    // this offset. Without TimeZone=330 the K40 Pro treats the zone
    // as UTC+05:00 and sets its clock 30 minutes early.
    // -----------------------------------------------------

    if (String(req.query.type || "").toLowerCase() === "time") {
        console.log("Type   : Device time sync request");

        // Sri Lankan wall-clock time with its +05:30 offset.
        const sl = new Date(Date.now() + 5.5 * 3600000);
        const slTime = sl.toISOString().replace("T", " ").substring(0, 19);
        const timeResponse = `Time=${slTime.replace(" ", "T")}+05:30`;

        console.log("Time response:", timeResponse);

        res.type("text/plain");
        res.send(timeResponse);
        return;
    }

    // -----------------------------------------------------
    // Initial handshake
    // -----------------------------------------------------

    if (!table) {
        console.log("Type   : Device handshake / information");

        console.log("Body:");
        console.log(req.body);

        /**
         * This response tells the device that the ADMS server
         * is alive and provides configuration information.
         *
         * SyncTime (seconds) tells the device how often to re-request
         * the time via the type=time endpoint above.
         *
         * TimeZone is minutes east of UTC (330 = Sri Lanka UTC+05:30).
         * The K40 Pro expects an integer minute offset here — fractional
         * hour forms like 5.5 are truncated to 5 and leave the RTC
         * 30 minutes early.
         *
         * ATTLOGSTAMP must be the last Stamp we acknowledged for this
         * device. Hardcoding 9999 (or 0 on every reconnect) makes the
         * device dump historical ATTLOG again.
         */
        const attlogStamp = await getAttlogStamp(sn);

        res.type("text/plain");

        res.send(
`GET OPTION FROM: ${sn}
STAMP=${attlogStamp}
ATTLOGSTAMP=${attlogStamp}
OPERLOGStamp=9999
ATTPHOTOStamp=9999
ErrorDelay=30
Delay=10
TransTimes=00:00;23:59
TransInterval=1
TransFlag=TransData AttLog\tOpLog\tEnrollUser\tChgUser\tEnrollFP\tChgFP\tFPImag
Realtime=1
SyncTime=300
TimeZone=330
Encrypt=None
0`
        );

        console.log("Handshake response sent. ATTLOGSTAMP=", attlogStamp);

        return;
    }

    // -----------------------------------------------------
    // ATTLOG
    // -----------------------------------------------------

    if (table.toUpperCase() === "ATTLOG") {
        await handleAttendance(req, res, sn);
        return;
    }

    // -----------------------------------------------------
    // USERINFO
    // -----------------------------------------------------

    if (table.toUpperCase() === "USERINFO") {
        handleUserInfo(req, res, sn);
        return;
    }

    // -----------------------------------------------------
    // OPERLOG
    // -----------------------------------------------------

    if (table.toUpperCase() === "OPERLOG") {
        handleOperationLog(req, res, sn);
        return;
    }

    console.log("Unknown table:", table);
    console.log("Body:", req.body);

    res.type("text/plain");
    res.send("OK: 0");
});

// ---------------------------------------------------------
// ATTLOG handler
// ---------------------------------------------------------

async function handleAttendance(
    req: Request,
    res: Response,
    deviceSN: string
) {
    const body = String(req.body || "");
    const uploadStamp = String(req.query.Stamp || req.query.stamp || "").trim();

    console.log("\n----------------------------------------");
    console.log("ATTENDANCE EVENT");
    console.log("----------------------------------------");

    console.log("Raw data:");
    console.log(body);
    if (uploadStamp) {
        console.log("Stamp  :", uploadStamp);
    }

    const lines = body
        .split(/\r?\n/)
        .map(line => line.trim())
        .filter(Boolean);

    let processed = 0;

    for (const line of lines) {

        /**
         * Typical ADMS ATTLOG:
         *
         * PIN
         * Timestamp
         * Status
         * VerifyMode
         * WorkCode
         * Reserved
         * Reserved
         *
         * Example:
         *
         * 1001  2026-08-30 08:31:42  0  1
         */

        const fields = line.split("\t");

        if (fields.length < 2) {
            console.log("Invalid ATTLOG line:", line);
            continue;
        }

        const pin = fields[0].trim();
        const deviceTimestamp = fields[1]?.trim() || "";
        const status = fields[2]?.trim() || "";
        const verifyMode = fields[3]?.trim() || "";
        const workCode = fields[4]?.trim() || "";
        const { timestamp, date: datePart, time: timePart } =
            resolveAttendanceTimestamp(deviceTimestamp);

        const event: AttendanceEvent = {
            PIN: pin,
            timestamp,
            status,
            verifyMode,
            workCode,
            deviceSN
        };

        processed++;

        console.log("\n========================================");
        console.log("FINGERPRINT / ATTENDANCE DETECTED");
        console.log("========================================");

        console.log("Device SN :", deviceSN);
        console.log("User PIN  :", pin);
        console.log("Timestamp :", timestamp);
        if (deviceTimestamp && deviceTimestamp !== timestamp) {
            console.log("Device TS :", deviceTimestamp, "(unparsed; used server time)");
        }
        console.log("Status    :", status);
        console.log("Verify    :", getVerificationMethod(verifyMode));
        console.log("Work Code :", workCode || "(none)");

        attendanceLog.push(event);

        // -------------------------------------------------
        // Persist to database
        // -------------------------------------------------

        const user = users.get(pin);
        // Try: in-memory cache first, then prefects table, then null
        let name: string | null = user?.Name || null;
        if (!name) {
            const { data: prefectRow } = await supabase
                .from("prefects")
                .select("name")
                .eq("pin", pin)
                .maybeSingle();
            name = prefectRow?.name || null;
        }

        const { data: existing } = await supabase
            .from("attendance_records")
            .select("id")
            .eq("pin", pin)
            .eq("timestamp", timestamp)
            .eq("device_sn", deviceSN)
            .maybeSingle();

        if (existing) {
            console.log("Duplicate punch ignored:", pin, timestamp);
        } else {
            const { error: insertError } = await supabase
                .from("attendance_records")
                .insert({
                    pin,
                    name,
                    timestamp,
                    date: datePart,
                    time: timePart,
                    status,
                    verify_mode: verifyMode,
                    device_sn: deviceSN
                });

            if (insertError) {
                // Unique (pin, timestamp, device_sn) — race with another insert.
                const code = (insertError as { code?: string }).code;
                if (code === "23505" || /duplicate|unique/i.test(insertError.message)) {
                    console.log("Duplicate punch ignored:", pin, timestamp);
                } else {
                    console.error("Failed to insert attendance record:", insertError.message);
                }
            }
        }

        // -------------------------------------------------
        // Find user information
        // -------------------------------------------------

        if (user) {

            console.log("\nUSER INFORMATION");
            console.log("----------------------------------------");

            printUser(user);

        } else {

            console.log("\nUSER INFORMATION");
            console.log("----------------------------------------");
            console.log("User is not currently cached.");

            console.log(
                `Requesting USERINFO for PIN ${pin} from device...`
            );

            queueCommand(
                deviceSN,
                `DATA QUERY USERINFO PIN=${pin}`
            );
        }

        console.log("\n========================================\n");
    }

    // Advance the per-device watermark so the next handshake does not
    // trigger a full historical ATTLOG dump.
    if (uploadStamp) {
        await setAttlogStamp(deviceSN, uploadStamp);
    }

    res.type("text/plain");
    res.send(`OK: ${processed}`);
}

// ---------------------------------------------------------
// USERINFO handler
// ---------------------------------------------------------

function handleUserInfo(
    req: Request,
    res: Response,
    deviceSN: string
) {
    const body = String(req.body || "");

    console.log("\n----------------------------------------");
    console.log("USERINFO RECEIVED");
    console.log("----------------------------------------");

    console.log("Device:", deviceSN);

    const lines = body
        .split(/\r?\n/)
        .map(line => line.trim())
        .filter(Boolean);

    let processed = 0;

    for (const line of lines) {

        const user = parseUserInfo(line);

        if (!user.PIN) {
            console.log("USERINFO without PIN:");
            console.log(line);
            continue;
        }

        users.set(user.PIN, user);

        deviceUserUploads.push({ deviceSN, at: Date.now(), user });
        if (deviceUserUploads.length > 10000) {
            deviceUserUploads.splice(0, deviceUserUploads.length - 10000);
        }

        processed++;

        console.log("\nUser stored:");
        printUser(user);
    }

    res.type("text/plain");
    res.send(`OK: ${processed}`);
}

// ---------------------------------------------------------
// Parse USERINFO
// ---------------------------------------------------------

function parseUserInfo(line: string): ZKUser {

    /**
     * Example:
     *
     * PIN=1001
     * Name=John Smith
     * Pri=0
     * Passwd=
     * Card=
     * Grp=1
     * TZ=0000000100000000
     * Verify=0
     * ViceCard=
     */

    const fields = parseKeyValueFields(line);

    return fields as ZKUser;
}

// ---------------------------------------------------------
// OPERLOG handler
// ---------------------------------------------------------

async function handleOperationLog(
    req: Request,
    res: Response,
    deviceSN: string
) {
    const body = String(req.body || "");

    console.log("\n----------------------------------------");
    console.log("OPERATION LOG");
    console.log("----------------------------------------");

    console.log(body);

    const lines = body
        .split(/\r?\n/)
        .map(line => line.trim())
        .filter(Boolean);

    let processed = 0;

    for (const line of lines) {

        /**
         * Some ZKTeco devices send:
         *
         * USER PIN=1001 Name=John Smith ...
         *
         * or:
         *
         * FP PIN=1001 FID=0 Size=...
         */

        if (line.startsWith("USER ")) {

            const userData = line.substring(5).trim();

            const user = parseUserInfo(userData);

            if (user.PIN) {
                users.set(user.PIN, user);

                console.log("\nUser updated from OPERLOG:");

                printUser(user);
            }

            processed++;
        }

        else if (line.startsWith("FP ")) {

            const fingerprintData = parseKeyValueFields(
                line.substring(3).trim()
            );

            console.log("\nFingerprint template event:");
            console.log("PIN :", fingerprintData.PIN);
            console.log("FID :", fingerprintData.FID);
            console.log("Size:", fingerprintData.Size);
            console.log("Valid:", fingerprintData.Valid);

            /**
             * IMPORTANT:
             *
             * We intentionally do NOT print TMP.
             *
             * TMP contains the actual biometric fingerprint
             * template and should not be dumped into logs.
             */
            console.log(
                "Fingerprint template received:", fingerprintData.TMP ? "YES" : "NO"
            );

            // Mark the prefect as registered now that the device confirmed
            // a fingerprint template was actually stored.
            if (fingerprintData.PIN) {
                const { error: updateErr } = await supabase
                    .from("prefects")
                    .update({ registered: true })
                    .eq("pin", fingerprintData.PIN);

                if (updateErr) {
                    console.error("Failed to mark prefect as registered:", updateErr);
                } else {
                    console.log(`Prefect with PIN ${fingerprintData.PIN} marked as registered`);
                }
            }

            processed++;
        }
    }

    res.type("text/plain");
    res.send(`OK: ${processed}`);
}

// ---------------------------------------------------------
// Print user information
// ---------------------------------------------------------

function printUser(user: ZKUser) {

    console.log("PIN       :", user.PIN);
    console.log("Name      :", user.Name || "(none)");
    console.log("Privilege :", user.Pri ?? user.Privilege ?? "(none)");
    console.log("Password  :", user.Passwd || "(none)");
    console.log("Card      :", user.Card || "(none)");
    console.log("Group     :", user.Grp || "(none)");
    console.log("Timezone  :", user.TZ || "(none)");
    console.log("Verify    :", user.Verify || "(none)");
    console.log("Vice Card :", user.ViceCard || "(none)");

    // Print any additional fields that the device sends.
    const knownFields = new Set([
        "PIN",
        "Name",
        "Pri",
        "Privilege",
        "Passwd",
        "Card",
        "Grp",
        "TZ",
        "Verify",
        "ViceCard"
    ]);

    const additionalFields = Object.entries(user)
        .filter(([key]) => !knownFields.has(key));

    if (additionalFields.length > 0) {

        console.log("\nAdditional fields:");

        for (const [key, value] of additionalFields) {
            console.log(`  ${key}: ${value}`);
        }
    }
}

// ---------------------------------------------------------
// Verification mode
// ---------------------------------------------------------

function getVerificationMethod(mode: string): string {

    switch (mode) {

        case "0":
            return "Password";

        case "1":
            return "Fingerprint";

        case "2":
            return "Card";

        case "3":
            return "Face";

        case "4":
            return "Fingerprint + Password";

        default:
            return `Unknown (${mode})`;
    }
}

// ---------------------------------------------------------
// Device command queue
// ---------------------------------------------------------

function queueCommand(deviceSN: string, command: string): number {
    let queue = commandQueues.get(deviceSN);

    if (!queue) {
        queue = [];
        commandQueues.set(deviceSN, queue);
    }

    commandIdCounter += 1;
    const id = commandIdCounter;
    queue.push({ id, command });
    pendingCommandById.set(id, {
        deviceSN,
        command,
        queuedAt: new Date().toISOString(),
    });

    console.log("\nCommand queued:");
    console.log("Device :", deviceSN);
    console.log("ID     :", id);
    console.log("Command:", command);

    return id;
}

async function persistPendingDeviceDeletes() {
    const value = JSON.stringify([...pendingDeviceDeletes]);
    const { error } = await supabase.from("settings").upsert({
        key: PENDING_DEVICE_DELETES_KEY,
        value,
        updated_at: new Date().toISOString(),
    });
    if (error) {
        console.error("Failed to persist pending device deletes:", error.message);
    }
}

async function loadPendingDeviceDeletes() {
    const { data, error } = await supabase
        .from("settings")
        .select("value")
        .eq("key", PENDING_DEVICE_DELETES_KEY)
        .maybeSingle();

    if (error) {
        console.error("Failed to load pending device deletes:", error.message);
        return;
    }

    if (!data?.value) return;

    try {
        const pins = JSON.parse(data.value);
        if (!Array.isArray(pins)) return;
        for (const pin of pins) {
            if (pin != null && String(pin).trim()) {
                pendingDeviceDeletes.add(String(pin).trim());
            }
        }
        if (pendingDeviceDeletes.size > 0) {
            console.log(
                `Loaded ${pendingDeviceDeletes.size} pending device user delete(s)`
            );
        }
    } catch (err) {
        console.error("Invalid pending_device_deletes value:", err);
    }
}

function enqueueDeviceUserDelete(deviceSN: string, pin: string) {
    const cmd = `DATA DELETE USERINFO PIN=${pin}`;
    const queue = commandQueues.get(deviceSN) || [];
    if (queue.some((entry) => entry.command === cmd)) return;
    queueCommand(deviceSN, cmd);
}

/**
 * Remove a user (and fingerprint templates) from the ZKTeco device.
 * Always records the PIN as pending so the delete still happens if the
 * device is offline or the server restarts before the next poll.
 */
function removeUserFromDevice(pin: string) {
    const normalized = String(pin).trim();
    if (!normalized) return;

    pendingDeviceDeletes.add(normalized);
    void persistPendingDeviceDeletes();

    const deviceList = Array.from(devices.values());
    if (deviceList.length === 0) {
        console.log(
            `No device online — pending fingerprint delete for PIN ${normalized}`
        );
        return;
    }

    for (const device of deviceList) {
        enqueueDeviceUserDelete(device.serialNumber, normalized);
    }
}

function flushPendingDeviceDeletes(deviceSN: string) {
    if (!deviceSN || pendingDeviceDeletes.size === 0) return;
    for (const pin of pendingDeviceDeletes) {
        enqueueDeviceUserDelete(deviceSN, pin);
    }
}

function markDeviceDeleteSent(command: string) {
    const match = command.match(/^DATA DELETE USERINFO PIN=(\S+)/);
    if (!match) return;
    const pin = match[1];
    if (!pendingDeviceDeletes.delete(pin)) return;
    void persistPendingDeviceDeletes();
    console.log(`Pending device delete cleared for PIN ${pin}`);
}

// ---------------------------------------------------------
// K40 polls this endpoint for commands
// ---------------------------------------------------------

app.get("/iclock/getrequest", (req: Request, res: Response) => {

    const sn = String(req.query.SN || "");

    // The device polls this endpoint continuously, so treat a poll as
    // proof the device is alive and reachable.
    registerDevice(req, sn);

    // Re-queue any deletes that were requested while the device was offline
    // (or before this server process started).
    flushPendingDeviceDeletes(sn);

    console.log("\n----------------------------------------");
    console.log("DEVICE COMMAND POLL");
    console.log("----------------------------------------");

    console.log("Device:", sn);

    const queue = commandQueues.get(sn);

    if (!queue || queue.length === 0) {

        console.log("No commands waiting.");

        res.type("text/plain");
        res.send("OK");

        return;
    }

    /**
     * Send one command at a time.
     *
     * ZKTeco expects:
     *
     * C:<command ID>:<command>
     *
     * Command IDs must be simple integers (assigned at queue time).
     */

    const entry = queue.shift()!;
    markDeviceDeleteSent(entry.command);

    const response = `C:${entry.id}:${entry.command}\n`;

    console.log("Sending command:");
    console.log(response);

    res.type("text/plain");
    res.send(response);
});

// ---------------------------------------------------------
// Device command result
// ---------------------------------------------------------

app.post("/iclock/devicecmd", (req: Request, res: Response) => {

    const sn = String(req.query.SN || "");

    // A command result proves the device is alive.
    registerDevice(req, sn);

    console.log("\n----------------------------------------");
    console.log("DEVICE COMMAND RESULT");
    console.log("----------------------------------------");

    console.log("Device:", sn);
    console.log("Body:");
    console.log(req.body);

    // /iclock routes use a text parser, so req.body is a plain string
    // like "ID=1&Return=0&CMD=DATA" (possibly several lines when the
    // device confirms multiple commands at once).
    const raw = typeof req.body === "string" ? req.body : String(req.body || "");
    const lines = raw.split(/\r?\n/);

    for (const line of lines) {
        const trimmed = line.trim();
        if (!trimmed) continue;

        const params = new URLSearchParams(trimmed);
        const id = params.get("ID") || "";
        const returnCode = params.get("Return") ?? "";
        const cmd = params.get("CMD") || "";
        const pending = id ? pendingCommandById.get(Number(id)) : undefined;
        if (pending) pendingCommandById.delete(Number(id));

        deviceCommandResults.unshift({
            deviceSN: sn,
            id,
            command: cmd,
            queuedCommand: pending?.command,
            returnCode,
            cmd: cmd,
            // Full body so multi-line payloads (e.g. SHELL output or the
            // INFO option list) are visible when debugging.
            body: trimmed,
            at: new Date().toISOString(),
        });
        // Keep only the most recent results.
        if (deviceCommandResults.length > 50) deviceCommandResults.pop();

        console.log(
            `  Result ID=${id} Return=${returnCode} CMD=${cmd}` +
                (pending ? ` ← ${pending.command}` : "")
        );
    }

    res.type("text/plain");
    res.send("OK");
});

/**
 * GET /api/debug/device-results
 *
 * Returns the most recent command results reported by devices via
 * POST /iclock/devicecmd. Return=0 means the device accepted and
 * executed the command; anything else means it rejected it.
 */
app.get("/api/debug/device-results", (_req: Request, res: Response) => {
    res.json({ count: deviceCommandResults.length, results: deviceCommandResults });
});

// ---------------------------------------------------------
// REST API – consumed by the Next.js frontend
// ---------------------------------------------------------

/**
 * GET /api/attendance
 *
 * Returns attendance events for house prefects only.
 * Optional query params:
 *   ?date=YYYY-MM-DD  – filter to a specific day (Sri Lankan time)
 *   ?pin=NNNN         – filter to a specific user PIN
 *
 * Each event includes `late` for morning scans (batch + gate / extended rules;
 * otherwise late after 07:00; suspended prefects 15 minutes earlier), plus
 * `suspended` and the morning `deadline` that applied.
 */
app.get("/api/attendance", async (req: Request, res: Response) => {
    const dateFilter = String(req.query.date || "");
    const pinFilter = String(req.query.pin || "");

    const batchMap = await loadBatchMap();
    const suspensionMap = await loadSuspensionMap();
    const lateExcusals = await loadLateExcusals(dateFilter || undefined);

    // Fetch prefects so we only return house prefect attendance and can
    // resolve batch / gate-duty late cutoffs by prefect id.
    const { data: prefectRows, error: prefectErr } = await supabase
        .from("prefects")
        .select("id, pin, batch_id");

    if (prefectErr) {
        res.status(500).json({ error: prefectErr.message });
        return;
    }

    const prefectByPin = new Map(
        (prefectRows || []).map((r: any) => [r.pin, r])
    );

    // Gate assignments keyed by "dayOfWeek:prefectId"
    const { data: dutyRows, error: dutyErr } = await supabase
        .from("gate_sheet")
        .select("prefect_id, day_of_week");

    if (dutyErr) {
        res.status(500).json({ error: dutyErr.message });
        return;
    }

    const gateDutyKeys = new Set(
        (dutyRows || []).map(
            (r: any) => `${r.day_of_week}:${r.prefect_id}`
        )
    );

    let records: any[];
    try {
        records = await fetchAllRows((from, to) => {
            let query = supabase
                .from("attendance_records")
                .select("*")
                .order("timestamp", { ascending: false })
                .range(from, to);

            if (dateFilter) {
                query = query.eq("date", dateFilter);
            }

            if (pinFilter) {
                query = query.eq("pin", pinFilter);
            }

            return query;
        });
    } catch (err: any) {
        res.status(500).json({ error: err.message || String(err) });
        return;
    }

    let eventWindows: SpecialEventWindow[] = [];
    try {
        eventWindows = await loadSpecialEventWindows();
    } catch (err: any) {
        res.status(500).json({ error: err.message || String(err) });
        return;
    }

    // Filter to house prefects only; event-window punches belong on
    // /events, not the daily live log.
    const prefectRecords = records.filter((row: any) =>
        prefectByPin.has(row.pin) && !isSpecialEventPunch(row.timestamp, eventWindows)
    );

    // Enrich with user names from the in-memory cache
    res.json({
        count: prefectRecords.length,
        events: prefectRecords.map((row: any) => {
            const user = users.get(row.pin);
            const prefect = prefectByPin.get(row.pin)!;
            const dow = dayOfWeekForDate(row.date);
            const hasGateAssignment = gateDutyKeys.has(
                `${dow}:${prefect.id}`
            );
            const batch = batchForPrefect(prefect, batchMap);
            const suspended = isSuspendedOn(prefect.id, row.date, suspensionMap);
            const isMorning = classifySignInSlot(row.time) === "morning";
            const rawLate = isMorningScanLate(row.time, hasGateAssignment, batch, suspended);
            const lateExcused = rawLate && lateExcusals.has(`${prefect.id}:${row.date}`);
            return {
                pin: row.pin,
                name: row.name || user?.Name || null,
                timestamp: row.timestamp,
                status: row.status,
                verifyMode: row.verify_mode,
                verifyMethod: getVerificationMethod(row.verify_mode),
                workCode: row.work_code || null,
                deviceSN: row.device_sn,
                late: rawLate && !lateExcused,
                lateExcused,
                suspended,
                deadline: isMorning
                    ? morningLateThreshold(hasGateAssignment, batch, suspended)
                    : null,
            };
        }),
    });
});

/**
 * GET /api/attendance/dates
 *
 * Returns distinct dates that have at least one prefect attendance record.
 * A prefect is any user whose PIN matches a row in the prefects table.
 */
app.get("/api/attendance/dates", async (_req: Request, res: Response) => {
    // Fetch all prefect pins
    const { data: prefectRows, error: prefectErr } = await supabase
        .from("prefects")
        .select("pin");

    if (prefectErr) {
        res.status(500).json({ error: prefectErr.message });
        return;
    }

    const pinSet = new Set((prefectRows || []).map((r) => r.pin));
    const idToPin = new Map((prefectRows || []).map((r: any) => [r.id, r.pin]));

    let eventWindows: SpecialEventWindow[] = [];
    try {
        eventWindows = await loadSpecialEventWindows();
    } catch (err: any) {
        res.status(500).json({ error: err.message || String(err) });
        return;
    }

    // Fetch all distinct dates with attendance records (paged — table can
    // exceed Supabase's default 1000-row response cap).
    let allRecords: { date: string; pin: string; timestamp: string }[];
    try {
        allRecords = await fetchAllRows((from, to) =>
            supabase
                .from("attendance_records")
                .select("date, pin, timestamp")
                .range(from, to)
        );
    } catch (err: any) {
        res.status(500).json({ error: err.message || String(err) });
        return;
    }

    // Group raw scans by date (prefects only). Event-window punches
    // are not daily attendance dates.
    const dateMap = new Map<string, { pins: Set<string>; raw: number }>();
    for (const row of allRecords) {
        if (!pinSet.has(row.pin)) continue;
        if (isSpecialEventPunch(row.timestamp, eventWindows)) continue;
        let bucket = dateMap.get(row.date);
        if (!bucket) {
            bucket = { pins: new Set(), raw: 0 };
            dateMap.set(row.date, bucket);
        }
        bucket.pins.add(row.pin);
        bucket.raw++;
    }

    // A date is also an attendance date if its gate attendance was saved,
    // even when no fingerprint was scanned that day.
    const { data: gateRows, error: gateErr } = await supabase
        .from("gate_attendance")
        .select("date, prefect_id")
        .eq("saved", true);

    if (gateErr) {
        res.status(500).json({ error: gateErr.message });
        return;
    }

    const gateMap = new Map<string, { pins: Set<string>; hasGate: boolean }>();
    for (const row of gateRows || []) {
        let bucket = gateMap.get(row.date);
        if (!bucket) {
            bucket = { pins: new Set(), hasGate: true };
            gateMap.set(row.date, bucket);
        }
        // Translate prefect db-id to its PIN so raw scans and gate rows
        // can be counted as the same person
        bucket.pins.add(String(idToPin.get(row.prefect_id) ?? row.prefect_id));
    }

    // Same for saved 11:15 / 1:30 slot attendance.
    // Soft-fail if the migration hasn't been applied yet so the dates
    // list still works from fingerprint + gate attendance alone.
    const { data: slotAttRows, error: slotAttListErr } = await supabase
        .from("slot_attendance")
        .select("date, prefect_id")
        .eq("saved", true);

    if (slotAttListErr) {
        console.error(
            "slot_attendance list query failed (is the migration applied?):",
            slotAttListErr.message
        );
    }

    for (const row of slotAttListErr ? [] : slotAttRows || []) {
        let bucket = gateMap.get(row.date);
        if (!bucket) {
            bucket = { pins: new Set(), hasGate: true };
            gateMap.set(row.date, bucket);
        }
        bucket.pins.add(String(idToPin.get(row.prefect_id) ?? row.prefect_id));
    }

    const allDates = new Set([...dateMap.keys(), ...gateMap.keys()]);

    const result = Array.from(allDates)
        .map((date) => {
            const raw = dateMap.get(date);
            const gate = gateMap.get(date);
            const pins = new Set<string>([...(raw?.pins || []), ...(gate?.pins || [])]);
            return {
                date,
                prefectCount: pins.size,
                totalRecords: raw?.raw || 0,
                hasGate: !!gate?.hasGate,
            };
        })
        .filter((d) => d.prefectCount > 0)
        .sort((a, b) => b.date.localeCompare(a.date));

    res.json({ dates: result });
});

/**
 * GET /api/attendance/date/:date
 *
 * Everything the Attendance detail page needs for one day:
 *   - slots: morning / 11:15 / 1:30 sign-ins (earliest scan per prefect per slot)
 *            with 'late' already computed for the morning slot
 *   - gate:  all prefects with saved status (or null), gateAssignment
 *            (MG/PG/PBG for this weekday), signedIn, and gateSaved
 *   - slotAttendance: Present/Absent for second (11:15) and third (1:30)
 *   - dayOfWeek: 1=Mon ... 7=Sun for this date
 *   - batches: id/name/morningSigninTime/extended for UI copy
 */
app.get("/api/attendance/date/:date", async (req: Request, res: Response) => {
    const date = String(req.params.date || "");

    if (!date || !/^\d{4}-\d{2}-\d{2}$/.test(date)) {
        res.status(400).json({ error: "Invalid date format. Use YYYY-MM-DD." });
        return;
    }

    const batchMap = await loadBatchMap();
    const suspensionMap = await loadSuspensionMap();
    const lateExcusals = await loadLateExcusals(date);

    const { data: batchRows } = await supabase
        .from("batches")
        .select("id, name, morning_signin_time, extended")
        .order("name", { ascending: true });

    // Fetch all prefects (gate list shows every prefect, sorted by name)
    const { data: prefectRows, error: prefectErr } = await supabase
        .from("prefects")
        .select("*")
        .order("name", { ascending: true });

    if (prefectErr) {
        res.status(500).json({ error: prefectErr.message });
        return;
    }

    const prefects = prefectRows || [];
    const prefectByPin = new Map(prefects.map((p: any) => [p.pin, p]));

    // Weekday for this calendar date (1 = Mon ... 7 = Sun). Gate sheet
    // only stores Mon–Fri (1–5). Loaded before slots so morning late
    // can use the batch / gate-duty vs 07:00 cutoff.
    const dayOfWeek = dayOfWeekForDate(date);

    const gateAssignmentByPrefect = new Map<number, string>();
    if (dayOfWeek >= 1 && dayOfWeek <= 5) {
        const { data: dutyRows, error: dutyErr } = await supabase
            .from("gate_sheet")
            .select("prefect_id, assignment")
            .eq("day_of_week", dayOfWeek);

        if (dutyErr) {
            res.status(500).json({ error: dutyErr.message });
            return;
        }

        for (const row of dutyRows || []) {
            gateAssignmentByPrefect.set(row.prefect_id, row.assignment);
        }
    }

    // Fetch all records for this date (ascending so the earliest scan wins
    // per slot). Must page — a flooded day can exceed the 1000-row cap and
    // otherwise drop later 11:15 / 1:30 punches.
    let rows: any[];
    try {
        rows = await fetchAllRows((from, to) =>
            supabase
                .from("attendance_records")
                .select("*")
                .eq("date", date)
                .order("time", { ascending: true })
                .range(from, to)
        );
    } catch (err: any) {
        res.status(500).json({ error: err.message || String(err) });
        return;
    }

    const slots: Record<SignInSlot, any[]> = { morning: [], second: [], third: [] };
    const seen: Record<SignInSlot, Set<string>> = {
        morning: new Set(),
        second: new Set(),
        third: new Set(),
    };

    let eventWindows: SpecialEventWindow[] = [];
    try {
        eventWindows = await loadSpecialEventWindows();
    } catch (err: any) {
        res.status(500).json({ error: err.message || String(err) });
        return;
    }

    for (const row of rows) {
        const prefect: any = prefectByPin.get(row.pin);
        if (!prefect) continue; // only house prefects
        if (isSpecialEventPunch(row.timestamp, eventWindows)) continue;

        const slot = classifySignInSlot(row.time);
        if (seen[slot].has(row.pin)) continue; // one sign-in per slot per prefect
        seen[slot].add(row.pin);

        const hasGateAssignment = gateAssignmentByPrefect.has(prefect.id);
        const batch = batchForPrefect(prefect, batchMap);
        const suspended = isSuspendedOn(prefect.id, date, suspensionMap);
        const rawLate = slot === "morning"
            && isMorningScanLate(row.time, hasGateAssignment, batch, suspended);
        const lateExcused = rawLate && lateExcusals.has(`${prefect.id}:${date}`);
        slots[slot].push({
            prefectId: prefect.id,
            pin: row.pin,
            name: row.name || prefect.name || `User ${row.pin}`,
            class: prefect.class || null,
            code: prefect.code || null,
            registered: !!prefect.registered,
            batchId: prefect.batch_id ?? null,
            time: row.time,
            late: rawLate && !lateExcused,
            lateExcused,
            suspended,
            deadline: slot === "morning"
                ? morningLateThreshold(hasGateAssignment, batch, suspended)
                : null,
        });
    }

    // Saved gate-attendance rows for this date
    const { data: gateRows, error: gateErr } = await supabase
        .from("gate_attendance")
        .select("*")
        .eq("date", date);

    if (gateErr) {
        res.status(500).json({ error: gateErr.message });
        return;
    }

    const gateList = gateRows || [];
    const gateByPrefect = new Map(gateList.map((g: any) => [g.prefect_id, g]));
    const gateSaved = gateList.length > 0 && gateList.every((g: any) => g.saved);

    // Prefects who signed in late for the morning session should default
    // to "Late" when the gate attendance tab is opened for this date.
    const morningLateByPin = new Map<string, boolean>();
    for (const m of slots.morning) {
        morningLateByPin.set(m.pin, !!m.late);
    }

    // Prefects who scanned in any daily slot are treated as "signed in"
    // for gate-duty filtering on the gate attendance tabs.
    const signedInPins = new Set<string>([
        ...slots.morning.map((e: any) => e.pin),
        ...slots.second.map((e: any) => e.pin),
        ...slots.third.map((e: any) => e.pin),
    ]);

    const gateEntries = prefects.map((p: any) => ({
        prefectId: p.id,
        pin: p.pin,
        name: p.name,
        class: p.class || null,
        code: p.code || null,
        registered: !!p.registered,
        batchId: p.batch_id ?? null,
        status: gateByPrefect.get(p.id)?.status || null,
        // Used by the web app as the pre-filled mark for unsaved days.
        // Latecomers default to Late; everyone else starts as "To be marked"
        // until Present/Absent/excuses are applied.
        defaultStatus: morningLateByPin.get(p.pin) ? "Late" : "To be marked",
        // Gate-sheet assignment for this date's weekday (MG / PG / PBG), if any.
        gateAssignment: gateAssignmentByPrefect.get(p.id) || null,
        // True when the prefect has at least one fingerprint scan today.
        signedIn: signedInPins.has(p.pin),
    }));

    // Present/Absent for 11:15 (second) and 1:30 (third) sessions.
    // Soft-fail if slot_attendance isn't migrated yet: still return the
    // morning-prefect roster so the tabs aren't blank; save will error
    // until the table exists.
    const { data: slotRows, error: slotAttErr } = await supabase
        .from("slot_attendance")
        .select("*")
        .eq("date", date);

    if (slotAttErr) {
        console.error(
            "slot_attendance query failed (is the migration applied?):",
            slotAttErr.message
        );
    }

    const slotList = slotAttErr ? [] : slotRows || [];
    const morningPins = new Set(
        slots.morning.map((e: any) => String(e.pin))
    );
    const morningPrefects = prefects.filter((p: any) =>
        morningPins.has(String(p.pin))
    );

    const buildSlotAttendance = (slot: AttendanceSlot) => {
        const rowsForSlot = slotList.filter((r: any) => r.slot === slot);
        const byPrefect = new Map(rowsForSlot.map((r: any) => [r.prefect_id, r]));
        const saved =
            rowsForSlot.length > 0 && rowsForSlot.every((r: any) => r.saved);
        const timeByPin = new Map(
            (slots[slot] || []).map((e: any) => [String(e.pin), e.time as string])
        );
        // Only morning check-in prefects appear on 11:15 / 1:30 tabs.
        const entries = morningPrefects.map((p: any) => {
            const time = timeByPin.get(String(p.pin)) || null;
            return {
                prefectId: p.id,
                pin: p.pin,
                name: p.name,
                class: p.class || null,
                code: p.code || null,
                registered: !!p.registered,
                time,
                status: byPrefect.get(p.id)?.status || null,
                // Signed in for this slot → Present; otherwise Absent.
                defaultStatus: time ? "Present" : "Absent",
            };
        });
        return { saved, entries };
    };

    const leaveOverlay = await loadLeaveExcuseOverlay(date);
    const leaveExcuseLists = formatLeaveExcuseLists(leaveOverlay);

    res.json({
        date,
        batches: (batchRows || []).map((b: any) => ({
            id: b.id,
            name: b.name,
            morningSigninTime: b.morning_signin_time,
            extended: !!b.extended,
        })),
        gateSaved,
        dayOfWeek,
        gateEntries,
        leaveExcuses: {
            es: leaveExcuseLists.es,
            eg: leaveExcuseLists.eg,
            esPrefectIds: leaveExcuseLists.esPrefectIds,
            egPrefectIds: leaveExcuseLists.egPrefectIds,
        },
        slots,
        slotAttendance: {
            second: buildSlotAttendance("second"),
            third: buildSlotAttendance("third"),
        },
    });
});

/**
 * GET /api/settings
 *
 * Returns batch morning sign-in times (the only configurable cutoffs).
 */
app.get("/api/settings", async (_req: Request, res: Response) => {
    const { data, error } = await supabase
        .from("batches")
        .select("id, name, morning_signin_time, extended")
        .order("name", { ascending: true });

    if (error) {
        res.status(500).json({ error: error.message });
        return;
    }

    res.json({
        settings: {
            batches: (data || []).map((b: any) => ({
                id: b.id,
                name: b.name,
                morningSigninTime: b.morning_signin_time,
                extended: !!b.extended,
            })),
        },
    });
});

/**
 * PUT /api/settings
 *
 * Update batch morning sign-in times.
 * Body: { batches: [{ id: number, morningSigninTime: "HH:MM" }] }
 */
app.put("/api/settings", async (req: Request, res: Response) => {
    const items: any[] = Array.isArray(req.body?.batches) ? req.body.batches : [];

    if (items.length === 0) {
        res.status(400).json({ error: "batches is required (non-empty array)" });
        return;
    }

    for (const item of items) {
        const id = Number(item?.id);
        const morningSigninTime = String(item?.morningSigninTime || "").trim();

        if (!Number.isInteger(id) || id <= 0) {
            res.status(400).json({ error: "Each batch entry needs a valid id" });
            return;
        }
        if (!TIME_HHMM_RE.test(morningSigninTime)) {
            res.status(400).json({
                error: "morningSigninTime must be in HH:MM (24-hour) format",
            });
            return;
        }

        const { error } = await supabase
            .from("batches")
            .update({ morning_signin_time: morningSigninTime })
            .eq("id", id);

        if (error) {
            res.status(500).json({ error: error.message });
            return;
        }
    }

    const { data, error: listErr } = await supabase
        .from("batches")
        .select("id, name, morning_signin_time, extended")
        .order("name", { ascending: true });

    if (listErr) {
        res.status(500).json({ error: listErr.message });
        return;
    }

    res.json({
        success: true,
        settings: {
            batches: (data || []).map((b: any) => ({
                id: b.id,
                name: b.name,
                morningSigninTime: b.morning_signin_time,
                extended: !!b.extended,
            })),
        },
    });
});

function entriesWithStatusChange(
    entries: { prefectId: number; status: string }[],
    current: Map<number, string>
): { prefectId: number; status: string }[] {
    return entries.filter((entry) => current.get(entry.prefectId) !== entry.status);
}

/**
 * POST /api/gate-attendance/:date
 *
 * Save gate attendance for a date.
 * Body: { entries: [{ prefectId, status }], force?: boolean }
 * Status must be one of Present | Absent | Late | EG | ES | Traitor | To be marked.
 *
 * Once saved, further saves are rejected with 409 unless force=true
 * (superuser edits). A superuser edit writes only the prefect rows
 * whose status changed.
 */
app.post("/api/gate-attendance/:date", async (req: Request, res: Response) => {
    const date = String(req.params.date || "");

    if (!date || !/^\d{4}-\d{2}-\d{2}$/.test(date)) {
        res.status(400).json({ error: "Invalid date format. Use YYYY-MM-DD." });
        return;
    }

    const entries: any[] = Array.isArray(req.body?.entries) ? req.body.entries : [];
    const force = req.body?.force === true;

    if (entries.length === 0) {
        res.status(400).json({ error: "entries is required" });
        return;
    }

    for (const entry of entries) {
        const prefectId = Number(entry?.prefectId);
        const status = String(entry?.status || "");
        if (!Number.isInteger(prefectId) || prefectId <= 0 || !GATE_STATUS_SET.has(status)) {
            res.status(400).json({ error: `Invalid entry: prefectId must be a positive integer and status one of Present, Absent, Late, EG, ES, Traitor, To be marked` });
            return;
        }
    }

    // A saved day is view-only unless force is set
    const { data: savedRows, error: savedErr } = await supabase
        .from("gate_attendance")
        .select("id")
        .eq("date", date)
        .eq("saved", true)
        .limit(1);

    if (savedErr) {
        res.status(500).json({ error: savedErr.message });
        return;
    }

    if (savedRows && savedRows.length > 0 && !force) {
        res.status(409).json({ error: "Gate attendance for this date has already been saved and is view-only." });
        return;
    }

    // Make sure the prefect ids exist
    const ids = [...new Set(entries.map((e) => Number(e.prefectId)))];
    const { data: prefectRows, error: prefectErr } = await supabase
        .from("prefects")
        .select("id")
        .in("id", ids);

    if (prefectErr) {
        res.status(500).json({ error: prefectErr.message });
        return;
    }

    if (!prefectRows || prefectRows.length !== ids.length) {
        res.status(400).json({ error: "One or more prefect ids do not exist" });
        return;
    }

    let rowsToSave = entries.map((e) => ({
        prefectId: Number(e.prefectId),
        status: String(e.status),
    }));
    const alreadySaved = Boolean(savedRows && savedRows.length > 0);
    if (alreadySaved && force) {
        const { data: existingRows, error: existingErr } = await supabase
            .from("gate_attendance")
            .select("prefect_id, status")
            .eq("date", date);

        if (existingErr) {
            res.status(500).json({ error: existingErr.message });
            return;
        }

        const current = new Map<number, string>();
        for (const row of existingRows || []) {
            current.set(Number((row as any).prefect_id), String((row as any).status));
        }
        rowsToSave = entriesWithStatusChange(rowsToSave, current);
        if (rowsToSave.length === 0) {
            res.json({ success: true, saved: true, count: 0, leaveExcusesApplied: null });
            return;
        }
    }

    const now = new Date().toISOString();
    const upsertRows = rowsToSave.map((e) => ({
        date,
        prefect_id: e.prefectId,
        status: e.status,
        saved: true,
        updated_at: now,
    }));

    const { error: upsertErr } = await supabase
        .from("gate_attendance")
        .upsert(upsertRows, { onConflict: "date,prefect_id" });

    if (upsertErr) {
        res.status(500).json({ error: upsertErr.message });
        return;
    }

    console.log(`Gate attendance saved for ${date} (${upsertRows.length} prefects)`);

    // Leave excuses are applied on the first save. A superuser edit must
    // not rewrite any other prefect's row.
    let leaveApply: Awaited<ReturnType<typeof applyLeaveExcuseOverlayToDate>> = {
        ok: true,
        appliedEs: 0,
        appliedEg: 0,
    };
    if (!(alreadySaved && force)) {
        leaveApply = await applyLeaveExcuseOverlayToDate(date);
        if (!leaveApply.ok && !leaveApply.skipped) {
            console.error(`leave excuse apply after gate save (${date}):`, leaveApply.error);
        }

        const { data: fillPrefectRows, error: fillPrefectErr } = await supabase
            .from("prefects")
            .select("id, name, code, pin");
        if (fillPrefectErr) {
            console.error(`unmarked fill after gate save (${date}):`, fillPrefectErr.message);
        } else {
            const fillPrefects: ExcusePrefect[] = (fillPrefectRows || []).map((p: any) => ({
                id: Number(p.id),
                name: String(p.name || ""),
                code: p.code == null ? null : String(p.code),
                pin: String(p.pin || ""),
            }));
            const { data: gateAfter, error: gateAfterErr } = await supabase
                .from("gate_attendance")
                .select("prefect_id, status")
                .eq("date", date);
            if (gateAfterErr) {
                console.error(`unmarked fill after gate save (${date}):`, gateAfterErr.message);
            } else {
                const current = new Map<number, string>();
                for (const row of gateAfter || []) {
                    current.set(Number((row as any).prefect_id), String((row as any).status));
                }
                const next = new Map<number, string>();
                for (const p of fillPrefects) {
                    next.set(p.id, current.get(p.id) || "To be marked");
                }
                const filled = await applyUnmarkedGateFill(
                    date,
                    next,
                    fillPrefects,
                    "keep"
                );
                if (!filled.ok) {
                    console.error(`unmarked fill after gate save (${date}):`, filled.error);
                } else {
                    const fillNow = new Date().toISOString();
                    const fillRows = [...next.entries()]
                        .filter(([id, status]) => current.get(id) !== status)
                        .map(([prefectId, status]) => ({
                            date,
                            prefect_id: prefectId,
                            status,
                            saved: true,
                            updated_at: fillNow,
                        }));
                    if (fillRows.length > 0) {
                        const { error: fillUpsertErr } = await supabase
                            .from("gate_attendance")
                            .upsert(fillRows, { onConflict: "date,prefect_id" });
                        if (fillUpsertErr) {
                            console.error(
                                `unmarked fill upsert after gate save (${date}):`,
                                fillUpsertErr.message
                            );
                        }
                    }
                }
            }
        }
    }

    res.json({
        success: true,
        saved: true,
        count: upsertRows.length,
        leaveExcusesApplied: leaveApply.ok
            ? { appliedEs: leaveApply.appliedEs, appliedEg: leaveApply.appliedEg }
            : null,
    });
});

/**
 * POST /api/slot-attendance/:date/:slot
 *
 * Save Present/Absent for the 11:15 (second) or 1:30 (third) session.
 * Body: { entries: [{ prefectId, status }], force?: boolean }
 *
 * Once saved, further saves are rejected with 409 unless force=true
 * (superuser edits). A superuser edit writes only the prefect rows
 * whose status changed.
 */
app.post("/api/slot-attendance/:date/:slot", async (req: Request, res: Response) => {
    const date = String(req.params.date || "");
    const slot = String(req.params.slot || "");

    if (!date || !/^\d{4}-\d{2}-\d{2}$/.test(date)) {
        res.status(400).json({ error: "Invalid date format. Use YYYY-MM-DD." });
        return;
    }

    if (!SLOT_ATTENDANCE_SLOTS.has(slot)) {
        res.status(400).json({ error: "slot must be 'second' or 'third'" });
        return;
    }

    const entries: any[] = Array.isArray(req.body?.entries) ? req.body.entries : [];
    const force = req.body?.force === true;

    if (entries.length === 0) {
        res.status(400).json({ error: "entries is required" });
        return;
    }

    for (const entry of entries) {
        const prefectId = Number(entry?.prefectId);
        const status = String(entry?.status || "");
        if (
            !Number.isInteger(prefectId) ||
            prefectId <= 0 ||
            !SLOT_ATTENDANCE_STATUS_SET.has(status)
        ) {
            res.status(400).json({
                error: "Invalid entry: prefectId must be a positive integer and status Present or Absent",
            });
            return;
        }
    }

    const { data: savedRows, error: savedErr } = await supabase
        .from("slot_attendance")
        .select("id")
        .eq("date", date)
        .eq("slot", slot)
        .eq("saved", true)
        .limit(1);

    if (savedErr) {
        res.status(500).json({ error: savedErr.message });
        return;
    }

    if (savedRows && savedRows.length > 0 && !force) {
        res.status(409).json({
            error: `Attendance for this ${slot === "second" ? "11:15" : "1:30"} session has already been saved and is view-only.`,
        });
        return;
    }

    const ids = [...new Set(entries.map((e) => Number(e.prefectId)))];
    const { data: prefectRows, error: prefectErr } = await supabase
        .from("prefects")
        .select("id")
        .in("id", ids);

    if (prefectErr) {
        res.status(500).json({ error: prefectErr.message });
        return;
    }

    if (!prefectRows || prefectRows.length !== ids.length) {
        res.status(400).json({ error: "One or more prefect ids do not exist" });
        return;
    }

    let rowsToSave = entries.map((e) => ({
        prefectId: Number(e.prefectId),
        status: String(e.status),
    }));
    const alreadySaved = Boolean(savedRows && savedRows.length > 0);
    if (alreadySaved && force) {
        const { data: existingRows, error: existingErr } = await supabase
            .from("slot_attendance")
            .select("prefect_id, status")
            .eq("date", date)
            .eq("slot", slot);

        if (existingErr) {
            res.status(500).json({ error: existingErr.message });
            return;
        }

        const current = new Map<number, string>();
        for (const row of existingRows || []) {
            current.set(Number((row as any).prefect_id), String((row as any).status));
        }
        rowsToSave = entriesWithStatusChange(rowsToSave, current);
        if (rowsToSave.length === 0) {
            res.json({ success: true, saved: true, count: 0, slot });
            return;
        }
    }

    const now = new Date().toISOString();
    const upsertRows = rowsToSave.map((e) => ({
        date,
        slot,
        prefect_id: e.prefectId,
        status: e.status,
        saved: true,
        updated_at: now,
    }));

    const { error: upsertErr } = await supabase
        .from("slot_attendance")
        .upsert(upsertRows, { onConflict: "date,slot,prefect_id" });

    if (upsertErr) {
        res.status(500).json({ error: upsertErr.message });
        return;
    }

    console.log(
        `Slot attendance saved for ${date} / ${slot} (${upsertRows.length} prefects)`
    );

    res.json({ success: true, saved: true, count: upsertRows.length, slot });
});

// -----------------------------------------------------------
// Gate attendance excuses (ES / EG lists)
// -----------------------------------------------------------

type ExcusePrefect = {
    id: number;
    name: string;
    code: string | null;
    pin: string;
};

function normalizeExcuseKey(value: string): string {
    return String(value || "")
        .normalize("NFKC")
        .toLowerCase()
        .replace(/[^a-z0-9]+/g, "");
}

/** Split pasted ES/EG text into match tokens (newlines, commas, code runs). */
function parseExcuseTokens(text: string): string[] {
    const seen = new Set<string>();
    const tokens: string[] = [];

    const add = (raw: string) => {
        const trimmed = raw.trim();
        if (!trimmed) return;
        const key = normalizeExcuseKey(trimmed);
        if (!key || seen.has(key)) return;
        seen.add(key);
        tokens.push(trimmed);
    };

    for (const rawLine of String(text || "").split(/\r?\n/)) {
        const line = rawLine.trim();
        if (!line) continue;

        // Lines that are mostly house-codes like "AMR 137 LEN 146" or
        // "AMR137, LEN146" → extract each code token.
        const codeRuns = line.match(/[A-Za-z]{2,}\s*\d+/g);
        if (codeRuns && codeRuns.length >= 2) {
            for (const run of codeRuns) add(run);
            continue;
        }

        for (const part of line.split(/[,;\t]+/)) {
            add(part);
        }
    }

    return tokens;
}

function buildExcuseIndexes(prefects: ExcusePrefect[]) {
    const byExact = new Map<string, number[]>();
    const bySurname = new Map<string, number[]>();
    const byCodeDigits = new Map<string, number[]>();

    const push = (map: Map<string, number[]>, key: string, id: number) => {
        if (!key) return;
        const list = map.get(key);
        if (list) list.push(id);
        else map.set(key, [id]);
    };

    for (const p of prefects) {
        push(byExact, normalizeExcuseKey(p.name), p.id);
        push(byExact, normalizeExcuseKey(p.pin), p.id);
        if (p.code) {
            const codeKey = normalizeExcuseKey(p.code);
            push(byExact, codeKey, p.id);
            const digits = codeKey.replace(/^[a-z]+/, "");
            if (digits) push(byCodeDigits, digits, p.id);
        }

        const parts = String(p.name || "").trim().split(/\s+/);
        const surname = parts.length ? parts[parts.length - 1] : "";
        push(bySurname, normalizeExcuseKey(surname), p.id);
    }

    return { byExact, bySurname, byCodeDigits };
}

function resolveExcuseToken(
    token: string,
    indexes: ReturnType<typeof buildExcuseIndexes>
): number | null {
    const key = normalizeExcuseKey(token);
    if (!key) return null;

    const unique = (ids: number[] | undefined): number | null =>
        ids && ids.length === 1 ? ids[0] : null;

    const exact = unique(indexes.byExact.get(key));
    if (exact != null) return exact;

    // "137" → unique code ending in 137 (e.g. AMR 137)
    if (/^\d+$/.test(key)) {
        const byDigits = unique(indexes.byCodeDigits.get(key));
        if (byDigits != null) return byDigits;
    }

    // Surname-only when it uniquely identifies one prefect
    const bySurname = unique(indexes.bySurname.get(key));
    if (bySurname != null) return bySurname;

    return null;
}

const MARKED_GATE_STATUSES = new Set([
    "Present",
    "Absent",
    "Late",
    "EG",
    "ES",
]);

/**
 * Fill leftover unmarked rows:
 *   no morning sign-in        → Traitor (did not come to school)
 *   morning, no gate duty     → Present
 *   morning + gate duty       → keep "To be marked" until excuses, then Absent
 */
async function applyUnmarkedGateFill(
    date: string,
    next: Map<number, string>,
    prefects: ExcusePrefect[],
    dutyLeftover: "keep" | "Absent"
): Promise<
    | { ok: true; fillTraitor: number; fillPresent: number; fillAbsent: number }
    | { ok: false; error: string }
> {
    const dayOfWeek = dayOfWeekForDate(date);
    const gateDutyIds = new Set<number>();
    if (dayOfWeek >= 1 && dayOfWeek <= 5) {
        const { data: dutyRows, error: dutyErr } = await supabase
            .from("gate_sheet")
            .select("prefect_id")
            .eq("day_of_week", dayOfWeek);

        if (dutyErr) return { ok: false, error: dutyErr.message };
        for (const row of dutyRows || []) {
            gateDutyIds.add(Number((row as any).prefect_id));
        }
    }

    let scanRows: any[];
    try {
        scanRows = await fetchAllRows((from, to) =>
            supabase
                .from("attendance_records")
                .select("pin, time, timestamp")
                .eq("date", date)
                .range(from, to)
        );
    } catch (err: any) {
        return { ok: false, error: err.message || String(err) };
    }

    let eventWindows: SpecialEventWindow[];
    try {
        eventWindows = await loadSpecialEventWindows();
    } catch (err: any) {
        return { ok: false, error: err.message || String(err) };
    }

    const morningPins = new Set<string>();
    for (const row of scanRows) {
        if (isSpecialEventPunch(row.timestamp, eventWindows)) continue;
        if (classifySignInSlot(row.time) === "morning") {
            morningPins.add(String(row.pin));
        }
    }

    let fillTraitor = 0;
    let fillPresent = 0;
    let fillAbsent = 0;

    for (const p of prefects) {
        const status = next.get(p.id) || "To be marked";
        if (MARKED_GATE_STATUSES.has(status)) continue;

        const hasMorning = morningPins.has(String(p.pin));
        const hasDuty = gateDutyIds.has(p.id);
        if (!hasMorning) {
            next.set(p.id, "Traitor");
            fillTraitor += 1;
        } else if (!hasDuty) {
            next.set(p.id, "Present");
            fillPresent += 1;
        } else if (dutyLeftover === "Absent") {
            next.set(p.id, "Absent");
            fillAbsent += 1;
        } else if (status !== "To be marked") {
            next.set(p.id, "To be marked");
        }
    }

    return { ok: true, fillTraitor, fillPresent, fillAbsent };
}

const DATE_YYYY_MM_DD_RE = /^\d{4}-\d{2}-\d{2}$/;
const LEAVE_EXCUSE_TYPES = new Set(["es", "eg", "both"]);

type LeaveExcuseOverlay = {
    esIds: Set<number>;
    egIds: Set<number>;
    esLabels: Map<number, string>;
    egLabels: Map<number, string>;
};

function emptyLeaveExcuseOverlay(): LeaveExcuseOverlay {
    return {
        esIds: new Set(),
        egIds: new Set(),
        esLabels: new Map(),
        egLabels: new Map(),
    };
}

function leaveExcusePrefectLabel(prefect: {
    name?: string | null;
    code?: string | null;
    pin?: string | null;
}): string {
    return String(prefect.code || prefect.name || prefect.pin || "").trim();
}

function minDateStr(a: string, b: string): string {
    return a <= b ? a : b;
}

function maxDateStr(a: string, b: string): string {
    return a >= b ? a : b;
}

/** Load ES/EG prefect overlays from leave_excuses covering a calendar date. */
async function loadLeaveExcuseOverlay(date: string): Promise<LeaveExcuseOverlay> {
    const overlay = emptyLeaveExcuseOverlay();

    const { data, error } = await supabase
        .from("leave_excuses")
        .select(
            `
            id,
            excuse_type,
            leave_excuse_prefects (
                prefect_id,
                prefects ( id, name, code, pin )
            )
        `
        )
        .lte("start_date", date)
        .gte("end_date", date);

    if (error) {
        console.error(
            "leave_excuses query failed (is the migration applied?):",
            error.message
        );
        return overlay;
    }

    for (const row of data || []) {
        const type = String((row as any).excuse_type || "");
        const members = (row as any).leave_excuse_prefects || [];
        for (const member of members) {
            const prefect = member.prefects || {};
            const id = Number(member.prefect_id ?? prefect.id);
            if (!Number.isInteger(id) || id <= 0) continue;
            const label = leaveExcusePrefectLabel(prefect);
            if (type === "es" || type === "both") {
                overlay.esIds.add(id);
                if (label) overlay.esLabels.set(id, label);
            }
            if (type === "eg" || type === "both") {
                overlay.egIds.add(id);
                if (label) overlay.egLabels.set(id, label);
            }
        }
    }

    return overlay;
}

function formatLeaveExcuseLists(overlay: LeaveExcuseOverlay): {
    es: string;
    eg: string;
    esPrefectIds: number[];
    egPrefectIds: number[];
} {
    const esLines = [...overlay.esIds]
        .map((id) => overlay.esLabels.get(id) || String(id))
        .filter(Boolean)
        .sort((a, b) => a.localeCompare(b, undefined, { sensitivity: "base" }));
    const egLines = [...overlay.egIds]
        .map((id) => overlay.egLabels.get(id) || String(id))
        .filter(Boolean)
        .sort((a, b) => a.localeCompare(b, undefined, { sensitivity: "base" }));
    return {
        es: esLines.join("\n"),
        eg: egLines.join("\n"),
        esPrefectIds: [...overlay.esIds],
        egPrefectIds: [...overlay.egIds],
    };
}

/**
 * Apply leave-excuse overlay to a saved gate day (set only; no traitor fill).
 * Prefects in eg/both → EG; es-only → ES.
 */
async function applyLeaveExcuseOverlayToDate(date: string): Promise<{
    ok: true;
    appliedEs: number;
    appliedEg: number;
} | { ok: false; error: string; skipped?: boolean }> {
    const { data: savedRows, error: savedErr } = await supabase
        .from("gate_attendance")
        .select("id")
        .eq("date", date)
        .eq("saved", true)
        .limit(1);

    if (savedErr) return { ok: false, error: savedErr.message };
    if (!savedRows || savedRows.length === 0) {
        return { ok: false, error: "Gate attendance not saved for this date.", skipped: true };
    }

    const overlay = await loadLeaveExcuseOverlay(date);
    if (overlay.esIds.size === 0 && overlay.egIds.size === 0) {
        return { ok: true, appliedEs: 0, appliedEg: 0 };
    }

    const { data: gateRows, error: gateErr } = await supabase
        .from("gate_attendance")
        .select("prefect_id, status")
        .eq("date", date);

    if (gateErr) return { ok: false, error: gateErr.message };

    const statusByPrefect = new Map<number, string>();
    for (const row of gateRows || []) {
        statusByPrefect.set(Number((row as any).prefect_id), String((row as any).status));
    }

    const now = new Date().toISOString();
    const upsertRows: {
        date: string;
        prefect_id: number;
        status: string;
        saved: boolean;
        updated_at: string;
    }[] = [];
    let appliedEs = 0;
    let appliedEg = 0;

    const targetIds = new Set<number>([...overlay.esIds, ...overlay.egIds]);
    for (const id of targetIds) {
        const current = statusByPrefect.get(id) || "To be marked";
        let next = current;
        if (overlay.egIds.has(id)) {
            next = "EG";
        } else if (overlay.esIds.has(id)) {
            next = "ES";
        }
        if (next === current) continue;
        if (next === "EG") appliedEg++;
        else if (next === "ES") appliedEs++;
        upsertRows.push({
            date,
            prefect_id: id,
            status: next,
            saved: true,
            updated_at: now,
        });
    }

    if (upsertRows.length === 0) {
        return { ok: true, appliedEs: 0, appliedEg: 0 };
    }

    const { error: upsertErr } = await supabase
        .from("gate_attendance")
        .upsert(upsertRows, { onConflict: "date,prefect_id" });

    if (upsertErr) return { ok: false, error: upsertErr.message };

    return { ok: true, appliedEs, appliedEg };
}

/**
 * Clear ES/EG for prefects no longer covered by any leave excuse on this date.
 */
async function clearUncoveredLeaveStatuses(
    date: string,
    candidateIds: number[]
): Promise<{ ok: true; cleared: number } | { ok: false; error: string }> {
    if (candidateIds.length === 0) return { ok: true, cleared: 0 };

    const { data: savedRows, error: savedErr } = await supabase
        .from("gate_attendance")
        .select("id")
        .eq("date", date)
        .eq("saved", true)
        .limit(1);

    if (savedErr) return { ok: false, error: savedErr.message };
    if (!savedRows || savedRows.length === 0) return { ok: true, cleared: 0 };

    const overlay = await loadLeaveExcuseOverlay(date);
    const ids = [...new Set(candidateIds)].filter(
        (id) => !overlay.esIds.has(id) && !overlay.egIds.has(id)
    );
    if (ids.length === 0) return { ok: true, cleared: 0 };

    const { data: gateRows, error: gateErr } = await supabase
        .from("gate_attendance")
        .select("prefect_id, status")
        .eq("date", date)
        .in("prefect_id", ids);

    if (gateErr) return { ok: false, error: gateErr.message };

    const now = new Date().toISOString();
    const upsertRows = (gateRows || [])
        .filter((row: any) => {
            const status = String(row.status || "");
            return status === "ES" || status === "EG";
        })
        .map((row: any) => ({
            date,
            prefect_id: Number(row.prefect_id),
            status: "To be marked",
            saved: true,
            updated_at: now,
        }));

    if (upsertRows.length === 0) return { ok: true, cleared: 0 };

    const { error: upsertErr } = await supabase
        .from("gate_attendance")
        .upsert(upsertRows, { onConflict: "date,prefect_id" });

    if (upsertErr) return { ok: false, error: upsertErr.message };
    return { ok: true, cleared: upsertRows.length };
}

/** Apply leave overlays on every saved gate day in [start, end]. */
async function syncLeaveExcusesForDateRange(
    start: string,
    end: string,
    options?: { clearPrefectIds?: number[] }
): Promise<void> {
    const { data: savedRows, error } = await supabase
        .from("gate_attendance")
        .select("date")
        .eq("saved", true)
        .gte("date", start)
        .lte("date", end);

    if (error) {
        console.error("syncLeaveExcusesForDateRange:", error.message);
        return;
    }

    const dates = [...new Set((savedRows || []).map((r: any) => String(r.date)))].sort();
    for (const date of dates) {
        const applied = await applyLeaveExcuseOverlayToDate(date);
        if (!applied.ok && !applied.skipped) {
            console.error(`applyLeaveExcuseOverlayToDate(${date}):`, applied.error);
        }
        if (options?.clearPrefectIds?.length) {
            const cleared = await clearUncoveredLeaveStatuses(date, options.clearPrefectIds);
            if (!cleared.ok) {
                console.error(`clearUncoveredLeaveStatuses(${date}):`, cleared.error);
            }
        }
    }
}

function mapLeaveExcuseRow(row: any) {
    const members = row.leave_excuse_prefects || [];
    const prefects = members
        .map((m: any) => {
            const p = m.prefects || {};
            const id = Number(m.prefect_id ?? p.id);
            if (!Number.isInteger(id) || id <= 0) return null;
            return {
                id,
                name: String(p.name || ""),
                class: p.class == null ? null : String(p.class),
                code: p.code == null ? null : String(p.code),
                pin: p.pin == null ? null : String(p.pin),
            };
        })
        .filter(Boolean)
        .sort((a: any, b: any) =>
            a.name.localeCompare(b.name, undefined, { sensitivity: "base" })
        );

    return {
        id: Number(row.id),
        excuseType: String(row.excuse_type),
        startDate: String(row.start_date),
        endDate: String(row.end_date),
        reason: row.reason == null ? null : String(row.reason),
        createdAt: row.created_at,
        updatedAt: row.updated_at,
        prefects,
    };
}

const LEAVE_EXCUSE_SELECT = `
    id,
    excuse_type,
    start_date,
    end_date,
    reason,
    created_at,
    updated_at,
    leave_excuse_prefects (
        prefect_id,
        prefects ( id, name, class, code, pin )
    )
`;

/**
 * POST /api/gate-attendance/:date/excuses
 *
 * Body: { es?: string, eg?: string }
 * Matches pasted codes/names/PINs server-side and upserts gate statuses.
 * Requires the date to already be saved.
 */
app.post("/api/gate-attendance/:date/excuses", async (req: Request, res: Response) => {
    const date = String(req.params.date || "");

    if (!date || !/^\d{4}-\d{2}-\d{2}$/.test(date)) {
        res.status(400).json({ error: "Invalid date format. Use YYYY-MM-DD." });
        return;
    }

    const esText = String(req.body?.es ?? "");
    const egText = String(req.body?.eg ?? "");
    const esTokens = parseExcuseTokens(esText);
    const egTokens = parseExcuseTokens(egText);

    if (esTokens.length === 0 && egTokens.length === 0) {
        res.status(400).json({
            error: "Enter at least one code, name, or PIN in ES or EG.",
        });
        return;
    }

    const { data: savedRows, error: savedErr } = await supabase
        .from("gate_attendance")
        .select("id")
        .eq("date", date)
        .eq("saved", true)
        .limit(1);

    if (savedErr) {
        res.status(500).json({ error: savedErr.message });
        return;
    }
    if (!savedRows || savedRows.length === 0) {
        res.status(400).json({
            error: "Save gate attendance before applying excuses.",
        });
        return;
    }

    const { data: prefectRows, error: prefectErr } = await supabase
        .from("prefects")
        .select("id, name, code, pin");

    if (prefectErr) {
        res.status(500).json({ error: prefectErr.message });
        return;
    }

    const prefects: ExcusePrefect[] = (prefectRows || []).map((p: any) => ({
        id: Number(p.id),
        name: String(p.name || ""),
        code: p.code == null ? null : String(p.code),
        pin: String(p.pin || ""),
    }));

    const { data: gateRows, error: gateErr } = await supabase
        .from("gate_attendance")
        .select("prefect_id, status")
        .eq("date", date);

    if (gateErr) {
        res.status(500).json({ error: gateErr.message });
        return;
    }

    const statusByPrefect = new Map<number, string>();
    for (const row of gateRows || []) {
        statusByPrefect.set(Number((row as any).prefect_id), String((row as any).status));
    }

    const indexes = buildExcuseIndexes(prefects);
    const next = new Map<number, string>();
    for (const p of prefects) {
        next.set(p.id, statusByPrefect.get(p.id) || "To be marked");
    }

    const matchedKeys = new Set<string>();
    const appliedEsIds = new Set<number>();
    const appliedEgIds = new Set<number>();

    for (const token of esTokens) {
        const id = resolveExcuseToken(token, indexes);
        if (id == null) continue;
        matchedKeys.add(normalizeExcuseKey(token));
        next.set(id, "ES");
        appliedEsIds.add(id);
    }

    for (const token of egTokens) {
        const id = resolveExcuseToken(token, indexes);
        if (id == null) continue;
        matchedKeys.add(normalizeExcuseKey(token));
        next.set(id, "EG");
        appliedEgIds.add(id);
        appliedEsIds.delete(id);
    }

    const unmatched = [...esTokens, ...egTokens].filter(
        (token) => !matchedKeys.has(normalizeExcuseKey(token))
    );

    const appliedEs = appliedEsIds.size;
    const appliedEg = appliedEgIds.size;

    if (appliedEs === 0 && appliedEg === 0) {
        res.status(400).json({
            error:
                unmatched.length > 0
                    ? `No prefect matched: ${unmatched.slice(0, 8).join(", ")}${unmatched.length > 8 ? "…" : ""}. Use code, full name, surname, or PIN.`
                    : "No statuses were updated.",
            unmatched,
            appliedEs,
            appliedEg,
        });
        return;
    }

    // Leftover fill only when every pasted token matched:
    //   no morning sign-in        → Traitor
    //   morning, no gate duty     → Present
    //   morning + unmarked duty   → Absent
    if (unmatched.length === 0) {
        const filled = await applyUnmarkedGateFill(
            date,
            next,
            prefects,
            "Absent"
        );
        if (!filled.ok) {
            res.status(500).json({ error: filled.error });
            return;
        }
    }

    const now = new Date().toISOString();
    const upsertRows = [...next.entries()]
        .filter(([prefectId, status]) => statusByPrefect.get(prefectId) !== status)
        .map(([prefectId, status]) => ({
            date,
            prefect_id: prefectId,
            status,
            saved: true,
            updated_at: now,
        }));

    if (upsertRows.length > 0) {
        const { error: upsertErr } = await supabase
            .from("gate_attendance")
            .upsert(upsertRows, { onConflict: "date,prefect_id" });

        if (upsertErr) {
            res.status(500).json({ error: upsertErr.message });
            return;
        }
    }

    console.log(
        `Excuses applied for ${date}: ES=${appliedEs} EG=${appliedEg} unmatched=${unmatched.length} updated=${upsertRows.length}`
    );

    res.json({
        success: true,
        appliedEs,
        appliedEg,
        unmatched,
        traitorFill: unmatched.length === 0,
        count: upsertRows.length,
    });
});

// -----------------------------------------------------------
// Leave excuses (multi-day ES / EG / both)
// -----------------------------------------------------------

/**
 * GET /api/leave-excuses
 *
 * Optional query: ?date=YYYY-MM-DD (active on that day)
 * or ?from=&to= (overlap range).
 */
app.get("/api/leave-excuses", async (req: Request, res: Response) => {
    const date = String(req.query.date || "").trim();
    const from = String(req.query.from || "").trim();
    const to = String(req.query.to || "").trim();

    if (date && !DATE_YYYY_MM_DD_RE.test(date)) {
        res.status(400).json({ error: "Invalid date format. Use YYYY-MM-DD." });
        return;
    }
    if ((from && !DATE_YYYY_MM_DD_RE.test(from)) || (to && !DATE_YYYY_MM_DD_RE.test(to))) {
        res.status(400).json({ error: "Invalid from/to format. Use YYYY-MM-DD." });
        return;
    }

    let query = supabase
        .from("leave_excuses")
        .select(LEAVE_EXCUSE_SELECT)
        .order("start_date", { ascending: false })
        .order("id", { ascending: false });

    if (date) {
        query = query.lte("start_date", date).gte("end_date", date);
    } else if (from && to) {
        // Overlap: start_date <= to AND end_date >= from
        query = query.lte("start_date", to).gte("end_date", from);
    }

    const { data, error } = await query;

    if (error) {
        res.status(500).json({
            error:
                error.message.includes("leave_excuses") || error.code === "42P01"
                    ? "leave_excuses table missing — run migrations/leave-excuses.sql"
                    : error.message,
        });
        return;
    }

    const excuses = (data || []).map(mapLeaveExcuseRow);
    res.json({ count: excuses.length, excuses });
});

/**
 * POST /api/leave-excuses
 *
 * Body: { excuseType: 'es'|'eg'|'both', startDate, endDate, reason?, prefectIds: number[] }
 */
app.post("/api/leave-excuses", async (req: Request, res: Response) => {
    const excuseType = String(req.body?.excuseType || "").trim().toLowerCase();
    const startDate = String(req.body?.startDate || "").trim();
    const endDate = String(req.body?.endDate || "").trim();
    const reasonRaw = req.body?.reason;
    const reason =
        reasonRaw == null || String(reasonRaw).trim() === ""
            ? null
            : String(reasonRaw).trim();
    const prefectIdsRaw: any[] = Array.isArray(req.body?.prefectIds)
        ? req.body.prefectIds
        : [];
    const prefectIds = [
        ...new Set(
            prefectIdsRaw
                .map((id) => Number(id))
                .filter((id) => Number.isInteger(id) && id > 0)
        ),
    ];

    if (!LEAVE_EXCUSE_TYPES.has(excuseType)) {
        res.status(400).json({ error: "excuseType must be es, eg, or both." });
        return;
    }
    if (!DATE_YYYY_MM_DD_RE.test(startDate) || !DATE_YYYY_MM_DD_RE.test(endDate)) {
        res.status(400).json({ error: "startDate and endDate must be YYYY-MM-DD." });
        return;
    }
    if (endDate < startDate) {
        res.status(400).json({ error: "endDate must be on or after startDate." });
        return;
    }
    if (prefectIds.length === 0) {
        res.status(400).json({ error: "Select at least one prefect." });
        return;
    }

    const { data: prefectRows, error: prefectErr } = await supabase
        .from("prefects")
        .select("id")
        .in("id", prefectIds);

    if (prefectErr) {
        res.status(500).json({ error: prefectErr.message });
        return;
    }
    if (!prefectRows || prefectRows.length !== prefectIds.length) {
        res.status(400).json({ error: "One or more prefect ids do not exist." });
        return;
    }

    const now = new Date().toISOString();
    const { data: created, error: createErr } = await supabase
        .from("leave_excuses")
        .insert({
            excuse_type: excuseType,
            start_date: startDate,
            end_date: endDate,
            reason,
            updated_at: now,
        })
        .select("id")
        .single();

    if (createErr || !created) {
        res.status(500).json({
            error:
                createErr?.message?.includes("leave_excuses") || createErr?.code === "42P01"
                    ? "leave_excuses table missing — run migrations/leave-excuses.sql"
                    : createErr?.message || "Failed to create leave excuse",
        });
        return;
    }

    const leaveExcuseId = Number(created.id);
    const memberRows = prefectIds.map((prefectId) => ({
        leave_excuse_id: leaveExcuseId,
        prefect_id: prefectId,
    }));

    const { error: memberErr } = await supabase
        .from("leave_excuse_prefects")
        .insert(memberRows);

    if (memberErr) {
        await supabase.from("leave_excuses").delete().eq("id", leaveExcuseId);
        res.status(500).json({ error: memberErr.message });
        return;
    }

    await syncLeaveExcusesForDateRange(startDate, endDate);

    const { data: full, error: fullErr } = await supabase
        .from("leave_excuses")
        .select(LEAVE_EXCUSE_SELECT)
        .eq("id", leaveExcuseId)
        .single();

    if (fullErr || !full) {
        res.status(201).json({
            success: true,
            id: leaveExcuseId,
            excuse: null,
        });
        return;
    }

    res.status(201).json({ success: true, excuse: mapLeaveExcuseRow(full) });
});

/**
 * PUT /api/leave-excuses/:id
 */
app.put("/api/leave-excuses/:id", async (req: Request, res: Response) => {
    const id = Number(req.params.id);
    if (!Number.isInteger(id) || id <= 0) {
        res.status(400).json({ error: "Invalid id." });
        return;
    }

    const { data: existing, error: existingErr } = await supabase
        .from("leave_excuses")
        .select(
            `
            id, excuse_type, reason, start_date, end_date,
            leave_excuse_prefects ( prefect_id )
        `
        )
        .eq("id", id)
        .maybeSingle();

    if (existingErr) {
        res.status(500).json({ error: existingErr.message });
        return;
    }
    if (!existing) {
        res.status(404).json({ error: "Leave excuse not found." });
        return;
    }

    const oldStart = String((existing as any).start_date);
    const oldEnd = String((existing as any).end_date);
    const oldPrefectIds = ((existing as any).leave_excuse_prefects || []).map(
        (m: any) => Number(m.prefect_id)
    );

    const excuseType = String(req.body?.excuseType || "").trim().toLowerCase();
    const startDate = String(req.body?.startDate || "").trim();
    const endDate = String(req.body?.endDate || "").trim();
    const reasonRaw = req.body?.reason;
    const reason =
        reasonRaw == null || String(reasonRaw).trim() === ""
            ? null
            : String(reasonRaw).trim();
    const prefectIdsRaw: any[] = Array.isArray(req.body?.prefectIds)
        ? req.body.prefectIds
        : [];
    const prefectIds = [
        ...new Set(
            prefectIdsRaw
                .map((pid) => Number(pid))
                .filter((pid) => Number.isInteger(pid) && pid > 0)
        ),
    ];

    if (!LEAVE_EXCUSE_TYPES.has(excuseType)) {
        res.status(400).json({ error: "excuseType must be es, eg, or both." });
        return;
    }
    if (!DATE_YYYY_MM_DD_RE.test(startDate) || !DATE_YYYY_MM_DD_RE.test(endDate)) {
        res.status(400).json({ error: "startDate and endDate must be YYYY-MM-DD." });
        return;
    }
    if (endDate < startDate) {
        res.status(400).json({ error: "endDate must be on or after startDate." });
        return;
    }
    if (prefectIds.length === 0) {
        res.status(400).json({ error: "Select at least one prefect." });
        return;
    }

    const { data: prefectRows, error: prefectErr } = await supabase
        .from("prefects")
        .select("id")
        .in("id", prefectIds);

    if (prefectErr) {
        res.status(500).json({ error: prefectErr.message });
        return;
    }
    if (!prefectRows || prefectRows.length !== prefectIds.length) {
        res.status(400).json({ error: "One or more prefect ids do not exist." });
        return;
    }

    const now = new Date().toISOString();
    const { error: updateErr } = await supabase
        .from("leave_excuses")
        .update({
            excuse_type: excuseType,
            start_date: startDate,
            end_date: endDate,
            reason,
            updated_at: now,
        })
        .eq("id", id);

    if (updateErr) {
        res.status(500).json({ error: updateErr.message });
        return;
    }

    const { error: delMembersErr } = await supabase
        .from("leave_excuse_prefects")
        .delete()
        .eq("leave_excuse_id", id);

    if (delMembersErr) {
        res.status(500).json({ error: delMembersErr.message });
        return;
    }

    const { error: insMembersErr } = await supabase
        .from("leave_excuse_prefects")
        .insert(
            prefectIds.map((prefectId) => ({
                leave_excuse_id: id,
                prefect_id: prefectId,
            }))
        );

    if (insMembersErr) {
        res.status(500).json({ error: insMembersErr.message });
        return;
    }

    const rangeStart = minDateStr(oldStart, startDate);
    const rangeEnd = maxDateStr(oldEnd, endDate);
    const clearPrefectIds = [
        ...new Set([...oldPrefectIds, ...prefectIds].filter((pid) => Number.isInteger(pid))),
    ];
    await syncLeaveExcusesForDateRange(rangeStart, rangeEnd, { clearPrefectIds });

    const { data: full, error: fullErr } = await supabase
        .from("leave_excuses")
        .select(LEAVE_EXCUSE_SELECT)
        .eq("id", id)
        .single();

    if (fullErr || !full) {
        res.json({ success: true, id });
        return;
    }

    res.json({
        success: true,
        excuse: mapLeaveExcuseRow(full),
        previous: {
            excuseType: String((existing as any).excuse_type || ""),
            startDate: oldStart,
            endDate: oldEnd,
            reason: (existing as any).reason ?? null,
            prefectIds: oldPrefectIds,
        },
    });
});

/**
 * DELETE /api/leave-excuses/:id
 */
app.delete("/api/leave-excuses/:id", async (req: Request, res: Response) => {
    const id = Number(req.params.id);
    if (!Number.isInteger(id) || id <= 0) {
        res.status(400).json({ error: "Invalid id." });
        return;
    }

    const { data: existing, error: existingErr } = await supabase
        .from("leave_excuses")
        .select(
            `
            id, excuse_type, start_date, end_date,
            leave_excuse_prefects ( prefect_id )
        `
        )
        .eq("id", id)
        .maybeSingle();

    if (existingErr) {
        res.status(500).json({ error: existingErr.message });
        return;
    }
    if (!existing) {
        res.status(404).json({ error: "Leave excuse not found." });
        return;
    }

    const startDate = String((existing as any).start_date);
    const endDate = String((existing as any).end_date);
    const prefectIds = ((existing as any).leave_excuse_prefects || []).map((m: any) =>
        Number(m.prefect_id)
    );

    const { error: deleteErr } = await supabase
        .from("leave_excuses")
        .delete()
        .eq("id", id);

    if (deleteErr) {
        res.status(500).json({ error: deleteErr.message });
        return;
    }

    await syncLeaveExcusesForDateRange(startDate, endDate, {
        clearPrefectIds: prefectIds,
    });

    res.json({
        success: true,
        previous: {
            excuseType: String((existing as any).excuse_type || ""),
            startDate,
            endDate,
            prefectCount: prefectIds.length,
        },
    });
});

function parseGeneralAttendanceBody(body: any): {
    ok: true;
    name: string;
    date: string;
    entries: { prefectId: number; status: string }[];
} | { ok: false; error: string } {
    const name = String(body?.name || "").trim();
    const date = String(body?.date || "").trim();

    if (!name) {
        return { ok: false, error: "name is required" };
    }
    if (!date || !/^\d{4}-\d{2}-\d{2}$/.test(date)) {
        return { ok: false, error: "Invalid date format. Use YYYY-MM-DD." };
    }
    if (body?.entries !== undefined && !Array.isArray(body.entries)) {
        return { ok: false, error: "entries must be an array" };
    }

    const raw: any[] = Array.isArray(body?.entries) ? body.entries : [];
    const parsed: { prefectId: number; status: string }[] = [];
    const seen = new Set<number>();

    for (const entry of raw) {
        const prefectId = Number(entry?.prefectId);
        const status = String(entry?.status || "");
        if (!Number.isInteger(prefectId) || prefectId <= 0 || !GATE_STATUS_SET.has(status)) {
            return {
                ok: false,
                error: "Invalid entry: prefectId must be a positive integer and status one of Present, Absent, Late, EG, ES, Traitor, To be marked",
            };
        }
        if (seen.has(prefectId)) {
            return { ok: false, error: `Duplicate prefectId ${prefectId}` };
        }
        seen.add(prefectId);
        parsed.push({ prefectId, status });
    }

    return { ok: true, name, date, entries: parsed };
}

async function assertPrefectIdsExist(ids: number[]): Promise<string | null> {
    if (ids.length === 0) return null;
    const unique = [...new Set(ids)];
    const { data, error } = await supabase
        .from("prefects")
        .select("id")
        .in("id", unique);

    if (error) return error.message;
    if (!data || data.length !== unique.length) {
        return "One or more prefect ids do not exist";
    }
    return null;
}

async function upsertGeneralAttendanceEntries(
    recordId: number,
    entries: { prefectId: number; status: string }[]
): Promise<string | null> {
    if (entries.length === 0) return null;

    const now = new Date().toISOString();
    const rows = entries.map((e) => ({
        record_id: recordId,
        prefect_id: e.prefectId,
        status: e.status,
        updated_at: now,
    }));

    const { error } = await supabase
        .from("general_attendance_entries")
        .upsert(rows, { onConflict: "record_id,prefect_id" });

    return error ? error.message : null;
}

/**
 * GET /api/general-attendance
 *
 * List named off-site / special-duty attendance records, newest first.
 */
app.get("/api/general-attendance", async (_req: Request, res: Response) => {
    const { data: records, error: recordsErr } = await supabase
        .from("general_attendance")
        .select("id, name, date, created_at")
        .order("date", { ascending: false })
        .order("id", { ascending: false });

    if (recordsErr) {
        res.status(500).json({ error: recordsErr.message });
        return;
    }

    const { data: entryRows, error: entriesErr } = await supabase
        .from("general_attendance_entries")
        .select("record_id");

    if (entriesErr) {
        res.status(500).json({ error: entriesErr.message });
        return;
    }

    const counts = new Map<number, number>();
    for (const row of entryRows || []) {
        const id = Number(row.record_id);
        counts.set(id, (counts.get(id) || 0) + 1);
    }

    res.json({
        records: (records || []).map((r: any) => ({
            id: r.id,
            name: r.name,
            date: r.date,
            prefectCount: counts.get(r.id) || 0,
            createdAt: r.created_at,
        })),
    });
});

/**
 * GET /api/general-attendance/:id
 *
 * One record plus a row for every current house prefect. Prefects
 * added after the record was saved appear as "To be marked".
 */
app.get("/api/general-attendance/:id", async (req: Request, res: Response) => {
    const id = Number(req.params.id);
    if (!Number.isInteger(id) || id <= 0) {
        res.status(400).json({ error: "Invalid ID" });
        return;
    }

    const { data: record, error: recordErr } = await supabase
        .from("general_attendance")
        .select("*")
        .eq("id", id)
        .maybeSingle();

    if (recordErr) {
        res.status(500).json({ error: recordErr.message });
        return;
    }
    if (!record) {
        res.status(404).json({ error: "General attendance record not found" });
        return;
    }

    const { data: prefects, error: prefectErr } = await supabase
        .from("prefects")
        .select("id, pin, name, class, code")
        .order("name", { ascending: true });

    if (prefectErr) {
        res.status(500).json({ error: prefectErr.message });
        return;
    }

    const { data: entryRows, error: entriesErr } = await supabase
        .from("general_attendance_entries")
        .select("prefect_id, status")
        .eq("record_id", id);

    if (entriesErr) {
        res.status(500).json({ error: entriesErr.message });
        return;
    }

    const statusByPrefect = new Map<number, string>();
    for (const row of entryRows || []) {
        statusByPrefect.set(row.prefect_id, row.status);
    }

    res.json({
        id: record.id,
        name: record.name,
        date: record.date,
        createdAt: record.created_at,
        updatedAt: record.updated_at,
        entries: (prefects || []).map((p: any) => ({
            prefectId: p.id,
            pin: p.pin,
            name: p.name,
            class: p.class || null,
            code: p.code || null,
            status: statusByPrefect.get(p.id) || "To be marked",
        })),
    });
});

/**
 * POST /api/general-attendance
 *
 * Create a named off-site attendance record.
 * Body: { name, date, entries?: [{ prefectId, status }] }
 */
app.post("/api/general-attendance", async (req: Request, res: Response) => {
    const parsed = parseGeneralAttendanceBody(req.body);
    if (!parsed.ok) {
        res.status(400).json({ error: parsed.error });
        return;
    }

    const prefectErr = await assertPrefectIdsExist(parsed.entries.map((e) => e.prefectId));
    if (prefectErr) {
        const status = prefectErr.startsWith("One or more") ? 400 : 500;
        res.status(status).json({ error: prefectErr });
        return;
    }

    const now = new Date().toISOString();
    const { data: record, error: insertErr } = await supabase
        .from("general_attendance")
        .insert({ name: parsed.name, date: parsed.date, updated_at: now })
        .select()
        .single();

    if (insertErr || !record) {
        res.status(500).json({ error: insertErr?.message || "Failed to create record" });
        return;
    }

    const upsertErr = await upsertGeneralAttendanceEntries(record.id, parsed.entries);
    if (upsertErr) {
        res.status(500).json({ error: upsertErr });
        return;
    }

    console.log(`General attendance created: ${record.id} (${parsed.entries.length} prefects)`);

    res.status(201).json({
        success: true,
        id: record.id,
        name: record.name,
        date: record.date,
        count: parsed.entries.length,
    });
});

/**
 * PUT /api/general-attendance/:id
 *
 * Update name, date, and prefect statuses.
 * Body: { name, date, entries?: [{ prefectId, status }] }
 * Only prefect rows whose status changed are written.
 */
app.put("/api/general-attendance/:id", async (req: Request, res: Response) => {
    const id = Number(req.params.id);
    if (!Number.isInteger(id) || id <= 0) {
        res.status(400).json({ error: "Invalid ID" });
        return;
    }

    const parsed = parseGeneralAttendanceBody(req.body);
    if (!parsed.ok) {
        res.status(400).json({ error: parsed.error });
        return;
    }

    const { data: existing, error: fetchErr } = await supabase
        .from("general_attendance")
        .select("id, name, date")
        .eq("id", id)
        .maybeSingle();

    if (fetchErr) {
        res.status(500).json({ error: fetchErr.message });
        return;
    }
    if (!existing) {
        res.status(404).json({ error: "General attendance record not found" });
        return;
    }

    const prefectErr = await assertPrefectIdsExist(parsed.entries.map((e) => e.prefectId));
    if (prefectErr) {
        const status = prefectErr.startsWith("One or more") ? 400 : 500;
        res.status(status).json({ error: prefectErr });
        return;
    }

    const { data: existingEntries, error: entriesErr } = await supabase
        .from("general_attendance_entries")
        .select("prefect_id, status")
        .eq("record_id", id);

    if (entriesErr) {
        res.status(500).json({ error: entriesErr.message });
        return;
    }

    const current = new Map<number, string>();
    for (const row of existingEntries || []) {
        current.set(Number((row as any).prefect_id), String((row as any).status));
    }
    const changedEntries = entriesWithStatusChange(parsed.entries, current);
    const headerChanged =
        String((existing as any).name || "") !== parsed.name ||
        String((existing as any).date || "") !== parsed.date;

    const now = new Date().toISOString();
    if (headerChanged || changedEntries.length > 0) {
        const { error: updateErr } = await supabase
            .from("general_attendance")
            .update({ name: parsed.name, date: parsed.date, updated_at: now })
            .eq("id", id);

        if (updateErr) {
            res.status(500).json({ error: updateErr.message });
            return;
        }
    }

    if (changedEntries.length > 0) {
        const upsertErr = await upsertGeneralAttendanceEntries(id, changedEntries);
        if (upsertErr) {
            res.status(500).json({ error: upsertErr });
            return;
        }
    }

    console.log(`General attendance updated: ${id} (${changedEntries.length} prefects)`);

    res.json({
        success: true,
        id,
        name: parsed.name,
        date: parsed.date,
        count: changedEntries.length,
    });
});

const EVENT_TS = /^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}$/;

function normalizeEventTimestamp(raw: unknown): string | null {
    const s = String(raw || "").trim().replace("T", " ");
    if (/^\d{4}-\d{2}-\d{2} \d{2}:\d{2}$/.test(s)) return `${s}:00`;
    if (EVENT_TS.test(s)) return s;
    return null;
}

function parseSpecialEventBody(body: any): {
    ok: true;
    name: string;
    startAt: string;
    endAt: string;
} | { ok: false; error: string } {
    const name = String(body?.name || "").trim();
    if (!name) return { ok: false, error: "name is required" };
    if (name.length > 200) return { ok: false, error: "name must be 200 characters or fewer" };

    const startAt = normalizeEventTimestamp(body?.startAt ?? body?.start_at);
    const endAt = normalizeEventTimestamp(body?.endAt ?? body?.end_at);
    if (!startAt || !endAt) {
        return {
            ok: false,
            error: "startAt and endAt must be YYYY-MM-DD HH:MM or YYYY-MM-DD HH:MM:SS",
        };
    }
    if (endAt <= startAt) {
        return { ok: false, error: "endAt must be after startAt" };
    }
    return { ok: true, name, startAt, endAt };
}

function eventStatus(startAt: string, endAt: string, now: string): "upcoming" | "open" | "ended" {
    if (now < startAt) return "upcoming";
    if (now > endAt) return "ended";
    return "open";
}

function mapSpecialEventRow(row: any, now: string) {
    return {
        id: row.id,
        name: row.name,
        startAt: row.start_at,
        endAt: row.end_at,
        status: eventStatus(row.start_at, row.end_at, now),
        createdAt: row.created_at,
        updatedAt: row.updated_at,
    };
}

async function punchesInWindow(startAt: string, endAt: string): Promise<any[]> {
    return fetchAllRows((from, to) =>
        supabase
            .from("attendance_records")
            .select("pin, name, timestamp, time")
            .gte("timestamp", startAt)
            .lte("timestamp", endAt)
            .order("timestamp", { ascending: true })
            .range(from, to)
    );
}

function earliestPunchByPin(rows: any[]): Map<string, any> {
    const first = new Map<string, any>();
    for (const row of rows) {
        const pin = String(row.pin);
        if (!first.has(pin)) first.set(pin, row);
    }
    return first;
}

const EVENT_ATTENDANCE_MIGRATION =
    "Event attendance is not set up yet. Run migrations/special-event-attendance.sql in the Supabase SQL editor.";

function isEventAttendanceMissing(message: string): boolean {
    return (
        /special_event_entries|attendance_saved_at|excuses_applied_at/i.test(message) &&
        isMissingRelation(message)
    );
}

function clockFromTimestamp(timestamp: unknown): string | null {
    const part = String(timestamp || "").trim().split(" ")[1];
    return part || null;
}

function prefectEventRow(p: any) {
    return {
        prefectId: p.id,
        pin: p.pin,
        name: p.name,
        class: p.class || null,
        code: p.code || null,
        batchId: p.batch_id ?? null,
    };
}

async function upsertSpecialEventEntries(rows: any[]): Promise<string | null> {
    const size = 200;
    for (let i = 0; i < rows.length; i += size) {
        const { error } = await supabase
            .from("special_event_entries")
            .upsert(rows.slice(i, i + size), { onConflict: "event_id,prefect_id" });
        if (error) return error.message;
    }
    return null;
}

/**
 * Freeze who scanned during the window. Later punches and window edits
 * cannot change this roll. Non-present prefects are filled in when
 * excuses are applied.
 */
async function snapshotSpecialEventAttendance(event: {
    id: number;
    start_at: string;
    end_at: string;
}): Promise<{ ok: true } | { ok: false; missing: boolean; error: string }> {
    const fail = (message: string) => ({
        ok: false as const,
        missing: isEventAttendanceMissing(message),
        error: isEventAttendanceMissing(message) ? EVENT_ATTENDANCE_MIGRATION : message,
    });

    const { data: prefects, error: prefectErr } = await supabase
        .from("prefects")
        .select("id, pin");
    if (prefectErr) return fail(prefectErr.message);

    let punches: any[] = [];
    try {
        punches = await punchesInWindow(event.start_at, event.end_at);
    } catch (err: any) {
        return fail(err?.message || String(err));
    }

    const firstPunch = earliestPunchByPin(punches);
    const nowIso = new Date().toISOString();
    const rows = (prefects || []).flatMap((p: any) => {
        const punch = firstPunch.get(String(p.pin));
        if (!punch) return [];
        const signedIn = String(punch.timestamp || "").trim();
        return [
            {
                event_id: event.id,
                prefect_id: p.id,
                status: "Present",
                signed_in_at: signedIn || null,
                updated_at: nowIso,
            },
        ];
    });

    if (rows.length > 0) {
        const upsertErr = await upsertSpecialEventEntries(rows);
        if (upsertErr) return fail(upsertErr);
    }

    const { error: markErr } = await supabase
        .from("special_events")
        .update({ attendance_saved_at: nowIso, updated_at: nowIso })
        .eq("id", event.id)
        .is("attendance_saved_at", null);
    if (markErr) return fail(markErr.message);
    return { ok: true };
}

type EventExcusePrefect = {
    id: number;
    name: string;
    class: string | null;
    code: string | null;
    pin: string;
};

/** Same matching rules as the general-attendance paste lists. */
function matchSpecialEventExcuses(
    text: string,
    prefects: EventExcusePrefect[]
): { matchedIds: Set<number>; unmatchedTokens: string[] } {
    const byExact = new Map<string, number[]>();
    const bySurname = new Map<string, number[]>();
    const byCodeDigits = new Map<string, number[]>();

    const push = (map: Map<string, number[]>, key: string, id: number) => {
        if (!key) return;
        const list = map.get(key);
        if (list) {
            if (!list.includes(id)) list.push(id);
        } else {
            map.set(key, [id]);
        }
    };

    for (const p of prefects) {
        push(byExact, normalizeExcuseKey(p.name), p.id);
        push(byExact, normalizeExcuseKey(p.pin), p.id);
        if (p.class) push(byExact, normalizeExcuseKey(`${p.name} ${p.class}`), p.id);
        if (p.code) {
            const codeKey = normalizeExcuseKey(p.code);
            push(byExact, codeKey, p.id);
            const digits = codeKey.replace(/^[a-z]+/, "");
            if (digits) push(byCodeDigits, digits, p.id);
        }
        const parts = String(p.name || "").trim().split(/\s+/);
        const surname = parts.length ? parts[parts.length - 1] : "";
        push(bySurname, normalizeExcuseKey(surname), p.id);
    }

    const indexes = { byExact, bySurname, byCodeDigits };
    const resolve = (token: string): number | null => {
        const direct = resolveExcuseToken(token, indexes);
        if (direct != null) return direct;
        const withoutClass = token.replace(/\s+[-–—]\s+\S+.*$/, "").trim();
        if (withoutClass && withoutClass !== token) {
            return resolveExcuseToken(withoutClass, indexes);
        }
        return null;
    };

    const stripped = String(text || "")
        .split(/\r?\n/)
        .map((line) => line.replace(/^\s*(?:\d+\s*[\.\)\-:]\s+|[-•*]\s+)/, ""))
        .join("\n");
    const tokens = parseExcuseTokens(stripped);
    const matchedIds = new Set<number>();
    const unmatchedTokens: string[] = [];
    for (const token of tokens) {
        const cleaned = token
            .replace(/^\s*(?:\d+\s*[\.\)\-:]\s+|[-•*]\s+)/, "")
            .trim();
        const id = resolve(cleaned || token);
        if (id != null) matchedIds.add(id);
        else unmatchedTokens.push(cleaned || token);
    }
    return { matchedIds, unmatchedTokens };
}

/**
 * GET /api/special-events
 *
 * Named fingerprint sign-in windows. presentCount is unique prefects
 * who scanned during the window, or the saved Present rows once the
 * window has closed.
 */
app.get("/api/special-events", async (_req: Request, res: Response) => {
    let events: any[] | null = null;
    let error: { message: string } | null = null;
    const listed = await supabase
        .from("special_events")
        .select(
            "id, name, start_at, end_at, created_at, updated_at, attendance_saved_at, excuses_applied_at"
        )
        .order("start_at", { ascending: false })
        .order("id", { ascending: false });
    events = listed.data;
    error = listed.error;

    if (error && /attendance_saved_at|excuses_applied_at/.test(error.message)) {
        const fallback = await supabase
            .from("special_events")
            .select("id, name, start_at, end_at, created_at, updated_at")
            .order("start_at", { ascending: false })
            .order("id", { ascending: false });
        events = fallback.data;
        error = fallback.error;
    }

    if (error) {
        if (isMissingRelation(error.message)) {
            res.json({ events: [] });
            return;
        }
        res.status(500).json({ error: error.message });
        return;
    }

    const list = events || [];
    if (list.length === 0) {
        res.json({ events: [] });
        return;
    }

    const savedIds = list
        .filter((row: any) => row.attendance_saved_at)
        .map((row: any) => row.id as number);
    const savedPresent = new Map<number, number>();
    if (savedIds.length > 0) {
        const { data: entryRows, error: entryErr } = await supabase
            .from("special_event_entries")
            .select("event_id")
            .in("event_id", savedIds)
            .eq("status", "Present");
        if (entryErr && !isEventAttendanceMissing(entryErr.message)) {
            res.status(500).json({ error: entryErr.message });
            return;
        }
        for (const row of entryRows || []) {
            const eventId = Number(row.event_id);
            savedPresent.set(eventId, (savedPresent.get(eventId) || 0) + 1);
        }
    }

    const unsaved = list.filter((row: any) => !row.attendance_saved_at);
    let punches: any[] = [];
    let prefectPins = new Set<string>();
    if (unsaved.length > 0) {
        const minStart = unsaved.reduce(
            (min: string, row: any) => (row.start_at < min ? row.start_at : min),
            unsaved[0].start_at
        );
        const maxEnd = unsaved.reduce(
            (max: string, row: any) => (row.end_at > max ? row.end_at : max),
            unsaved[0].end_at
        );
        try {
            punches = await punchesInWindow(minStart, maxEnd);
        } catch (err: any) {
            res.status(500).json({ error: err.message || String(err) });
            return;
        }

        const { data: prefectRows, error: prefectErr } = await supabase
            .from("prefects")
            .select("pin");
        if (prefectErr) {
            res.status(500).json({ error: prefectErr.message });
            return;
        }
        prefectPins = new Set((prefectRows || []).map((p: any) => String(p.pin)));
    }

    const now = getSriLankanTimeString();
    res.json({
        events: list.map((row: any) => {
            let presentCount = savedPresent.get(row.id) || 0;
            if (!row.attendance_saved_at) {
                const pins = new Set<string>();
                for (const punch of punches) {
                    if (!prefectPins.has(String(punch.pin))) continue;
                    if (punch.timestamp < row.start_at || punch.timestamp > row.end_at) continue;
                    pins.add(String(punch.pin));
                }
                presentCount = pins.size;
            }
            return {
                ...mapSpecialEventRow(row, now),
                presentCount,
                attendanceSaved: Boolean(row.attendance_saved_at),
                excusesApplied: Boolean(row.excuses_applied_at),
            };
        }),
    });
});

/**
 * Prefects on email leave (leave_excuses) whose dates overlap this
 * event, one code (or name) per line. Used to prefill the excuse box.
 */
async function suggestedEventExcuses(startAt: string, endAt: string): Promise<string> {
    const startDate = String(startAt || "").slice(0, 10);
    const endDate = String(endAt || "").slice(0, 10);
    if (!/^\d{4}-\d{2}-\d{2}$/.test(startDate) || !/^\d{4}-\d{2}-\d{2}$/.test(endDate)) {
        return "";
    }

    const { data, error } = await supabase
        .from("leave_excuses")
        .select(
            `
            id,
            leave_excuse_prefects (
                prefect_id,
                prefects ( id, name, code, pin )
            )
        `
        )
        .lte("start_date", endDate)
        .gte("end_date", startDate);

    if (error) {
        if (!isMissingRelation(error.message)) {
            console.error("leave_excuses for special event:", error.message);
        }
        return "";
    }

    const labels = new Map<number, string>();
    for (const row of data || []) {
        for (const member of (row as any).leave_excuse_prefects || []) {
            const prefect = member.prefects || {};
            const id = Number(member.prefect_id ?? prefect.id);
            if (!Number.isInteger(id) || id <= 0) continue;
            const label = leaveExcusePrefectLabel(prefect);
            if (label) labels.set(id, label);
        }
    }

    return [...labels.values()]
        .sort((a, b) => a.localeCompare(b, undefined, { sensitivity: "base" }))
        .join("\n");
}

/**
 * GET /api/special-events/:id
 *
 * While the window is open, present is the earliest scan in the window.
 * Once it ends, that roll is saved. After excuses are submitted, entries
 * is the full saved record (Present, EG, Traitor).
 */
app.get("/api/special-events/:id", async (req: Request, res: Response) => {
    const id = Number(req.params.id);
    if (!Number.isInteger(id) || id <= 0) {
        res.status(400).json({ error: "Invalid ID" });
        return;
    }

    const { data: event, error } = await supabase
        .from("special_events")
        .select("*")
        .eq("id", id)
        .maybeSingle();

    if (error) {
        res.status(500).json({ error: error.message });
        return;
    }
    if (!event) {
        res.status(404).json({ error: "Event not found" });
        return;
    }

    const nowSl = getSriLankanTimeString();
    const status = eventStatus(event.start_at, event.end_at, nowSl);
    let savedAt: string | null = event.attendance_saved_at || null;
    const excusesAt: string | null = event.excuses_applied_at || null;
    let attendanceUnavailable = false;
    let attendanceJustSaved = false;
    const prefetchOnly = req.get("x-hpa-prefetch") === "1";

    if (status === "ended" && !savedAt && !excusesAt && !prefetchOnly) {
        const snap = await snapshotSpecialEventAttendance(event);
        if (!snap.ok) {
            if (!snap.missing) {
                res.status(500).json({ error: snap.error });
                return;
            }
            attendanceUnavailable = true;
        } else {
            savedAt = new Date().toISOString();
            attendanceJustSaved = true;
        }
    }

    const { data: prefects, error: prefectErr } = await supabase
        .from("prefects")
        .select("id, pin, name, class, code, batch_id")
        .order("name", { ascending: true });
    if (prefectErr) {
        res.status(500).json({ error: prefectErr.message });
        return;
    }

    const suggestedExcused = excusesAt
        ? ""
        : await suggestedEventExcuses(event.start_at, event.end_at);

    const base = {
        ...mapSpecialEventRow(event, nowSl),
        attendanceSaved: Boolean(savedAt),
        excusesApplied: Boolean(excusesAt),
        attendanceUnavailable,
        attendanceJustSaved,
        suggestedExcused,
    };

    if (!savedAt) {
        let punches: any[] = [];
        try {
            punches = await punchesInWindow(event.start_at, event.end_at);
        } catch (err: any) {
            res.status(500).json({ error: err.message || String(err) });
            return;
        }

        const firstPunch = earliestPunchByPin(punches);
        const present: any[] = [];
        const absent: any[] = [];
        for (const p of prefects || []) {
            const punch = firstPunch.get(String(p.pin));
            const row = prefectEventRow(p);
            if (punch) {
                present.push({
                    ...row,
                    timestamp: punch.timestamp,
                    time: punch.time,
                });
            } else {
                absent.push(row);
            }
        }
        present.sort((a, b) => String(a.timestamp).localeCompare(String(b.timestamp)));
        res.json({
            ...base,
            presentCount: present.length,
            present,
            absent,
            entries: [],
        });
        return;
    }

    const { data: entryRows, error: entriesErr } = await supabase
        .from("special_event_entries")
        .select("prefect_id, status, signed_in_at")
        .eq("event_id", id);
    if (entriesErr) {
        res.status(500).json({
            error: isEventAttendanceMissing(entriesErr.message)
                ? EVENT_ATTENDANCE_MIGRATION
                : entriesErr.message,
        });
        return;
    }

    const byId = new Map<number, any>();
    for (const row of entryRows || []) byId.set(Number(row.prefect_id), row);

    if (!excusesAt) {
        const present: any[] = [];
        const absent: any[] = [];
        for (const p of prefects || []) {
            const saved = byId.get(Number(p.id));
            const row = prefectEventRow(p);
            if (saved?.status === "Present") {
                present.push({
                    ...row,
                    timestamp: saved.signed_in_at,
                    time: clockFromTimestamp(saved.signed_in_at),
                });
            } else {
                absent.push(row);
            }
        }
        present.sort((a, b) => String(a.timestamp).localeCompare(String(b.timestamp)));
        res.json({
            ...base,
            presentCount: present.length,
            present,
            absent,
            entries: [],
        });
        return;
    }

    const entries = (prefects || []).flatMap((p: any) => {
        const saved = byId.get(Number(p.id));
        if (!saved) return [];
        return [
            {
                ...prefectEventRow(p),
                status: saved.status,
                timestamp: saved.signed_in_at || null,
                time: clockFromTimestamp(saved.signed_in_at),
            },
        ];
    });
    res.json({
        ...base,
        presentCount: entries.filter((row: any) => row.status === "Present").length,
        present: [],
        absent: [],
        entries,
    });
});

/**
 * POST /api/special-events/:id/excuses
 *
 * Body: { excused: string }
 * Present sign-ins stay Present. Matched names become EG. Everyone
 * else on the roll becomes Traitor. One submit; the record stays put.
 */
app.post("/api/special-events/:id/excuses", async (req: Request, res: Response) => {
    const id = Number(req.params.id);
    if (!Number.isInteger(id) || id <= 0) {
        res.status(400).json({ error: "Invalid ID" });
        return;
    }

    const { data: event, error } = await supabase
        .from("special_events")
        .select("id, name, attendance_saved_at, excuses_applied_at")
        .eq("id", id)
        .maybeSingle();
    if (error) {
        res.status(500).json({
            error: isEventAttendanceMissing(error.message)
                ? EVENT_ATTENDANCE_MIGRATION
                : error.message,
        });
        return;
    }
    if (!event) {
        res.status(404).json({ error: "Event not found" });
        return;
    }
    if (!event.attendance_saved_at) {
        res.status(400).json({
            error: "Attendance is saved when the sign-in window closes.",
        });
        return;
    }
    if (event.excuses_applied_at) {
        res.status(409).json({
            error: "Excuses have already been saved for this event.",
        });
        return;
    }

    const { data: prefects, error: prefectErr } = await supabase
        .from("prefects")
        .select("id, pin, name, class, code");
    if (prefectErr) {
        res.status(500).json({ error: prefectErr.message });
        return;
    }

    const roster: EventExcusePrefect[] = (prefects || []).map((p: any) => ({
        id: p.id,
        name: p.name,
        class: p.class || null,
        code: p.code || null,
        pin: String(p.pin),
    }));
    const { matchedIds, unmatchedTokens } = matchSpecialEventExcuses(
        String(req.body?.excused ?? ""),
        roster
    );
    if (String(req.body?.excused ?? "").trim() && matchedIds.size === 0) {
        res.status(400).json({
            error: `No prefect matched: ${unmatchedTokens.slice(0, 8).join(", ")}. Use a code, full name, surname, or PIN.`,
            unmatched: unmatchedTokens,
        });
        return;
    }

    const { data: savedRows, error: savedErr } = await supabase
        .from("special_event_entries")
        .select("prefect_id, status, signed_in_at")
        .eq("event_id", id);
    if (savedErr) {
        res.status(500).json({
            error: isEventAttendanceMissing(savedErr.message)
                ? EVENT_ATTENDANCE_MIGRATION
                : savedErr.message,
        });
        return;
    }

    const signedAt = new Map<number, string | null>();
    const presentIds = new Set<number>();
    const currentStatus = new Map<number, string>();
    for (const row of savedRows || []) {
        const prefectId = Number(row.prefect_id);
        currentStatus.set(prefectId, String(row.status));
        if (row.status === "Present") presentIds.add(prefectId);
        if (row.signed_in_at) signedAt.set(prefectId, String(row.signed_in_at));
    }

    const nowIso = new Date().toISOString();
    const decided = roster.map((p) => {
        let status = "Traitor";
        if (presentIds.has(p.id)) status = "Present";
        else if (matchedIds.has(p.id)) status = "EG";
        return {
            event_id: id,
            prefect_id: p.id,
            status,
            signed_in_at: signedAt.get(p.id) || null,
            updated_at: nowIso,
        };
    });
    const rows = decided.filter((row) => currentStatus.get(row.prefect_id) !== row.status);

    if (rows.length > 0) {
        const upsertErr = await upsertSpecialEventEntries(rows);
        if (upsertErr) {
            res.status(500).json({
                error: isEventAttendanceMissing(upsertErr)
                    ? EVENT_ATTENDANCE_MIGRATION
                    : upsertErr,
            });
            return;
        }
    }

    const { error: markErr } = await supabase
        .from("special_events")
        .update({ excuses_applied_at: nowIso, updated_at: nowIso })
        .eq("id", id)
        .is("excuses_applied_at", null);
    if (markErr) {
        res.status(500).json({
            error: isEventAttendanceMissing(markErr.message)
                ? EVENT_ATTENDANCE_MIGRATION
                : markErr.message,
        });
        return;
    }

    const present = decided.filter((row) => row.status === "Present").length;
    const excused = decided.filter((row) => row.status === "EG").length;
    const traitors = decided.filter((row) => row.status === "Traitor").length;
    console.log(`Special event excuses applied: ${id} (${present} present, ${excused} excused, ${traitors} traitors)`);
    res.json({
        success: true,
        eventName: event.name,
        unmatched: unmatchedTokens,
        present,
        excused,
        traitors,
    });
});

/**
 * POST /api/special-events
 *
 * Body: { name, startAt, endAt }
 */
app.post("/api/special-events", async (req: Request, res: Response) => {
    const parsed = parseSpecialEventBody(req.body);
    if (!parsed.ok) {
        res.status(400).json({ error: parsed.error });
        return;
    }

    const now = new Date().toISOString();
    const { data: event, error } = await supabase
        .from("special_events")
        .insert({
            name: parsed.name,
            start_at: parsed.startAt,
            end_at: parsed.endAt,
            updated_at: now,
        })
        .select()
        .single();

    if (error || !event) {
        res.status(500).json({
            error: isMissingRelation(error?.message || "")
                ? "Special events table is missing. Run migrations/special-events.sql in the Supabase SQL editor."
                : error?.message || "Failed to create event",
        });
        return;
    }

    console.log(`Special event created: ${event.id} (${parsed.startAt} – ${parsed.endAt})`);
    res.status(201).json({
        success: true,
        ...mapSpecialEventRow(event, getSriLankanTimeString()),
        presentCount: 0,
    });
});

/**
 * PUT /api/special-events/:id
 *
 * Body: { name, startAt, endAt }
 */
app.put("/api/special-events/:id", async (req: Request, res: Response) => {
    const id = Number(req.params.id);
    if (!Number.isInteger(id) || id <= 0) {
        res.status(400).json({ error: "Invalid ID" });
        return;
    }

    const parsed = parseSpecialEventBody(req.body);
    if (!parsed.ok) {
        res.status(400).json({ error: parsed.error });
        return;
    }

    let existing: any = null;
    let fetchErr: { message: string } | null = null;
    const primary = await supabase
        .from("special_events")
        .select("id, name, start_at, end_at, attendance_saved_at")
        .eq("id", id)
        .maybeSingle();
    existing = primary.data;
    fetchErr = primary.error;
    if (fetchErr && /attendance_saved_at/.test(fetchErr.message)) {
        const fallback = await supabase
            .from("special_events")
            .select("id, name, start_at, end_at")
            .eq("id", id)
            .maybeSingle();
        existing = fallback.data;
        fetchErr = fallback.error;
    }
    if (fetchErr) {
        res.status(500).json({ error: fetchErr.message });
        return;
    }
    if (!existing) {
        res.status(404).json({ error: "Event not found" });
        return;
    }
    if (
        existing.attendance_saved_at &&
        (parsed.startAt !== existing.start_at || parsed.endAt !== existing.end_at)
    ) {
        res.status(400).json({
            error: "The sign-in window is locked because attendance has been saved.",
        });
        return;
    }

    const now = new Date().toISOString();
    const { data: event, error } = await supabase
        .from("special_events")
        .update({
            name: parsed.name,
            start_at: parsed.startAt,
            end_at: parsed.endAt,
            updated_at: now,
        })
        .eq("id", id)
        .select()
        .single();

    if (error || !event) {
        res.status(500).json({ error: error?.message || "Failed to update event" });
        return;
    }

    console.log(`Special event updated: ${id}`);
    res.json({
        success: true,
        ...mapSpecialEventRow(event, getSriLankanTimeString()),
        previous: {
            name: existing.name,
            startAt: existing.start_at,
            endAt: existing.end_at,
        },
    });
});

/**
 * DELETE /api/special-events/:id
 */
app.delete("/api/special-events/:id", async (req: Request, res: Response) => {
    const id = Number(req.params.id);
    if (!Number.isInteger(id) || id <= 0) {
        res.status(400).json({ error: "Invalid ID" });
        return;
    }

    const { data: existing, error: fetchErr } = await supabase
        .from("special_events")
        .select("id, name, start_at, end_at")
        .eq("id", id)
        .maybeSingle();
    if (fetchErr) {
        res.status(500).json({ error: fetchErr.message });
        return;
    }
    if (!existing) {
        res.status(404).json({ error: "Event not found" });
        return;
    }

    const { error } = await supabase.from("special_events").delete().eq("id", id);
    if (error) {
        res.status(500).json({ error: error.message });
        return;
    }

    console.log(`Special event deleted: ${id}`);
    res.json({
        success: true,
        id,
        name: existing.name,
        startAt: existing.start_at,
        endAt: existing.end_at,
    });
});

/**
 * GET /api/gate-sheet
 *
 * Returns every house prefect together with their weekly gate-duty
 * assignments. Each row has days: { 1: "MG"|null, ..., 5: ... }
 * where 1 = Monday ... 5 = Friday.
 */
app.get("/api/gate-sheet", async (_req: Request, res: Response) => {
    const { data: prefectRows, error: prefectErr } = await supabase
        .from("prefects")
        .select("*")
        .order("name", { ascending: true });

    if (prefectErr) {
        res.status(500).json({ error: prefectErr.message });
        return;
    }

    const { data: sheetRows, error: sheetErr } = await supabase
        .from("gate_sheet")
        .select("prefect_id, day_of_week, assignment");

    if (sheetErr) {
        res.status(500).json({ error: sheetErr.message });
        return;
    }

    const byPrefect = new Map<number, Record<number, string>>();
    for (const row of sheetRows || []) {
        let days = byPrefect.get(row.prefect_id);
        if (!days) {
            days = {};
            byPrefect.set(row.prefect_id, days);
        }
        days[row.day_of_week] = row.assignment;
    }

    const rows = (prefectRows || []).map((p: any) => {
        const days = byPrefect.get(p.id) || {};
        return {
            prefectId: p.id,
            pin: p.pin,
            name: p.name,
            class: p.class || null,
            registered: !!p.registered,
            days: {
                1: days[1] || null,
                2: days[2] || null,
                3: days[3] || null,
                4: days[4] || null,
                5: days[5] || null,
            },
        };
    });

    res.json({ rows });
});

/**
 * PUT /api/gate-sheet
 *
 * Save the weekly gate-duty roster. Body:
 *   { rows: [{ prefectId: number, days: { 1: "MG"|null, ..., 5: ... } }] }
 *
 * The client always sends the full grid, so the server replaces the
 * assignments for the given prefects (delete + insert). Clearing a
 * cell simply means that (prefect, day) row is not inserted.
 */
app.put("/api/gate-sheet", async (req: Request, res: Response) => {
    const rows: any[] = Array.isArray(req.body?.rows) ? req.body.rows : [];

    if (rows.length === 0) {
        res.status(400).json({ error: "rows is required" });
        return;
    }

    const ASSIGNMENTS = new Set(["MG", "PG", "PBG"]);
    const DAYS = [1, 2, 3, 4, 5];

    const toInsert: any[] = [];
    const prefectIds = new Set<number>();

    for (const row of rows) {
        const prefectId = Number(row?.prefectId);
        if (!Number.isInteger(prefectId) || prefectId <= 0) {
            res.status(400).json({ error: "Invalid row: prefectId must be a positive integer" });
            return;
        }
        prefectIds.add(prefectId);

        const days = row?.days && typeof row.days === "object" ? row.days : {};
        for (const day of DAYS) {
            const value = days[day];
            if (value === null || value === undefined || value === "") continue;
            const assignment = String(value).trim();
            if (!ASSIGNMENTS.has(assignment)) {
                res.status(400).json({
                    error: `Invalid assignment "${assignment}" for prefect ${prefectId}, day ${day}. Must be MG, PG or PBG.`,
                });
                return;
            }
            toInsert.push({
                prefect_id: prefectId,
                day_of_week: day,
                assignment,
                updated_at: new Date().toISOString(),
            });
        }
    }

    // Make sure the prefect ids exist
    const ids = [...prefectIds];
    const { data: prefectRows, error: prefectErr } = await supabase
        .from("prefects")
        .select("id")
        .in("id", ids);

    if (prefectErr) {
        res.status(500).json({ error: prefectErr.message });
        return;
    }

    if (!prefectRows || prefectRows.length !== ids.length) {
        res.status(400).json({ error: "One or more prefect ids do not exist" });
        return;
    }

    // Full replace for the affected prefects
    const { error: delErr } = await supabase
        .from("gate_sheet")
        .delete()
        .in("prefect_id", ids);

    if (delErr) {
        res.status(500).json({ error: delErr.message });
        return;
    }

    if (toInsert.length > 0) {
        const { error: insErr } = await supabase
            .from("gate_sheet")
            .insert(toInsert);

        if (insErr) {
            res.status(500).json({ error: insErr.message });
            return;
        }
    }

    console.log(`Gate sheet saved: ${toInsert.length} assignments for ${ids.length} prefects`);

    res.json({ success: true, count: toInsert.length });
});

/**
 * GET /api/users
 *
 * Returns all known users.
 */
app.get("/api/users", (_req: Request, res: Response) => {
    const allUsers = Array.from(users.values());

    res.json({
        count: allUsers.length,
        users: allUsers.map((u) => ({
            pin: u.PIN,
            name: u.Name || null,
            privilege: u.Pri ?? u.Privilege ?? "0",
            card: u.Card || null
        }))
    });
});

/**
 * GET /api/batches
 *
 * Returns all batches with their member prefects.
 */
app.get("/api/batches", async (_req: Request, res: Response) => {
    const { data: batches, error } = await supabase
        .from("batches")
        .select("*")
        .order("name", { ascending: true });

    if (error) {
        res.status(500).json({ error: error.message });
        return;
    }

    const { data: prefects, error: prefErr } = await supabase
        .from("prefects")
        .select("id, name, class, code, pin, registered, batch_id, created_at")
        .not("batch_id", "is", null)
        .order("name", { ascending: true });

    if (prefErr) {
        res.status(500).json({ error: prefErr.message });
        return;
    }

    const membersByBatch = new Map<number, any[]>();
    for (const p of prefects || []) {
        const list = membersByBatch.get(p.batch_id) || [];
        list.push(p);
        membersByBatch.set(p.batch_id, list);
    }

    const result = (batches || []).map((b: any) =>
        serializeBatch(b, membersByBatch.get(b.id) || [])
    );

    res.json({ count: result.length, batches: result });
});

/**
 * GET /api/batches/:id
 */
app.get("/api/batches/:id", async (req: Request, res: Response) => {
    const id = Number(req.params.id);
    if (!Number.isInteger(id) || id <= 0) {
        res.status(400).json({ error: "Invalid batch id" });
        return;
    }

    const batch = await fetchBatchWithMembers(id);
    if (!batch) {
        res.status(404).json({ error: "Batch not found" });
        return;
    }

    res.json({ batch });
});

/**
 * POST /api/batches
 *
 * Create a batch.
 * Body: { name, morningSigninTime?, prefectIds?, extended? }
 */
app.post("/api/batches", async (req: Request, res: Response) => {
    const name = String(req.body?.name || "").trim();
    const morningSigninTime = String(
        req.body?.morningSigninTime || "07:30"
    ).trim();
    const extended = req.body?.extended === true;
    const prefectIds = parsePrefectIds(req.body?.prefectIds ?? []);

    if (!name) {
        res.status(400).json({ error: "Name is required" });
        return;
    }
    if (!TIME_HHMM_RE.test(morningSigninTime)) {
        res.status(400).json({
            error: "morningSigninTime must be in HH:MM (24-hour) format",
        });
        return;
    }
    if (prefectIds === null) {
        res.status(400).json({ error: "prefectIds must be an array of ids" });
        return;
    }

    const { data: created, error } = await supabase
        .from("batches")
        .insert({
            name,
            morning_signin_time: morningSigninTime,
            extended,
        })
        .select()
        .single();

    if (error || !created) {
        res.status(500).json({ error: error?.message || "Failed to create batch" });
        return;
    }

    const memberErr = await setBatchMembers(created.id, prefectIds);
    if (memberErr) {
        await supabase.from("batches").delete().eq("id", created.id);
        res.status(400).json({ error: memberErr });
        return;
    }

    const batch = await fetchBatchWithMembers(created.id);
    res.status(201).json({ batch });
});

/**
 * PUT /api/batches/:id
 *
 * Update name, morningSigninTime, extended, and/or prefectIds.
 */
app.put("/api/batches/:id", async (req: Request, res: Response) => {
    const id = Number(req.params.id);
    if (!Number.isInteger(id) || id <= 0) {
        res.status(400).json({ error: "Invalid batch id" });
        return;
    }

    const { data: existing, error: findErr } = await supabase
        .from("batches")
        .select("*")
        .eq("id", id)
        .maybeSingle();

    if (findErr) {
        res.status(500).json({ error: findErr.message });
        return;
    }
    if (!existing) {
        res.status(404).json({ error: "Batch not found" });
        return;
    }

    const updates: Record<string, any> = {};

    if (req.body?.name !== undefined) {
        const name = String(req.body.name || "").trim();
        if (!name) {
            res.status(400).json({ error: "Name is required" });
            return;
        }
        updates.name = name;
    }

    if (req.body?.morningSigninTime !== undefined) {
        const morningSigninTime = String(req.body.morningSigninTime || "").trim();
        if (!TIME_HHMM_RE.test(morningSigninTime)) {
            res.status(400).json({
                error: "morningSigninTime must be in HH:MM (24-hour) format",
            });
            return;
        }
        updates.morning_signin_time = morningSigninTime;
    }

    if (req.body?.extended !== undefined) {
        updates.extended = req.body.extended === true;
    }

    if (Object.keys(updates).length > 0) {
        const { error: updErr } = await supabase
            .from("batches")
            .update(updates)
            .eq("id", id);
        if (updErr) {
            res.status(500).json({ error: updErr.message });
            return;
        }
    }

    if (req.body?.prefectIds !== undefined) {
        const prefectIds = parsePrefectIds(req.body.prefectIds);
        if (prefectIds === null) {
            res.status(400).json({ error: "prefectIds must be an array of ids" });
            return;
        }
        const memberErr = await setBatchMembers(id, prefectIds);
        if (memberErr) {
            res.status(400).json({ error: memberErr });
            return;
        }
    }

    const batch = await fetchBatchWithMembers(id);
    res.json({ batch });
});

/**
 * DELETE /api/batches/:id
 *
 * Deletes the batch; members' batch_id is cleared via ON DELETE SET NULL.
 */
app.delete("/api/batches/:id", async (req: Request, res: Response) => {
    const id = Number(req.params.id);
    if (!Number.isInteger(id) || id <= 0) {
        res.status(400).json({ error: "Invalid batch id" });
        return;
    }

    const { error } = await supabase.from("batches").delete().eq("id", id);
    if (error) {
        res.status(500).json({ error: error.message });
        return;
    }

    res.json({ success: true });
});

function serializeTieDuty(row: any) {
    return {
        id: row.id,
        dutyDate: row.duty_date,
        prefectCount: row.prefect_count,
        batchNames: row.batch_names || [],
        createdAt: row.created_at,
        members: (row.tie_duty_members || [])
            .map((m: any) => ({
                prefectId: m.prefect_id ?? null,
                name: m.prefect_name,
                pin: m.prefect_pin,
                code: m.prefect_code ?? null,
                class: m.prefect_class ?? null,
                batchName: m.batch_name ?? null,
                wasSuspended: !!m.was_suspended,
            }))
            .sort((a: any, b: any) => a.name.localeCompare(b.name)),
    };
}

/**
 * GET /api/tie-duties
 *
 * Every recorded tie-duty assignment with its selected prefects,
 * latest duty date first.
 */
app.get("/api/tie-duties", async (_req: Request, res: Response) => {
    const { data, error } = await supabase
        .from("tie_duties")
        .select("*, tie_duty_members(*)")
        .order("duty_date", { ascending: false })
        .order("created_at", { ascending: false });

    if (error) {
        res.status(500).json({ error: error.message });
        return;
    }

    res.json({ tieDuties: (data || []).map(serializeTieDuty) });
});

type TieDutyPool = {
    dutyDate: string;
    /** Total prefects on duty, suspended included. */
    count: number;
    batchIds: number[];
    /** Every batch, so suspended prefects outside the selection get a name. */
    batchNameById: Map<number, string>;
    /** Prefects suspended on dutyDate, from any batch; always on duty. */
    suspended: any[];
    /** Non-suspended prefects in the selected batches; random picks come from here. */
    pool: any[];
    /** Places left for random picks after the suspended prefects. */
    randomCount: number;
};

/**
 * Validate { dutyDate, count, batchIds } and split prefects into the
 * suspended (automatic) group and the random-draw pool.
 */
async function loadTieDutyPool(
    body: any
): Promise<{ status: number; error: string } | TieDutyPool> {
    const dutyDate = String(body?.dutyDate || "").trim();
    const count = Number(body?.count);
    const batchIds = parsePrefectIds(body?.batchIds);

    if (!DATE_YMD_RE.test(dutyDate)) {
        return { status: 400, error: "Duty date must be in YYYY-MM-DD format" };
    }
    if (!Number.isInteger(count) || count < 1) {
        return { status: 400, error: "Number of house prefects must be a positive whole number" };
    }
    if (!batchIds || batchIds.length === 0) {
        return { status: 400, error: "Select at least one batch" };
    }

    const { data: batchRows, error: batchErr } = await supabase
        .from("batches")
        .select("id, name");

    if (batchErr) return { status: 500, error: batchErr.message };

    const batchNameById = new Map<number, string>(
        (batchRows || []).map((b: any) => [b.id, b.name])
    );
    if (batchIds.some((id) => !batchNameById.has(id))) {
        return { status: 400, error: "One or more selected batches no longer exist" };
    }

    const { data: prefectRows, error: prefectErr } = await supabase
        .from("prefects")
        .select("id, name, pin, code, class, batch_id")
        .order("name", { ascending: true });

    if (prefectErr) return { status: 500, error: prefectErr.message };

    const suspensionMap = await loadSuspensionMap();
    const selectedBatches = new Set(batchIds);
    const suspended: any[] = [];
    const pool: any[] = [];
    for (const p of prefectRows || []) {
        if (isSuspendedOn(p.id, dutyDate, suspensionMap)) suspended.push(p);
        else if (p.batch_id != null && selectedBatches.has(p.batch_id)) pool.push(p);
    }

    return {
        dutyDate,
        count,
        batchIds,
        batchNameById,
        suspended,
        pool,
        randomCount: Math.max(0, count - suspended.length),
    };
}

function tieDutyCandidate(p: any, batchNameById: Map<number, string>, wasSuspended: boolean) {
    return {
        prefectId: p.id,
        name: p.name,
        pin: p.pin,
        code: p.code ?? null,
        class: p.class ?? null,
        batchName: batchNameById.get(p.batch_id) ?? null,
        wasSuspended,
    };
}

/** Resolve pasted names/codes/PINs to prefect ids (unmatched tokens ignored). */
function resolveExemptPrefectIdsFromText(
    text: string,
    prefects: ExcusePrefect[]
): number[] {
    const tokens = parseExcuseTokens(text);
    if (tokens.length === 0) return [];
    const indexes = buildExcuseIndexes(prefects);
    const ids = new Set<number>();
    for (const token of tokens) {
        const id = resolveExcuseToken(token, indexes);
        if (id != null) ids.add(id);
    }
    return [...ids];
}

/**
 * POST /api/tie-duties/draw
 *
 * Build a tie-duty list WITHOUT saving — the preview shown before the user
 * confirms. Everyone suspended on the duty date is included automatically;
 * the remaining places are drawn at random (equal chance) from the
 * selected batches.
 * Body: {
 *   dutyDate, count, batchIds,
 *   excludePrefectIds?: number[],  // Reassign: prior random picks
 *   exemptText?: string            // names/codes/PINs excluded from random pool
 * }
 */
app.post("/api/tie-duties/draw", async (req: Request, res: Response) => {
    const loaded = await loadTieDutyPool(req.body);
    if ("error" in loaded) {
        res.status(loaded.status).json({ error: loaded.error });
        return;
    }

    const { batchNameById, suspended, pool, randomCount } = loaded;

    const { data: prefectRows, error: prefectErr } = await supabase
        .from("prefects")
        .select("id, name, code, pin");

    if (prefectErr) {
        res.status(500).json({ error: prefectErr.message });
        return;
    }

    const excusePrefects: ExcusePrefect[] = (prefectRows || []).map((p: any) => ({
        id: Number(p.id),
        name: String(p.name || ""),
        code: p.code == null ? null : String(p.code),
        pin: String(p.pin || ""),
    }));

    const fromText = resolveExemptPrefectIdsFromText(
        String(req.body?.exemptText ?? ""),
        excusePrefects
    );
    const exclude = new Set([
        ...(parsePrefectIds(req.body?.excludePrefectIds) || []),
        ...fromText,
    ]);
    const candidates = pool.filter((p: any) => !exclude.has(p.id));

    if (randomCount > candidates.length) {
        const n = candidates.length;
        const exemptedFromPool = pool.filter((p: any) => fromText.includes(p.id)).length;
        let error: string;
        if (exemptedFromPool > 0 && (parsePrefectIds(req.body?.excludePrefectIds) || []).length === 0) {
            error =
                `Only ${n} eligible house prefect${n === 1 ? " remains" : "s remain"} after exemptions` +
                ` (${exemptedFromPool} exempted), but ${randomCount} ${randomCount === 1 ? "is" : "are"} needed` +
                ` alongside the ${suspended.length} suspended`;
        } else if (exclude.size > 0) {
            error =
                `Only ${n} house prefect${n === 1 ? " hasn't" : "s haven't"} been drawn already — not enough to reassign ${randomCount}`;
        } else {
            error =
                `Only ${n} non-suspended house prefect${n === 1 ? " is" : "s are"} in the selected batches, but ${randomCount} ${randomCount === 1 ? "is" : "are"} needed alongside the ${suspended.length} suspended`;
        }
        res.status(400).json({ error });
        return;
    }

    // Partial Fisher–Yates: the first `randomCount` slots end up uniformly random.
    for (let i = 0; i < randomCount; i++) {
        const j = i + randomInt(candidates.length - i);
        [candidates[i], candidates[j]] = [candidates[j], candidates[i]];
    }

    res.json({
        members: [
            ...suspended.map((p: any) => tieDutyCandidate(p, batchNameById, true)),
            ...candidates
                .slice(0, randomCount)
                .map((p: any) => tieDutyCandidate(p, batchNameById, false)),
        ].sort((a, b) => a.name.localeCompare(b.name)),
        randomCount,
        remaining: candidates.length - randomCount,
        exemptedCount: fromText.length,
    });
});

/**
 * POST /api/tie-duties
 *
 * Save a confirmed tie duty.
 * Body: { dutyDate, count, batchIds, prefectIds: number[] }
 * prefectIds come from a prior /draw: every prefect suspended on dutyDate
 * plus exactly `randomCount` others from the selected batches.
 */
app.post("/api/tie-duties", async (req: Request, res: Response) => {
    const loaded = await loadTieDutyPool(req.body);
    if ("error" in loaded) {
        res.status(loaded.status).json({ error: loaded.error });
        return;
    }

    const { dutyDate, batchIds, batchNameById, suspended, pool, randomCount } = loaded;
    const prefectIds = parsePrefectIds(req.body?.prefectIds);
    if (!prefectIds) {
        res.status(400).json({ error: "prefectIds is required" });
        return;
    }

    const chosen = new Set(prefectIds);
    const missing = suspended.filter((p: any) => !chosen.has(p.id));
    if (missing.length > 0) {
        res.status(400).json({
            error: `${missing.map((p: any) => p.name).join(", ")} ${missing.length === 1 ? "is" : "are"} suspended on this date and must be on duty. Assign again.`,
        });
        return;
    }

    const suspendedIds = new Set(suspended.map((p: any) => p.id));
    const randomIds = prefectIds.filter((id) => !suspendedIds.has(id));
    if (randomIds.length !== randomCount) {
        res.status(400).json({ error: "Selected prefects don't match the number requested. Assign again." });
        return;
    }

    const poolById = new Map(pool.map((p: any) => [p.id, p]));
    const randomPicked = randomIds.map((id) => poolById.get(id));
    if (randomPicked.some((p) => !p)) {
        res.status(400).json({
            error: "One or more selected prefects are no longer in the selected batches. Assign again.",
        });
        return;
    }

    const selected = [
        ...suspended.map((p: any) => ({ p, wasSuspended: true })),
        ...randomPicked.map((p: any) => ({ p, wasSuspended: false })),
    ];
    const count = selected.length;

    const { data: duty, error: dutyErr } = await supabase
        .from("tie_duties")
        .insert({
            duty_date: dutyDate,
            prefect_count: count,
            batch_ids: batchIds,
            batch_names: batchIds.map((id) => batchNameById.get(id)),
        })
        .select()
        .single();

    if (dutyErr || !duty) {
        res.status(500).json({ error: dutyErr?.message || "Failed to record tie duty" });
        return;
    }

    const { error: membersErr } = await supabase
        .from("tie_duty_members")
        .insert(
            selected.map(({ p, wasSuspended }) => ({
                tie_duty_id: duty.id,
                prefect_id: p.id,
                prefect_name: p.name,
                prefect_pin: p.pin,
                prefect_code: p.code,
                prefect_class: p.class,
                batch_name: batchNameById.get(p.batch_id) ?? null,
                was_suspended: wasSuspended,
            }))
        );

    if (membersErr) {
        await supabase.from("tie_duties").delete().eq("id", duty.id);
        res.status(500).json({ error: membersErr.message });
        return;
    }

    const { data: full } = await supabase
        .from("tie_duties")
        .select("*, tie_duty_members(*)")
        .eq("id", duty.id)
        .single();

    res.status(201).json({ tieDuty: serializeTieDuty(full || duty) });
});

/**
 * DELETE /api/tie-duties/:id
 *
 * Remove a recorded tie-duty assignment (members cascade).
 */
app.delete("/api/tie-duties/:id", async (req: Request, res: Response) => {
    const id = Number(req.params.id);
    if (!id) {
        res.status(400).json({ error: "Invalid ID" });
        return;
    }

    const { data: existing, error: fetchErr } = await supabase
        .from("tie_duties")
        .select("id, duty_date, prefect_count")
        .eq("id", id)
        .maybeSingle();
    if (fetchErr) {
        res.status(500).json({ error: fetchErr.message });
        return;
    }
    if (!existing) {
        res.status(404).json({ error: "Tie duty not found" });
        return;
    }

    const { error } = await supabase.from("tie_duties").delete().eq("id", id);
    if (error) {
        res.status(500).json({ error: error.message });
        return;
    }

    res.json({
        success: true,
        dutyDate: existing.duty_date,
        prefectCount: existing.prefect_count,
    });
});

/** True only for an explicit yes. Anything else, including omission, is not enrolled. */
function isEnrolledFlag(value: unknown): boolean {
    if (value === true || value === 1) return true;
    if (typeof value === "string") {
        const normalized = value.trim().toLowerCase();
        return normalized === "true" || normalized === "yes" || normalized === "1" || normalized === "enrolled";
    }
    return false;
}

/**
 * GET /api/prefects
 *
 * Returns all house prefects from the database.
 */
app.get("/api/prefects", async (_req: Request, res: Response) => {
    const { data: rows, error } = await supabase
        .from("prefects")
        .select("*")
        .order("name", { ascending: true });

    if (error) {
        res.status(500).json({ error: error.message });
        return;
    }

    res.json({
        count: rows.length,
        prefects: rows
    });
});

/**
 * POST /api/prefects
 *
 * Create a new house prefect.
 * Body: { name: string, class?: string, code?: string, pin?: string, enrolled?: boolean }
 *
 * `pin` is optional. When it is omitted or blank, the next incremental
 * PIN is assigned. When it is set, that user ID is stored (digits only,
 * leading zeros dropped) so it can match a user already on the K40.
 *
 * `enrolled` defaults to false. When it is true, `registered` is stored
 * as true so the prefect is enrolled without waiting for the device.
 */
app.post("/api/prefects", async (req: Request, res: Response) => {
    const name = String(req.body?.name || "").trim();
    const prefectClass = req.body?.class ? String(req.body.class).trim() : null;
    const code = req.body?.code ? String(req.body.code).trim() : null;
    const requestedPin = String(req.body?.pin ?? "").trim();
    const enrolled = isEnrolledFlag(req.body?.enrolled);

    if (!name) {
        res.status(400).json({ error: "Name is required" });
        return;
    }

    let pin: string;
    if (!requestedPin) {
        pin = await nextPin();
    } else if (!/^\d{1,9}$/.test(requestedPin) || Number(requestedPin) <= 0) {
        res.status(400).json({ error: "PIN must be a positive number, up to 9 digits" });
        return;
    } else {
        pin = String(Number(requestedPin));
        const { data: taken, error: takenErr } = await supabase
            .from("prefects")
            .select("id")
            .eq("pin", pin)
            .maybeSingle();

        if (takenErr) {
            res.status(500).json({ error: takenErr.message });
            return;
        }
        if (taken) {
            res.status(409).json({ error: `PIN ${pin} is already assigned to another prefect` });
            return;
        }
    }

    const { data, error } = await supabase
        .from("prefects")
        .insert({ name, class: prefectClass, code, pin, registered: enrolled })
        .select()
        .single();

    if (error) {
        const pgCode = (error as { code?: string }).code;
        if (pgCode === "23505" || /prefects_pin_key|duplicate key/i.test(error.message)) {
            res.status(409).json({ error: `PIN ${pin} is already assigned to another prefect` });
            return;
        }
        res.status(500).json({ error: error.message });
        return;
    }

    res.status(201).json({
        id: data.id,
        name,
        class: prefectClass,
        code,
        pin,
        registered: !!data.registered
    });
});

/**
 * PUT /api/prefects/:id
 *
 * Update a house prefect's details (name, class, code).
 * If the prefect is already enrolled on the device, the new name
 * is also pushed to the device so the display stays in sync.
 */
app.put("/api/prefects/:id", async (req: Request, res: Response) => {
    const id = Number(req.params.id);

    if (!id) {
        res.status(400).json({ error: "Invalid ID" });
        return;
    }

    const { data: existing, error: fetchErr } = await supabase
        .from("prefects")
        .select("*")
        .eq("id", id)
        .single();

    if (fetchErr || !existing) {
        res.status(404).json({ error: "Prefect not found" });
        return;
    }

    const body = req.body || {};
    const name = body.name !== undefined
        ? String(body.name).trim()
        : existing.name;

    if (!name) {
        res.status(400).json({ error: "Name is required" });
        return;
    }

    const patch: Record<string, any> = { name };
    if (body.class !== undefined) {
        patch.class = body.class ? String(body.class).trim() : null;
    }
    if (body.code !== undefined) {
        patch.code = body.code ? String(body.code).trim() : null;
    }

    const { data: updated, error: updateErr } = await supabase
        .from("prefects")
        .update(patch)
        .eq("id", id)
        .select()
        .single();

    if (updateErr || !updated) {
        res.status(500).json({ error: updateErr?.message || "Failed to update prefect" });
        return;
    }

    // Keep the name shown on the ZKTeco device in sync
    if (updated.registered && name !== existing.name) {
        const deviceList = Array.from(devices.values());
        if (deviceList.length > 0) {
            const deviceSN = deviceList[0].serialNumber;
            const zkName = name.replace(/\t/g, " ");
            queueCommand(deviceSN, `DATA UPDATE USERINFO PIN=${updated.pin}\tName=${zkName}\tPri=0\tPasswd=\tCard=\tGrp=1\tTZ=0000000100000000\tVerify=0`);
            console.log(`Queued device name update for PIN ${updated.pin}: ${zkName}`);
        }
    }

    res.json({
        id: updated.id,
        name: updated.name,
        class: updated.class || null,
        code: updated.code || null,
        pin: updated.pin,
        registered: !!updated.registered,
        previous: {
            name: existing.name,
            class: existing.class || null,
            code: existing.code || null,
            pin: existing.pin,
        },
    });
});

/**
 * DELETE /api/prefects/:id
 *
 * Delete a house prefect and remove their fingerprint from the device.
 */
app.delete("/api/prefects/:id", async (req: Request, res: Response) => {
    const id = Number(req.params.id);

    if (!id) {
        res.status(400).json({ error: "Invalid ID" });
        return;
    }

    // Look up the prefect before deleting so we can remove from device
    const { data: prefect, error: fetchErr } = await supabase
        .from("prefects")
        .select("*")
        .eq("id", id)
        .single();

    if (fetchErr || !prefect) {
        res.status(404).json({ error: "Prefect not found" });
        return;
    }

    // Always remove the user + fingerprint from the ZKTeco device.
    // Queued immediately if a device is online; otherwise persisted and
    // flushed on the next device poll.
    removeUserFromDevice(prefect.pin);

    await supabase
        .from("prefects")
        .delete()
        .eq("id", id);

    // Remove attendance records from Supabase
    await supabase
        .from("attendance_records")
        .delete()
        .eq("pin", prefect.pin);

    // Remove gate-attendance entries for this prefect
    await supabase
        .from("gate_attendance")
        .delete()
        .eq("prefect_id", id);

    // Remove slot-attendance entries for this prefect
    await supabase
        .from("slot_attendance")
        .delete()
        .eq("prefect_id", id);

    // Remove gate-sheet (weekly roster) rows for this prefect
    await supabase
        .from("gate_sheet")
        .delete()
        .eq("prefect_id", id);

    // Also remove from in-memory cache
    for (let i = attendanceLog.length - 1; i >= 0; i--) {
        if (attendanceLog[i].PIN === prefect.pin) {
            attendanceLog.splice(i, 1);
        }
    }

    console.log(`Deleted attendance records for PIN ${prefect.pin}`);

    res.json({
        success: true,
        name: prefect.name,
        code: prefect.code || null,
        pin: prefect.pin,
        deviceCleanup: devices.size > 0 ? "queued" : "pending",
    });
});

/**
 * POST /api/prefects/:id/register-device
 *
 * Queue a command to register this user on the ZKTeco K40 Pro.
 * The device will pick this up on its next poll of /iclock/getrequest.
 */
app.post("/api/prefects/:id/register-device", async (req: Request, res: Response) => {
    const id = Number(req.params.id);

    if (!id) {
        res.status(400).json({ error: "Invalid ID" });
        return;
    }

    const { data: prefect, error: fetchErr } = await supabase
        .from("prefects")
        .select("*")
        .eq("id", id)
        .single();

    if (fetchErr || !prefect) {
        res.status(404).json({ error: "Prefect not found" });
        return;
    }

    // Get the first connected device
    const deviceList = Array.from(devices.values());

    if (deviceList.length === 0) {
        res.status(503).json({ error: "No ZKTeco device is connected" });
        return;
    }

    const deviceSN = deviceList[0].serialNumber;

    /**
     * ZKTeco ADMS command to add a user on the K40 Pro.
     *
     * Confirmed working on K40 Pro (firmware Ver 6.60):
     *   DATA UPDATE USERINFO PIN=<pin>\tName=<name>\tPri=0\tPasswd=\tCard=\tGrp=1\tTZ=0000000100000000\tVerify=0
     *
     * This mirrors the exact key=value format the device sends when
     * it pushes USERINFO data to us. The field casing and table name
     * must match what the device firmware expects.
     */
    const zkName = prefect.name.replace(/\t/g, " ");

    // Step 1: Create/update the user on the device
    const userCommand = `DATA UPDATE USERINFO PIN=${prefect.pin}\tName=${zkName}\tPri=0\tPasswd=\tCard=\tGrp=1\tTZ=0000000100000000\tVerify=0`;
    queueCommand(deviceSN, userCommand);

    // Step 2: Trigger fingerprint enrollment on the device.
    // ENROLL_FP tells the K40 Pro to show "Place your finger" on screen.
    // PIN = user ID, FID = finger slot (0 = first finger),
    // RETRY = number of attempts allowed, OVERWRITE = 1 to replace existing.
    const enrollCommand = `ENROLL_FP PIN=${prefect.pin}\tFID=0\tRETRY=3\tOVERWRITE=1`;
    queueCommand(deviceSN, enrollCommand);

    console.log(`\nQueued device registration for prefect: ${prefect.name} (PIN: ${prefect.pin})`);
    console.log(`Queued ENROLL_FP for PIN ${prefect.pin} on device ${deviceSN}`);

    res.json({
        success: true,
        message: `Enrollment command queued for device ${deviceSN}. The device should now prompt the user to place their finger.`,
        pin: prefect.pin,
        deviceSN
    });
});

/**
 * POST /api/prefects/:id/unregister-device
 *
 * Remove this prefect's user (and fingerprint) from the ZKTeco K40 Pro
 * and mark them as not registered in the database. The DB row is kept.
 */
app.post("/api/prefects/:id/unregister-device", async (req: Request, res: Response) => {
    const id = Number(req.params.id);

    if (!id) {
        res.status(400).json({ error: "Invalid ID" });
        return;
    }

    const { data: prefect, error: fetchErr } = await supabase
        .from("prefects")
        .select("*")
        .eq("id", id)
        .single();

    if (fetchErr || !prefect) {
        res.status(404).json({ error: "Prefect not found" });
        return;
    }

    if (!prefect.registered) {
        res.status(400).json({ error: "Prefect is not enrolled on the device" });
        return;
    }

    const deviceList = Array.from(devices.values());

    if (deviceList.length === 0) {
        res.status(503).json({ error: "No ZKTeco device is connected" });
        return;
    }

    const deviceSN = deviceList[0].serialNumber;

    // Remove the user (and their fingerprint templates) from the device
    removeUserFromDevice(prefect.pin);
    console.log(`Queued unenroll (DELETE USERINFO) for PIN ${prefect.pin} on device ${deviceSN}`);

    const { error: updateErr } = await supabase
        .from("prefects")
        .update({ registered: false })
        .eq("id", id);

    if (updateErr) {
        res.status(500).json({ error: updateErr.message || "Failed to update prefect" });
        return;
    }

    res.json({
        success: true,
        message: `Unenroll command queued for device ${deviceSN}. Fingerprint removed for PIN ${prefect.pin}.`,
        pin: prefect.pin,
        deviceSN
    });
});

function serializeSuspension(row: any) {
    return {
        id: row.id,
        prefectId: row.prefect_id,
        startDate: row.start_date,
        endDate: row.end_date ?? null,
        reason: row.reason ?? null,
        createdAt: row.created_at,
    };
}

/**
 * Validate a suspension body and check it doesn't overlap another suspension
 * for the same prefect. Returns the normalized range or an error message.
 */
async function validateSuspension(
    prefectId: number,
    startDate: string,
    endDate: string | null,
    ignoreId: number | null
): Promise<{ error: string } | { range: SuspensionRange }> {
    if (!DATE_YMD_RE.test(startDate)) {
        return { error: "startDate must be in YYYY-MM-DD format" };
    }
    if (endDate !== null && !DATE_YMD_RE.test(endDate)) {
        return { error: "endDate must be in YYYY-MM-DD format" };
    }
    if (endDate !== null && endDate < startDate) {
        return { error: "endDate cannot be before startDate" };
    }

    const range = { startDate, endDate };
    const { data: existing, error } = await supabase
        .from("prefect_suspensions")
        .select("id, start_date, end_date")
        .eq("prefect_id", prefectId);

    if (error) return { error: error.message };

    const clash = (existing || []).find(
        (s: any) =>
            s.id !== ignoreId &&
            rangesOverlap(range, { startDate: s.start_date, endDate: s.end_date ?? null })
    );
    if (clash) {
        return {
            error: `Overlaps an existing suspension (${clash.start_date} to ${clash.end_date ?? "ongoing"})`,
        };
    }
    return { range };
}

/**
 * GET /api/suspensions
 *
 * Every suspension record, newest start date first.
 * Optional ?prefectId=N to filter to one prefect.
 * Response also includes `today` (Sri Lankan date) for "active" checks.
 */
app.get("/api/suspensions", async (req: Request, res: Response) => {
    let query = supabase
        .from("prefect_suspensions")
        .select("*")
        .order("start_date", { ascending: false });

    if (req.query.prefectId) {
        query = query.eq("prefect_id", Number(req.query.prefectId));
    }

    const { data, error } = await query;
    if (error) {
        res.status(500).json({ error: error.message });
        return;
    }

    res.json({
        today: getSriLankanTimeString().slice(0, 10),
        suspensions: (data || []).map(serializeSuspension),
    });
});

/**
 * POST /api/prefects/:id/suspensions
 *
 * Record a suspension for a house prefect.
 * Body: { startDate: "YYYY-MM-DD", endDate?: "YYYY-MM-DD" | null, reason?: string }
 * Both dates are inclusive; omit endDate for an ongoing suspension.
 */
app.post("/api/prefects/:id/suspensions", async (req: Request, res: Response) => {
    const prefectId = Number(req.params.id);
    if (!prefectId) {
        res.status(400).json({ error: "Invalid ID" });
        return;
    }

    const { data: prefect } = await supabase
        .from("prefects")
        .select("id")
        .eq("id", prefectId)
        .maybeSingle();

    if (!prefect) {
        res.status(404).json({ error: "Prefect not found" });
        return;
    }

    const startDate = String(req.body?.startDate || "").trim();
    const endDate = req.body?.endDate ? String(req.body.endDate).trim() : null;
    const reason = req.body?.reason ? String(req.body.reason).trim() : null;

    const result = await validateSuspension(prefectId, startDate, endDate, null);
    if ("error" in result) {
        res.status(400).json({ error: result.error });
        return;
    }

    const { data, error } = await supabase
        .from("prefect_suspensions")
        .insert({ prefect_id: prefectId, start_date: startDate, end_date: endDate, reason })
        .select()
        .single();

    if (error) {
        res.status(500).json({ error: error.message });
        return;
    }

    res.status(201).json({ suspension: serializeSuspension(data) });
});

/**
 * PUT /api/suspensions/:id
 *
 * Edit a suspension (e.g. set endDate to end it).
 * Body: { startDate?, endDate?, reason? } — pass endDate: null to make it ongoing.
 */
app.put("/api/suspensions/:id", async (req: Request, res: Response) => {
    const id = Number(req.params.id);
    if (!id) {
        res.status(400).json({ error: "Invalid ID" });
        return;
    }

    const { data: existing } = await supabase
        .from("prefect_suspensions")
        .select("*")
        .eq("id", id)
        .maybeSingle();

    if (!existing) {
        res.status(404).json({ error: "Suspension not found" });
        return;
    }

    const body = req.body || {};
    const startDate = body.startDate !== undefined
        ? String(body.startDate || "").trim()
        : existing.start_date;
    const endDate = body.endDate !== undefined
        ? (body.endDate ? String(body.endDate).trim() : null)
        : existing.end_date ?? null;
    const reason = body.reason !== undefined
        ? (body.reason ? String(body.reason).trim() : null)
        : existing.reason ?? null;

    const result = await validateSuspension(existing.prefect_id, startDate, endDate, id);
    if ("error" in result) {
        res.status(400).json({ error: result.error });
        return;
    }

    const { data, error } = await supabase
        .from("prefect_suspensions")
        .update({ start_date: startDate, end_date: endDate, reason })
        .eq("id", id)
        .select()
        .single();

    if (error) {
        res.status(500).json({ error: error.message });
        return;
    }

    res.json({
        suspension: serializeSuspension(data),
        previous: serializeSuspension(existing),
    });
});

async function prefectIdForPin(pin: string): Promise<number | null> {
    const { data } = await supabase
        .from("prefects")
        .select("id")
        .eq("pin", pin)
        .maybeSingle();
    return data?.id ?? null;
}

/**
 * POST /api/late-excusals
 *
 * Excuse a prefect's late morning sign-in on the spot for one day.
 * Their scans that day are then reported with late = false.
 * Body: { pin: string, date: "YYYY-MM-DD" }
 */
app.post("/api/late-excusals", async (req: Request, res: Response) => {
    const pin = String(req.body?.pin || "").trim();
    const date = String(req.body?.date || "").trim();

    if (!pin || !DATE_YMD_RE.test(date)) {
        res.status(400).json({ error: "pin and date (YYYY-MM-DD) are required" });
        return;
    }

    const prefectId = await prefectIdForPin(pin);
    if (!prefectId) {
        res.status(404).json({ error: "Prefect not found" });
        return;
    }

    const { error } = await supabase
        .from("late_excusals")
        .upsert({ prefect_id: prefectId, date }, { onConflict: "prefect_id,date" });

    if (error) {
        res.status(500).json({ error: error.message });
        return;
    }

    res.status(201).json({ success: true, prefectId, date });
});

/**
 * DELETE /api/late-excusals?pin=NNNN&date=YYYY-MM-DD
 *
 * Undo an on-the-spot late excusal.
 */
app.delete("/api/late-excusals", async (req: Request, res: Response) => {
    const pin = String(req.query.pin || "").trim();
    const date = String(req.query.date || "").trim();

    if (!pin || !DATE_YMD_RE.test(date)) {
        res.status(400).json({ error: "pin and date (YYYY-MM-DD) are required" });
        return;
    }

    const prefectId = await prefectIdForPin(pin);
    if (!prefectId) {
        res.status(404).json({ error: "Prefect not found" });
        return;
    }

    const { error } = await supabase
        .from("late_excusals")
        .delete()
        .eq("prefect_id", prefectId)
        .eq("date", date);

    if (error) {
        res.status(500).json({ error: error.message });
        return;
    }

    res.json({ success: true });
});

/**
 * DELETE /api/suspensions/:id
 *
 * Remove a suspension record entirely (e.g. entered by mistake).
 */
app.delete("/api/suspensions/:id", async (req: Request, res: Response) => {
    const id = Number(req.params.id);
    if (!id) {
        res.status(400).json({ error: "Invalid ID" });
        return;
    }

    const { data: existing, error: fetchErr } = await supabase
        .from("prefect_suspensions")
        .select("*")
        .eq("id", id)
        .maybeSingle();
    if (fetchErr) {
        res.status(500).json({ error: fetchErr.message });
        return;
    }
    if (!existing) {
        res.status(404).json({ error: "Suspension not found" });
        return;
    }

    const { error } = await supabase
        .from("prefect_suspensions")
        .delete()
        .eq("id", id);

    if (error) {
        res.status(500).json({ error: error.message });
        return;
    }

    res.json({ success: true, previous: serializeSuspension(existing) });
});

/**
 * POST /api/debug/command
 *
 * Queue an arbitrary command to the first connected device.
 * For debugging different command formats.
 */
app.post("/api/debug/command", (req: Request, res: Response) => {
    const command = String(req.body?.command || "").trim();

    if (!command) {
        res.status(400).json({ error: "command is required" });
        return;
    }

    const deviceList = Array.from(devices.values());

    if (deviceList.length === 0) {
        res.status(503).json({ error: "No device connected" });
        return;
    }

    const deviceSN = deviceList[0].serialNumber;
    queueCommand(deviceSN, command);

    res.json({ success: true, deviceSN, command });
});

/**
 * Return the current Sri Lankan wall-clock time as "YYYY-MM-DD HH:MM:SS".
 *
 * Sri Lanka is UTC+5:30. getTimezoneOffset() returns minutes in the opposite
 * direction (UTC = local + offset), so we first convert the Date to UTC
 * milliseconds, then add the +5:30 offset to obtain Sri Lankan local time.
 * This is correct regardless of the timezone the server process runs in.
 */
/**
 * Sri Lankan wall-clock "YYYY-MM-DD HH:MM:SS".
 * @param offsetMs Shift relative to now (negative = past). Used for SMS
 * StartTime so a slightly-slow device clock still treats the notice as active.
 */
function getSriLankanTimeString(offsetMs = 0): string {
    const slMs = Date.now() + 5.5 * 3600000 + offsetMs;
    const slDate = new Date(slMs);
    return slDate.toISOString().replace("T", " ").substring(0, 19);
}

async function loadSmsIdCounter() {
    const { data, error } = await supabase
        .from("settings")
        .select("value")
        .eq("key", SMS_UID_SETTINGS_KEY)
        .maybeSingle();

    if (error) {
        console.error("Failed to load SMS UID counter:", error.message);
        return;
    }
    const parsed = Number(data?.value);
    if (Number.isFinite(parsed) && parsed >= 0) {
        smsIdCounter = Math.floor(parsed);
        console.log(`Loaded SMS UID counter: ${smsIdCounter}`);
    }
}

async function nextSmsUid(): Promise<number> {
    smsIdCounter += 1;
    const uid = smsIdCounter;
    const { error } = await supabase.from("settings").upsert({
        key: SMS_UID_SETTINGS_KEY,
        value: String(uid),
        updated_at: new Date().toISOString(),
    });
    if (error) {
        console.error("Failed to persist SMS UID counter:", error.message);
    }
    return uid;
}

function sleep(ms: number): Promise<void> {
    return new Promise((resolve) => setTimeout(resolve, ms));
}

/**
 * Wait until the device ACKs the given command IDs via /iclock/devicecmd,
 * or until timeout. The K40 Pro polls about every Delay seconds (handshake).
 */
async function waitForCommandAcks(
    commandIds: number[],
    timeoutMs: number
): Promise<
    {
        id: string;
        returnCode: string;
        queuedCommand?: string;
        deviceSN: string;
        at: string;
    }[]
> {
    const remaining = new Set(commandIds.map(String));
    const found: {
        id: string;
        returnCode: string;
        queuedCommand?: string;
        deviceSN: string;
        at: string;
    }[] = [];
    const deadline = Date.now() + timeoutMs;

    while (remaining.size > 0 && Date.now() < deadline) {
        for (const result of deviceCommandResults) {
            if (!remaining.has(result.id)) continue;
            remaining.delete(result.id);
            found.push({
                id: result.id,
                returnCode: result.returnCode,
                queuedCommand: result.queuedCommand,
                deviceSN: result.deviceSN,
                at: result.at,
            });
        }
        if (remaining.size === 0) break;
        await sleep(400);
    }

    return found;
}

/**
 * Prefer the device's ATTLOG punch time. Fall back to server "now" only when
 * the device sent a missing/malformed timestamp — overwriting real scan times
 * with receive time mis-buckets slots and piles historical dumps onto "today".
 */
function resolveAttendanceTimestamp(deviceTimestamp: string): {
    timestamp: string;
    date: string;
    time: string;
} {
    const raw = String(deviceTimestamp || "").trim();
    const match = raw.match(DEVICE_TIMESTAMP_RE);
    if (match) {
        return {
            timestamp: `${match[1]} ${match[2]}`,
            date: match[1],
            time: match[2],
        };
    }

    const fallback = getSriLankanTimeString();
    return {
        timestamp: fallback,
        date: fallback.split(" ")[0] || "",
        time: fallback.split(" ")[1] || "",
    };
}

function attlogStampSettingsKey(sn: string): string {
    return `adms_attlog_stamp:${sn}`;
}

async function getAttlogStamp(sn: string): Promise<string> {
    if (!sn) return "0";
    const cached = deviceAttlogStamps.get(sn);
    if (cached != null) return cached;

    const { data, error } = await supabase
        .from("settings")
        .select("value")
        .eq("key", attlogStampSettingsKey(sn))
        .maybeSingle();

    if (error) {
        console.error("Failed to load ATTLOG stamp:", error.message);
    }

    const stamp = data?.value != null && String(data.value).trim() !== ""
        ? String(data.value).trim()
        : "0";
    deviceAttlogStamps.set(sn, stamp);
    return stamp;
}

async function setAttlogStamp(sn: string, stamp: string): Promise<void> {
    const normalized = String(stamp || "").trim();
    if (!sn || !normalized) return;

    deviceAttlogStamps.set(sn, normalized);

    const { error } = await supabase.from("settings").upsert({
        key: attlogStampSettingsKey(sn),
        value: normalized,
        updated_at: new Date().toISOString(),
    });

    if (error) {
        console.error("Failed to persist ATTLOG stamp:", error.message);
    }
}

type SpecialEventWindow = {
    id: number;
    name: string;
    startAt: string;
    endAt: string;
};

function isMissingRelation(message: string): boolean {
    return /schema cache|does not exist|Could not find the table/i.test(message);
}

async function loadSpecialEventWindows(): Promise<SpecialEventWindow[]> {
    const { data, error } = await supabase
        .from("special_events")
        .select("id, name, start_at, end_at");
    if (error) {
        if (isMissingRelation(error.message)) return [];
        throw new Error(error.message);
    }
    return (data || []).map((row: any) => ({
        id: row.id,
        name: row.name,
        startAt: row.start_at,
        endAt: row.end_at,
    }));
}

function isSpecialEventPunch(timestamp: string, windows: SpecialEventWindow[]): boolean {
    if (!timestamp || windows.length === 0) return false;
    return windows.some(
        (window) => timestamp >= window.startAt && timestamp <= window.endAt
    );
}

/**
 * Fetch every matching row from Supabase, paging past the default 1000-row cap.
 */
async function fetchAllRows<T = any>(
    runPage: (
        from: number,
        to: number
    ) => PromiseLike<{ data: T[] | null; error: { message: string } | null }>
): Promise<T[]> {
    const all: T[] = [];
    let from = 0;

    for (;;) {
        const to = from + SUPABASE_PAGE_SIZE - 1;
        const { data, error } = await runPage(from, to);
        if (error) {
            throw new Error(error.message);
        }
        const rows = data || [];
        all.push(...rows);
        if (rows.length < SUPABASE_PAGE_SIZE) break;
        from += SUPABASE_PAGE_SIZE;
    }

    return all;
}

/**
 * POST /api/sms
 *
 * Push a short message / notice onto the ZKTeco device via ADMS.
 *
 * Body: {
 *   message: string,
 *   pin?: string,
 *   pins?: string[],
 *   minutes?: number,   // validity window, 1–1440, default 240
 *   wait?: boolean,     // wait for device ACK (default true)
 *   deviceSN?: string   // optional; default = all connected devices
 * }
 *
 * Public (no pins, TAG=253): icon on the idle screen; press M/OK to read.
 * Private (pins, TAG=254): shown ~30s after that user verifies.
 *
 * Delivery fixes vs the old fire-and-forget path:
 *   - persistent SMS UID (no reuse after restart)
 *   - StartTime skewed into the recent past so a slow device clock still
 *     treats the notice as active
 *   - commands queued to every connected device (or a chosen SN)
 *   - optional wait for Return=0 from /iclock/devicecmd
 */
app.post("/api/sms", async (req: Request, res: Response) => {
    const message = String(req.body?.message || "")
        // A single-line, tab-delimited command: strip anything that would
        // break the frame (tabs, newlines, other control chars).
        .replace(/[\t\r\n\u0000-\u001f\u007f]/g, " ")
        .replace(/\s+/g, " ")
        .trim()
        .slice(0, 320);

    const pinSet = new Set<string>();
    const addPin = (value: unknown) => {
        const pin = String(value ?? "").trim();
        if (pin) pinSet.add(pin);
    };
    if (Array.isArray(req.body?.pins)) {
        for (const value of req.body.pins) addPin(value);
    }
    if (req.body?.pin != null) addPin(req.body.pin);
    const pins = Array.from(pinSet);

    if (!message) {
        res.status(400).json({ error: "Message is required" });
        return;
    }

    const requestedSN = req.body?.deviceSN
        ? String(req.body.deviceSN).trim()
        : "";
    const deviceList = Array.from(devices.values()).filter((d) =>
        requestedSN ? d.serialNumber === requestedSN : true
    );

    if (deviceList.length === 0) {
        res.status(503).json({
            error: requestedSN
                ? `Device ${requestedSN} is not connected`
                : "No ZKTeco device is connected",
        });
        return;
    }

    /**
     * ZKTeco PUSH SDK – short messages (Section 7.11.1 / 7.11.2):
     *
     *   DATA UPDATE SMS MSG=…\tTAG=…\tUID=…\tMIN=…\tStartTime=…
     *   DATA UPDATE USER_SMS PIN=…\tUID=…   (private only)
     *
     * TAG 253 = public, 254 = private. UID is the message id, not a user PIN.
     */

    let minutes = 240;
    if (req.body?.minutes !== undefined && req.body?.minutes !== null) {
        const parsed = Number(req.body.minutes);
        if (!Number.isFinite(parsed) || parsed < 1 || parsed > 1440) {
            res.status(400).json({ error: "minutes must be between 1 and 1440" });
            return;
        }
        minutes = Math.floor(parsed);
    }

    // Device clocks can lag the server. Start a few minutes in the past and
    // extend MIN so the validity window still covers "now" on the panel.
    const START_SKEW_MINUTES = 15;
    const startTime = getSriLankanTimeString(-START_SKEW_MINUTES * 60 * 1000);
    const deviceMinutes = Math.min(1440, minutes + START_SKEW_MINUTES);

    const uidNumber = await nextSmsUid();
    const uid = String(uidNumber);
    const tag = pins.length > 0 ? "254" : "253";
    const audience = pins.length === 0 ? "public" : "private";

    const commands: string[] = [
        `DATA UPDATE SMS MSG=${message}\tTAG=${tag}\tUID=${uid}\tMIN=${deviceMinutes}\tStartTime=${startTime}`,
    ];
    for (const pin of pins) {
        commands.push(`DATA UPDATE USER_SMS PIN=${pin}\tUID=${uid}`);
    }

    const commandIds: number[] = [];
    const deviceSNs: string[] = [];
    for (const device of deviceList) {
        deviceSNs.push(device.serialNumber);
        for (const cmd of commands) {
            commandIds.push(queueCommand(device.serialNumber, cmd));
        }
    }

    const target =
        pins.length === 0 ? "all" : pins.length === 1 ? pins[0] : pins;

    console.log(`\nSMS queued:`);
    console.log(`  Message : ${message}`);
    console.log(
        `  Target  : ${pins.length === 0 ? "All users (public)" : `PIN(s) ${pins.join(", ")}`}`
    );
    console.log(`  Devices : ${deviceSNs.join(", ")}`);
    console.log(`  UID     : ${uid}`);
    console.log(`  Minutes : ${minutes} (device MIN=${deviceMinutes}, StartTime=${startTime})`);
    console.log(`  Cmd IDs : ${commandIds.join(", ")}`);

    const waitRequested = req.body?.wait !== false && req.body?.wait !== 0;
    // Handshake Delay=10s; leave room for SMS + a few USER_SMS polls.
    const waitMs = Math.min(
        60_000,
        Math.max(12_000, 8_000 + commands.length * 10_000)
    );

    let acks: Awaited<ReturnType<typeof waitForCommandAcks>> = [];
    let delivered = false;
    let delivery: "queued" | "accepted" | "rejected" | "timeout" = "queued";

    if (waitRequested) {
        acks = await waitForCommandAcks(commandIds, waitMs);
        const accepted = acks.filter((a) => a.returnCode === "0");
        const rejected = acks.filter((a) => a.returnCode !== "" && a.returnCode !== "0");
        if (rejected.length > 0) {
            delivery = "rejected";
        } else if (accepted.length >= commandIds.length) {
            delivery = "accepted";
            delivered = true;
        } else if (accepted.length > 0) {
            // Partial (e.g. SMS stored, USER_SMS still pending) — treat as ok.
            delivery = "accepted";
            delivered = true;
        } else {
            delivery = "timeout";
        }
    }

    const primarySN = deviceSNs[0];

    if (delivery === "rejected") {
        res.status(502).json({
            success: false,
            error: "Device rejected the notice command",
            message: "Device rejected the notice command",
            deviceSN: primarySN,
            devices: deviceSNs,
            target,
            pins,
            uid,
            minutes,
            startTime,
            audience,
            notice: message,
            delivery,
            delivered: false,
            commandIds,
            acks,
        });
        return;
    }

    const summary =
        delivery === "accepted"
            ? audience === "public"
                ? `Notice accepted by device ${primarySN}. Look for the SMS icon on the idle screen (press M/OK to read).`
                : `Notice accepted by device ${primarySN}. It will appear after the selected prefect verifies.`
            : delivery === "timeout"
              ? `Notice queued for ${primarySN}, but the device has not acknowledged yet. It should apply on the next poll.`
              : `Notice queued for device ${primarySN}`;

    res.json({
        success: true,
        message: summary,
        deviceSN: primarySN,
        devices: deviceSNs,
        target,
        pins,
        uid,
        minutes,
        startTime,
        audience,
        notice: message,
        delivery,
        delivered,
        commandIds,
        acks,
    });
});

/**
 * GET /api/devices
 *
 * Returns devices that have contacted this server.
 */
app.get("/api/devices", (_req: Request, res: Response) => {
    const allDevices = Array.from(devices.values());

    res.json({
        count: allDevices.length,
        devices: allDevices.map((d) => ({
            serialNumber: d.serialNumber,
            lastSeen: d.lastSeen.toISOString(),
            ip: d.ip || null
        }))
    });
});

/**
 * CSV field escaping: wrap in quotes and double any internal quotes.
 */
function escapeCsvField(value: string): string {
    return `"${String(value ?? "").replace(/"/g, '""')}"`;
}

/**
 * GET /api/devices/export-users
 *
 * Ask the ZKTeco device to push all saved users (DATA QUERY USERINFO) and
 * return them as a CSV with only Name and User ID columns.
 *
 * Optional query params:
 *   ?deviceSN=...   – target device serial number (default: first device)
 *   ?timeoutMs=...  – how long to wait for the device (5000–45000, default 20000)
 */
app.get("/api/devices/export-users", async (req: Request, res: Response) => {
    const requestedSN = String(req.query.deviceSN || "").trim();
    const timeoutRaw = Number(req.query.timeoutMs);
    const timeoutMs = Number.isFinite(timeoutRaw) && timeoutRaw > 0
        ? Math.min(Math.max(timeoutRaw, 5_000), 45_000)
        : 20_000;

    const deviceList = Array.from(devices.values());
    if (deviceList.length === 0) {
        res.status(503).json({ error: "No device connected" });
        return;
    }

    const device = requestedSN
        ? deviceList.find((d) => d.serialNumber === requestedSN)
        : deviceList[0];
    if (!device) {
        res.status(404).json({ error: `Device ${requestedSN} not found` });
        return;
    }
    const deviceSN = device.serialNumber;

    if (userExportInProgress.has(deviceSN)) {
        res.status(409).json({
            error: "A user export is already in progress for this device",
        });
        return;
    }

    userExportInProgress.add(deviceSN);
    try {
        const startIndex = deviceUserUploads.length;
        const commandId = queueCommand(deviceSN, "DATA QUERY USERINFO");
        const deadline = Date.now() + timeoutMs;
        let ack: { returnCode: string } | null = null;
        let ackAt = 0;
        let lastCount = -1;
        let lastChangeAt = Date.now();

        while (Date.now() < deadline) {
            if (!ack) {
                const result = deviceCommandResults.find(
                    (r) => r.id === String(commandId) && r.deviceSN === deviceSN
                );
                if (result) {
                    ack = result;
                    ackAt = Date.now();
                }
            }

            const uploads = deviceUserUploads
                .slice(startIndex)
                .filter((entry) => entry.deviceSN === deviceSN);
            if (uploads.length !== lastCount) {
                lastCount = uploads.length;
                lastChangeAt = Date.now();
            }

            if (ack) {
                if (ack.returnCode !== "0" && uploads.length === 0 && Date.now() - ackAt >= 800) {
                    break;
                }
                if (uploads.length > 0 && Date.now() - lastChangeAt >= 1500) {
                    break;
                }
                if (uploads.length === 0 && Date.now() - ackAt >= 3000) {
                    break;
                }
            } else if (uploads.length > 0 && Date.now() - lastChangeAt >= 1500) {
                break;
            }

            await sleep(200);
        }

        const uploads = deviceUserUploads
            .slice(startIndex)
            .filter((entry) => entry.deviceSN === deviceSN);

        if (ack && ack.returnCode !== "0" && uploads.length === 0) {
            res.status(502).json({
                error: `Device rejected the user query (Return=${ack.returnCode})`,
            });
            return;
        }

        if (!ack && uploads.length === 0) {
            res.status(504).json({
                error: "The device did not respond to the user query in time",
            });
            return;
        }

        const byPin = new Map<string, ZKUser>();
        for (const entry of uploads) {
            const pin = String(entry.user.PIN || "").trim();
            if (!pin) continue;
            byPin.set(pin, entry.user);
        }

        const sorted = Array.from(byPin.values()).sort((a, b) => {
            const na = Number(a.PIN);
            const nb = Number(b.PIN);
            if (Number.isFinite(na) && Number.isFinite(nb) && na !== nb) {
                return na - nb;
            }
            return String(a.PIN).localeCompare(String(b.PIN));
        });

        const csvLines = ["Name,User ID"];
        for (const user of sorted) {
            csvLines.push(
                `${escapeCsvField(user.Name || "")},${escapeCsvField(user.PIN)}`
            );
        }

        const date = getSriLankanTimeString().slice(0, 10);
        const filename = `zkteco-k40-pro-users-${date}.csv`;

        res.setHeader("Content-Type", "text/csv; charset=utf-8");
        res.setHeader("Content-Disposition", `attachment; filename="${filename}"`);
        res.send("\uFEFF" + csvLines.join("\r\n") + "\r\n");
    } finally {
        userExportInProgress.delete(deviceSN);
    }
});

/**
 * POST /api/devices/clear-command-queue
 *
 * Drop every pending ADMS command that has not yet been delivered on the
 * next /iclock/getrequest poll (enroll, user update, SMS, deletes already
 * sitting in memory, etc.). Optional body: { deviceSN?: string } to clear
 * only one device; omit to clear all queues.
 *
 * Note: persisted pending fingerprint deletes (settings.pending_device_deletes)
 * are not cleared — those are re-queued on the next poll so offline deletes
 * are not lost.
 */
app.post("/api/devices/clear-command-queue", (req: Request, res: Response) => {
    const sn = req.body?.deviceSN ? String(req.body.deviceSN).trim() : "";

    let cleared = 0;
    const devicesCleared: string[] = [];

    if (sn) {
        const queue = commandQueues.get(sn);
        cleared = queue?.length ?? 0;
        commandQueues.delete(sn);
        devicesCleared.push(sn);
    } else {
        for (const [deviceSN, queue] of commandQueues.entries()) {
            cleared += queue.length;
            devicesCleared.push(deviceSN);
        }
        commandQueues.clear();
    }

    console.log("\n----------------------------------------");
    console.log("CLEAR COMMAND QUEUE");
    console.log("----------------------------------------");
    console.log("Devices:", devicesCleared.length ? devicesCleared.join(", ") : "(none)");
    console.log("Commands removed:", cleared);

    res.json({
        success: true,
        cleared,
        devices: devicesCleared,
        message:
            cleared === 0
                ? "Command queue was already empty."
                : `Cleared ${cleared} queued command(s) for ${devicesCleared.length} device(s).`,
    });
});

// ---------------------------------------------------------
// Catch-all logger
// ---------------------------------------------------------

app.all("/{*splat}", (req: Request, res: Response) => {

    console.log("\n----------------------------------------");
    console.log("UNKNOWN REQUEST");
    console.log("----------------------------------------");

    console.log("Method :", req.method);
    console.log("URL    :", req.originalUrl);
    console.log("Headers:", req.headers);
    console.log("Body   :", req.body);

    // Frontend /api/* clients always expect JSON. Returning plain "OK"
    // here makes browsers throw: Unexpected token 'O', "OK" is not valid JSON.
    // ADMS device traffic still gets text/plain "OK".
    if (req.path.startsWith("/api/") || req.originalUrl.startsWith("/api/")) {
        res.status(404).json({
            error: `Unknown API route: ${req.method} ${req.path}`,
        });
        return;
    }

    res.type("text/plain");
    res.send("OK");
});

// ---------------------------------------------------------
// Start server
// ---------------------------------------------------------

app.listen(PORT, "0.0.0.0", () => {

    console.log("");
    console.log("========================================");
    console.log("       ZKTECO ADMS SERVER");
    console.log("========================================");
    console.log(`Listening on: 0.0.0.0:${PORT}`);
    console.log("");

    void loadPendingDeviceDeletes();
    void loadSmsIdCounter();
});
