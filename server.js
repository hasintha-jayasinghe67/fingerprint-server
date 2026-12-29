var __create = Object.create;
var __defProp = Object.defineProperty;
var __getOwnPropDesc = Object.getOwnPropertyDescriptor;
var __getOwnPropNames = Object.getOwnPropertyNames;
var __getProtoOf = Object.getPrototypeOf;
var __hasOwnProp = Object.prototype.hasOwnProperty;
var __copyProps = (to, from, except, desc) => {
  if (from && typeof from === "object" || typeof from === "function") {
    for (let key of __getOwnPropNames(from))
      if (!__hasOwnProp.call(to, key) && key !== except)
        __defProp(to, key, { get: () => from[key], enumerable: !(desc = __getOwnPropDesc(from, key)) || desc.enumerable });
  }
  return to;
};
var __toESM = (mod, isNodeMode, target) => (target = mod != null ? __create(__getProtoOf(mod)) : {}, __copyProps(
  // If the importer is in node compatibility mode or this is not an ESM
  // file that has been converted to a CommonJS file using a Babel-
  // compatible transform (i.e. "__esModule" has not been set), then set
  // "default" to the CommonJS "module.exports" for node compatibility.
  isNodeMode || !mod || !mod.__esModule ? __defProp(target, "default", { value: mod, enumerable: true }) : target,
  mod
));
var import_dotenv = __toESM(require("dotenv"));
var import_express = __toESM(require("express"));
var import_crypto = require("crypto");
var import_supabase_js = require("@supabase/supabase-js");
var import_cache = require("./cache");
var import_deviceStore = require("./deviceStore");
import_dotenv.default.config();
const SECRET_KEYS = /* @__PURE__ */ new Set([
  "password",
  "confirmPassword",
  "currentPassword",
  "newPassword",
  "confirm"
]);
const MAX_TEXT = 2e4;
const MAX_SECRET = 1024;
function sanitizeText(value) {
  let text = value.replace(/\u0000/g, "");
  text = text.replace(/[\u0001-\u0008\u000B\u000C\u000E-\u001F\u007F]/g, "");
  text = text.replace(/[\u200B-\u200D\uFEFF\u202A-\u202E\u2066-\u2069]/g, "");
  text = text.normalize("NFKC");
  text = text.replace(/<\/?[a-z][^>\n]*>/gi, "");
  text = text.trim();
  if (text.length > MAX_TEXT) text = text.slice(0, MAX_TEXT);
  return text;
}
function sanitizeSecret(value) {
  let text = value.replace(/\u0000/g, "");
  text = text.replace(/[\u0001-\u0008\u000B\u000C\u000E-\u001F\u007F]/g, "");
  if (text.length > MAX_SECRET) text = text.slice(0, MAX_SECRET);
  return text;
}
function sanitizeData(value, key) {
  if (typeof value === "string") {
    return key && SECRET_KEYS.has(key) ? sanitizeSecret(value) : sanitizeText(value);
  }
  if (Array.isArray(value)) {
    return value.map((item) => sanitizeData(item));
  }
  if (value && typeof value === "object") {
    const out = {};
    for (const [childKey, nested] of Object.entries(value)) {
      out[childKey] = sanitizeData(nested, childKey);
    }
    return out;
  }
  return value;
}
const app = (0, import_express.default)();
const PORT = 8088;
const supabaseUrl = process.env.SUPABASE_URL;
const supabaseKey = process.env.SUPABASE_SECRET_KEY;
if (!supabaseUrl || !supabaseKey) {
  console.error("Missing SUPABASE_URL or SUPABASE_SECRET_KEY environment variables");
  process.exit(1);
}
const supabase = (0, import_supabase_js.createClient)(supabaseUrl, supabaseKey, {
  global: { fetch: import_cache.invalidatingFetch }
});
const cachedDb = (0, import_supabase_js.createClient)(supabaseUrl, supabaseKey, {
  global: { fetch: import_cache.cachedFetch }
});
app.use(import_express.default.urlencoded({ extended: true }));
app.use(import_express.default.json());
const admsTextParser = import_express.default.text({ type: "*/*" });
app.use("/iclock", admsTextParser);
app.use((req, res, next) => {
  res.header("Access-Control-Allow-Origin", "*");
  res.header("Access-Control-Allow-Methods", "GET, POST, PUT, DELETE, OPTIONS");
  res.header("Access-Control-Allow-Headers", "Content-Type");
  if (req.method === "OPTIONS") {
    res.sendStatus(204);
    return;
  }
  next();
});
app.use((req, _res, next) => {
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
const PENDING_DELETE_PREFIX = "pending_device_delete:";
const LEGACY_PENDING_DELETES_KEY = "pending_device_deletes";
const PENDING_DELETE_CHECK_MS = 5 * 6e4;
const pendingDeletesCheckedAt = /* @__PURE__ */ new Map();
const SMS_UID_SETTINGS_KEY = "adms_sms_uid_counter";
const attendanceLog = [];
const DEVICE_TIMESTAMP_RE = /^(\d{4}-\d{2}-\d{2})[ T](\d{2}:\d{2}:\d{2})$/;
const SUPABASE_PAGE_SIZE = 1e3;
async function nextPin() {
  const SKIP_PINS = /* @__PURE__ */ new Set([2]);
  const { data, error } = await supabase.from("prefects").select("pin");
  const used = /* @__PURE__ */ new Set();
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
function parseKeyValueFields(line) {
  const result = {};
  const fields = line.trim().split("	").filter(Boolean);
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
const SECOND_SLOT_AT = "10:50:00";
const THIRD_SLOT_AT = "13:00:00";
const NON_GATE_MORNING_THRESHOLD = "07:00:00";
const SUSPENDED_EARLY_MINUTES = 15;
const TIME_HHMM_RE = /^([01]\d|2[0-3]):[0-5]\d$/;
const GATE_STATUS_SET = /* @__PURE__ */ new Set([
  "Present",
  "Absent",
  "Late",
  "EG",
  "ES",
  "Traitor",
  "To be marked"
]);
const SLOT_ATTENDANCE_STATUS_SET = /* @__PURE__ */ new Set(["Present", "Absent"]);
const SLOT_ATTENDANCE_SLOTS = /* @__PURE__ */ new Set(["second", "third"]);
function classifySignInSlot(time) {
  const t = String(time || "00:00:00");
  if (t >= THIRD_SLOT_AT) return "third";
  if (t >= SECOND_SLOT_AT) return "second";
  return "morning";
}
function morningThreshold(morningSigninTime) {
  const t = String(morningSigninTime || "07:30").trim();
  return t.length === 5 ? `${t}:00` : t;
}
function subtractMinutes(time, minutes) {
  const [h, m, s] = time.split(":").map(Number);
  const total = Math.max(0, h * 3600 + m * 60 + (s || 0) - minutes * 60);
  const pad = (n) => String(n).padStart(2, "0");
  return `${pad(Math.floor(total / 3600))}:${pad(Math.floor(total % 3600 / 60))}:${pad(total % 60)}`;
}
function morningLateThreshold(hasGateAssignment, batch, suspended = false) {
  const base = batch && (batch.extended || hasGateAssignment) ? morningThreshold(batch.morningSigninTime) : NON_GATE_MORNING_THRESHOLD;
  return suspended ? subtractMinutes(base, SUSPENDED_EARLY_MINUTES) : base;
}
function dayOfWeekForDate(date) {
  const [y, m, d] = date.split("-").map(Number);
  const jsDow = new Date(y, m - 1, d).getDay();
  return jsDow === 0 ? 7 : jsDow;
}
function isMorningScanLate(time, hasGateAssignment, batch, suspended = false) {
  const t = String(time || "00:00:00");
  if (classifySignInSlot(t) !== "morning") return false;
  return t > morningLateThreshold(hasGateAssignment, batch, suspended);
}
async function loadBatchMap() {
  const { data, error } = await cachedDb.from("batches").select("id, morning_signin_time, extended");
  const map = /* @__PURE__ */ new Map();
  if (error || !data) return map;
  for (const row of data) {
    map.set(row.id, {
      morningSigninTime: row.morning_signin_time || "07:30",
      extended: !!row.extended
    });
  }
  return map;
}
function batchForPrefect(prefect, batchMap) {
  const id = prefect.batch_id;
  if (id == null) return null;
  return batchMap.get(id) ?? null;
}
const DATE_YMD_RE = /^\d{4}-\d{2}-\d{2}$/;
async function loadSuspensionMap(db = supabase) {
  const map = /* @__PURE__ */ new Map();
  const { data, error } = await db.from("prefect_suspensions").select("prefect_id, start_date, end_date");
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
function isSuspendedOn(prefectId, date, suspensionMap) {
  return (suspensionMap.get(prefectId) || []).some(
    (s) => s.startDate <= date && (s.endDate === null || s.endDate >= date)
  );
}
async function loadLateExcusals(date) {
  let query = cachedDb.from("late_excusals").select("prefect_id, date");
  if (date) query = query.eq("date", date);
  const { data, error } = await query;
  if (error) {
    console.error(
      "late_excusals query failed (is the migration applied?):",
      error.message
    );
    return /* @__PURE__ */ new Set();
  }
  return new Set((data || []).map((r) => `${r.prefect_id}:${r.date}`));
}
function rangesOverlap(a, b) {
  return a.startDate <= (b.endDate ?? "9999-12-31") && b.startDate <= (a.endDate ?? "9999-12-31");
}
function parsePrefectIds(raw) {
  if (!Array.isArray(raw)) return null;
  const ids = [];
  const seen = /* @__PURE__ */ new Set();
  for (const item of raw) {
    const n = Number(item);
    if (!Number.isInteger(n) || n <= 0 || seen.has(n)) continue;
    seen.add(n);
    ids.push(n);
  }
  return ids;
}
async function setBatchMembers(batchId, prefectIds) {
  if (prefectIds.length > 0) {
    const { data: found, error: findErr } = await supabase.from("prefects").select("id").in("id", prefectIds);
    if (findErr) return findErr.message;
    if ((found || []).length !== prefectIds.length) {
      return "One or more prefect ids were not found";
    }
  }
  const { error: clearErr } = await supabase.from("prefects").update({ batch_id: null }).eq("batch_id", batchId);
  if (clearErr) return clearErr.message;
  if (prefectIds.length === 0) return null;
  const { error: assignErr } = await supabase.from("prefects").update({ batch_id: batchId }).in("id", prefectIds);
  if (assignErr) return assignErr.message;
  return null;
}
async function fetchBatchWithMembers(batchId, db = supabase) {
  const { data: batch, error } = await db.from("batches").select("*").eq("id", batchId).maybeSingle();
  if (error || !batch) return null;
  const { data: members } = await db.from("prefects").select("id, name, class, code, pin, registered, batch_id, created_at").eq("batch_id", batchId).order("name", { ascending: true });
  return serializeBatch(batch, members || []);
}
function serializeBatch(batch, members = []) {
  return {
    id: batch.id,
    name: batch.name,
    morningSigninTime: batch.morning_signin_time,
    extended: !!batch.extended,
    createdAt: batch.created_at,
    members,
    memberCount: members.length
  };
}
app.all("/iclock/cdata", async (req, res) => {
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
  await (0, import_deviceStore.touchDevice)(sn, req.ip);
  if (String(req.query.type || "").toLowerCase() === "time") {
    console.log("Type   : Device time sync request");
    const sl = new Date(Date.now() + 5.5 * 36e5);
    const slTime = sl.toISOString().replace("T", " ").substring(0, 19);
    const timeResponse = `Time=${slTime.replace(" ", "T")}+05:30`;
    console.log("Time response:", timeResponse);
    res.type("text/plain");
    res.send(timeResponse);
    return;
  }
  if (!table) {
    console.log("Type   : Device handshake / information");
    console.log("Body:");
    console.log(req.body);
    const attlogStamp = await getAttlogStamp(sn);
    await flushPendingDeviceDeletes(sn, true);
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
TransFlag=TransData AttLog	OpLog	EnrollUser	ChgUser	EnrollFP	ChgFP	FPImag
Realtime=1
SyncTime=300
TimeZone=330
Encrypt=None
0`
    );
    console.log("Handshake response sent. ATTLOGSTAMP=", attlogStamp);
    return;
  }
  if (table.toUpperCase() === "ATTLOG") {
    await handleAttendance(req, res, sn);
    return;
  }
  if (table.toUpperCase() === "USERINFO") {
    await handleUserInfo(req, res, sn);
    return;
  }
  if (table.toUpperCase() === "OPERLOG") {
    await handleOperationLog(req, res, sn);
    return;
  }
  console.log("Unknown table:", table);
  console.log("Body:", req.body);
  res.type("text/plain");
  res.send("OK: 0");
});
async function handleAttendance(req, res, deviceSN) {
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
  const lines = body.split(/\r?\n/).map((line) => line.trim()).filter(Boolean);
  let processed = 0;
  for (const line of lines) {
    const fields = line.split("	");
    if (fields.length < 2) {
      console.log("Invalid ATTLOG line:", line);
      continue;
    }
    const pin = fields[0].trim();
    const deviceTimestamp = fields[1]?.trim() || "";
    const status = fields[2]?.trim() || "";
    const verifyMode = fields[3]?.trim() || "";
    const workCode = fields[4]?.trim() || "";
    const { timestamp, date: datePart, time: timePart } = resolveAttendanceTimestamp(deviceTimestamp);
    const event = {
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
    const user = await (0, import_deviceStore.getDeviceUser)(pin);
    let name = user?.Name || null;
    if (!name) {
      const { data: prefectRow } = await supabase.from("prefects").select("name").eq("pin", pin).maybeSingle();
      name = prefectRow?.name || null;
    }
    const { data: existing } = await supabase.from("attendance_records").select("id").eq("pin", pin).eq("timestamp", timestamp).eq("device_sn", deviceSN).maybeSingle();
    if (existing) {
      console.log("Duplicate punch ignored:", pin, timestamp);
    } else {
      const { error: insertError } = await supabase.from("attendance_records").insert({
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
        const code = insertError.code;
        if (code === "23505" || /duplicate|unique/i.test(insertError.message)) {
          console.log("Duplicate punch ignored:", pin, timestamp);
        } else {
          console.error("Failed to insert attendance record:", insertError.message);
        }
      }
    }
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
      await (0, import_deviceStore.queueCommands)(deviceSN, [`DATA QUERY USERINFO PIN=${pin}`]);
    }
    console.log("\n========================================\n");
  }
  if (uploadStamp) {
    await setAttlogStamp(deviceSN, uploadStamp);
  }
  res.type("text/plain");
  res.send(`OK: ${processed}`);
}
async function handleUserInfo(req, res, deviceSN) {
  const body = String(req.body || "");
  console.log("\n----------------------------------------");
  console.log("USERINFO RECEIVED");
  console.log("----------------------------------------");
  console.log("Device:", deviceSN);
  const lines = body.split(/\r?\n/).map((line) => line.trim()).filter(Boolean);
  let processed = 0;
  const received = [];
  for (const line of lines) {
    const user = parseUserInfo(line);
    if (!user.PIN) {
      console.log("USERINFO without PIN:");
      console.log(line);
      continue;
    }
    received.push(user);
    processed++;
    console.log("\nUser stored:");
    printUser(user);
  }
  await (0, import_deviceStore.saveDeviceUsers)(received, deviceSN);
  res.type("text/plain");
  res.send(`OK: ${processed}`);
}
function parseUserInfo(line) {
  const fields = parseKeyValueFields(line);
  return fields;
}
async function handleOperationLog(req, res, deviceSN) {
  const body = String(req.body || "");
  console.log("\n----------------------------------------");
  console.log("OPERATION LOG");
  console.log("----------------------------------------");
  console.log(body);
  const lines = body.split(/\r?\n/).map((line) => line.trim()).filter(Boolean);
  let processed = 0;
  for (const line of lines) {
    if (line.startsWith("USER ")) {
      const userData = line.substring(5).trim();
      const user = parseUserInfo(userData);
      if (user.PIN) {
        await (0, import_deviceStore.saveDeviceUsers)([user]);
        console.log("\nUser updated from OPERLOG:");
        printUser(user);
      }
      processed++;
    } else if (line.startsWith("FP ")) {
      const fingerprintData = parseKeyValueFields(
        line.substring(3).trim()
      );
      console.log("\nFingerprint template event:");
      console.log("PIN :", fingerprintData.PIN);
      console.log("FID :", fingerprintData.FID);
      console.log("Size:", fingerprintData.Size);
      console.log("Valid:", fingerprintData.Valid);
      console.log(
        "Fingerprint template received:",
        fingerprintData.TMP ? "YES" : "NO"
      );
      if (fingerprintData.PIN) {
        const { error: updateErr } = await supabase.from("prefects").update({ registered: true }).eq("pin", fingerprintData.PIN);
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
function printUser(user) {
  console.log("PIN       :", user.PIN);
  console.log("Name      :", user.Name || "(none)");
  console.log("Privilege :", user.Pri ?? user.Privilege ?? "(none)");
  console.log("Password  :", user.Passwd || "(none)");
  console.log("Card      :", user.Card || "(none)");
  console.log("Group     :", user.Grp || "(none)");
  console.log("Timezone  :", user.TZ || "(none)");
  console.log("Verify    :", user.Verify || "(none)");
  console.log("Vice Card :", user.ViceCard || "(none)");
  const knownFields = /* @__PURE__ */ new Set([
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
  const additionalFields = Object.entries(user).filter(([key]) => !knownFields.has(key));
  if (additionalFields.length > 0) {
    console.log("\nAdditional fields:");
    for (const [key, value] of additionalFields) {
      console.log(`  ${key}: ${value}`);
    }
  }
}
function getVerificationMethod(mode) {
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
async function enqueueDeviceUserDelete(deviceSN, pin) {
  const cmd = `DATA DELETE USERINFO PIN=${pin}`;
  const waiting = await (0, import_deviceStore.waitingCommands)(deviceSN);
  if (waiting.some((entry) => entry.command === cmd)) return;
  await (0, import_deviceStore.queueCommands)(deviceSN, [cmd]);
}
async function removeUserFromDevice(pin) {
  const normalized = String(pin).trim();
  if (!normalized) return false;
  const { error } = await supabase.from("settings").upsert({
    key: PENDING_DELETE_PREFIX + normalized,
    value: normalized,
    updated_at: (/* @__PURE__ */ new Date()).toISOString()
  });
  if (error) console.error("Failed to persist pending device delete:", error.message);
  await (0, import_deviceStore.forgetDeviceUser)(normalized);
  const deviceList = await (0, import_deviceStore.listDevices)();
  if (deviceList.length === 0) {
    console.log(
      `No device online \u2014 pending fingerprint delete for PIN ${normalized}`
    );
    return false;
  }
  for (const device of deviceList) {
    await enqueueDeviceUserDelete(device.serialNumber, normalized);
  }
  return true;
}
async function flushPendingDeviceDeletes(deviceSN, force = false) {
  if (!deviceSN) return;
  const checkedAt = pendingDeletesCheckedAt.get(deviceSN) ?? 0;
  if (!force && Date.now() - checkedAt < PENDING_DELETE_CHECK_MS) return;
  pendingDeletesCheckedAt.set(deviceSN, Date.now());
  const { data, error } = await supabase.from("settings").select("key, value").like("key", "pending_device_delete%");
  if (error) {
    console.error("Failed to load pending device deletes:", error.message);
    return;
  }
  for (const row of data || []) {
    if (row.key.startsWith(PENDING_DELETE_PREFIX)) {
      await enqueueDeviceUserDelete(deviceSN, row.value);
    } else if (row.key === LEGACY_PENDING_DELETES_KEY) {
      await convertLegacyPendingDeletes(deviceSN, row.value);
    }
  }
}
async function convertLegacyPendingDeletes(deviceSN, value) {
  let pins = [];
  try {
    const parsed = JSON.parse(value);
    if (Array.isArray(parsed)) {
      pins = parsed.map((pin) => String(pin ?? "").trim()).filter(Boolean);
    }
  } catch (err) {
    console.error("Invalid pending_device_deletes value:", err);
    return;
  }
  if (pins.length > 0) {
    const { error } = await supabase.from("settings").upsert(
      pins.map((pin) => ({
        key: PENDING_DELETE_PREFIX + pin,
        value: pin,
        updated_at: (/* @__PURE__ */ new Date()).toISOString()
      }))
    );
    if (error) {
      console.error("Failed to convert pending device deletes:", error.message);
      return;
    }
  }
  await supabase.from("settings").delete().eq("key", LEGACY_PENDING_DELETES_KEY);
  for (const pin of pins) await enqueueDeviceUserDelete(deviceSN, pin);
}
async function markDeviceDeleteSent(command) {
  const match = command.match(/^DATA DELETE USERINFO PIN=(\S+)/);
  if (!match) return;
  const { error } = await supabase.from("settings").delete().eq("key", PENDING_DELETE_PREFIX + match[1]);
  if (error) {
    console.error("Failed to clear pending device delete:", error.message);
    return;
  }
  console.log(`Pending device delete cleared for PIN ${match[1]}`);
}
app.get("/iclock/getrequest", async (req, res) => {
  const sn = String(req.query.SN || "");
  await (0, import_deviceStore.touchDevice)(sn, req.ip);
  await flushPendingDeviceDeletes(sn);
  console.log("\n----------------------------------------");
  console.log("DEVICE COMMAND POLL");
  console.log("----------------------------------------");
  console.log("Device:", sn);
  const entry = sn ? await (0, import_deviceStore.nextCommand)(sn) : null;
  if (!entry) {
    console.log("No commands waiting.");
    res.type("text/plain");
    res.send("OK");
    return;
  }
  await markDeviceDeleteSent(entry.command);
  const response = `C:${entry.id}:${entry.command}
`;
  console.log("Sending command:");
  console.log(response);
  res.type("text/plain");
  res.send(response);
});
app.post("/iclock/devicecmd", async (req, res) => {
  const sn = String(req.query.SN || "");
  await (0, import_deviceStore.touchDevice)(sn, req.ip);
  console.log("\n----------------------------------------");
  console.log("DEVICE COMMAND RESULT");
  console.log("----------------------------------------");
  console.log("Device:", sn);
  console.log("Body:");
  console.log(req.body);
  const raw = typeof req.body === "string" ? req.body : String(req.body || "");
  const lines = raw.split(/\r?\n/);
  for (const line of lines) {
    const trimmed = line.trim();
    if (!trimmed) continue;
    const params = new URLSearchParams(trimmed);
    const id = params.get("ID") || "";
    const returnCode = params.get("Return") ?? "";
    const cmd = params.get("CMD") || "";
    const { queuedCommand } = await (0, import_deviceStore.saveResult)({
      deviceSN: sn,
      id,
      command: cmd,
      returnCode,
      cmd,
      // Full body so multi-line payloads (e.g. SHELL output or the
      // INFO option list) are visible when debugging.
      body: trimmed,
      at: (/* @__PURE__ */ new Date()).toISOString()
    });
    console.log(
      `  Result ID=${id} Return=${returnCode} CMD=${cmd}` + (queuedCommand ? ` \u2190 ${queuedCommand}` : "")
    );
  }
  res.type("text/plain");
  res.send("OK");
});
app.get("/api/debug/device-results", async (_req, res) => {
  const results = await (0, import_deviceStore.recentResults)();
  res.json({ count: results.length, results });
});
app.get("/api/attendance", async (req, res) => {
  const dateFilter = String(req.query.date || "");
  const pinFilter = String(req.query.pin || "");
  const loadRecords = () => fetchAllRows((from, to) => {
    let query = cachedDb.from("attendance_records").select("*").order("timestamp", { ascending: false }).order("id", { ascending: false }).range(from, to);
    if (dateFilter) {
      query = query.eq("date", dateFilter);
    }
    if (pinFilter) {
      query = query.eq("pin", pinFilter);
    }
    return query;
  });
  let loaded;
  try {
    loaded = await Promise.all([
      loadBatchMap(),
      loadSuspensionMap(cachedDb),
      loadLateExcusals(dateFilter || void 0),
      cachedDb.from("prefects").select("id, pin, batch_id"),
      cachedDb.from("gate_sheet").select("prefect_id, day_of_week"),
      loadRecords(),
      loadSpecialEventWindows(cachedDb)
    ]);
  } catch (err) {
    res.status(500).json({ error: err.message || String(err) });
    return;
  }
  const [
    batchMap,
    suspensionMap,
    lateExcusals,
    { data: prefectRows, error: prefectErr },
    { data: dutyRows, error: dutyErr },
    records,
    eventWindows
  ] = loaded;
  if (prefectErr) {
    res.status(500).json({ error: prefectErr.message });
    return;
  }
  const prefectByPin = new Map(
    (prefectRows || []).map((r) => [r.pin, r])
  );
  if (dutyErr) {
    res.status(500).json({ error: dutyErr.message });
    return;
  }
  const gateDutyKeys = new Set(
    (dutyRows || []).map(
      (r) => `${r.day_of_week}:${r.prefect_id}`
    )
  );
  const prefectRecords = records.filter(
    (row) => prefectByPin.has(row.pin) && !isSpecialEventPunch(row.timestamp, eventWindows)
  );
  const users = prefectRecords.some((row) => !row.name) ? await (0, import_deviceStore.listDeviceUsers)() : /* @__PURE__ */ new Map();
  res.json({
    count: prefectRecords.length,
    events: prefectRecords.map((row) => {
      const user = users.get(row.pin);
      const prefect = prefectByPin.get(row.pin);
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
        deadline: isMorning ? morningLateThreshold(hasGateAssignment, batch, suspended) : null
      };
    })
  });
});
app.get("/api/attendance/dates", async (_req, res) => {
  const summary = await cachedDb.rpc("attendance_dates", {}, { get: true });
  if (!summary.error) {
    res.json({
      dates: (summary.data || []).map((row) => ({
        date: row.date,
        prefectCount: row.prefect_count,
        totalRecords: row.total_records,
        hasGate: row.has_gate
      }))
    });
    return;
  }
  console.error(
    "attendance_dates() failed, scanning every record instead (is migrations/attendance-dates.sql applied?):",
    summary.error.message
  );
  const loadSaved = (table) => fetchAllRows(
    (from, to) => cachedDb.from(table).select("date, prefect_id").eq("saved", true).order("id", { ascending: true }).range(from, to)
  );
  let loaded;
  try {
    loaded = await Promise.all([
      cachedDb.from("prefects").select("id, pin"),
      loadSpecialEventWindows(cachedDb),
      fetchAllRows(
        (from, to) => cachedDb.from("attendance_records").select("date, pin, timestamp").order("id", { ascending: true }).range(from, to)
      ),
      loadSaved("gate_attendance"),
      // Soft-fail if the migration hasn't been applied yet so the dates
      // list still works from fingerprint + gate attendance alone.
      loadSaved("slot_attendance").catch((err) => {
        console.error(
          "slot_attendance list query failed (is the migration applied?):",
          err.message
        );
        return [];
      })
    ]);
  } catch (err) {
    res.status(500).json({ error: err.message || String(err) });
    return;
  }
  const [
    { data: prefectRows, error: prefectErr },
    eventWindows,
    allRecords,
    gateRows,
    slotAttRows
  ] = loaded;
  if (prefectErr) {
    res.status(500).json({ error: prefectErr.message });
    return;
  }
  const pinSet = new Set((prefectRows || []).map((r) => r.pin));
  const idToPin = new Map((prefectRows || []).map((r) => [r.id, r.pin]));
  const dateMap = /* @__PURE__ */ new Map();
  for (const row of allRecords) {
    if (!pinSet.has(row.pin)) continue;
    if (isSpecialEventPunch(row.timestamp, eventWindows)) continue;
    let bucket = dateMap.get(row.date);
    if (!bucket) {
      bucket = { pins: /* @__PURE__ */ new Set(), raw: 0 };
      dateMap.set(row.date, bucket);
    }
    bucket.pins.add(row.pin);
    bucket.raw++;
  }
  const gateMap = /* @__PURE__ */ new Map();
  for (const row of gateRows) {
    let bucket = gateMap.get(row.date);
    if (!bucket) {
      bucket = { pins: /* @__PURE__ */ new Set(), hasGate: true };
      gateMap.set(row.date, bucket);
    }
    bucket.pins.add(String(idToPin.get(row.prefect_id) ?? row.prefect_id));
  }
  for (const row of slotAttRows) {
    let bucket = gateMap.get(row.date);
    if (!bucket) {
      bucket = { pins: /* @__PURE__ */ new Set(), hasGate: true };
      gateMap.set(row.date, bucket);
    }
    bucket.pins.add(String(idToPin.get(row.prefect_id) ?? row.prefect_id));
  }
  const allDates = /* @__PURE__ */ new Set([...dateMap.keys(), ...gateMap.keys()]);
  const result = Array.from(allDates).map((date) => {
    const raw = dateMap.get(date);
    const gate = gateMap.get(date);
    const pins = /* @__PURE__ */ new Set([...raw?.pins || [], ...gate?.pins || []]);
    return {
      date,
      prefectCount: pins.size,
      totalRecords: raw?.raw || 0,
      hasGate: !!gate?.hasGate
    };
  }).filter((d) => d.prefectCount > 0).sort((a, b) => b.date.localeCompare(a.date));
  res.json({ dates: result });
});
app.get("/api/attendance/date/:date", async (req, res) => {
  const date = String(req.params.date || "");
  if (!date || !/^\d{4}-\d{2}-\d{2}$/.test(date)) {
    res.status(400).json({ error: "Invalid date format. Use YYYY-MM-DD." });
    return;
  }
  const dayOfWeek = dayOfWeekForDate(date);
  let loaded;
  try {
    loaded = await Promise.all([
      loadBatchMap(),
      loadSuspensionMap(cachedDb),
      loadLateExcusals(date),
      cachedDb.from("batches").select("id, name, morning_signin_time, extended").order("name", { ascending: true }),
      // The gate list shows every prefect, sorted by name
      cachedDb.from("prefects").select("*").order("name", { ascending: true }),
      cachedDb.from("gate_sheet").select("prefect_id, assignment").eq("day_of_week", dayOfWeek),
      // Ascending so the earliest scan wins per slot. Must page — a
      // flooded day can exceed the 1000-row cap and otherwise drop
      // later 11:15 / 1:30 punches.
      fetchAllRows(
        (from, to) => cachedDb.from("attendance_records").select("pin, name, time, timestamp").eq("date", date).order("time", { ascending: true }).order("id", { ascending: true }).range(from, to)
      ),
      loadSpecialEventWindows(cachedDb),
      cachedDb.from("gate_attendance").select("prefect_id, status, saved").eq("date", date),
      cachedDb.from("slot_attendance").select("prefect_id, slot, status, saved").eq("date", date),
      loadLeaveExcuseOverlay(date, cachedDb)
    ]);
  } catch (err) {
    res.status(500).json({ error: err.message || String(err) });
    return;
  }
  const [
    batchMap,
    suspensionMap,
    lateExcusals,
    { data: batchRows },
    { data: prefectRows, error: prefectErr },
    { data: dutyRows, error: dutyErr },
    rows,
    eventWindows,
    { data: gateRows, error: gateErr },
    { data: slotRows, error: slotAttErr },
    leaveOverlay
  ] = loaded;
  if (prefectErr) {
    res.status(500).json({ error: prefectErr.message });
    return;
  }
  const prefects = prefectRows || [];
  const prefectByPin = new Map(prefects.map((p) => [p.pin, p]));
  if (dutyErr) {
    res.status(500).json({ error: dutyErr.message });
    return;
  }
  const gateAssignmentByPrefect = new Map(
    (dutyRows || []).map((row) => [row.prefect_id, row.assignment])
  );
  const slots = { morning: [], second: [], third: [] };
  const seen = {
    morning: /* @__PURE__ */ new Set(),
    second: /* @__PURE__ */ new Set(),
    third: /* @__PURE__ */ new Set()
  };
  for (const row of rows) {
    const prefect = prefectByPin.get(row.pin);
    if (!prefect) continue;
    if (isSpecialEventPunch(row.timestamp, eventWindows)) continue;
    const slot = classifySignInSlot(row.time);
    if (seen[slot].has(row.pin)) continue;
    seen[slot].add(row.pin);
    const hasGateAssignment = gateAssignmentByPrefect.has(prefect.id);
    const batch = batchForPrefect(prefect, batchMap);
    const suspended = isSuspendedOn(prefect.id, date, suspensionMap);
    const rawLate = slot === "morning" && isMorningScanLate(row.time, hasGateAssignment, batch, suspended);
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
      deadline: slot === "morning" ? morningLateThreshold(hasGateAssignment, batch, suspended) : null
    });
  }
  if (gateErr) {
    res.status(500).json({ error: gateErr.message });
    return;
  }
  const gateList = gateRows || [];
  const gateByPrefect = new Map(gateList.map((g) => [g.prefect_id, g]));
  const gateSaved = gateList.length > 0 && gateList.every((g) => g.saved);
  const morningLateByPin = /* @__PURE__ */ new Map();
  for (const m of slots.morning) {
    morningLateByPin.set(m.pin, !!m.late);
  }
  const signedInPins = /* @__PURE__ */ new Set([
    ...slots.morning.map((e) => e.pin),
    ...slots.second.map((e) => e.pin),
    ...slots.third.map((e) => e.pin)
  ]);
  const gateEntries = prefects.map((p) => ({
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
    signedIn: signedInPins.has(p.pin)
  }));
  if (slotAttErr) {
    console.error(
      "slot_attendance query failed (is the migration applied?):",
      slotAttErr.message
    );
  }
  const slotList = slotAttErr ? [] : slotRows || [];
  const morningPins = new Set(
    slots.morning.map((e) => String(e.pin))
  );
  const morningPrefects = prefects.filter(
    (p) => morningPins.has(String(p.pin))
  );
  const buildSlotAttendance = (slot) => {
    const rowsForSlot = slotList.filter((r) => r.slot === slot);
    const byPrefect = new Map(rowsForSlot.map((r) => [r.prefect_id, r]));
    const saved = rowsForSlot.length > 0 && rowsForSlot.every((r) => r.saved);
    const timeByPin = new Map(
      (slots[slot] || []).map((e) => [String(e.pin), e.time])
    );
    const entries = morningPrefects.map((p) => {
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
        defaultStatus: time ? "Present" : "Absent"
      };
    });
    return { saved, entries };
  };
  const leaveExcuseLists = formatLeaveExcuseLists(leaveOverlay);
  res.json({
    date,
    batches: (batchRows || []).map((b) => ({
      id: b.id,
      name: b.name,
      morningSigninTime: b.morning_signin_time,
      extended: !!b.extended
    })),
    gateSaved,
    dayOfWeek,
    gateEntries,
    leaveExcuses: {
      es: leaveExcuseLists.es,
      eg: leaveExcuseLists.eg,
      esPrefectIds: leaveExcuseLists.esPrefectIds,
      egPrefectIds: leaveExcuseLists.egPrefectIds
    },
    slots,
    slotAttendance: {
      second: buildSlotAttendance("second"),
      third: buildSlotAttendance("third")
    }
  });
});
app.get("/api/settings", async (_req, res) => {
  const { data, error } = await cachedDb.from("batches").select("id, name, morning_signin_time, extended").order("name", { ascending: true });
  if (error) {
    res.status(500).json({ error: error.message });
    return;
  }
  res.json({
    settings: {
      batches: (data || []).map((b) => ({
        id: b.id,
        name: b.name,
        morningSigninTime: b.morning_signin_time,
        extended: !!b.extended
      }))
    }
  });
});
app.put("/api/settings", async (req, res) => {
  const items = Array.isArray(req.body?.batches) ? req.body.batches : [];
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
        error: "morningSigninTime must be in HH:MM (24-hour) format"
      });
      return;
    }
    const { error } = await supabase.from("batches").update({ morning_signin_time: morningSigninTime }).eq("id", id);
    if (error) {
      res.status(500).json({ error: error.message });
      return;
    }
  }
  const { data, error: listErr } = await supabase.from("batches").select("id, name, morning_signin_time, extended").order("name", { ascending: true });
  if (listErr) {
    res.status(500).json({ error: listErr.message });
    return;
  }
  res.json({
    success: true,
    settings: {
      batches: (data || []).map((b) => ({
        id: b.id,
        name: b.name,
        morningSigninTime: b.morning_signin_time,
        extended: !!b.extended
      }))
    }
  });
});
function entriesWithStatusChange(entries, current) {
  return entries.filter((entry) => current.get(entry.prefectId) !== entry.status);
}
app.post("/api/gate-attendance/:date", async (req, res) => {
  const date = String(req.params.date || "");
  if (!date || !/^\d{4}-\d{2}-\d{2}$/.test(date)) {
    res.status(400).json({ error: "Invalid date format. Use YYYY-MM-DD." });
    return;
  }
  const entries = Array.isArray(req.body?.entries) ? req.body.entries : [];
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
  const { data: savedRows, error: savedErr } = await supabase.from("gate_attendance").select("id").eq("date", date).eq("saved", true).limit(1);
  if (savedErr) {
    res.status(500).json({ error: savedErr.message });
    return;
  }
  if (savedRows && savedRows.length > 0 && !force) {
    res.status(409).json({ error: "Gate attendance for this date has already been saved and is view-only." });
    return;
  }
  const ids = [...new Set(entries.map((e) => Number(e.prefectId)))];
  const { data: prefectRows, error: prefectErr } = await supabase.from("prefects").select("id").in("id", ids);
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
    status: String(e.status)
  }));
  const alreadySaved = Boolean(savedRows && savedRows.length > 0);
  if (alreadySaved && force) {
    const { data: existingRows, error: existingErr } = await supabase.from("gate_attendance").select("prefect_id, status").eq("date", date);
    if (existingErr) {
      res.status(500).json({ error: existingErr.message });
      return;
    }
    const current = /* @__PURE__ */ new Map();
    for (const row of existingRows || []) {
      current.set(Number(row.prefect_id), String(row.status));
    }
    rowsToSave = entriesWithStatusChange(rowsToSave, current);
    if (rowsToSave.length === 0) {
      res.json({ success: true, saved: true, count: 0, leaveExcusesApplied: null });
      return;
    }
  }
  const now = (/* @__PURE__ */ new Date()).toISOString();
  const upsertRows = rowsToSave.map((e) => ({
    date,
    prefect_id: e.prefectId,
    status: e.status,
    saved: true,
    updated_at: now
  }));
  const { error: upsertErr } = await supabase.from("gate_attendance").upsert(upsertRows, { onConflict: "date,prefect_id" });
  if (upsertErr) {
    res.status(500).json({ error: upsertErr.message });
    return;
  }
  console.log(`Gate attendance saved for ${date} (${upsertRows.length} prefects)`);
  let leaveApply = {
    ok: true,
    appliedEs: 0,
    appliedEg: 0
  };
  if (!(alreadySaved && force)) {
    leaveApply = await applyLeaveExcuseOverlayToDate(date);
    if (!leaveApply.ok && !leaveApply.skipped) {
      console.error(`leave excuse apply after gate save (${date}):`, leaveApply.error);
    }
    const { data: fillPrefectRows, error: fillPrefectErr } = await supabase.from("prefects").select("id, name, code, pin");
    if (fillPrefectErr) {
      console.error(`unmarked fill after gate save (${date}):`, fillPrefectErr.message);
    } else {
      const fillPrefects = (fillPrefectRows || []).map((p) => ({
        id: Number(p.id),
        name: String(p.name || ""),
        code: p.code == null ? null : String(p.code),
        pin: String(p.pin || "")
      }));
      const { data: gateAfter, error: gateAfterErr } = await supabase.from("gate_attendance").select("prefect_id, status").eq("date", date);
      if (gateAfterErr) {
        console.error(`unmarked fill after gate save (${date}):`, gateAfterErr.message);
      } else {
        const current = /* @__PURE__ */ new Map();
        for (const row of gateAfter || []) {
          current.set(Number(row.prefect_id), String(row.status));
        }
        const next = /* @__PURE__ */ new Map();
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
          const fillNow = (/* @__PURE__ */ new Date()).toISOString();
          const fillRows = [...next.entries()].filter(([id, status]) => current.get(id) !== status).map(([prefectId, status]) => ({
            date,
            prefect_id: prefectId,
            status,
            saved: true,
            updated_at: fillNow
          }));
          if (fillRows.length > 0) {
            const { error: fillUpsertErr } = await supabase.from("gate_attendance").upsert(fillRows, { onConflict: "date,prefect_id" });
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
    leaveExcusesApplied: leaveApply.ok ? { appliedEs: leaveApply.appliedEs, appliedEg: leaveApply.appliedEg } : null
  });
});
app.post("/api/slot-attendance/:date/:slot", async (req, res) => {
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
  const entries = Array.isArray(req.body?.entries) ? req.body.entries : [];
  const force = req.body?.force === true;
  if (entries.length === 0) {
    res.status(400).json({ error: "entries is required" });
    return;
  }
  for (const entry of entries) {
    const prefectId = Number(entry?.prefectId);
    const status = String(entry?.status || "");
    if (!Number.isInteger(prefectId) || prefectId <= 0 || !SLOT_ATTENDANCE_STATUS_SET.has(status)) {
      res.status(400).json({
        error: "Invalid entry: prefectId must be a positive integer and status Present or Absent"
      });
      return;
    }
  }
  const { data: savedRows, error: savedErr } = await supabase.from("slot_attendance").select("id").eq("date", date).eq("slot", slot).eq("saved", true).limit(1);
  if (savedErr) {
    res.status(500).json({ error: savedErr.message });
    return;
  }
  if (savedRows && savedRows.length > 0 && !force) {
    res.status(409).json({
      error: `Attendance for this ${slot === "second" ? "11:15" : "1:30"} session has already been saved and is view-only.`
    });
    return;
  }
  const ids = [...new Set(entries.map((e) => Number(e.prefectId)))];
  const { data: prefectRows, error: prefectErr } = await supabase.from("prefects").select("id").in("id", ids);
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
    status: String(e.status)
  }));
  const alreadySaved = Boolean(savedRows && savedRows.length > 0);
  if (alreadySaved && force) {
    const { data: existingRows, error: existingErr } = await supabase.from("slot_attendance").select("prefect_id, status").eq("date", date).eq("slot", slot);
    if (existingErr) {
      res.status(500).json({ error: existingErr.message });
      return;
    }
    const current = /* @__PURE__ */ new Map();
    for (const row of existingRows || []) {
      current.set(Number(row.prefect_id), String(row.status));
    }
    rowsToSave = entriesWithStatusChange(rowsToSave, current);
    if (rowsToSave.length === 0) {
      res.json({ success: true, saved: true, count: 0, slot });
      return;
    }
  }
  const now = (/* @__PURE__ */ new Date()).toISOString();
  const upsertRows = rowsToSave.map((e) => ({
    date,
    slot,
    prefect_id: e.prefectId,
    status: e.status,
    saved: true,
    updated_at: now
  }));
  const { error: upsertErr } = await supabase.from("slot_attendance").upsert(upsertRows, { onConflict: "date,slot,prefect_id" });
  if (upsertErr) {
    res.status(500).json({ error: upsertErr.message });
    return;
  }
  console.log(
    `Slot attendance saved for ${date} / ${slot} (${upsertRows.length} prefects)`
  );
  res.json({ success: true, saved: true, count: upsertRows.length, slot });
});
function normalizeExcuseKey(value) {
  return String(value || "").normalize("NFKC").toLowerCase().replace(/[^a-z0-9]+/g, "");
}
function parseExcuseTokens(text) {
  const seen = /* @__PURE__ */ new Set();
  const tokens = [];
  const add = (raw) => {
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
function buildExcuseIndexes(prefects) {
  const byExact = /* @__PURE__ */ new Map();
  const bySurname = /* @__PURE__ */ new Map();
  const byCodeDigits = /* @__PURE__ */ new Map();
  const push = (map, key, id) => {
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
function resolveExcuseToken(token, indexes) {
  const key = normalizeExcuseKey(token);
  if (!key) return null;
  const unique = (ids) => ids && ids.length === 1 ? ids[0] : null;
  const exact = unique(indexes.byExact.get(key));
  if (exact != null) return exact;
  if (/^\d+$/.test(key)) {
    const byDigits = unique(indexes.byCodeDigits.get(key));
    if (byDigits != null) return byDigits;
  }
  const bySurname = unique(indexes.bySurname.get(key));
  if (bySurname != null) return bySurname;
  return null;
}
const MARKED_GATE_STATUSES = /* @__PURE__ */ new Set([
  "Present",
  "Absent",
  "Late",
  "EG",
  "ES"
]);
async function applyUnmarkedGateFill(date, next, prefects, dutyLeftover) {
  const dayOfWeek = dayOfWeekForDate(date);
  const gateDutyIds = /* @__PURE__ */ new Set();
  if (dayOfWeek >= 1 && dayOfWeek <= 5) {
    const { data: dutyRows, error: dutyErr } = await supabase.from("gate_sheet").select("prefect_id").eq("day_of_week", dayOfWeek);
    if (dutyErr) return { ok: false, error: dutyErr.message };
    for (const row of dutyRows || []) {
      gateDutyIds.add(Number(row.prefect_id));
    }
  }
  let scanRows;
  try {
    scanRows = await fetchAllRows(
      (from, to) => supabase.from("attendance_records").select("pin, time, timestamp").eq("date", date).range(from, to)
    );
  } catch (err) {
    return { ok: false, error: err.message || String(err) };
  }
  let eventWindows;
  try {
    eventWindows = await loadSpecialEventWindows();
  } catch (err) {
    return { ok: false, error: err.message || String(err) };
  }
  const morningPins = /* @__PURE__ */ new Set();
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
const LEAVE_EXCUSE_TYPES = /* @__PURE__ */ new Set(["es", "eg", "both"]);
function emptyLeaveExcuseOverlay() {
  return {
    esIds: /* @__PURE__ */ new Set(),
    egIds: /* @__PURE__ */ new Set(),
    esLabels: /* @__PURE__ */ new Map(),
    egLabels: /* @__PURE__ */ new Map()
  };
}
function leaveExcusePrefectLabel(prefect) {
  return String(prefect.code || prefect.name || prefect.pin || "").trim();
}
function minDateStr(a, b) {
  return a <= b ? a : b;
}
function maxDateStr(a, b) {
  return a >= b ? a : b;
}
async function loadLeaveExcuseOverlay(date, db = supabase) {
  const overlay = emptyLeaveExcuseOverlay();
  const { data, error } = await db.from("leave_excuses").select(
    `
            id,
            excuse_type,
            leave_excuse_prefects (
                prefect_id,
                prefects ( id, name, code, pin )
            )
        `
  ).lte("start_date", date).gte("end_date", date);
  if (error) {
    console.error(
      "leave_excuses query failed (is the migration applied?):",
      error.message
    );
    return overlay;
  }
  for (const row of data || []) {
    const type = String(row.excuse_type || "");
    const members = row.leave_excuse_prefects || [];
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
function formatLeaveExcuseLists(overlay) {
  const esLines = [...overlay.esIds].map((id) => overlay.esLabels.get(id) || String(id)).filter(Boolean).sort((a, b) => a.localeCompare(b, void 0, { sensitivity: "base" }));
  const egLines = [...overlay.egIds].map((id) => overlay.egLabels.get(id) || String(id)).filter(Boolean).sort((a, b) => a.localeCompare(b, void 0, { sensitivity: "base" }));
  return {
    es: esLines.join("\n"),
    eg: egLines.join("\n"),
    esPrefectIds: [...overlay.esIds],
    egPrefectIds: [...overlay.egIds]
  };
}
async function applyLeaveExcuseOverlayToDate(date) {
  const { data: savedRows, error: savedErr } = await supabase.from("gate_attendance").select("id").eq("date", date).eq("saved", true).limit(1);
  if (savedErr) return { ok: false, error: savedErr.message };
  if (!savedRows || savedRows.length === 0) {
    return { ok: false, error: "Gate attendance not saved for this date.", skipped: true };
  }
  const overlay = await loadLeaveExcuseOverlay(date);
  if (overlay.esIds.size === 0 && overlay.egIds.size === 0) {
    return { ok: true, appliedEs: 0, appliedEg: 0 };
  }
  const { data: gateRows, error: gateErr } = await supabase.from("gate_attendance").select("prefect_id, status").eq("date", date);
  if (gateErr) return { ok: false, error: gateErr.message };
  const statusByPrefect = /* @__PURE__ */ new Map();
  for (const row of gateRows || []) {
    statusByPrefect.set(Number(row.prefect_id), String(row.status));
  }
  const now = (/* @__PURE__ */ new Date()).toISOString();
  const upsertRows = [];
  let appliedEs = 0;
  let appliedEg = 0;
  const targetIds = /* @__PURE__ */ new Set([...overlay.esIds, ...overlay.egIds]);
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
      updated_at: now
    });
  }
  if (upsertRows.length === 0) {
    return { ok: true, appliedEs: 0, appliedEg: 0 };
  }
  const { error: upsertErr } = await supabase.from("gate_attendance").upsert(upsertRows, { onConflict: "date,prefect_id" });
  if (upsertErr) return { ok: false, error: upsertErr.message };
  return { ok: true, appliedEs, appliedEg };
}
async function clearUncoveredLeaveStatuses(date, candidateIds) {
  if (candidateIds.length === 0) return { ok: true, cleared: 0 };
  const { data: savedRows, error: savedErr } = await supabase.from("gate_attendance").select("id").eq("date", date).eq("saved", true).limit(1);
  if (savedErr) return { ok: false, error: savedErr.message };
  if (!savedRows || savedRows.length === 0) return { ok: true, cleared: 0 };
  const overlay = await loadLeaveExcuseOverlay(date);
  const ids = [...new Set(candidateIds)].filter(
    (id) => !overlay.esIds.has(id) && !overlay.egIds.has(id)
  );
  if (ids.length === 0) return { ok: true, cleared: 0 };
  const { data: gateRows, error: gateErr } = await supabase.from("gate_attendance").select("prefect_id, status").eq("date", date).in("prefect_id", ids);
  if (gateErr) return { ok: false, error: gateErr.message };
  const now = (/* @__PURE__ */ new Date()).toISOString();
  const upsertRows = (gateRows || []).filter((row) => {
    const status = String(row.status || "");
    return status === "ES" || status === "EG";
  }).map((row) => ({
    date,
    prefect_id: Number(row.prefect_id),
    status: "To be marked",
    saved: true,
    updated_at: now
  }));
  if (upsertRows.length === 0) return { ok: true, cleared: 0 };
  const { error: upsertErr } = await supabase.from("gate_attendance").upsert(upsertRows, { onConflict: "date,prefect_id" });
  if (upsertErr) return { ok: false, error: upsertErr.message };
  return { ok: true, cleared: upsertRows.length };
}
async function syncLeaveExcusesForDateRange(start, end, options) {
  const { data: savedRows, error } = await supabase.from("gate_attendance").select("date").eq("saved", true).gte("date", start).lte("date", end);
  if (error) {
    console.error("syncLeaveExcusesForDateRange:", error.message);
    return;
  }
  const dates = [...new Set((savedRows || []).map((r) => String(r.date)))].sort();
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
function mapLeaveExcuseRow(row) {
  const members = row.leave_excuse_prefects || [];
  const prefects = members.map((m) => {
    const p = m.prefects || {};
    const id = Number(m.prefect_id ?? p.id);
    if (!Number.isInteger(id) || id <= 0) return null;
    return {
      id,
      name: String(p.name || ""),
      class: p.class == null ? null : String(p.class),
      code: p.code == null ? null : String(p.code),
      pin: p.pin == null ? null : String(p.pin)
    };
  }).filter(Boolean).sort(
    (a, b) => a.name.localeCompare(b.name, void 0, { sensitivity: "base" })
  );
  return {
    id: Number(row.id),
    excuseType: String(row.excuse_type),
    startDate: String(row.start_date),
    endDate: String(row.end_date),
    reason: row.reason == null ? null : String(row.reason),
    createdAt: row.created_at,
    updatedAt: row.updated_at,
    prefects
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
app.post("/api/gate-attendance/:date/excuses", async (req, res) => {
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
      error: "Enter at least one code, name, or PIN in ES or EG."
    });
    return;
  }
  const { data: savedRows, error: savedErr } = await supabase.from("gate_attendance").select("id").eq("date", date).eq("saved", true).limit(1);
  if (savedErr) {
    res.status(500).json({ error: savedErr.message });
    return;
  }
  if (!savedRows || savedRows.length === 0) {
    res.status(400).json({
      error: "Save gate attendance before applying excuses."
    });
    return;
  }
  const { data: prefectRows, error: prefectErr } = await supabase.from("prefects").select("id, name, code, pin");
  if (prefectErr) {
    res.status(500).json({ error: prefectErr.message });
    return;
  }
  const prefects = (prefectRows || []).map((p) => ({
    id: Number(p.id),
    name: String(p.name || ""),
    code: p.code == null ? null : String(p.code),
    pin: String(p.pin || "")
  }));
  const { data: gateRows, error: gateErr } = await supabase.from("gate_attendance").select("prefect_id, status").eq("date", date);
  if (gateErr) {
    res.status(500).json({ error: gateErr.message });
    return;
  }
  const statusByPrefect = /* @__PURE__ */ new Map();
  for (const row of gateRows || []) {
    statusByPrefect.set(Number(row.prefect_id), String(row.status));
  }
  const indexes = buildExcuseIndexes(prefects);
  const next = /* @__PURE__ */ new Map();
  for (const p of prefects) {
    next.set(p.id, statusByPrefect.get(p.id) || "To be marked");
  }
  const matchedKeys = /* @__PURE__ */ new Set();
  const appliedEsIds = /* @__PURE__ */ new Set();
  const appliedEgIds = /* @__PURE__ */ new Set();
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
      error: unmatched.length > 0 ? `No prefect matched: ${unmatched.slice(0, 8).join(", ")}${unmatched.length > 8 ? "\u2026" : ""}. Use code, full name, surname, or PIN.` : "No statuses were updated.",
      unmatched,
      appliedEs,
      appliedEg
    });
    return;
  }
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
  const now = (/* @__PURE__ */ new Date()).toISOString();
  const upsertRows = [...next.entries()].filter(([prefectId, status]) => statusByPrefect.get(prefectId) !== status).map(([prefectId, status]) => ({
    date,
    prefect_id: prefectId,
    status,
    saved: true,
    updated_at: now
  }));
  if (upsertRows.length > 0) {
    const { error: upsertErr } = await supabase.from("gate_attendance").upsert(upsertRows, { onConflict: "date,prefect_id" });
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
    count: upsertRows.length
  });
});
app.get("/api/leave-excuses", async (req, res) => {
  const date = String(req.query.date || "").trim();
  const from = String(req.query.from || "").trim();
  const to = String(req.query.to || "").trim();
  if (date && !DATE_YYYY_MM_DD_RE.test(date)) {
    res.status(400).json({ error: "Invalid date format. Use YYYY-MM-DD." });
    return;
  }
  if (from && !DATE_YYYY_MM_DD_RE.test(from) || to && !DATE_YYYY_MM_DD_RE.test(to)) {
    res.status(400).json({ error: "Invalid from/to format. Use YYYY-MM-DD." });
    return;
  }
  let query = cachedDb.from("leave_excuses").select(LEAVE_EXCUSE_SELECT).order("start_date", { ascending: false }).order("id", { ascending: false });
  if (date) {
    query = query.lte("start_date", date).gte("end_date", date);
  } else if (from && to) {
    query = query.lte("start_date", to).gte("end_date", from);
  }
  const { data, error } = await query;
  if (error) {
    res.status(500).json({
      error: error.message.includes("leave_excuses") || error.code === "42P01" ? "leave_excuses table missing \u2014 run migrations/leave-excuses.sql" : error.message
    });
    return;
  }
  const excuses = (data || []).map(mapLeaveExcuseRow);
  res.json({ count: excuses.length, excuses });
});
app.post("/api/leave-excuses", async (req, res) => {
  const excuseType = String(req.body?.excuseType || "").trim().toLowerCase();
  const startDate = String(req.body?.startDate || "").trim();
  const endDate = String(req.body?.endDate || "").trim();
  const reasonRaw = req.body?.reason;
  const reason = reasonRaw == null || String(reasonRaw).trim() === "" ? null : String(reasonRaw).trim();
  const prefectIdsRaw = Array.isArray(req.body?.prefectIds) ? req.body.prefectIds : [];
  const prefectIds = [
    ...new Set(
      prefectIdsRaw.map((id) => Number(id)).filter((id) => Number.isInteger(id) && id > 0)
    )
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
  const { data: prefectRows, error: prefectErr } = await supabase.from("prefects").select("id").in("id", prefectIds);
  if (prefectErr) {
    res.status(500).json({ error: prefectErr.message });
    return;
  }
  if (!prefectRows || prefectRows.length !== prefectIds.length) {
    res.status(400).json({ error: "One or more prefect ids do not exist." });
    return;
  }
  const now = (/* @__PURE__ */ new Date()).toISOString();
  const { data: created, error: createErr } = await supabase.from("leave_excuses").insert({
    excuse_type: excuseType,
    start_date: startDate,
    end_date: endDate,
    reason,
    updated_at: now
  }).select("id").single();
  if (createErr || !created) {
    res.status(500).json({
      error: createErr?.message?.includes("leave_excuses") || createErr?.code === "42P01" ? "leave_excuses table missing \u2014 run migrations/leave-excuses.sql" : createErr?.message || "Failed to create leave excuse"
    });
    return;
  }
  const leaveExcuseId = Number(created.id);
  const memberRows = prefectIds.map((prefectId) => ({
    leave_excuse_id: leaveExcuseId,
    prefect_id: prefectId
  }));
  const { error: memberErr } = await supabase.from("leave_excuse_prefects").insert(memberRows);
  if (memberErr) {
    await supabase.from("leave_excuses").delete().eq("id", leaveExcuseId);
    res.status(500).json({ error: memberErr.message });
    return;
  }
  await syncLeaveExcusesForDateRange(startDate, endDate);
  const { data: full, error: fullErr } = await supabase.from("leave_excuses").select(LEAVE_EXCUSE_SELECT).eq("id", leaveExcuseId).single();
  if (fullErr || !full) {
    res.status(201).json({
      success: true,
      id: leaveExcuseId,
      excuse: null
    });
    return;
  }
  res.status(201).json({ success: true, excuse: mapLeaveExcuseRow(full) });
});
app.put("/api/leave-excuses/:id", async (req, res) => {
  const id = Number(req.params.id);
  if (!Number.isInteger(id) || id <= 0) {
    res.status(400).json({ error: "Invalid id." });
    return;
  }
  const { data: existing, error: existingErr } = await supabase.from("leave_excuses").select(
    `
            id, excuse_type, reason, start_date, end_date,
            leave_excuse_prefects ( prefect_id )
        `
  ).eq("id", id).maybeSingle();
  if (existingErr) {
    res.status(500).json({ error: existingErr.message });
    return;
  }
  if (!existing) {
    res.status(404).json({ error: "Leave excuse not found." });
    return;
  }
  const oldStart = String(existing.start_date);
  const oldEnd = String(existing.end_date);
  const oldPrefectIds = (existing.leave_excuse_prefects || []).map(
    (m) => Number(m.prefect_id)
  );
  const excuseType = String(req.body?.excuseType || "").trim().toLowerCase();
  const startDate = String(req.body?.startDate || "").trim();
  const endDate = String(req.body?.endDate || "").trim();
  const reasonRaw = req.body?.reason;
  const reason = reasonRaw == null || String(reasonRaw).trim() === "" ? null : String(reasonRaw).trim();
  const prefectIdsRaw = Array.isArray(req.body?.prefectIds) ? req.body.prefectIds : [];
  const prefectIds = [
    ...new Set(
      prefectIdsRaw.map((pid) => Number(pid)).filter((pid) => Number.isInteger(pid) && pid > 0)
    )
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
  const { data: prefectRows, error: prefectErr } = await supabase.from("prefects").select("id").in("id", prefectIds);
  if (prefectErr) {
    res.status(500).json({ error: prefectErr.message });
    return;
  }
  if (!prefectRows || prefectRows.length !== prefectIds.length) {
    res.status(400).json({ error: "One or more prefect ids do not exist." });
    return;
  }
  const now = (/* @__PURE__ */ new Date()).toISOString();
  const { error: updateErr } = await supabase.from("leave_excuses").update({
    excuse_type: excuseType,
    start_date: startDate,
    end_date: endDate,
    reason,
    updated_at: now
  }).eq("id", id);
  if (updateErr) {
    res.status(500).json({ error: updateErr.message });
    return;
  }
  const { error: delMembersErr } = await supabase.from("leave_excuse_prefects").delete().eq("leave_excuse_id", id);
  if (delMembersErr) {
    res.status(500).json({ error: delMembersErr.message });
    return;
  }
  const { error: insMembersErr } = await supabase.from("leave_excuse_prefects").insert(
    prefectIds.map((prefectId) => ({
      leave_excuse_id: id,
      prefect_id: prefectId
    }))
  );
  if (insMembersErr) {
    res.status(500).json({ error: insMembersErr.message });
    return;
  }
  const rangeStart = minDateStr(oldStart, startDate);
  const rangeEnd = maxDateStr(oldEnd, endDate);
  const clearPrefectIds = [
    ...new Set([...oldPrefectIds, ...prefectIds].filter((pid) => Number.isInteger(pid)))
  ];
  await syncLeaveExcusesForDateRange(rangeStart, rangeEnd, { clearPrefectIds });
  const { data: full, error: fullErr } = await supabase.from("leave_excuses").select(LEAVE_EXCUSE_SELECT).eq("id", id).single();
  if (fullErr || !full) {
    res.json({ success: true, id });
    return;
  }
  res.json({
    success: true,
    excuse: mapLeaveExcuseRow(full),
    previous: {
      excuseType: String(existing.excuse_type || ""),
      startDate: oldStart,
      endDate: oldEnd,
      reason: existing.reason ?? null,
      prefectIds: oldPrefectIds
    }
  });
});
app.delete("/api/leave-excuses/:id", async (req, res) => {
  const id = Number(req.params.id);
  if (!Number.isInteger(id) || id <= 0) {
    res.status(400).json({ error: "Invalid id." });
    return;
  }
  const { data: existing, error: existingErr } = await supabase.from("leave_excuses").select(
    `
            id, excuse_type, start_date, end_date,
            leave_excuse_prefects ( prefect_id )
        `
  ).eq("id", id).maybeSingle();
  if (existingErr) {
    res.status(500).json({ error: existingErr.message });
    return;
  }
  if (!existing) {
    res.status(404).json({ error: "Leave excuse not found." });
    return;
  }
  const startDate = String(existing.start_date);
  const endDate = String(existing.end_date);
  const prefectIds = (existing.leave_excuse_prefects || []).map(
    (m) => Number(m.prefect_id)
  );
  const { error: deleteErr } = await supabase.from("leave_excuses").delete().eq("id", id);
  if (deleteErr) {
    res.status(500).json({ error: deleteErr.message });
    return;
  }
  await syncLeaveExcusesForDateRange(startDate, endDate, {
    clearPrefectIds: prefectIds
  });
  res.json({
    success: true,
    previous: {
      excuseType: String(existing.excuse_type || ""),
      startDate,
      endDate,
      prefectCount: prefectIds.length
    }
  });
});
function parseGeneralAttendanceBody(body) {
  const name = String(body?.name || "").trim();
  const date = String(body?.date || "").trim();
  if (!name) {
    return { ok: false, error: "name is required" };
  }
  if (!date || !/^\d{4}-\d{2}-\d{2}$/.test(date)) {
    return { ok: false, error: "Invalid date format. Use YYYY-MM-DD." };
  }
  if (body?.entries !== void 0 && !Array.isArray(body.entries)) {
    return { ok: false, error: "entries must be an array" };
  }
  const raw = Array.isArray(body?.entries) ? body.entries : [];
  const parsed = [];
  const seen = /* @__PURE__ */ new Set();
  for (const entry of raw) {
    const prefectId = Number(entry?.prefectId);
    const status = String(entry?.status || "");
    if (!Number.isInteger(prefectId) || prefectId <= 0 || !GATE_STATUS_SET.has(status)) {
      return {
        ok: false,
        error: "Invalid entry: prefectId must be a positive integer and status one of Present, Absent, Late, EG, ES, Traitor, To be marked"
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
async function assertPrefectIdsExist(ids) {
  if (ids.length === 0) return null;
  const unique = [...new Set(ids)];
  const { data, error } = await supabase.from("prefects").select("id").in("id", unique);
  if (error) return error.message;
  if (!data || data.length !== unique.length) {
    return "One or more prefect ids do not exist";
  }
  return null;
}
async function upsertGeneralAttendanceEntries(recordId, entries) {
  if (entries.length === 0) return null;
  const now = (/* @__PURE__ */ new Date()).toISOString();
  const rows = entries.map((e) => ({
    record_id: recordId,
    prefect_id: e.prefectId,
    status: e.status,
    updated_at: now
  }));
  const { error } = await supabase.from("general_attendance_entries").upsert(rows, { onConflict: "record_id,prefect_id" });
  return error ? error.message : null;
}
app.get("/api/general-attendance", async (_req, res) => {
  let loaded;
  try {
    loaded = await Promise.all([
      cachedDb.from("general_attendance").select("id, name, date, created_at").order("date", { ascending: false }).order("id", { ascending: false }),
      fetchAllRows(
        (from, to) => cachedDb.from("general_attendance_entries").select("record_id").order("id", { ascending: true }).range(from, to)
      )
    ]);
  } catch (err) {
    res.status(500).json({ error: err.message || String(err) });
    return;
  }
  const [{ data: records, error: recordsErr }, entryRows] = loaded;
  if (recordsErr) {
    res.status(500).json({ error: recordsErr.message });
    return;
  }
  const counts = /* @__PURE__ */ new Map();
  for (const row of entryRows) {
    const id = Number(row.record_id);
    counts.set(id, (counts.get(id) || 0) + 1);
  }
  res.json({
    records: (records || []).map((r) => ({
      id: r.id,
      name: r.name,
      date: r.date,
      prefectCount: counts.get(r.id) || 0,
      createdAt: r.created_at
    }))
  });
});
app.get("/api/general-attendance/:id", async (req, res) => {
  const id = Number(req.params.id);
  if (!Number.isInteger(id) || id <= 0) {
    res.status(400).json({ error: "Invalid ID" });
    return;
  }
  const [
    { data: record, error: recordErr },
    { data: prefects, error: prefectErr },
    { data: entryRows, error: entriesErr }
  ] = await Promise.all([
    cachedDb.from("general_attendance").select("*").eq("id", id).maybeSingle(),
    cachedDb.from("prefects").select("id, pin, name, class, code").order("name", { ascending: true }),
    cachedDb.from("general_attendance_entries").select("prefect_id, status").eq("record_id", id)
  ]);
  if (recordErr) {
    res.status(500).json({ error: recordErr.message });
    return;
  }
  if (!record) {
    res.status(404).json({ error: "General attendance record not found" });
    return;
  }
  if (prefectErr) {
    res.status(500).json({ error: prefectErr.message });
    return;
  }
  if (entriesErr) {
    res.status(500).json({ error: entriesErr.message });
    return;
  }
  const statusByPrefect = /* @__PURE__ */ new Map();
  for (const row of entryRows || []) {
    statusByPrefect.set(row.prefect_id, row.status);
  }
  res.json({
    id: record.id,
    name: record.name,
    date: record.date,
    createdAt: record.created_at,
    updatedAt: record.updated_at,
    entries: (prefects || []).map((p) => ({
      prefectId: p.id,
      pin: p.pin,
      name: p.name,
      class: p.class || null,
      code: p.code || null,
      status: statusByPrefect.get(p.id) || "To be marked"
    }))
  });
});
app.post("/api/general-attendance", async (req, res) => {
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
  const now = (/* @__PURE__ */ new Date()).toISOString();
  const { data: record, error: insertErr } = await supabase.from("general_attendance").insert({ name: parsed.name, date: parsed.date, updated_at: now }).select().single();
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
    count: parsed.entries.length
  });
});
app.put("/api/general-attendance/:id", async (req, res) => {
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
  const { data: existing, error: fetchErr } = await supabase.from("general_attendance").select("id, name, date").eq("id", id).maybeSingle();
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
  const { data: existingEntries, error: entriesErr } = await supabase.from("general_attendance_entries").select("prefect_id, status").eq("record_id", id);
  if (entriesErr) {
    res.status(500).json({ error: entriesErr.message });
    return;
  }
  const current = /* @__PURE__ */ new Map();
  for (const row of existingEntries || []) {
    current.set(Number(row.prefect_id), String(row.status));
  }
  const changedEntries = entriesWithStatusChange(parsed.entries, current);
  const headerChanged = String(existing.name || "") !== parsed.name || String(existing.date || "") !== parsed.date;
  const now = (/* @__PURE__ */ new Date()).toISOString();
  if (headerChanged || changedEntries.length > 0) {
    const { error: updateErr } = await supabase.from("general_attendance").update({ name: parsed.name, date: parsed.date, updated_at: now }).eq("id", id);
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
    count: changedEntries.length
  });
});
const EVENT_TS = /^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}$/;
function normalizeEventTimestamp(raw) {
  const s = String(raw || "").trim().replace("T", " ");
  if (/^\d{4}-\d{2}-\d{2} \d{2}:\d{2}$/.test(s)) return `${s}:00`;
  if (EVENT_TS.test(s)) return s;
  return null;
}
function parseSpecialEventBody(body) {
  const name = String(body?.name || "").trim();
  if (!name) return { ok: false, error: "name is required" };
  if (name.length > 200) return { ok: false, error: "name must be 200 characters or fewer" };
  const startAt = normalizeEventTimestamp(body?.startAt ?? body?.start_at);
  const endAt = normalizeEventTimestamp(body?.endAt ?? body?.end_at);
  if (!startAt || !endAt) {
    return {
      ok: false,
      error: "startAt and endAt must be YYYY-MM-DD HH:MM or YYYY-MM-DD HH:MM:SS"
    };
  }
  if (endAt <= startAt) {
    return { ok: false, error: "endAt must be after startAt" };
  }
  return { ok: true, name, startAt, endAt };
}
function eventStatus(startAt, endAt, now) {
  if (now < startAt) return "upcoming";
  if (now > endAt) return "ended";
  return "open";
}
function mapSpecialEventRow(row, now) {
  return {
    id: row.id,
    name: row.name,
    startAt: row.start_at,
    endAt: row.end_at,
    status: eventStatus(row.start_at, row.end_at, now),
    createdAt: row.created_at,
    updatedAt: row.updated_at
  };
}
async function punchesInWindow(startAt, endAt, db = supabase) {
  return fetchAllRows(
    (from, to) => db.from("attendance_records").select("pin, name, timestamp, time").gte("timestamp", startAt).lte("timestamp", endAt).order("timestamp", { ascending: true }).range(from, to)
  );
}
function earliestPunchByPin(rows) {
  const first = /* @__PURE__ */ new Map();
  for (const row of rows) {
    const pin = String(row.pin);
    if (!first.has(pin)) first.set(pin, row);
  }
  return first;
}
const EVENT_ATTENDANCE_MIGRATION = "Event attendance is not set up yet. Run migrations/special-event-attendance.sql in the Supabase SQL editor.";
function isEventAttendanceMissing(message) {
  return /special_event_entries|attendance_saved_at|excuses_applied_at/i.test(message) && isMissingRelation(message);
}
function clockFromTimestamp(timestamp) {
  const part = String(timestamp || "").trim().split(" ")[1];
  return part || null;
}
function prefectEventRow(p) {
  return {
    prefectId: p.id,
    pin: p.pin,
    name: p.name,
    class: p.class || null,
    code: p.code || null,
    batchId: p.batch_id ?? null
  };
}
async function upsertSpecialEventEntries(rows) {
  const size = 200;
  for (let i = 0; i < rows.length; i += size) {
    const { error } = await supabase.from("special_event_entries").upsert(rows.slice(i, i + size), { onConflict: "event_id,prefect_id" });
    if (error) return error.message;
  }
  return null;
}
async function snapshotSpecialEventAttendance(event) {
  const fail = (message) => ({
    ok: false,
    missing: isEventAttendanceMissing(message),
    error: isEventAttendanceMissing(message) ? EVENT_ATTENDANCE_MIGRATION : message
  });
  const { data: prefects, error: prefectErr } = await supabase.from("prefects").select("id, pin");
  if (prefectErr) return fail(prefectErr.message);
  let punches = [];
  try {
    punches = await punchesInWindow(event.start_at, event.end_at);
  } catch (err) {
    return fail(err?.message || String(err));
  }
  const firstPunch = earliestPunchByPin(punches);
  const nowIso = (/* @__PURE__ */ new Date()).toISOString();
  const rows = (prefects || []).flatMap((p) => {
    const punch = firstPunch.get(String(p.pin));
    if (!punch) return [];
    const signedIn = String(punch.timestamp || "").trim();
    return [
      {
        event_id: event.id,
        prefect_id: p.id,
        status: "Present",
        signed_in_at: signedIn || null,
        updated_at: nowIso
      }
    ];
  });
  if (rows.length > 0) {
    const upsertErr = await upsertSpecialEventEntries(rows);
    if (upsertErr) return fail(upsertErr);
  }
  const { error: markErr } = await supabase.from("special_events").update({ attendance_saved_at: nowIso, updated_at: nowIso }).eq("id", event.id).is("attendance_saved_at", null);
  if (markErr) return fail(markErr.message);
  return { ok: true };
}
function matchSpecialEventExcuses(text, prefects) {
  const byExact = /* @__PURE__ */ new Map();
  const bySurname = /* @__PURE__ */ new Map();
  const byCodeDigits = /* @__PURE__ */ new Map();
  const push = (map, key, id) => {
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
  const resolve = (token) => {
    const direct = resolveExcuseToken(token, indexes);
    if (direct != null) return direct;
    const withoutClass = token.replace(/\s+[-–—]\s+\S+.*$/, "").trim();
    if (withoutClass && withoutClass !== token) {
      return resolveExcuseToken(withoutClass, indexes);
    }
    return null;
  };
  const stripped = String(text || "").split(/\r?\n/).map((line) => line.replace(/^\s*(?:\d+\s*[\.\)\-:]\s+|[-•*]\s+)/, "")).join("\n");
  const tokens = parseExcuseTokens(stripped);
  const matchedIds = /* @__PURE__ */ new Set();
  const unmatchedTokens = [];
  for (const token of tokens) {
    const cleaned = token.replace(/^\s*(?:\d+\s*[\.\)\-:]\s+|[-•*]\s+)/, "").trim();
    const id = resolve(cleaned || token);
    if (id != null) matchedIds.add(id);
    else unmatchedTokens.push(cleaned || token);
  }
  return { matchedIds, unmatchedTokens };
}
app.get("/api/special-events", async (_req, res) => {
  let events = null;
  let error = null;
  const listed = await cachedDb.from("special_events").select(
    "id, name, start_at, end_at, created_at, updated_at, attendance_saved_at, excuses_applied_at"
  ).order("start_at", { ascending: false }).order("id", { ascending: false });
  events = listed.data;
  error = listed.error;
  if (error && /attendance_saved_at|excuses_applied_at/.test(error.message)) {
    const fallback = await cachedDb.from("special_events").select("id, name, start_at, end_at, created_at, updated_at").order("start_at", { ascending: false }).order("id", { ascending: false });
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
  const savedIds = list.filter((row) => row.attendance_saved_at).map((row) => row.id);
  const savedPresent = /* @__PURE__ */ new Map();
  if (savedIds.length > 0) {
    let entryRows = [];
    try {
      entryRows = await fetchAllRows(
        (from, to) => cachedDb.from("special_event_entries").select("event_id").in("event_id", savedIds).eq("status", "Present").order("id", { ascending: true }).range(from, to)
      );
    } catch (err) {
      if (!isEventAttendanceMissing(err.message)) {
        res.status(500).json({ error: err.message });
        return;
      }
    }
    for (const row of entryRows) {
      const eventId = Number(row.event_id);
      savedPresent.set(eventId, (savedPresent.get(eventId) || 0) + 1);
    }
  }
  const unsaved = list.filter((row) => !row.attendance_saved_at);
  let punches = [];
  let prefectPins = /* @__PURE__ */ new Set();
  if (unsaved.length > 0) {
    const minStart = unsaved.reduce(
      (min, row) => row.start_at < min ? row.start_at : min,
      unsaved[0].start_at
    );
    const maxEnd = unsaved.reduce(
      (max, row) => row.end_at > max ? row.end_at : max,
      unsaved[0].end_at
    );
    try {
      punches = await punchesInWindow(minStart, maxEnd, cachedDb);
    } catch (err) {
      res.status(500).json({ error: err.message || String(err) });
      return;
    }
    const { data: prefectRows, error: prefectErr } = await cachedDb.from("prefects").select("pin");
    if (prefectErr) {
      res.status(500).json({ error: prefectErr.message });
      return;
    }
    prefectPins = new Set((prefectRows || []).map((p) => String(p.pin)));
  }
  const now = getSriLankanTimeString();
  res.json({
    events: list.map((row) => {
      let presentCount = savedPresent.get(row.id) || 0;
      if (!row.attendance_saved_at) {
        const pins = /* @__PURE__ */ new Set();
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
        excusesApplied: Boolean(row.excuses_applied_at)
      };
    })
  });
});
async function suggestedEventExcuses(startAt, endAt) {
  const startDate = String(startAt || "").slice(0, 10);
  const endDate = String(endAt || "").slice(0, 10);
  if (!/^\d{4}-\d{2}-\d{2}$/.test(startDate) || !/^\d{4}-\d{2}-\d{2}$/.test(endDate)) {
    return "";
  }
  const { data, error } = await cachedDb.from("leave_excuses").select(
    `
            id,
            leave_excuse_prefects (
                prefect_id,
                prefects ( id, name, code, pin )
            )
        `
  ).lte("start_date", endDate).gte("end_date", startDate);
  if (error) {
    if (!isMissingRelation(error.message)) {
      console.error("leave_excuses for special event:", error.message);
    }
    return "";
  }
  const labels = /* @__PURE__ */ new Map();
  for (const row of data || []) {
    for (const member of row.leave_excuse_prefects || []) {
      const prefect = member.prefects || {};
      const id = Number(member.prefect_id ?? prefect.id);
      if (!Number.isInteger(id) || id <= 0) continue;
      const label = leaveExcusePrefectLabel(prefect);
      if (label) labels.set(id, label);
    }
  }
  return [...labels.values()].sort((a, b) => a.localeCompare(b, void 0, { sensitivity: "base" })).join("\n");
}
app.get("/api/special-events/:id", async (req, res) => {
  const id = Number(req.params.id);
  if (!Number.isInteger(id) || id <= 0) {
    res.status(400).json({ error: "Invalid ID" });
    return;
  }
  const { data: event, error } = await cachedDb.from("special_events").select("*").eq("id", id).maybeSingle();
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
  let savedAt = event.attendance_saved_at || null;
  const excusesAt = event.excuses_applied_at || null;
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
      savedAt = (/* @__PURE__ */ new Date()).toISOString();
      attendanceJustSaved = true;
    }
  }
  const [{ data: prefects, error: prefectErr }, suggestedExcused] = await Promise.all([
    cachedDb.from("prefects").select("id, pin, name, class, code, batch_id").order("name", { ascending: true }),
    excusesAt ? "" : suggestedEventExcuses(event.start_at, event.end_at)
  ]);
  if (prefectErr) {
    res.status(500).json({ error: prefectErr.message });
    return;
  }
  const base = {
    ...mapSpecialEventRow(event, nowSl),
    attendanceSaved: Boolean(savedAt),
    excusesApplied: Boolean(excusesAt),
    attendanceUnavailable,
    attendanceJustSaved,
    suggestedExcused
  };
  if (!savedAt) {
    let punches = [];
    try {
      punches = await punchesInWindow(event.start_at, event.end_at, cachedDb);
    } catch (err) {
      res.status(500).json({ error: err.message || String(err) });
      return;
    }
    const firstPunch = earliestPunchByPin(punches);
    const present = [];
    const absent = [];
    for (const p of prefects || []) {
      const punch = firstPunch.get(String(p.pin));
      const row = prefectEventRow(p);
      if (punch) {
        present.push({
          ...row,
          timestamp: punch.timestamp,
          time: punch.time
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
      entries: []
    });
    return;
  }
  const { data: entryRows, error: entriesErr } = await cachedDb.from("special_event_entries").select("prefect_id, status, signed_in_at").eq("event_id", id);
  if (entriesErr) {
    res.status(500).json({
      error: isEventAttendanceMissing(entriesErr.message) ? EVENT_ATTENDANCE_MIGRATION : entriesErr.message
    });
    return;
  }
  const byId = /* @__PURE__ */ new Map();
  for (const row of entryRows || []) byId.set(Number(row.prefect_id), row);
  if (!excusesAt) {
    const present = [];
    const absent = [];
    for (const p of prefects || []) {
      const saved = byId.get(Number(p.id));
      const row = prefectEventRow(p);
      if (saved?.status === "Present") {
        present.push({
          ...row,
          timestamp: saved.signed_in_at,
          time: clockFromTimestamp(saved.signed_in_at)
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
      entries: []
    });
    return;
  }
  const entries = (prefects || []).flatMap((p) => {
    const saved = byId.get(Number(p.id));
    if (!saved) return [];
    return [
      {
        ...prefectEventRow(p),
        status: saved.status,
        timestamp: saved.signed_in_at || null,
        time: clockFromTimestamp(saved.signed_in_at)
      }
    ];
  });
  res.json({
    ...base,
    presentCount: entries.filter((row) => row.status === "Present").length,
    present: [],
    absent: [],
    entries
  });
});
app.post("/api/special-events/:id/excuses", async (req, res) => {
  const id = Number(req.params.id);
  if (!Number.isInteger(id) || id <= 0) {
    res.status(400).json({ error: "Invalid ID" });
    return;
  }
  const { data: event, error } = await supabase.from("special_events").select("id, name, attendance_saved_at, excuses_applied_at").eq("id", id).maybeSingle();
  if (error) {
    res.status(500).json({
      error: isEventAttendanceMissing(error.message) ? EVENT_ATTENDANCE_MIGRATION : error.message
    });
    return;
  }
  if (!event) {
    res.status(404).json({ error: "Event not found" });
    return;
  }
  if (!event.attendance_saved_at) {
    res.status(400).json({
      error: "Attendance is saved when the sign-in window closes."
    });
    return;
  }
  if (event.excuses_applied_at) {
    res.status(409).json({
      error: "Excuses have already been saved for this event."
    });
    return;
  }
  const { data: prefects, error: prefectErr } = await supabase.from("prefects").select("id, pin, name, class, code");
  if (prefectErr) {
    res.status(500).json({ error: prefectErr.message });
    return;
  }
  const roster = (prefects || []).map((p) => ({
    id: p.id,
    name: p.name,
    class: p.class || null,
    code: p.code || null,
    pin: String(p.pin)
  }));
  const { matchedIds, unmatchedTokens } = matchSpecialEventExcuses(
    String(req.body?.excused ?? ""),
    roster
  );
  if (String(req.body?.excused ?? "").trim() && matchedIds.size === 0) {
    res.status(400).json({
      error: `No prefect matched: ${unmatchedTokens.slice(0, 8).join(", ")}. Use a code, full name, surname, or PIN.`,
      unmatched: unmatchedTokens
    });
    return;
  }
  const { data: savedRows, error: savedErr } = await supabase.from("special_event_entries").select("prefect_id, status, signed_in_at").eq("event_id", id);
  if (savedErr) {
    res.status(500).json({
      error: isEventAttendanceMissing(savedErr.message) ? EVENT_ATTENDANCE_MIGRATION : savedErr.message
    });
    return;
  }
  const signedAt = /* @__PURE__ */ new Map();
  const presentIds = /* @__PURE__ */ new Set();
  const currentStatus = /* @__PURE__ */ new Map();
  for (const row of savedRows || []) {
    const prefectId = Number(row.prefect_id);
    currentStatus.set(prefectId, String(row.status));
    if (row.status === "Present") presentIds.add(prefectId);
    if (row.signed_in_at) signedAt.set(prefectId, String(row.signed_in_at));
  }
  const nowIso = (/* @__PURE__ */ new Date()).toISOString();
  const decided = roster.map((p) => {
    let status = "Traitor";
    if (presentIds.has(p.id)) status = "Present";
    else if (matchedIds.has(p.id)) status = "EG";
    return {
      event_id: id,
      prefect_id: p.id,
      status,
      signed_in_at: signedAt.get(p.id) || null,
      updated_at: nowIso
    };
  });
  const rows = decided.filter((row) => currentStatus.get(row.prefect_id) !== row.status);
  if (rows.length > 0) {
    const upsertErr = await upsertSpecialEventEntries(rows);
    if (upsertErr) {
      res.status(500).json({
        error: isEventAttendanceMissing(upsertErr) ? EVENT_ATTENDANCE_MIGRATION : upsertErr
      });
      return;
    }
  }
  const { error: markErr } = await supabase.from("special_events").update({ excuses_applied_at: nowIso, updated_at: nowIso }).eq("id", id).is("excuses_applied_at", null);
  if (markErr) {
    res.status(500).json({
      error: isEventAttendanceMissing(markErr.message) ? EVENT_ATTENDANCE_MIGRATION : markErr.message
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
    traitors
  });
});
app.post("/api/special-events", async (req, res) => {
  const parsed = parseSpecialEventBody(req.body);
  if (!parsed.ok) {
    res.status(400).json({ error: parsed.error });
    return;
  }
  const now = (/* @__PURE__ */ new Date()).toISOString();
  const { data: event, error } = await supabase.from("special_events").insert({
    name: parsed.name,
    start_at: parsed.startAt,
    end_at: parsed.endAt,
    updated_at: now
  }).select().single();
  if (error || !event) {
    res.status(500).json({
      error: isMissingRelation(error?.message || "") ? "Special events table is missing. Run migrations/special-events.sql in the Supabase SQL editor." : error?.message || "Failed to create event"
    });
    return;
  }
  console.log(`Special event created: ${event.id} (${parsed.startAt} \u2013 ${parsed.endAt})`);
  res.status(201).json({
    success: true,
    ...mapSpecialEventRow(event, getSriLankanTimeString()),
    presentCount: 0
  });
});
app.put("/api/special-events/:id", async (req, res) => {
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
  let existing = null;
  let fetchErr = null;
  const primary = await supabase.from("special_events").select("id, name, start_at, end_at, attendance_saved_at").eq("id", id).maybeSingle();
  existing = primary.data;
  fetchErr = primary.error;
  if (fetchErr && /attendance_saved_at/.test(fetchErr.message)) {
    const fallback = await supabase.from("special_events").select("id, name, start_at, end_at").eq("id", id).maybeSingle();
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
  if (existing.attendance_saved_at && (parsed.startAt !== existing.start_at || parsed.endAt !== existing.end_at)) {
    res.status(400).json({
      error: "The sign-in window is locked because attendance has been saved."
    });
    return;
  }
  const now = (/* @__PURE__ */ new Date()).toISOString();
  const { data: event, error } = await supabase.from("special_events").update({
    name: parsed.name,
    start_at: parsed.startAt,
    end_at: parsed.endAt,
    updated_at: now
  }).eq("id", id).select().single();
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
      endAt: existing.end_at
    }
  });
});
app.delete("/api/special-events/:id", async (req, res) => {
  const id = Number(req.params.id);
  if (!Number.isInteger(id) || id <= 0) {
    res.status(400).json({ error: "Invalid ID" });
    return;
  }
  const { data: existing, error: fetchErr } = await supabase.from("special_events").select("id, name, start_at, end_at").eq("id", id).maybeSingle();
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
    endAt: existing.end_at
  });
});
app.get("/api/gate-sheet", async (_req, res) => {
  const [
    { data: prefectRows, error: prefectErr },
    { data: sheetRows, error: sheetErr }
  ] = await Promise.all([
    cachedDb.from("prefects").select("*").order("name", { ascending: true }),
    cachedDb.from("gate_sheet").select("prefect_id, day_of_week, assignment")
  ]);
  if (prefectErr) {
    res.status(500).json({ error: prefectErr.message });
    return;
  }
  if (sheetErr) {
    res.status(500).json({ error: sheetErr.message });
    return;
  }
  const byPrefect = /* @__PURE__ */ new Map();
  for (const row of sheetRows || []) {
    let days = byPrefect.get(row.prefect_id);
    if (!days) {
      days = {};
      byPrefect.set(row.prefect_id, days);
    }
    days[row.day_of_week] = row.assignment;
  }
  const rows = (prefectRows || []).map((p) => {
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
        5: days[5] || null
      }
    };
  });
  res.json({ rows });
});
app.put("/api/gate-sheet", async (req, res) => {
  const rows = Array.isArray(req.body?.rows) ? req.body.rows : [];
  if (rows.length === 0) {
    res.status(400).json({ error: "rows is required" });
    return;
  }
  const ASSIGNMENTS = /* @__PURE__ */ new Set(["MG", "PG", "PBG"]);
  const DAYS = [1, 2, 3, 4, 5];
  const toInsert = [];
  const prefectIds = /* @__PURE__ */ new Set();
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
      if (value === null || value === void 0 || value === "") continue;
      const assignment = String(value).trim();
      if (!ASSIGNMENTS.has(assignment)) {
        res.status(400).json({
          error: `Invalid assignment "${assignment}" for prefect ${prefectId}, day ${day}. Must be MG, PG or PBG.`
        });
        return;
      }
      toInsert.push({
        prefect_id: prefectId,
        day_of_week: day,
        assignment,
        updated_at: (/* @__PURE__ */ new Date()).toISOString()
      });
    }
  }
  const ids = [...prefectIds];
  const { data: prefectRows, error: prefectErr } = await supabase.from("prefects").select("id").in("id", ids);
  if (prefectErr) {
    res.status(500).json({ error: prefectErr.message });
    return;
  }
  if (!prefectRows || prefectRows.length !== ids.length) {
    res.status(400).json({ error: "One or more prefect ids do not exist" });
    return;
  }
  const { error: delErr } = await supabase.from("gate_sheet").delete().in("prefect_id", ids);
  if (delErr) {
    res.status(500).json({ error: delErr.message });
    return;
  }
  if (toInsert.length > 0) {
    const { error: insErr } = await supabase.from("gate_sheet").insert(toInsert);
    if (insErr) {
      res.status(500).json({ error: insErr.message });
      return;
    }
  }
  console.log(`Gate sheet saved: ${toInsert.length} assignments for ${ids.length} prefects`);
  res.json({ success: true, count: toInsert.length });
});
app.get("/api/users", async (_req, res) => {
  const allUsers = Array.from((await (0, import_deviceStore.listDeviceUsers)()).values());
  res.json({
    count: allUsers.length,
    users: allUsers.map((u) => ({
      pin: u.PIN,
      name: u.Name || null,
      privilege: u.Pri ?? u.Privilege ?? "0",
      // Card numbers are not kept (see deviceStore.ts)
      card: null
    }))
  });
});
app.get("/api/batches", async (_req, res) => {
  const [
    { data: batches, error },
    { data: prefects, error: prefErr }
  ] = await Promise.all([
    cachedDb.from("batches").select("*").order("name", { ascending: true }),
    cachedDb.from("prefects").select("id, name, class, code, pin, registered, batch_id, created_at").not("batch_id", "is", null).order("name", { ascending: true })
  ]);
  if (error) {
    res.status(500).json({ error: error.message });
    return;
  }
  if (prefErr) {
    res.status(500).json({ error: prefErr.message });
    return;
  }
  const membersByBatch = /* @__PURE__ */ new Map();
  for (const p of prefects || []) {
    const list = membersByBatch.get(p.batch_id) || [];
    list.push(p);
    membersByBatch.set(p.batch_id, list);
  }
  const result = (batches || []).map(
    (b) => serializeBatch(b, membersByBatch.get(b.id) || [])
  );
  res.json({ count: result.length, batches: result });
});
app.get("/api/batches/:id", async (req, res) => {
  const id = Number(req.params.id);
  if (!Number.isInteger(id) || id <= 0) {
    res.status(400).json({ error: "Invalid batch id" });
    return;
  }
  const batch = await fetchBatchWithMembers(id, cachedDb);
  if (!batch) {
    res.status(404).json({ error: "Batch not found" });
    return;
  }
  res.json({ batch });
});
app.post("/api/batches", async (req, res) => {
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
      error: "morningSigninTime must be in HH:MM (24-hour) format"
    });
    return;
  }
  if (prefectIds === null) {
    res.status(400).json({ error: "prefectIds must be an array of ids" });
    return;
  }
  const { data: created, error } = await supabase.from("batches").insert({
    name,
    morning_signin_time: morningSigninTime,
    extended
  }).select().single();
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
app.put("/api/batches/:id", async (req, res) => {
  const id = Number(req.params.id);
  if (!Number.isInteger(id) || id <= 0) {
    res.status(400).json({ error: "Invalid batch id" });
    return;
  }
  const { data: existing, error: findErr } = await supabase.from("batches").select("*").eq("id", id).maybeSingle();
  if (findErr) {
    res.status(500).json({ error: findErr.message });
    return;
  }
  if (!existing) {
    res.status(404).json({ error: "Batch not found" });
    return;
  }
  const updates = {};
  if (req.body?.name !== void 0) {
    const name = String(req.body.name || "").trim();
    if (!name) {
      res.status(400).json({ error: "Name is required" });
      return;
    }
    updates.name = name;
  }
  if (req.body?.morningSigninTime !== void 0) {
    const morningSigninTime = String(req.body.morningSigninTime || "").trim();
    if (!TIME_HHMM_RE.test(morningSigninTime)) {
      res.status(400).json({
        error: "morningSigninTime must be in HH:MM (24-hour) format"
      });
      return;
    }
    updates.morning_signin_time = morningSigninTime;
  }
  if (req.body?.extended !== void 0) {
    updates.extended = req.body.extended === true;
  }
  if (Object.keys(updates).length > 0) {
    const { error: updErr } = await supabase.from("batches").update(updates).eq("id", id);
    if (updErr) {
      res.status(500).json({ error: updErr.message });
      return;
    }
  }
  if (req.body?.prefectIds !== void 0) {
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
app.delete("/api/batches/:id", async (req, res) => {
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
function serializeTieDuty(row) {
  return {
    id: row.id,
    dutyDate: row.duty_date,
    prefectCount: row.prefect_count,
    batchNames: row.batch_names || [],
    createdAt: row.created_at,
    members: (row.tie_duty_members || []).map((m) => ({
      prefectId: m.prefect_id ?? null,
      name: m.prefect_name,
      pin: m.prefect_pin,
      code: m.prefect_code ?? null,
      class: m.prefect_class ?? null,
      batchName: m.batch_name ?? null,
      wasSuspended: !!m.was_suspended
    })).sort((a, b) => a.name.localeCompare(b.name))
  };
}
app.get("/api/tie-duties", async (_req, res) => {
  const { data, error } = await cachedDb.from("tie_duties").select("*, tie_duty_members(*)").order("duty_date", { ascending: false }).order("created_at", { ascending: false });
  if (error) {
    res.status(500).json({ error: error.message });
    return;
  }
  res.json({ tieDuties: (data || []).map(serializeTieDuty) });
});
async function loadTieDutyPool(body) {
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
  const { data: batchRows, error: batchErr } = await supabase.from("batches").select("id, name");
  if (batchErr) return { status: 500, error: batchErr.message };
  const batchNameById = new Map(
    (batchRows || []).map((b) => [b.id, b.name])
  );
  if (batchIds.some((id) => !batchNameById.has(id))) {
    return { status: 400, error: "One or more selected batches no longer exist" };
  }
  const { data: prefectRows, error: prefectErr } = await supabase.from("prefects").select("id, name, pin, code, class, batch_id").order("name", { ascending: true });
  if (prefectErr) return { status: 500, error: prefectErr.message };
  const suspensionMap = await loadSuspensionMap();
  const selectedBatches = new Set(batchIds);
  const suspended = [];
  const pool = [];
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
    randomCount: Math.max(0, count - suspended.length)
  };
}
function tieDutyCandidate(p, batchNameById, wasSuspended) {
  return {
    prefectId: p.id,
    name: p.name,
    pin: p.pin,
    code: p.code ?? null,
    class: p.class ?? null,
    batchName: batchNameById.get(p.batch_id) ?? null,
    wasSuspended
  };
}
function resolveExemptPrefectIdsFromText(text, prefects) {
  const tokens = parseExcuseTokens(text);
  if (tokens.length === 0) return [];
  const indexes = buildExcuseIndexes(prefects);
  const ids = /* @__PURE__ */ new Set();
  for (const token of tokens) {
    const id = resolveExcuseToken(token, indexes);
    if (id != null) ids.add(id);
  }
  return [...ids];
}
app.post("/api/tie-duties/draw", async (req, res) => {
  const loaded = await loadTieDutyPool(req.body);
  if ("error" in loaded) {
    res.status(loaded.status).json({ error: loaded.error });
    return;
  }
  const { batchNameById, suspended, pool, randomCount } = loaded;
  const { data: prefectRows, error: prefectErr } = await supabase.from("prefects").select("id, name, code, pin");
  if (prefectErr) {
    res.status(500).json({ error: prefectErr.message });
    return;
  }
  const excusePrefects = (prefectRows || []).map((p) => ({
    id: Number(p.id),
    name: String(p.name || ""),
    code: p.code == null ? null : String(p.code),
    pin: String(p.pin || "")
  }));
  const fromText = resolveExemptPrefectIdsFromText(
    String(req.body?.exemptText ?? ""),
    excusePrefects
  );
  const exclude = /* @__PURE__ */ new Set([
    ...parsePrefectIds(req.body?.excludePrefectIds) || [],
    ...fromText
  ]);
  const candidates = pool.filter((p) => !exclude.has(p.id));
  if (randomCount > candidates.length) {
    const n = candidates.length;
    const exemptedFromPool = pool.filter((p) => fromText.includes(p.id)).length;
    let error;
    if (exemptedFromPool > 0 && (parsePrefectIds(req.body?.excludePrefectIds) || []).length === 0) {
      error = `Only ${n} eligible house prefect${n === 1 ? " remains" : "s remain"} after exemptions (${exemptedFromPool} exempted), but ${randomCount} ${randomCount === 1 ? "is" : "are"} needed alongside the ${suspended.length} suspended`;
    } else if (exclude.size > 0) {
      error = `Only ${n} house prefect${n === 1 ? " hasn't" : "s haven't"} been drawn already \u2014 not enough to reassign ${randomCount}`;
    } else {
      error = `Only ${n} non-suspended house prefect${n === 1 ? " is" : "s are"} in the selected batches, but ${randomCount} ${randomCount === 1 ? "is" : "are"} needed alongside the ${suspended.length} suspended`;
    }
    res.status(400).json({ error });
    return;
  }
  for (let i = 0; i < randomCount; i++) {
    const j = i + (0, import_crypto.randomInt)(candidates.length - i);
    [candidates[i], candidates[j]] = [candidates[j], candidates[i]];
  }
  res.json({
    members: [
      ...suspended.map((p) => tieDutyCandidate(p, batchNameById, true)),
      ...candidates.slice(0, randomCount).map((p) => tieDutyCandidate(p, batchNameById, false))
    ].sort((a, b) => a.name.localeCompare(b.name)),
    randomCount,
    remaining: candidates.length - randomCount,
    exemptedCount: fromText.length
  });
});
app.post("/api/tie-duties", async (req, res) => {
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
  const missing = suspended.filter((p) => !chosen.has(p.id));
  if (missing.length > 0) {
    res.status(400).json({
      error: `${missing.map((p) => p.name).join(", ")} ${missing.length === 1 ? "is" : "are"} suspended on this date and must be on duty. Assign again.`
    });
    return;
  }
  const suspendedIds = new Set(suspended.map((p) => p.id));
  const randomIds = prefectIds.filter((id) => !suspendedIds.has(id));
  if (randomIds.length !== randomCount) {
    res.status(400).json({ error: "Selected prefects don't match the number requested. Assign again." });
    return;
  }
  const poolById = new Map(pool.map((p) => [p.id, p]));
  const randomPicked = randomIds.map((id) => poolById.get(id));
  if (randomPicked.some((p) => !p)) {
    res.status(400).json({
      error: "One or more selected prefects are no longer in the selected batches. Assign again."
    });
    return;
  }
  const selected = [
    ...suspended.map((p) => ({ p, wasSuspended: true })),
    ...randomPicked.map((p) => ({ p, wasSuspended: false }))
  ];
  const count = selected.length;
  const { data: duty, error: dutyErr } = await supabase.from("tie_duties").insert({
    duty_date: dutyDate,
    prefect_count: count,
    batch_ids: batchIds,
    batch_names: batchIds.map((id) => batchNameById.get(id))
  }).select().single();
  if (dutyErr || !duty) {
    res.status(500).json({ error: dutyErr?.message || "Failed to record tie duty" });
    return;
  }
  const { error: membersErr } = await supabase.from("tie_duty_members").insert(
    selected.map(({ p, wasSuspended }) => ({
      tie_duty_id: duty.id,
      prefect_id: p.id,
      prefect_name: p.name,
      prefect_pin: p.pin,
      prefect_code: p.code,
      prefect_class: p.class,
      batch_name: batchNameById.get(p.batch_id) ?? null,
      was_suspended: wasSuspended
    }))
  );
  if (membersErr) {
    await supabase.from("tie_duties").delete().eq("id", duty.id);
    res.status(500).json({ error: membersErr.message });
    return;
  }
  const { data: full } = await supabase.from("tie_duties").select("*, tie_duty_members(*)").eq("id", duty.id).single();
  res.status(201).json({ tieDuty: serializeTieDuty(full || duty) });
});
app.delete("/api/tie-duties/:id", async (req, res) => {
  const id = Number(req.params.id);
  if (!id) {
    res.status(400).json({ error: "Invalid ID" });
    return;
  }
  const { data: existing, error: fetchErr } = await supabase.from("tie_duties").select("id, duty_date, prefect_count").eq("id", id).maybeSingle();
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
    prefectCount: existing.prefect_count
  });
});
function isEnrolledFlag(value) {
  if (value === true || value === 1) return true;
  if (typeof value === "string") {
    const normalized = value.trim().toLowerCase();
    return normalized === "true" || normalized === "yes" || normalized === "1" || normalized === "enrolled";
  }
  return false;
}
app.get("/api/prefects", async (_req, res) => {
  const { data: rows, error } = await cachedDb.from("prefects").select("*").order("name", { ascending: true });
  if (error) {
    res.status(500).json({ error: error.message });
    return;
  }
  res.json({
    count: rows.length,
    prefects: rows
  });
});
app.post("/api/prefects", async (req, res) => {
  const name = String(req.body?.name || "").trim();
  const prefectClass = req.body?.class ? String(req.body.class).trim() : null;
  const code = req.body?.code ? String(req.body.code).trim() : null;
  const requestedPin = String(req.body?.pin ?? "").trim();
  const enrolled = isEnrolledFlag(req.body?.enrolled);
  if (!name) {
    res.status(400).json({ error: "Name is required" });
    return;
  }
  let pin;
  if (!requestedPin) {
    pin = await nextPin();
  } else if (!/^\d{1,9}$/.test(requestedPin) || Number(requestedPin) <= 0) {
    res.status(400).json({ error: "PIN must be a positive number, up to 9 digits" });
    return;
  } else {
    pin = String(Number(requestedPin));
    const { data: taken, error: takenErr } = await supabase.from("prefects").select("id").eq("pin", pin).maybeSingle();
    if (takenErr) {
      res.status(500).json({ error: takenErr.message });
      return;
    }
    if (taken) {
      res.status(409).json({ error: `PIN ${pin} is already assigned to another prefect` });
      return;
    }
  }
  const { data, error } = await supabase.from("prefects").insert({ name, class: prefectClass, code, pin, registered: enrolled }).select().single();
  if (error) {
    const pgCode = error.code;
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
app.put("/api/prefects/:id", async (req, res) => {
  const id = Number(req.params.id);
  if (!id) {
    res.status(400).json({ error: "Invalid ID" });
    return;
  }
  const { data: existing, error: fetchErr } = await supabase.from("prefects").select("*").eq("id", id).single();
  if (fetchErr || !existing) {
    res.status(404).json({ error: "Prefect not found" });
    return;
  }
  const body = req.body || {};
  const name = body.name !== void 0 ? String(body.name).trim() : existing.name;
  if (!name) {
    res.status(400).json({ error: "Name is required" });
    return;
  }
  const patch = { name };
  if (body.class !== void 0) {
    patch.class = body.class ? String(body.class).trim() : null;
  }
  if (body.code !== void 0) {
    patch.code = body.code ? String(body.code).trim() : null;
  }
  const { data: updated, error: updateErr } = await supabase.from("prefects").update(patch).eq("id", id).select().single();
  if (updateErr || !updated) {
    res.status(500).json({ error: updateErr?.message || "Failed to update prefect" });
    return;
  }
  if (name !== existing.name) await (0, import_deviceStore.forgetDeviceUser)(updated.pin);
  if (updated.registered && name !== existing.name) {
    const deviceList = await (0, import_deviceStore.listDevices)();
    if (deviceList.length > 0) {
      const deviceSN = deviceList[0].serialNumber;
      const zkName = name.replace(/\t/g, " ");
      await (0, import_deviceStore.queueCommands)(deviceSN, [`DATA UPDATE USERINFO PIN=${updated.pin}	Name=${zkName}	Pri=0	Passwd=	Card=	Grp=1	TZ=0000000100000000	Verify=0`]);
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
      pin: existing.pin
    }
  });
});
app.delete("/api/prefects/:id", async (req, res) => {
  const id = Number(req.params.id);
  if (!id) {
    res.status(400).json({ error: "Invalid ID" });
    return;
  }
  const { data: prefect, error: fetchErr } = await supabase.from("prefects").select("*").eq("id", id).single();
  if (fetchErr || !prefect) {
    res.status(404).json({ error: "Prefect not found" });
    return;
  }
  const deleteQueued = await removeUserFromDevice(prefect.pin);
  await supabase.from("prefects").delete().eq("id", id);
  await supabase.from("attendance_records").delete().eq("pin", prefect.pin);
  await supabase.from("gate_attendance").delete().eq("prefect_id", id);
  await supabase.from("slot_attendance").delete().eq("prefect_id", id);
  await supabase.from("gate_sheet").delete().eq("prefect_id", id);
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
    deviceCleanup: deleteQueued ? "queued" : "pending"
  });
});
app.post("/api/prefects/:id/register-device", async (req, res) => {
  const id = Number(req.params.id);
  if (!id) {
    res.status(400).json({ error: "Invalid ID" });
    return;
  }
  const { data: prefect, error: fetchErr } = await supabase.from("prefects").select("*").eq("id", id).single();
  if (fetchErr || !prefect) {
    res.status(404).json({ error: "Prefect not found" });
    return;
  }
  const deviceList = await (0, import_deviceStore.listDevices)();
  if (deviceList.length === 0) {
    res.status(503).json({ error: "No ZKTeco device is connected" });
    return;
  }
  const deviceSN = deviceList[0].serialNumber;
  const zkName = prefect.name.replace(/\t/g, " ");
  const userCommand = `DATA UPDATE USERINFO PIN=${prefect.pin}	Name=${zkName}	Pri=0	Passwd=	Card=	Grp=1	TZ=0000000100000000	Verify=0`;
  const enrollCommand = `ENROLL_FP PIN=${prefect.pin}	FID=0	RETRY=3	OVERWRITE=1`;
  await (0, import_deviceStore.queueCommands)(deviceSN, [userCommand, enrollCommand]);
  console.log(`
Queued device registration for prefect: ${prefect.name} (PIN: ${prefect.pin})`);
  console.log(`Queued ENROLL_FP for PIN ${prefect.pin} on device ${deviceSN}`);
  res.json({
    success: true,
    message: `Enrollment command queued for device ${deviceSN}. The device should now prompt the user to place their finger.`,
    pin: prefect.pin,
    deviceSN
  });
});
app.post("/api/prefects/:id/unregister-device", async (req, res) => {
  const id = Number(req.params.id);
  if (!id) {
    res.status(400).json({ error: "Invalid ID" });
    return;
  }
  const { data: prefect, error: fetchErr } = await supabase.from("prefects").select("*").eq("id", id).single();
  if (fetchErr || !prefect) {
    res.status(404).json({ error: "Prefect not found" });
    return;
  }
  if (!prefect.registered) {
    res.status(400).json({ error: "Prefect is not enrolled on the device" });
    return;
  }
  const deviceList = await (0, import_deviceStore.listDevices)();
  if (deviceList.length === 0) {
    res.status(503).json({ error: "No ZKTeco device is connected" });
    return;
  }
  const deviceSN = deviceList[0].serialNumber;
  await removeUserFromDevice(prefect.pin);
  console.log(`Queued unenroll (DELETE USERINFO) for PIN ${prefect.pin} on device ${deviceSN}`);
  const { error: updateErr } = await supabase.from("prefects").update({ registered: false }).eq("id", id);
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
function serializeSuspension(row) {
  return {
    id: row.id,
    prefectId: row.prefect_id,
    startDate: row.start_date,
    endDate: row.end_date ?? null,
    reason: row.reason ?? null,
    createdAt: row.created_at
  };
}
async function validateSuspension(prefectId, startDate, endDate, ignoreId) {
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
  const { data: existing, error } = await supabase.from("prefect_suspensions").select("id, start_date, end_date").eq("prefect_id", prefectId);
  if (error) return { error: error.message };
  const clash = (existing || []).find(
    (s) => s.id !== ignoreId && rangesOverlap(range, { startDate: s.start_date, endDate: s.end_date ?? null })
  );
  if (clash) {
    return {
      error: `Overlaps an existing suspension (${clash.start_date} to ${clash.end_date ?? "ongoing"})`
    };
  }
  return { range };
}
app.get("/api/suspensions", async (req, res) => {
  let query = cachedDb.from("prefect_suspensions").select("*").order("start_date", { ascending: false });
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
    suspensions: (data || []).map(serializeSuspension)
  });
});
app.post("/api/prefects/:id/suspensions", async (req, res) => {
  const prefectId = Number(req.params.id);
  if (!prefectId) {
    res.status(400).json({ error: "Invalid ID" });
    return;
  }
  const { data: prefect } = await supabase.from("prefects").select("id").eq("id", prefectId).maybeSingle();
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
  const { data, error } = await supabase.from("prefect_suspensions").insert({ prefect_id: prefectId, start_date: startDate, end_date: endDate, reason }).select().single();
  if (error) {
    res.status(500).json({ error: error.message });
    return;
  }
  res.status(201).json({ suspension: serializeSuspension(data) });
});
app.put("/api/suspensions/:id", async (req, res) => {
  const id = Number(req.params.id);
  if (!id) {
    res.status(400).json({ error: "Invalid ID" });
    return;
  }
  const { data: existing } = await supabase.from("prefect_suspensions").select("*").eq("id", id).maybeSingle();
  if (!existing) {
    res.status(404).json({ error: "Suspension not found" });
    return;
  }
  const body = req.body || {};
  const startDate = body.startDate !== void 0 ? String(body.startDate || "").trim() : existing.start_date;
  const endDate = body.endDate !== void 0 ? body.endDate ? String(body.endDate).trim() : null : existing.end_date ?? null;
  const reason = body.reason !== void 0 ? body.reason ? String(body.reason).trim() : null : existing.reason ?? null;
  const result = await validateSuspension(existing.prefect_id, startDate, endDate, id);
  if ("error" in result) {
    res.status(400).json({ error: result.error });
    return;
  }
  const { data, error } = await supabase.from("prefect_suspensions").update({ start_date: startDate, end_date: endDate, reason }).eq("id", id).select().single();
  if (error) {
    res.status(500).json({ error: error.message });
    return;
  }
  res.json({
    suspension: serializeSuspension(data),
    previous: serializeSuspension(existing)
  });
});
async function prefectIdForPin(pin) {
  const { data } = await supabase.from("prefects").select("id").eq("pin", pin).maybeSingle();
  return data?.id ?? null;
}
app.post("/api/late-excusals", async (req, res) => {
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
  const { error } = await supabase.from("late_excusals").upsert({ prefect_id: prefectId, date }, { onConflict: "prefect_id,date" });
  if (error) {
    res.status(500).json({ error: error.message });
    return;
  }
  res.status(201).json({ success: true, prefectId, date });
});
app.delete("/api/late-excusals", async (req, res) => {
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
  const { error } = await supabase.from("late_excusals").delete().eq("prefect_id", prefectId).eq("date", date);
  if (error) {
    res.status(500).json({ error: error.message });
    return;
  }
  res.json({ success: true });
});
app.delete("/api/suspensions/:id", async (req, res) => {
  const id = Number(req.params.id);
  if (!id) {
    res.status(400).json({ error: "Invalid ID" });
    return;
  }
  const { data: existing, error: fetchErr } = await supabase.from("prefect_suspensions").select("*").eq("id", id).maybeSingle();
  if (fetchErr) {
    res.status(500).json({ error: fetchErr.message });
    return;
  }
  if (!existing) {
    res.status(404).json({ error: "Suspension not found" });
    return;
  }
  const { error } = await supabase.from("prefect_suspensions").delete().eq("id", id);
  if (error) {
    res.status(500).json({ error: error.message });
    return;
  }
  res.json({ success: true, previous: serializeSuspension(existing) });
});
app.post("/api/debug/command", async (req, res) => {
  const command = String(req.body?.command || "").trim();
  if (!command) {
    res.status(400).json({ error: "command is required" });
    return;
  }
  const deviceList = await (0, import_deviceStore.listDevices)();
  if (deviceList.length === 0) {
    res.status(503).json({ error: "No device connected" });
    return;
  }
  const deviceSN = deviceList[0].serialNumber;
  await (0, import_deviceStore.queueCommands)(deviceSN, [command]);
  res.json({ success: true, deviceSN, command });
});
function getSriLankanTimeString(offsetMs = 0) {
  const slMs = Date.now() + 5.5 * 36e5 + offsetMs;
  const slDate = new Date(slMs);
  return slDate.toISOString().replace("T", " ").substring(0, 19);
}
async function nextSmsUid() {
  const { data, error: readError } = await supabase.from("settings").select("value").eq("key", SMS_UID_SETTINGS_KEY).maybeSingle();
  if (readError) throw new Error(`Failed to load SMS UID counter: ${readError.message}`);
  const uid = Math.max(0, Math.floor(Number(data?.value) || 0)) + 1;
  const { error } = await supabase.from("settings").upsert({
    key: SMS_UID_SETTINGS_KEY,
    value: String(uid),
    updated_at: (/* @__PURE__ */ new Date()).toISOString()
  });
  if (error) {
    console.error("Failed to persist SMS UID counter:", error.message);
  }
  return uid;
}
function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}
async function waitForCommandAcks(commandIds, timeoutMs) {
  const remaining = new Set(commandIds.map(String));
  const found = [];
  const deadline = Date.now() + timeoutMs;
  while (remaining.size > 0 && Date.now() < deadline) {
    for (const result of await (0, import_deviceStore.recentResults)()) {
      if (!remaining.has(result.id)) continue;
      remaining.delete(result.id);
      found.push({
        id: result.id,
        returnCode: result.returnCode,
        queuedCommand: result.queuedCommand,
        deviceSN: result.deviceSN,
        at: result.at
      });
    }
    if (remaining.size === 0) break;
    await sleep(1e3);
  }
  return found;
}
function resolveAttendanceTimestamp(deviceTimestamp) {
  const raw = String(deviceTimestamp || "").trim();
  const match = raw.match(DEVICE_TIMESTAMP_RE);
  if (match) {
    return {
      timestamp: `${match[1]} ${match[2]}`,
      date: match[1],
      time: match[2]
    };
  }
  const fallback = getSriLankanTimeString();
  return {
    timestamp: fallback,
    date: fallback.split(" ")[0] || "",
    time: fallback.split(" ")[1] || ""
  };
}
function attlogStampSettingsKey(sn) {
  return `adms_attlog_stamp:${sn}`;
}
async function getAttlogStamp(sn) {
  if (!sn) return "0";
  const { data, error } = await supabase.from("settings").select("value").eq("key", attlogStampSettingsKey(sn)).maybeSingle();
  if (error) {
    console.error("Failed to load ATTLOG stamp:", error.message);
  }
  return data?.value != null && String(data.value).trim() !== "" ? String(data.value).trim() : "0";
}
async function setAttlogStamp(sn, stamp) {
  const normalized = String(stamp || "").trim();
  if (!sn || !normalized) return;
  const { error } = await supabase.from("settings").upsert({
    key: attlogStampSettingsKey(sn),
    value: normalized,
    updated_at: (/* @__PURE__ */ new Date()).toISOString()
  });
  if (error) {
    console.error("Failed to persist ATTLOG stamp:", error.message);
  }
}
function isMissingRelation(message) {
  return /schema cache|does not exist|Could not find the table/i.test(message);
}
async function loadSpecialEventWindows(db = supabase) {
  const { data, error } = await db.from("special_events").select("id, name, start_at, end_at");
  if (error) {
    if (isMissingRelation(error.message)) return [];
    throw new Error(error.message);
  }
  return (data || []).map((row) => ({
    id: row.id,
    name: row.name,
    startAt: row.start_at,
    endAt: row.end_at
  }));
}
function isSpecialEventPunch(timestamp, windows) {
  if (!timestamp || windows.length === 0) return false;
  return windows.some(
    (window) => timestamp >= window.startAt && timestamp <= window.endAt
  );
}
async function fetchAllRows(runPage) {
  const all = [];
  let from = 0;
  for (; ; ) {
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
app.post("/api/sms", async (req, res) => {
  const message = String(req.body?.message || "").replace(/[\t\r\n\u0000-\u001f\u007f]/g, " ").replace(/\s+/g, " ").trim().slice(0, 320);
  const pinSet = /* @__PURE__ */ new Set();
  const addPin = (value) => {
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
  const requestedSN = req.body?.deviceSN ? String(req.body.deviceSN).trim() : "";
  const deviceList = (await (0, import_deviceStore.listDevices)()).filter(
    (d) => requestedSN ? d.serialNumber === requestedSN : true
  );
  if (deviceList.length === 0) {
    res.status(503).json({
      error: requestedSN ? `Device ${requestedSN} is not connected` : "No ZKTeco device is connected"
    });
    return;
  }
  let minutes = 240;
  if (req.body?.minutes !== void 0 && req.body?.minutes !== null) {
    const parsed = Number(req.body.minutes);
    if (!Number.isFinite(parsed) || parsed < 1 || parsed > 1440) {
      res.status(400).json({ error: "minutes must be between 1 and 1440" });
      return;
    }
    minutes = Math.floor(parsed);
  }
  const START_SKEW_MINUTES = 15;
  const startTime = getSriLankanTimeString(-START_SKEW_MINUTES * 60 * 1e3);
  const deviceMinutes = Math.min(1440, minutes + START_SKEW_MINUTES);
  const uidNumber = await nextSmsUid();
  const uid = String(uidNumber);
  const tag = pins.length > 0 ? "254" : "253";
  const audience = pins.length === 0 ? "public" : "private";
  const commands = [
    `DATA UPDATE SMS MSG=${message}	TAG=${tag}	UID=${uid}	MIN=${deviceMinutes}	StartTime=${startTime}`
  ];
  for (const pin of pins) {
    commands.push(`DATA UPDATE USER_SMS PIN=${pin}	UID=${uid}`);
  }
  const commandIds = [];
  const deviceSNs = [];
  for (const device of deviceList) {
    deviceSNs.push(device.serialNumber);
    commandIds.push(...await (0, import_deviceStore.queueCommands)(device.serialNumber, commands));
  }
  const target = pins.length === 0 ? "all" : pins.length === 1 ? pins[0] : pins;
  console.log(`
SMS queued:`);
  console.log(`  Message : ${message}`);
  console.log(
    `  Target  : ${pins.length === 0 ? "All users (public)" : `PIN(s) ${pins.join(", ")}`}`
  );
  console.log(`  Devices : ${deviceSNs.join(", ")}`);
  console.log(`  UID     : ${uid}`);
  console.log(`  Minutes : ${minutes} (device MIN=${deviceMinutes}, StartTime=${startTime})`);
  console.log(`  Cmd IDs : ${commandIds.join(", ")}`);
  const waitRequested = req.body?.wait !== false && req.body?.wait !== 0;
  const waitMs = Math.min(
    6e4,
    Math.max(12e3, 8e3 + commands.length * 1e4)
  );
  let acks = [];
  let delivered = false;
  let delivery = "queued";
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
      acks
    });
    return;
  }
  const summary = delivery === "accepted" ? audience === "public" ? `Notice accepted by device ${primarySN}. Look for the SMS icon on the idle screen (press M/OK to read).` : `Notice accepted by device ${primarySN}. It will appear after the selected prefect verifies.` : delivery === "timeout" ? `Notice queued for ${primarySN}, but the device has not acknowledged yet. It should apply on the next poll.` : `Notice queued for device ${primarySN}`;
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
    acks
  });
});
app.get("/api/devices", async (_req, res) => {
  const allDevices = await (0, import_deviceStore.listDevices)();
  res.json({
    count: allDevices.length,
    devices: allDevices.map((d) => ({
      serialNumber: d.serialNumber,
      lastSeen: d.lastSeen.toISOString(),
      ip: d.ip || null
    }))
  });
});
function escapeCsvField(value) {
  return `"${String(value ?? "").replace(/"/g, '""')}"`;
}
app.get("/api/devices/export-users", async (req, res) => {
  const requestedSN = String(req.query.deviceSN || "").trim();
  const timeoutRaw = Number(req.query.timeoutMs);
  const timeoutMs = Number.isFinite(timeoutRaw) && timeoutRaw > 0 ? Math.min(Math.max(timeoutRaw, 5e3), 45e3) : 2e4;
  const deviceList = await (0, import_deviceStore.listDevices)();
  if (deviceList.length === 0) {
    res.status(503).json({ error: "No device connected" });
    return;
  }
  const device = requestedSN ? deviceList.find((d) => d.serialNumber === requestedSN) : deviceList[0];
  if (!device) {
    res.status(404).json({ error: `Device ${requestedSN} not found` });
    return;
  }
  const deviceSN = device.serialNumber;
  if (!await (0, import_deviceStore.beginUserExport)(deviceSN)) {
    res.status(409).json({
      error: "A user export is already in progress for this device"
    });
    return;
  }
  try {
    const [commandId] = await (0, import_deviceStore.queueCommands)(deviceSN, ["DATA QUERY USERINFO"]);
    const deadline = Date.now() + timeoutMs;
    let ack = null;
    let ackAt = 0;
    let lastCount = -1;
    let lastChangeAt = Date.now();
    while (Date.now() < deadline) {
      if (!ack) {
        const result = (await (0, import_deviceStore.recentResults)()).find(
          (r) => r.id === String(commandId) && r.deviceSN === deviceSN
        );
        if (result) {
          ack = result;
          ackAt = Date.now();
        }
      }
      const uploadCount = await (0, import_deviceStore.countUploads)(deviceSN);
      if (uploadCount !== lastCount) {
        lastCount = uploadCount;
        lastChangeAt = Date.now();
      }
      if (ack) {
        if (ack.returnCode !== "0" && uploadCount === 0 && Date.now() - ackAt >= 800) {
          break;
        }
        if (uploadCount > 0 && Date.now() - lastChangeAt >= 1500) {
          break;
        }
        if (uploadCount === 0 && Date.now() - ackAt >= 3e3) {
          break;
        }
      } else if (uploadCount > 0 && Date.now() - lastChangeAt >= 1500) {
        break;
      }
      await sleep(1e3);
    }
    const uploads = await (0, import_deviceStore.getUploads)(deviceSN);
    if (ack && ack.returnCode !== "0" && uploads.length === 0) {
      res.status(502).json({
        error: `Device rejected the user query (Return=${ack.returnCode})`
      });
      return;
    }
    if (!ack && uploads.length === 0) {
      res.status(504).json({
        error: "The device did not respond to the user query in time"
      });
      return;
    }
    const byPin = /* @__PURE__ */ new Map();
    for (const user of uploads) {
      const pin = String(user.PIN || "").trim();
      if (!pin) continue;
      byPin.set(pin, user);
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
    await (0, import_deviceStore.endUserExport)(deviceSN);
  }
});
app.post("/api/devices/clear-command-queue", async (req, res) => {
  const sn = req.body?.deviceSN ? String(req.body.deviceSN).trim() : "";
  const clearedByDevice = await (0, import_deviceStore.clearQueues)(sn || void 0);
  const devicesCleared = [...clearedByDevice.keys()];
  const cleared = [...clearedByDevice.values()].reduce((sum, n) => sum + n, 0);
  for (const deviceSN of devicesCleared) await flushPendingDeviceDeletes(deviceSN, true);
  console.log("\n----------------------------------------");
  console.log("CLEAR COMMAND QUEUE");
  console.log("----------------------------------------");
  console.log("Devices:", devicesCleared.length ? devicesCleared.join(", ") : "(none)");
  console.log("Commands removed:", cleared);
  res.json({
    success: true,
    cleared,
    devices: devicesCleared,
    message: cleared === 0 ? "Command queue was already empty." : `Cleared ${cleared} queued command(s) for ${devicesCleared.length} device(s).`
  });
});
app.all("/{*splat}", (req, res) => {
  console.log("\n----------------------------------------");
  console.log("UNKNOWN REQUEST");
  console.log("----------------------------------------");
  console.log("Method :", req.method);
  console.log("URL    :", req.originalUrl);
  console.log("Headers:", req.headers);
  console.log("Body   :", req.body);
  if (req.path.startsWith("/api/") || req.originalUrl.startsWith("/api/")) {
    res.status(404).json({
      error: `Unknown API route: ${req.method} ${req.path}`
    });
    return;
  }
  res.type("text/plain");
  res.send("OK");
});
app.listen(PORT, "0.0.0.0", () => {
  console.log("");
  console.log("========================================");
  console.log("       ZKTECO ADMS SERVER");
  console.log("========================================");
  console.log(`Listening on: 0.0.0.0:${PORT}`);
  console.log("");
});
