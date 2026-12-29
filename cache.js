var __defProp = Object.defineProperty;
var __getOwnPropDesc = Object.getOwnPropertyDescriptor;
var __getOwnPropNames = Object.getOwnPropertyNames;
var __hasOwnProp = Object.prototype.hasOwnProperty;
var __export = (target, all) => {
  for (var name in all)
    __defProp(target, name, { get: all[name], enumerable: true });
};
var __copyProps = (to, from, except, desc) => {
  if (from && typeof from === "object" || typeof from === "function") {
    for (let key of __getOwnPropNames(from))
      if (!__hasOwnProp.call(to, key) && key !== except)
        __defProp(to, key, { get: () => from[key], enumerable: !(desc = __getOwnPropDesc(from, key)) || desc.enumerable });
  }
  return to;
};
var __toCommonJS = (mod) => __copyProps(__defProp({}, "__esModule", { value: true }), mod);
var cache_exports = {};
__export(cache_exports, {
  cachedFetch: () => cachedFetch,
  invalidatingFetch: () => invalidatingFetch
});
module.exports = __toCommonJS(cache_exports);
var import_crypto = require("crypto");
var import_redis = require("./redis");
const TTL_SECONDS = Number(process.env.CACHE_TTL_SECONDS) || 300;
const PREFIX = "fp:";
const TABLES = {
  prefects: [
    "prefect_suspensions",
    "gate_attendance",
    "gate_sheet",
    "general_attendance_entries",
    "slot_attendance",
    "late_excusals",
    "leave_excuse_prefects",
    "tie_duty_members",
    "special_event_entries"
  ],
  batches: ["prefects"],
  prefect_suspensions: [],
  attendance_records: [],
  gate_attendance: [],
  gate_sheet: [],
  general_attendance: ["general_attendance_entries"],
  general_attendance_entries: [],
  slot_attendance: [],
  late_excusals: [],
  leave_excuses: ["leave_excuse_prefects"],
  leave_excuse_prefects: [],
  tie_duties: ["tie_duty_members"],
  tie_duty_members: [],
  special_events: ["special_event_entries"],
  special_event_entries: []
};
const RPC_TABLES = {
  attendance_dates: [
    "attendance_records",
    "prefects",
    "special_events",
    "gate_attendance",
    "slot_attendance"
  ]
};
let batch = null;
async function lookup(key) {
  if (!batch) {
    const keys = /* @__PURE__ */ new Set();
    const values = new Promise((resolve) => setImmediate(resolve)).then(async () => {
      batch = null;
      const list = [...keys];
      const found = await (0, import_redis.guarded)(import_redis.redis.mget(...list));
      return new Map(list.map((k, i) => [k, found[i]]));
    });
    batch = { keys, values };
  }
  batch.keys.add(key);
  return (await batch.values).get(key) ?? null;
}
const unbumped = /* @__PURE__ */ new Set();
const inFlight = /* @__PURE__ */ new Map();
async function flushBumps() {
  if (!import_redis.redis || unbumped.size === 0) return true;
  const tables = [...unbumped];
  unbumped.clear();
  try {
    await (0, import_redis.guarded)(Promise.all(tables.map((table) => import_redis.redis.incr(`${PREFIX}v:${table}`))));
    return true;
  } catch {
    tables.forEach((table) => unbumped.add(table));
    return false;
  }
}
function parseUrl(input) {
  return new URL(input instanceof Request ? input.url : String(input));
}
function tablesRead(url) {
  const path = url.pathname.replace(/^.*\/rest\/v1\//, "");
  if (path.startsWith("rpc/")) return RPC_TABLES[path.slice(4)] ?? null;
  if (!(path in TABLES)) return null;
  const embedded = (url.searchParams.get("select") || "").match(/\w+(?=\()/g) || [];
  if (embedded.some((table) => !(table in TABLES))) return null;
  return [.../* @__PURE__ */ new Set([path, ...embedded])];
}
function toResponse(cached) {
  const headers = new Headers({ "content-type": cached.contentType });
  if (cached.contentRange) headers.set("content-range", cached.contentRange);
  return new Response(cached.body, { status: cached.status, headers });
}
const invalidatingFetch = async (input, init) => {
  const method = (init?.method || "GET").toUpperCase();
  const table = parseUrl(input).pathname.replace(/^.*\/rest\/v1\//, "");
  if (!import_redis.redis || method === "GET" || method === "HEAD" || !(table in TABLES)) {
    return fetch(input, init);
  }
  let rejected = false;
  try {
    const response = await fetch(input, init);
    rejected = response.status >= 400 && response.status < 500;
    return response;
  } finally {
    if (!rejected) {
      unbumped.add(table);
      if (method === "DELETE") TABLES[table].forEach((child) => unbumped.add(child));
      await flushBumps();
    }
  }
};
const cachedFetch = async (input, init) => {
  const method = (init?.method || "GET").toUpperCase();
  const url = parseUrl(input);
  const tables = method === "GET" ? tablesRead(url) : null;
  if (!import_redis.redis || !tables || !(0, import_redis.redisReady)() || !await flushBumps()) {
    return fetch(input, init);
  }
  let key;
  try {
    const versions = await Promise.all(tables.map((table) => lookup(`${PREFIX}v:${table}`)));
    const headers = new Headers(init?.headers);
    const identity = [
      url.href,
      headers.get("accept"),
      headers.get("range"),
      headers.get("prefer"),
      ...tables.map((table, i) => `${table}=${versions[i] ?? 0}`)
    ].join("\n");
    key = `${PREFIX}q:${(0, import_crypto.createHash)("sha256").update(identity).digest("hex")}`;
    const hit = await lookup(key);
    if (hit) return toResponse(JSON.parse(hit));
  } catch {
    return fetch(input, init);
  }
  let pending = inFlight.get(key);
  if (!pending) {
    pending = (async () => {
      const response = await fetch(input, init);
      const result = {
        status: response.status,
        contentType: response.headers.get("content-type") || "application/json",
        contentRange: response.headers.get("content-range"),
        body: await response.text()
      };
      if (response.ok) {
        await (0, import_redis.guarded)(import_redis.redis.set(key, JSON.stringify(result), { ex: TTL_SECONDS })).catch(() => {
        });
      }
      return result;
    })().finally(() => inFlight.delete(key));
    inFlight.set(key, pending);
  }
  return toResponse(await pending);
};
// Annotate the CommonJS export names for ESM import in node:
0 && (module.exports = {
  cachedFetch,
  invalidatingFetch
});
