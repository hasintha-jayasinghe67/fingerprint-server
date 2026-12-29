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
var deviceStore_exports = {};
__export(deviceStore_exports, {
  beginUserExport: () => beginUserExport,
  clearQueues: () => clearQueues,
  countUploads: () => countUploads,
  endUserExport: () => endUserExport,
  forgetDeviceUser: () => forgetDeviceUser,
  getDeviceUser: () => getDeviceUser,
  getUploads: () => getUploads,
  listDeviceUsers: () => listDeviceUsers,
  listDevices: () => listDevices,
  nextCommand: () => nextCommand,
  queueCommands: () => queueCommands,
  recentResults: () => recentResults,
  saveDeviceUsers: () => saveDeviceUsers,
  saveResult: () => saveResult,
  touchDevice: () => touchDevice,
  waitingCommands: () => waitingCommands
});
module.exports = __toCommonJS(deviceStore_exports);
var import_redis = require("./redis");
const DEVICES = "fp:devices";
const COMMAND_ID = "fp:cmd:id";
const RESULTS = "fp:cmd:results";
const USERS = "fp:device-users";
const queueKey = (sn) => `fp:cmd:queue:${sn}`;
const sentKey = (id) => `fp:cmd:sent:${id}`;
const uploadsKey = (sn) => `fp:device-uploads:${sn}`;
const exportKey = (sn) => `fp:device-export:${sn}`;
const HEARTBEAT_MS = 6e4;
const DEVICE_TTL_MS = 24 * 36e5;
const QUEUE_TTL_SECONDS = 24 * 3600;
const MAX_RESULTS = 50;
const local = {
  devices: /* @__PURE__ */ new Map(),
  queues: /* @__PURE__ */ new Map(),
  sent: /* @__PURE__ */ new Map(),
  results: [],
  users: /* @__PURE__ */ new Map(),
  uploads: /* @__PURE__ */ new Map(),
  exporting: /* @__PURE__ */ new Set(),
  // Far above the Redis counter so the two can't be confused.
  commandId: 5e6
};
const lastHeartbeat = /* @__PURE__ */ new Map();
async function shared(run, fallback) {
  if (!import_redis.redis || !(0, import_redis.redisReady)()) return fallback();
  try {
    return await (0, import_redis.guarded)(run(import_redis.redis));
  } catch {
    return fallback();
  }
}
async function readHash(key) {
  const flat = await shared(
    async (r) => await r.hgetall(key) ?? [],
    () => []
  );
  return flat.flatMap((field, i) => i % 2 === 0 ? [[field, flat[i + 1]]] : []);
}
async function touchDevice(sn, ip) {
  if (!sn) return;
  const now = Date.now();
  local.devices.set(sn, { serialNumber: sn, lastSeen: new Date(now), ip });
  if (now - (lastHeartbeat.get(sn) ?? 0) < HEARTBEAT_MS) return;
  await shared(
    async (r) => {
      await r.hset(DEVICES, { [sn]: JSON.stringify({ lastSeen: now, ip }) });
      lastHeartbeat.set(sn, now);
    },
    () => void 0
  );
}
async function listDevices() {
  const merged = /* @__PURE__ */ new Map();
  for (const [sn, value] of await readHash(DEVICES)) {
    const { lastSeen, ip } = JSON.parse(value);
    merged.set(sn, { serialNumber: sn, lastSeen: new Date(lastSeen), ip });
  }
  for (const [sn, device] of local.devices) {
    const other = merged.get(sn);
    if (!other || other.lastSeen < device.lastSeen) merged.set(sn, device);
  }
  return [...merged.values()].filter((d) => Date.now() - d.lastSeen.getTime() < DEVICE_TTL_MS).sort((a, b) => b.lastSeen.getTime() - a.lastSeen.getTime());
}
async function queueCommands(sn, commands) {
  if (commands.length === 0) return [];
  const entries = await shared(
    async (r) => {
      const last = await r.incrby(COMMAND_ID, commands.length);
      const list = commands.map((command, i) => ({
        id: last - commands.length + 1 + i,
        command
      }));
      const [first, ...rest] = list.map((entry) => JSON.stringify(entry));
      await r.rpush(queueKey(sn), first, ...rest);
      await r.expire(queueKey(sn), QUEUE_TTL_SECONDS).catch(() => 0);
      return list;
    },
    () => {
      const list = commands.map((command) => ({ id: ++local.commandId, command }));
      local.queues.set(sn, [...local.queues.get(sn) || [], ...list]);
      return list;
    }
  );
  for (const { id, command } of entries) {
    console.log(`
Command queued:
Device : ${sn}
ID     : ${id}
Command: ${command}`);
  }
  return entries.map((entry) => entry.id);
}
async function nextCommand(sn) {
  const queue = local.queues.get(sn);
  const waiting = queue?.shift();
  if (waiting) {
    local.sent.set(String(waiting.id), waiting.command);
    return waiting;
  }
  const raw = await shared((r) => r.lpop(queueKey(sn)), () => null);
  if (!raw) return null;
  const entry = JSON.parse(raw);
  await shared(
    async (r) => void await r.set(sentKey(entry.id), entry.command, { ex: 3600 }),
    () => void local.sent.set(String(entry.id), entry.command)
  );
  return entry;
}
async function waitingCommands(sn) {
  const saved = await shared((r) => r.lrange(queueKey(sn), 0, -1), () => []);
  return [...local.queues.get(sn) || [], ...saved.map((raw) => JSON.parse(raw))];
}
async function clearQueues(sn) {
  const known = sn ? [sn] : [
    .../* @__PURE__ */ new Set([
      ...local.queues.keys(),
      ...await shared((r) => r.hkeys(DEVICES), () => [])
    ])
  ];
  const cleared = /* @__PURE__ */ new Map();
  for (const device of known) {
    const removed = await shared(
      // One atomic command, so nothing queued meanwhile is lost uncounted.
      (r) => r.lpop(queueKey(device), 1e5),
      () => null
    );
    const count = (local.queues.get(device)?.length ?? 0) + (removed?.length ?? 0);
    local.queues.delete(device);
    if (sn || count > 0) cleared.set(device, count);
  }
  return cleared;
}
async function saveResult(result) {
  const sent = local.sent.get(result.id) ?? await shared((r) => r.getdel(sentKey(result.id)), () => null);
  local.sent.delete(result.id);
  const full = { ...result, queuedCommand: sent ?? void 0 };
  await shared(
    async (r) => {
      await r.lpush(RESULTS, JSON.stringify(full));
      await r.ltrim(RESULTS, 0, MAX_RESULTS - 1).catch(() => "");
    },
    () => {
      local.results.unshift(full);
      local.results.length = Math.min(local.results.length, MAX_RESULTS);
    }
  );
  return full;
}
async function recentResults() {
  const saved = await shared((r) => r.lrange(RESULTS, 0, MAX_RESULTS - 1), () => []);
  return [...local.results, ...saved.map((raw) => JSON.parse(raw))].sort((a, b) => b.at.localeCompare(a.at)).slice(0, MAX_RESULTS);
}
const publicUser = (user) => ({
  PIN: user.PIN,
  Name: user.Name,
  Pri: user.Pri ?? user.Privilege
});
async function saveDeviceUsers(list, uploadedBy) {
  if (list.length === 0) return;
  const users = list.map(publicUser);
  await shared(
    async (r) => {
      await r.hset(USERS, Object.fromEntries(users.map((u) => [u.PIN, JSON.stringify(u)])));
      if (!uploadedBy) return;
      const [first, ...rest] = users.map((u) => JSON.stringify(u));
      await r.rpush(uploadsKey(uploadedBy), first, ...rest);
      await r.expire(uploadsKey(uploadedBy), 300);
    },
    () => {
      for (const user of users) local.users.set(user.PIN, user);
      if (uploadedBy && local.exporting.has(uploadedBy)) {
        local.uploads.set(uploadedBy, [...local.uploads.get(uploadedBy) || [], ...users]);
      }
    }
  );
}
async function getDeviceUser(pin) {
  const raw = await shared((r) => r.hget(USERS, pin), () => null);
  return raw ? JSON.parse(raw) : local.users.get(pin) ?? null;
}
async function listDeviceUsers() {
  const users = new Map(local.users);
  for (const [pin, raw] of await readHash(USERS)) users.set(pin, JSON.parse(raw));
  return users;
}
async function forgetDeviceUser(pin) {
  local.users.delete(pin);
  await shared((r) => r.hdel(USERS, pin), () => 0);
}
async function beginUserExport(sn) {
  if (local.exporting.has(sn)) return false;
  const started = await shared(
    async (r) => {
      if (!await r.set(exportKey(sn), "1", { nx: true, ex: 60 })) return false;
      await r.del(uploadsKey(sn));
      return true;
    },
    () => true
  );
  if (started) {
    local.exporting.add(sn);
    local.uploads.delete(sn);
  }
  return started;
}
async function endUserExport(sn) {
  local.exporting.delete(sn);
  local.uploads.delete(sn);
  await shared((r) => r.del(exportKey(sn), uploadsKey(sn)), () => 0);
}
async function countUploads(sn) {
  const saved = await shared((r) => r.llen(uploadsKey(sn)), () => 0);
  return saved + (local.uploads.get(sn)?.length ?? 0);
}
async function getUploads(sn) {
  const saved = await shared((r) => r.lrange(uploadsKey(sn), 0, -1), () => []);
  return [...local.uploads.get(sn) || [], ...saved.map((raw) => JSON.parse(raw))];
}
// Annotate the CommonJS export names for ESM import in node:
0 && (module.exports = {
  beginUserExport,
  clearQueues,
  countUploads,
  endUserExport,
  forgetDeviceUser,
  getDeviceUser,
  getUploads,
  listDeviceUsers,
  listDevices,
  nextCommand,
  queueCommands,
  recentResults,
  saveDeviceUsers,
  saveResult,
  touchDevice,
  waitingCommands
});
