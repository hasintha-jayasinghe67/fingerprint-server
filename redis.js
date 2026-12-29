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
var redis_exports = {};
__export(redis_exports, {
  guarded: () => guarded,
  redis: () => redis,
  redisReady: () => redisReady
});
module.exports = __toCommonJS(redis_exports);
var import_redis = require("@upstash/redis");
const REDIS_TIMEOUT_MS = 1e3;
const COOLDOWN_MS = 3e4;
const redisUrl = process.env.UPSTASH_REDIS_REST_URL || process.env.KV_REST_API_URL;
const redisToken = process.env.UPSTASH_REDIS_REST_TOKEN || process.env.KV_REST_API_TOKEN;
const redis = redisUrl && redisToken ? new import_redis.Redis({
  url: redisUrl,
  token: redisToken,
  automaticDeserialization: false,
  retry: { retries: 1, backoff: () => 100 }
}) : null;
if (!redis) console.log("Upstash Redis not configured: no caching, and device state is kept in memory");
let skipUntil = 0;
const redisReady = () => Date.now() >= skipUntil;
async function guarded(call) {
  let timer;
  try {
    return await Promise.race([
      call,
      new Promise((_, reject) => {
        timer = setTimeout(() => reject(new Error("timed out")), REDIS_TIMEOUT_MS);
      })
    ]);
  } catch (err) {
    skipUntil = Date.now() + COOLDOWN_MS;
    console.error("Redis unavailable, continuing without it:", err?.message || err);
    throw err;
  } finally {
    clearTimeout(timer);
  }
}
// Annotate the CommonJS export names for ESM import in node:
0 && (module.exports = {
  guarded,
  redis,
  redisReady
});
