import { Redis } from "@upstash/redis";

const REDIS_TIMEOUT_MS = 1000;
/** After a failure, leave Redis alone for a while instead of slowing every request. */
const COOLDOWN_MS = 30_000;

// The Vercel Marketplace integration sets the KV_* names.
const redisUrl = process.env.UPSTASH_REDIS_REST_URL || process.env.KV_REST_API_URL;
const redisToken = process.env.UPSTASH_REDIS_REST_TOKEN || process.env.KV_REST_API_TOKEN;
export const redis =
    redisUrl && redisToken
        ? new Redis({
              url: redisUrl,
              token: redisToken,
              automaticDeserialization: false,
              retry: { retries: 1, backoff: () => 100 },
          })
        : null;
if (!redis) console.log("Upstash Redis not configured: no caching, and device state is kept in memory");

let skipUntil = 0;

/** False for a while after Redis fails. */
export const redisReady = () => Date.now() >= skipUntil;

/** Bounds a Redis call and starts the cooldown if it fails. */
export async function guarded<T>(call: Promise<T>): Promise<T> {
    let timer: NodeJS.Timeout | undefined;
    try {
        return await Promise.race([
            call,
            new Promise<never>((_, reject) => {
                timer = setTimeout(() => reject(new Error("timed out")), REDIS_TIMEOUT_MS);
            }),
        ]);
    } catch (err: any) {
        skipUntil = Date.now() + COOLDOWN_MS;
        console.error("Redis unavailable, continuing without it:", err?.message || err);
        throw err;
    } finally {
        clearTimeout(timer);
    }
}
