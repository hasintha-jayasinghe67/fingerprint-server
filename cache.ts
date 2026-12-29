import { createHash } from "crypto";
import { guarded, redis, redisReady } from "./redis";

/**
 * Redis cache for Supabase reads.
 *
 * It sits at the HTTP layer of supabase-js, so there are two clients:
 *   - invalidatingFetch: always hits Supabase. After any write it bumps the
 *     version of every table the write touched.
 *   - cachedFetch: serves GETs from Redis. Table versions are part of the
 *     key, so a bumped table's old entries can never be read again.
 *
 * It uses Upstash over HTTP because Vercel freezes idle instances, which
 * breaks long-lived Redis connections. For the same reason nothing is left
 * running after a response is sent.
 *
 * Redis is optional. If it is not configured, down, or over its monthly
 * quota, reads go straight to Supabase.
 */

/** Upper bound on staleness for changes made outside this server (SQL editor, cron). */
const TTL_SECONDS = Number(process.env.CACHE_TTL_SECONDS) || 300;
const PREFIX = "fp:";

/** Cacheable tables, each with the tables an ON DELETE rule also changes. */
const TABLES: Record<string, string[]> = {
    prefects: [
        "prefect_suspensions",
        "gate_attendance",
        "gate_sheet",
        "general_attendance_entries",
        "slot_attendance",
        "late_excusals",
        "leave_excuse_prefects",
        "tie_duty_members",
        "special_event_entries",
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
    special_event_entries: [],
};

/** Tables read by each read-only SQL function. */
const RPC_TABLES: Record<string, string[]> = {
    attendance_dates: [
        "attendance_records",
        "prefects",
        "special_events",
        "gate_attendance",
        "slot_attendance",
    ],
};

let batch: { keys: Set<string>; values: Promise<Map<string, string | null>> } | null = null;

/**
 * GET, merged with every other lookup made in the same tick into one MGET.
 * A page makes up to 11 reads at once and the free plan counts commands.
 */
async function lookup(key: string): Promise<string | null> {
    if (!batch) {
        const keys = new Set<string>();
        const values = new Promise<void>((resolve) => setImmediate(resolve)).then(async () => {
            batch = null;
            const list = [...keys];
            const found = await guarded(redis!.mget<(string | null)[]>(...list));
            return new Map(list.map((k, i) => [k, found[i]]));
        });
        batch = { keys, values };
    }
    batch.keys.add(key);
    return (await batch.values).get(key) ?? null;
}

type CachedResponse = { status: number; contentType: string; contentRange: string | null; body: string };

/** Tables whose version bump failed. Nothing is served from cache until they are bumped. */
const unbumped = new Set<string>();
const inFlight = new Map<string, Promise<CachedResponse>>();

async function flushBumps(): Promise<boolean> {
    if (!redis || unbumped.size === 0) return true;
    const tables = [...unbumped];
    // Cleared first so a bump added while we wait is not lost.
    unbumped.clear();
    try {
        await guarded(Promise.all(tables.map((table) => redis!.incr(`${PREFIX}v:${table}`))));
        return true;
    } catch {
        tables.forEach((table) => unbumped.add(table));
        return false;
    }
}

function parseUrl(input: RequestInfo | URL): URL {
    return new URL(input instanceof Request ? input.url : String(input));
}

/** Every table a read depends on, or null when it must not be cached. */
function tablesRead(url: URL): string[] | null {
    const path = url.pathname.replace(/^.*\/rest\/v1\//, "");
    if (path.startsWith("rpc/")) return RPC_TABLES[path.slice(4)] ?? null;
    if (!(path in TABLES)) return null;
    const embedded = (url.searchParams.get("select") || "").match(/\w+(?=\()/g) || [];
    if (embedded.some((table) => !(table in TABLES))) return null;
    return [...new Set([path, ...embedded])];
}

function toResponse(cached: CachedResponse): Response {
    const headers = new Headers({ "content-type": cached.contentType });
    if (cached.contentRange) headers.set("content-range", cached.contentRange);
    return new Response(cached.body, { status: cached.status, headers });
}

export const invalidatingFetch: typeof fetch = async (input, init) => {
    const method = (init?.method || "GET").toUpperCase();
    const table = parseUrl(input).pathname.replace(/^.*\/rest\/v1\//, "");
    if (!redis || method === "GET" || method === "HEAD" || !(table in TABLES)) {
        return fetch(input, init);
    }

    let rejected = false;
    try {
        const response = await fetch(input, init);
        rejected = response.status >= 400 && response.status < 500;
        return response;
    } finally {
        // A timeout or 5xx may still have committed, so only a clean 4xx skips this.
        if (!rejected) {
            unbumped.add(table);
            if (method === "DELETE") TABLES[table].forEach((child) => unbumped.add(child));
            await flushBumps();
        }
    }
};

export const cachedFetch: typeof fetch = async (input, init) => {
    const method = (init?.method || "GET").toUpperCase();
    const url = parseUrl(input);
    const tables = method === "GET" ? tablesRead(url) : null;
    if (!redis || !tables || !redisReady() || !(await flushBumps())) {
        return fetch(input, init);
    }

    let key: string;
    try {
        const versions = await Promise.all(tables.map((table) => lookup(`${PREFIX}v:${table}`)));
        const headers = new Headers(init?.headers);
        const identity = [
            url.href,
            headers.get("accept"),
            headers.get("range"),
            headers.get("prefer"),
            ...tables.map((table, i) => `${table}=${versions[i] ?? 0}`),
        ].join("\n");
        key = `${PREFIX}q:${createHash("sha256").update(identity).digest("hex")}`;
        const hit = await lookup(key);
        if (hit) return toResponse(JSON.parse(hit));
    } catch {
        return fetch(input, init);
    }

    // Identical concurrent misses (several open dashboards) share one query.
    let pending = inFlight.get(key);
    if (!pending) {
        pending = (async () => {
            const response = await fetch(input, init);
            const result: CachedResponse = {
                status: response.status,
                contentType: response.headers.get("content-type") || "application/json",
                contentRange: response.headers.get("content-range"),
                body: await response.text(),
            };
            // Never cache errors.
            if (response.ok) {
                await guarded(redis.set(key, JSON.stringify(result), { ex: TTL_SECONDS })).catch(() => {});
            }
            return result;
        })().finally(() => inFlight.delete(key));
        inFlight.set(key, pending);
    }
    return toResponse(await pending);
};
