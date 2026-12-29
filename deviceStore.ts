import { guarded, redis, redisReady } from "./redis";

/**
 * Fingerprint device state, shared by every server instance through Redis:
 * which devices are connected, commands waiting for them, and their replies.
 *
 * If Redis is missing, down or over quota, this falls back to the memory of
 * one instance. That is unreliable on Vercel but better than failing.
 *
 * The free Upstash plan counts commands and a device polls every ~10 seconds
 * (~260,000 times a month), so an idle poll must cost no more than one.
 */

export type Device = { serialNumber: string; lastSeen: Date; ip?: string };
export type QueuedCommand = { id: number; command: string };
export type DeviceUser = { PIN: string; Name?: string; [key: string]: string | undefined };
export type CommandResult = {
    deviceSN: string;
    id: string;
    command: string;
    /** Original queued command text when known (e.g. DATA UPDATE SMS …). */
    queuedCommand?: string;
    returnCode: string;
    cmd: string;
    body?: string;
    at: string;
};

const DEVICES = "fp:devices";
const COMMAND_ID = "fp:cmd:id";
const RESULTS = "fp:cmd:results";
const USERS = "fp:device-users";
const queueKey = (sn: string) => `fp:cmd:queue:${sn}`;
const sentKey = (id: number | string) => `fp:cmd:sent:${id}`;
const uploadsKey = (sn: string) => `fp:device-uploads:${sn}`;
const exportKey = (sn: string) => `fp:device-export:${sn}`;

/** Must stay well under the 90s after which the dashboard shows a device offline. */
const HEARTBEAT_MS = 60_000;
const DEVICE_TTL_MS = 24 * 3600_000;
const QUEUE_TTL_SECONDS = 24 * 3600;
const MAX_RESULTS = 50;

// Fallback state, used only while Redis is not.
const local = {
    devices: new Map<string, Device>(),
    queues: new Map<string, QueuedCommand[]>(),
    sent: new Map<string, string>(),
    results: [] as CommandResult[],
    users: new Map<string, DeviceUser>(),
    uploads: new Map<string, DeviceUser[]>(),
    exporting: new Set<string>(),
    // Far above the Redis counter so the two can't be confused.
    commandId: 5_000_000,
};
const lastHeartbeat = new Map<string, number>();

/** Run against Redis, or use the fallback when Redis is unavailable. */
async function shared<T>(run: (r: NonNullable<typeof redis>) => Promise<T>, fallback: () => T): Promise<T> {
    if (!redis || !redisReady()) return fallback();
    try {
        return await guarded(run(redis));
    } catch {
        return fallback();
    }
}

/** HGETALL as [field, value] pairs. With decoding off, the client returns one flat array. */
async function readHash(key: string): Promise<[string, string][]> {
    const flat = await shared(
        async (r) => ((await r.hgetall(key)) ?? []) as unknown as string[],
        () => []
    );
    return flat.flatMap((field, i) => (i % 2 === 0 ? [[field, flat[i + 1]] as [string, string]] : []));
}

// ---------------------------------------------------------
// Devices
// ---------------------------------------------------------

/** Record that a device just contacted us. */
export async function touchDevice(sn: string, ip?: string): Promise<void> {
    if (!sn) return;
    const now = Date.now();
    local.devices.set(sn, { serialNumber: sn, lastSeen: new Date(now), ip });
    if (now - (lastHeartbeat.get(sn) ?? 0) < HEARTBEAT_MS) return;
    await shared(
        async (r) => {
            await r.hset(DEVICES, { [sn]: JSON.stringify({ lastSeen: now, ip }) });
            lastHeartbeat.set(sn, now);
        },
        () => undefined
    );
}

/** Devices seen in the last day, most recently seen first. */
export async function listDevices(): Promise<Device[]> {
    const merged = new Map<string, Device>();
    for (const [sn, value] of await readHash(DEVICES)) {
        const { lastSeen, ip } = JSON.parse(value);
        merged.set(sn, { serialNumber: sn, lastSeen: new Date(lastSeen), ip });
    }
    // This instance may have a fresher sighting than the last heartbeat.
    for (const [sn, device] of local.devices) {
        const other = merged.get(sn);
        if (!other || other.lastSeen < device.lastSeen) merged.set(sn, device);
    }
    return [...merged.values()]
        .filter((d) => Date.now() - d.lastSeen.getTime() < DEVICE_TTL_MS)
        .sort((a, b) => b.lastSeen.getTime() - a.lastSeen.getTime());
}

// ---------------------------------------------------------
// Command queue
// ---------------------------------------------------------

/** Queue commands in order and return their ids. */
export async function queueCommands(sn: string, commands: string[]): Promise<number[]> {
    if (commands.length === 0) return [];
    const entries = await shared(
        async (r) => {
            const last = await r.incrby(COMMAND_ID, commands.length);
            const list = commands.map((command, i) => ({
                id: last - commands.length + 1 + i,
                command,
            }));
            const [first, ...rest] = list.map((entry) => JSON.stringify(entry));
            await r.rpush(queueKey(sn), first, ...rest);
            // Not worth undoing the queueing if only the expiry fails.
            await r.expire(queueKey(sn), QUEUE_TTL_SECONDS).catch(() => 0);
            return list;
        },
        () => {
            const list = commands.map((command) => ({ id: ++local.commandId, command }));
            local.queues.set(sn, [...(local.queues.get(sn) || []), ...list]);
            return list;
        }
    );
    for (const { id, command } of entries) {
        console.log(`\nCommand queued:\nDevice : ${sn}\nID     : ${id}\nCommand: ${command}`);
    }
    return entries.map((entry) => entry.id);
}

/** Take the next command for a device. One Redis command when the queue is empty. */
export async function nextCommand(sn: string): Promise<QueuedCommand | null> {
    const queue = local.queues.get(sn);
    const waiting = queue?.shift();
    if (waiting) {
        local.sent.set(String(waiting.id), waiting.command);
        return waiting;
    }
    const raw = await shared((r) => r.lpop<string>(queueKey(sn)), () => null);
    if (!raw) return null;
    const entry = JSON.parse(raw) as QueuedCommand;
    // Remembered so the device's reply can be matched to the command.
    await shared(
        async (r) => void (await r.set(sentKey(entry.id), entry.command, { ex: 3600 })),
        () => void local.sent.set(String(entry.id), entry.command)
    );
    return entry;
}

export async function waitingCommands(sn: string): Promise<QueuedCommand[]> {
    const saved = await shared((r) => r.lrange<string>(queueKey(sn), 0, -1), () => []);
    return [...(local.queues.get(sn) || []), ...saved.map((raw) => JSON.parse(raw))];
}

/** Drop waiting commands for one device, or all of them. Returns the count per device. */
export async function clearQueues(sn?: string): Promise<Map<string, number>> {
    const known = sn
        ? [sn]
        : [
              ...new Set([
                  ...local.queues.keys(),
                  ...(await shared((r) => r.hkeys(DEVICES), () => [] as string[])),
              ]),
          ];
    const cleared = new Map<string, number>();
    for (const device of known) {
        const removed = await shared(
            // One atomic command, so nothing queued meanwhile is lost uncounted.
            (r) => r.lpop<string[]>(queueKey(device), 100_000),
            () => null
        );
        const count = (local.queues.get(device)?.length ?? 0) + (removed?.length ?? 0);
        local.queues.delete(device);
        if (sn || count > 0) cleared.set(device, count);
    }
    return cleared;
}

// ---------------------------------------------------------
// Command results
// ---------------------------------------------------------

/** Store a device's reply and return it with the command it answers. */
export async function saveResult(result: CommandResult): Promise<CommandResult> {
    const sent =
        local.sent.get(result.id) ??
        (await shared((r) => r.getdel<string>(sentKey(result.id)), () => null));
    local.sent.delete(result.id);
    const full = { ...result, queuedCommand: sent ?? undefined };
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

/** Most recent replies, newest first. */
export async function recentResults(): Promise<CommandResult[]> {
    const saved = await shared((r) => r.lrange<string>(RESULTS, 0, MAX_RESULTS - 1), () => []);
    return [...local.results, ...saved.map((raw) => JSON.parse(raw) as CommandResult)]
        .sort((a, b) => b.at.localeCompare(a.at))
        .slice(0, MAX_RESULTS);
}

// ---------------------------------------------------------
// Users stored on the device
// ---------------------------------------------------------

/** Keep only what the app shows; device passwords and card numbers stay out of Redis. */
const publicUser = (user: DeviceUser): DeviceUser => ({
    PIN: user.PIN,
    Name: user.Name,
    Pri: user.Pri ?? user.Privilege,
});

/** Remember users a device sent. `uploadedBy` also collects them for a CSV export. */
export async function saveDeviceUsers(list: DeviceUser[], uploadedBy?: string): Promise<void> {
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
                local.uploads.set(uploadedBy, [...(local.uploads.get(uploadedBy) || []), ...users]);
            }
        }
    );
}

export async function getDeviceUser(pin: string): Promise<DeviceUser | null> {
    const raw = await shared((r) => r.hget<string>(USERS, pin), () => null);
    return raw ? JSON.parse(raw) : local.users.get(pin) ?? null;
}

export async function listDeviceUsers(): Promise<Map<string, DeviceUser>> {
    const users = new Map(local.users);
    for (const [pin, raw] of await readHash(USERS)) users.set(pin, JSON.parse(raw));
    return users;
}

/** Call when a PIN is renamed or removed, so its old name is not used again. */
export async function forgetDeviceUser(pin: string): Promise<void> {
    local.users.delete(pin);
    await shared((r) => r.hdel(USERS, pin), () => 0);
}

/** Start collecting uploads for an export. False if one is already running. */
export async function beginUserExport(sn: string): Promise<boolean> {
    if (local.exporting.has(sn)) return false;
    const started = await shared(
        async (r) => {
            if (!(await r.set(exportKey(sn), "1", { nx: true, ex: 60 }))) return false;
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

export async function endUserExport(sn: string): Promise<void> {
    local.exporting.delete(sn);
    local.uploads.delete(sn);
    await shared((r) => r.del(exportKey(sn), uploadsKey(sn)), () => 0);
}

export async function countUploads(sn: string): Promise<number> {
    const saved = await shared((r) => r.llen(uploadsKey(sn)), () => 0);
    return saved + (local.uploads.get(sn)?.length ?? 0);
}

export async function getUploads(sn: string): Promise<DeviceUser[]> {
    const saved = await shared((r) => r.lrange<string>(uploadsKey(sn), 0, -1), () => []);
    return [...(local.uploads.get(sn) || []), ...saved.map((raw) => JSON.parse(raw))];
}
