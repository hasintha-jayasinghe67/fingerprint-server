#!/usr/bin/env node
/**
 * Creates special_events if possible and verifies writes.
 * Loads .env from fingerprint-server. Safe to re-run.
 */
import { readFileSync, existsSync } from "node:fs";
import { createClient } from "@supabase/supabase-js";
import { fileURLToPath } from "node:url";
import { dirname, resolve } from "node:path";

const root = resolve(dirname(fileURLToPath(import.meta.url)), "..");
const envPath = resolve(root, ".env");
if (existsSync(envPath)) {
  for (const line of readFileSync(envPath, "utf8").split("\n")) {
    const m = line.match(/^([A-Z0-9_]+)=(.*)$/);
    if (m && process.env[m[1]] === undefined) process.env[m[1]] = m[2];
  }
}

const url = process.env.SUPABASE_URL || process.env.NEXT_PUBLIC_SUPABASE_URL;
const key = process.env.SUPABASE_SERVICE_ROLE_KEY;
if (!url || !key) {
  console.error("Missing SUPABASE_URL or SUPABASE_SERVICE_ROLE_KEY");
  process.exit(1);
}

const supabase = createClient(url, key, {
  auth: { autoRefreshToken: false, persistSession: false },
});

const { error: readError } = await supabase
  .from("special_events")
  .select("id")
  .limit(1);

if (readError) {
  console.error("special_events is missing or unreadable:", readError.message);
  console.error("Run migrations/special-events.sql in the Supabase SQL editor.");
  process.exit(1);
}

const { data, error: insertError } = await supabase
  .from("special_events")
  .insert({
    name: "__schema_check__",
    start_at: "2099-01-01 00:00:00",
    end_at: "2099-01-01 00:01:00",
  })
  .select("id")
  .single();

if (insertError) {
  console.error("Could not insert a special_events row:", insertError.message);
  process.exit(1);
}

const { error: deleteError } = await supabase
  .from("special_events")
  .delete()
  .eq("id", data.id);

if (deleteError) {
  console.error(`Inserted id=${data.id} but failed to delete it:`, deleteError.message);
  process.exit(1);
}

console.log("special_events table is ready.");
