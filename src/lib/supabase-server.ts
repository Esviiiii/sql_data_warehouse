import "server-only";
import { createClient } from "@supabase/supabase-js";

/** Server-only Supabase client using the secret (service role) key. Never import from client code. */
export function getSupabaseAdmin() {
  const url = process.env.NEXT_PUBLIC_SUPABASE_URL;
  const key = process.env.SUPABASE_SECRET_KEY ?? process.env.SUPABASE_SERVICE_ROLE_KEY;
  if (!url || !key) {
    throw new Error("Missing NEXT_PUBLIC_SUPABASE_URL or SUPABASE_SECRET_KEY environment variables.");
  }
  return createClient(url, key, { auth: { persistSession: false, autoRefreshToken: false } });
}
