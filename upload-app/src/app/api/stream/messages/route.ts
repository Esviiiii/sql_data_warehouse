import type { FlightStatusMessage, FlightStatusMessagesPage } from "@/lib/stream-status";
import { getSupabaseAdmin } from "@/lib/supabase-server";

const PAGE_SIZE = 50;
const MAX_BIGINT = BigInt("9223372036854775807");

export async function GET(request: Request) {
  const before = new URL(request.url).searchParams.get("before");
  if (before !== null && (!/^[1-9]\d{0,18}$/.test(before) || BigInt(before) > MAX_BIGINT)) {
    return Response.json({ error: "Invalid message cursor." }, { status: 400 });
  }

  try {
    const { data, error } = await getSupabaseAdmin().rpc("etl_flight_status_messages", {
      p_before: before,
      p_limit: PAGE_SIZE + 1,
    });
    if (error) throw error;

    const rows = data as FlightStatusMessage[];
    const messages = rows.slice(0, PAGE_SIZE);
    const body: FlightStatusMessagesPage = {
      messages,
      nextCursor: rows.length > PAGE_SIZE ? messages[PAGE_SIZE - 1].event_seq : null,
    };
    return Response.json(body, { headers: { "Cache-Control": "no-store" } });
  } catch (error) {
    console.error("flight status messages failed", error);
    return Response.json({ error: "Could not load flight status messages." }, { status: 500 });
  }
}
