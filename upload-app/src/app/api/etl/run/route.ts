import { runEtl } from "@/lib/etl/worker";

// Large files take a while to land; leave headroom under the 300 s function limit.
export const maxDuration = 300;

/**
 * Runs the pipeline: new Kafka flight-status messages and every waiting upload into bronze, then the
 * silver/quarantine and gold refresh.
 * Called by Vercel Cron (GET, sends `Authorization: Bearer $CRON_SECRET`) or manually:
 *   curl -X POST -H "Authorization: Bearer $CRON_SECRET" https://<app>/api/etl/run
 * Add `?full=1` to re-run every silver and gold step even when no upload is waiting.
 */
async function handle(request: Request) {
  const secret = process.env.CRON_SECRET;
  if (!secret) {
    if (process.env.NODE_ENV === "production") {
      return Response.json({ error: "CRON_SECRET is not configured." }, { status: 503 });
    }
  } else if (request.headers.get("authorization") !== `Bearer ${secret}`) {
    return Response.json({ error: "Unauthorized." }, { status: 401 });
  }

  try {
    const full = new URL(request.url).searchParams.get("full") === "1";
    const { stream, uploads, refreshes } = await runEtl({ budgetMs: 240_000, full, stream: true });
    return Response.json(
      { processed: uploads.length, stream, uploads, refreshes },
      { headers: { "Cache-Control": "no-store" } },
    );
  } catch (err) {
    const message = err instanceof Error ? err.message : "ETL run failed.";
    console.error("[etl] run failed", err);
    return Response.json({ error: message }, { status: 500 });
  }
}

export const GET = handle;
export const POST = handle;
