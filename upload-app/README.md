# KMDW Document Upload

Next.js app for uploading CSV / JSON / TXT files into Supabase Storage, where the ETL pipeline picks them up.

## How uploads work
1. Browser → `POST /api/uploads` — validates name/size/type, returns a signed upload URL (server uses the secret key).
2. Browser uploads the file **directly** to Supabase Storage bucket `raw-uploads` (no Vercel 4.5 MB body limit; up to 50 MB).
3. Browser → `POST /api/uploads/complete` — confirms the object exists and inserts a row in `public.file_uploads` (`status = 'uploaded'`) for the ETL. If the table doesn't exist yet, the upload still succeeds.

## ETL: landing zone → bronze
After an upload is registered, the worker ([src/lib/etl/worker.ts](src/lib/etl/worker.ts)) runs in the background (`after()`), and once a day via Vercel Cron as a safety net:

1. `etl_claim_upload()`: takes the oldest `uploaded` file (or one stuck in `processing` > 15 min; gives up after 3 attempts).
2. Downloads and parses it ([src/lib/etl/parse.ts](src/lib/etl/parse.ts)): CSV (auto delimiter), JSON / NDJSON, TXT.
3. `etl_land_batch()`: writes one jsonb row per record to **`landing.raw_records`** in batches of 2000.
4. `etl_finish_upload()`: picks the bronze table from **`landing.dataset_routes`** (regex on the file name), matches file columns to bronze columns ignoring case/punctuation (`AirlineKey` → `airline_key`), casts to the column types and inserts, all in one transaction. `replace` routes delete the bronze table's rows first; `append` routes add to it.

Resulting `file_uploads.status`: `processed` (in bronze), `landed` (no bronze route: stays in landing), or `failed` (see `error`).
Each load is logged in `landing.bronze_loads` with matched columns and ignored file columns.

```sql
-- retry a failed upload
update public.file_uploads set status = 'uploaded' where id = '<id>';
-- route a new kind of file
insert into landing.dataset_routes (dataset, file_pattern, target_table, load_mode)
values ('dim_date', '^dim[_ -]?date', 'dim_date', 'replace')
on conflict (dataset) do update set target_table = excluded.target_table;
```
Run the worker by hand: `curl -X POST -H "Authorization: Bearer $CRON_SECRET" https://<app>/api/etl/run`.

## Setup
```bash
cp .env.example .env.local   # fill in the Supabase keys
npm install
npm run dev
```
In the Supabase SQL editor, apply in order:
1. [supabase/migrations/0001_raw_uploads.sql](supabase/migrations/0001_raw_uploads.sql): bucket + `file_uploads` table.
2. [supabase/migrations/0002_landing_zone_etl.sql](supabase/migrations/0002_landing_zone_etl.sql): `landing` schema + ETL functions (needs the bronze tables from `scripts/ddl_bronze_layer`).

## Environment variables
| Name | Where |
|---|---|
| `NEXT_PUBLIC_SUPABASE_URL` | `https://riqxlyytrxzmuotkdtks.supabase.co` |
| `NEXT_PUBLIC_SUPABASE_PUBLISHABLE_KEY` | Supabase → Project Settings → API Keys (publishable / anon) |
| `SUPABASE_SECRET_KEY` | Supabase → Project Settings → API Keys (secret / service_role). Server only. |
| `CRON_SECRET` | Any long random string. Protects `/api/etl/run` (Vercel Cron sends it automatically). |
