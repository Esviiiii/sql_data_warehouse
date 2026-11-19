# KMDW Document Upload

Next.js app for uploading CSV / JSON / TXT files into Supabase Storage, where the ETL pipeline picks them up.

## How uploads work
1. Browser → `POST /api/uploads` — validates name/size/type, returns a signed upload URL (server uses the secret key).
2. Browser uploads the file **directly** to Supabase Storage bucket `raw-uploads` (no Vercel 4.5 MB body limit; up to 50 MB).
3. Browser → `POST /api/uploads/complete` — confirms the object exists and inserts a row in `public.file_uploads` (`status = 'uploaded'`) for the ETL. If the table doesn't exist yet, the upload still succeeds.

## Setup
```bash
cp .env.example .env.local   # fill in the Supabase keys
npm install
npm run dev
```
Apply [supabase/migrations/0001_raw_uploads.sql](supabase/migrations/0001_raw_uploads.sql) in the Supabase SQL editor to create the bucket and the `file_uploads` table.

## Environment variables
| Name | Where |
|---|---|
| `NEXT_PUBLIC_SUPABASE_URL` | `https://riqxlyytrxzmuotkdtks.supabase.co` |
| `NEXT_PUBLIC_SUPABASE_PUBLISHABLE_KEY` | Supabase → Project Settings → API Keys (publishable / anon) |
| `SUPABASE_SECRET_KEY` | Supabase → Project Settings → API Keys (secret / service_role). Server only. |
