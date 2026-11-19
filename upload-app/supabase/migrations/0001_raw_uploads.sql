-- Minimal storage needed for the upload page. The ETL schema will be added later.

-- Private bucket for raw uploaded files (50 MB limit, CSV/JSON/TXT only)
insert into storage.buckets (id, name, public, file_size_limit, allowed_mime_types)
values ('raw-uploads', 'raw-uploads', false, 52428800,
        array['text/csv', 'application/json', 'text/plain'])
on conflict (id) do nothing;

-- Registry of uploads; the ETL picks up rows with status = 'uploaded'
create table if not exists public.file_uploads (
  id            uuid primary key default gen_random_uuid(),
  bucket        text not null,
  storage_path  text not null unique,
  original_name text not null,
  file_type     text not null check (file_type in ('csv', 'json', 'txt')),
  content_type  text,
  size_bytes    bigint,
  status        text not null default 'uploaded'
                check (status in ('uploaded', 'processing', 'processed', 'failed')),
  error         text,
  created_at    timestamptz not null default now(),
  processed_at  timestamptz
);

create index if not exists file_uploads_status_idx on public.file_uploads (status, created_at);

-- Only the server (secret key) touches this table; no public policies.
alter table public.file_uploads enable row level security;

-- New tables aren't exposed to the Data API automatically; grant the server role explicitly.
grant select, insert, update, delete on public.file_uploads to service_role;
