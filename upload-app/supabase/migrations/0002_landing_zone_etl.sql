-- Landing zone + bronze loader for uploaded files.
--
-- Flow:  Storage (raw-uploads)  →  landing.raw_records (1 jsonb row per record)  →  bronze.<table>
--
-- The worker (upload-app /api/etl/run) claims an upload, parses the file, lands its records
-- with public.etl_land_batch, then calls public.etl_finish_upload, which routes the file to a
-- bronze table by file name and loads it in a single transaction.
--
-- Run after 0001_raw_uploads.sql and after the bronze tables exist (scripts/ddl_bronze_layer).

create schema if not exists landing;
revoke all on schema landing from public, anon, authenticated;

-- ---------------------------------------------------------------------------
-- Upload registry: extra bookkeeping columns + new 'landed' status
--   uploaded → processing → processed  (loaded into bronze)
--                         → landed     (kept in landing only: no bronze route for this file)
--                         → failed     (see error; set status back to 'uploaded' to retry)
-- ---------------------------------------------------------------------------
alter table public.file_uploads
  add column if not exists target_table text,
  add column if not exists rows_landed  integer,
  add column if not exists rows_loaded  integer,
  add column if not exists attempts     integer not null default 0,
  add column if not exists started_at   timestamptz;

alter table public.file_uploads drop constraint if exists file_uploads_status_check;
alter table public.file_uploads add constraint file_uploads_status_check
  check (status in ('uploaded', 'processing', 'landed', 'processed', 'failed'));

-- ---------------------------------------------------------------------------
-- Routing: which bronze table a file goes to, matched on its original file name
-- ---------------------------------------------------------------------------
create table if not exists landing.dataset_routes (
  dataset      text primary key,
  file_pattern text not null,              -- case-insensitive regex on file_uploads.original_name
  target_table text,                       -- table in schema bronze; null = keep in landing only
  load_mode    text not null default 'append'
               check (load_mode in ('append', 'replace')),  -- replace = delete bronze rows first
  priority     integer not null default 100                 -- lower wins when several match
);

insert into landing.dataset_routes (dataset, file_pattern, target_table, load_mode, priority) values
  -- No bronze tables yet for these: land them so they're queryable, load later.
  ('kafka_messages',      '(kafka|status|message)',              null,                  'append',  10),
  ('dim_date',            '^dim[_ -]?date',                      null,                  'append',  10),
  -- Reference data arrives as full snapshots; sales arrive in numbered batches (…_001.csv).
  ('airlines',            '^airlines?([^a-z]|$)',                'airlines',            'replace', 100),
  ('airports',            '^airports?([^a-z]|$)',                'airports',            'replace', 100),
  ('flights',             '^flights?([^a-z]|$)',                 'flights',             'replace', 100),
  ('passengers',          '^passengers?([^a-z]|$)',              'passengers',          'replace', 100),
  ('corporate_sales',     '^corporate[_ -]?sales',               'corporate_sales',     'append',  100),
  ('travel_agency_sales', '^travel[_ -]?agency[_ -]?sales',      'travel_agency_sales', 'append',  100)
on conflict (dataset) do nothing;

-- ---------------------------------------------------------------------------
-- Landing tables
-- ---------------------------------------------------------------------------
create table if not exists landing.raw_records (
  upload_id uuid    not null references public.file_uploads (id) on delete cascade,
  row_num   integer not null,               -- 1-based position in the source file
  record    jsonb   not null,               -- {column/field name: raw value}
  primary key (upload_id, row_num)
);

create table if not exists landing.bronze_loads (
  id              bigserial primary key,
  upload_id       uuid not null references public.file_uploads (id) on delete cascade,
  target_table    text not null,
  load_mode       text not null,
  rows_loaded     integer not null,
  matched_columns text[] not null,          -- bronze columns filled from the file
  unmatched_keys  text[] not null,          -- file columns with no bronze column (ignored)
  loaded_at       timestamptz not null default now()
);
create index if not exists bronze_loads_upload_idx on landing.bronze_loads (upload_id);

alter table landing.dataset_routes enable row level security;
alter table landing.raw_records    enable row level security;
alter table landing.bronze_loads   enable row level security;

-- ---------------------------------------------------------------------------
-- Worker API (called over PostgREST RPC with the service-role key)
-- ---------------------------------------------------------------------------

-- Claim the oldest waiting upload (or one stuck in 'processing' from a crashed run).
create or replace function public.etl_claim_upload(
  p_stale_after  interval default interval '15 minutes',
  p_max_attempts integer  default 3
) returns setof public.file_uploads
language plpgsql security definer set search_path = '' as $$
declare
  v_row public.file_uploads;
begin
  update public.file_uploads
     set status = 'failed',
         error  = coalesce(error, format('Worker did not finish after %s attempts', attempts))
   where status = 'processing'
     and started_at < now() - p_stale_after
     and attempts >= p_max_attempts;

  update public.file_uploads f
     set status = 'processing', attempts = f.attempts + 1, started_at = now(), error = null
   where f.id = (
     select u.id from public.file_uploads u
      where u.status = 'uploaded'
         or (u.status = 'processing' and (u.started_at is null or u.started_at < now() - p_stale_after))
      order by u.created_at
      limit 1
      for update skip locked)
  returning f.* into v_row;

  if v_row.id is null then
    return;
  end if;

  -- A retry starts from a clean slate.
  delete from landing.raw_records where upload_id = v_row.id;
  return next v_row;
end $$;

-- Append one batch of parsed records (a JSON array of objects) to the landing zone.
create or replace function public.etl_land_batch(
  p_upload_id uuid,
  p_first_row integer,
  p_records   jsonb
) returns integer
language plpgsql security definer set search_path = '' as $$
declare
  v_count integer;
begin
  if not exists (select 1 from public.file_uploads where id = p_upload_id and status = 'processing') then
    raise exception 'Upload % is not being processed', p_upload_id;
  end if;
  if jsonb_typeof(p_records) <> 'array' then
    raise exception 'p_records must be a JSON array';
  end if;

  insert into landing.raw_records (upload_id, row_num, record)
  select p_upload_id, p_first_row + (e.ord - 1)::integer, e.value
    from jsonb_array_elements(p_records) with ordinality as e (value, ord)
  on conflict (upload_id, row_num) do update set record = excluded.record;

  get diagnostics v_count = row_count;
  return v_count;
end $$;

-- Route the landed upload to its bronze table and load it (all-or-nothing).
-- File columns are matched to bronze columns ignoring case and punctuation,
-- so "AirlineKey", "airline_key" and "Airline Key" all fill bronze column airline_key.
create or replace function public.etl_finish_upload(p_upload_id uuid)
returns jsonb
language plpgsql security definer set search_path = '' as $$
declare
  v_upload    public.file_uploads;
  v_route     landing.dataset_routes;
  v_target    regclass;
  v_landed    integer;
  v_keys      text[];
  v_key       text;
  v_cols      text[] := '{}';
  v_exprs     text[] := '{}';
  v_used_keys text[] := '{}';
  v_loaded    integer;
  c           record;
begin
  select * into v_upload from public.file_uploads where id = p_upload_id for update;
  if v_upload.id is null then
    raise exception 'Upload % not found', p_upload_id;
  end if;

  select count(*) into v_landed from landing.raw_records where upload_id = p_upload_id;

  select * into v_route
    from landing.dataset_routes r
   where v_upload.original_name ~* r.file_pattern
   order by r.priority, r.dataset
   limit 1;

  -- No bronze destination: the records stay in the landing zone.
  if v_route.dataset is null or v_route.target_table is null then
    update public.file_uploads
       set status = 'landed', rows_landed = v_landed, rows_loaded = null,
           target_table = null, processed_at = now(), error = null
     where id = p_upload_id;
    return jsonb_build_object(
      'status', 'landed', 'rows_landed', v_landed, 'dataset', v_route.dataset,
      'reason', case when v_route.dataset is null
                     then 'No entry in landing.dataset_routes matches this file name'
                     else format('Dataset %s has no bronze table yet', v_route.dataset) end);
  end if;

  v_target := to_regclass(format('bronze.%I', v_route.target_table));
  if v_target is null then
    raise exception 'Route % points to bronze.%, which does not exist', v_route.dataset, v_route.target_table;
  end if;

  select coalesce(array_agg(distinct k.key), '{}') into v_keys
    from landing.raw_records r, jsonb_object_keys(r.record) as k (key)
   where r.upload_id = p_upload_id;

  for c in
    select a.attname::text as col, format_type(a.atttypid, a.atttypmod) as typ
      from pg_attribute a
     where a.attrelid = v_target and a.attnum > 0 and not a.attisdropped
       and a.attgenerated = '' and a.attidentity = ''
     order by a.attnum
  loop
    select k into v_key
      from unnest(v_keys) as k
     where lower(regexp_replace(k, '[^a-zA-Z0-9]', '', 'g'))
         = lower(regexp_replace(c.col, '[^a-zA-Z0-9]', '', 'g'))
     order by (k = c.col) desc
     limit 1;
    if v_key is not null then
      v_cols      := v_cols || quote_ident(c.col);
      v_exprs     := v_exprs || format(
        '(case when btrim(r.record->>%1$L) = %2$L then null else r.record->>%1$L end)::%3$s',
        v_key, '', c.typ);
      v_used_keys := v_used_keys || v_key;
    end if;
  end loop;

  if cardinality(v_cols) = 0 then
    raise exception 'None of the file columns (%) match the columns of %', array_to_string(v_keys, ', '), v_target;
  end if;

  if v_route.load_mode = 'replace' then
    execute format('delete from %s', v_target);
  end if;

  execute format(
    'insert into %s (%s) select %s from landing.raw_records r where r.upload_id = $1 order by r.row_num',
    v_target, array_to_string(v_cols, ', '), array_to_string(v_exprs, ', '))
  using p_upload_id;
  get diagnostics v_loaded = row_count;

  insert into landing.bronze_loads (upload_id, target_table, load_mode, rows_loaded, matched_columns, unmatched_keys)
  values (p_upload_id, v_target::text, v_route.load_mode, v_loaded,
          v_cols,
          coalesce((select array_agg(k order by k) from unnest(v_keys) k where k <> all (v_used_keys)), '{}'));

  update public.file_uploads
     set status = 'processed', rows_landed = v_landed, rows_loaded = v_loaded,
         target_table = v_target::text, processed_at = now(), error = null
   where id = p_upload_id;

  return jsonb_build_object(
    'status', 'processed', 'target_table', v_target::text, 'load_mode', v_route.load_mode,
    'rows_landed', v_landed, 'rows_loaded', v_loaded);
end $$;

-- Record a failure. Landed records are kept for debugging; set status = 'uploaded' to retry.
create or replace function public.etl_fail_upload(p_upload_id uuid, p_error text)
returns void
language sql security definer set search_path = '' as $$
  update public.file_uploads
     set status = 'failed', error = left(p_error, 2000), processed_at = now()
   where id = p_upload_id;
$$;

revoke all on function public.etl_claim_upload(interval, integer)        from public, anon, authenticated;
revoke all on function public.etl_land_batch(uuid, integer, jsonb)       from public, anon, authenticated;
revoke all on function public.etl_finish_upload(uuid)                    from public, anon, authenticated;
revoke all on function public.etl_fail_upload(uuid, text)                from public, anon, authenticated;
grant execute on function public.etl_claim_upload(interval, integer)     to service_role;
grant execute on function public.etl_land_batch(uuid, integer, jsonb)    to service_role;
grant execute on function public.etl_finish_upload(uuid)                 to service_role;
grant execute on function public.etl_fail_upload(uuid, text)             to service_role;
