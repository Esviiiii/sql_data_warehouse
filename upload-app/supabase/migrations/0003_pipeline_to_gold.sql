-- Automatic pipeline from an uploaded file to the Gold layer.
--
--   upload → landing → bronze ──► silver + quarantine ──► gold
--            (0002)    (lineage)   (existing procedures)   (scripts/gold_layer.sql)
--
-- 1. etl_finish_upload now stamps every bronze row with its lineage (audit.load_batches batch,
--    file name, line number) and marks the upload pipeline_status = 'pending'.
-- 2. landing.pipeline_steps lists the silver and gold steps in dependency order.
-- 3. The worker (upload-app src/lib/etl/worker.ts) drives a refresh run:
--      etl_start_refresh  → claims every pending upload, returns the steps to run
--      etl_run_step       → one call per step (each its own transaction, well under the API timeout)
--      etl_finish_refresh → records the outcome on the run and on each upload
--    A run starts at the earliest step any of its uploads affects: a new flights file re-runs
--    flights and everything after it (sales validate against flights), then gold.
--
-- Run after 0002_landing_zone_etl.sql, scripts/silver_data_quality_fixes.sql and scripts/gold_layer.sql.

-- ---------------------------------------------------------------------------
-- Upload registry: pipeline progress after bronze
--   pipeline_status: pending → running → succeeded | failed
--                    skipped  (the file stayed in landing: nothing downstream to refresh)
-- ---------------------------------------------------------------------------
alter table public.file_uploads
  add column if not exists dataset              text,
  add column if not exists batch_id             bigint,
  add column if not exists pipeline_status      text,
  add column if not exists pipeline_run_id      bigint,
  add column if not exists rows_rejected        integer,   -- rows of this file in quarantine
  add column if not exists pipeline_error       text,
  add column if not exists pipeline_finished_at timestamptz;

alter table public.file_uploads drop constraint if exists file_uploads_pipeline_status_check;
alter table public.file_uploads add constraint file_uploads_pipeline_status_check
  check (pipeline_status in ('pending', 'running', 'succeeded', 'failed', 'skipped'));

create index if not exists file_uploads_pipeline_idx on public.file_uploads (pipeline_status, created_at);

-- ---------------------------------------------------------------------------
-- Pipeline definition
-- ---------------------------------------------------------------------------
create table if not exists landing.pipeline_steps (
  step            text    primary key,
  seq             integer not null unique,  -- run order
  dataset         text,                     -- an upload of this dataset starts the run here; null = always runs
  commands        text[]  not null,         -- executed in order, in one transaction
  rows_table      text,                     -- reported row count after the step
  quarantine_table text,                    -- reported open quarantine rows after the step
  invalid_rows_fn text                      -- quarantine.get_invalid_<x>(): counts one upload's rejected rows
);
alter table landing.pipeline_steps enable row level security;

insert into landing.pipeline_steps (step, seq, dataset, commands, rows_table, quarantine_table, invalid_rows_fn) values
  ('silver_airports', 10, 'airports',
   array['call silver.load_airports()'],
   'silver.airports_clean', null, null),
  ('silver_airlines', 20, 'airlines',
   array['call silver.load_airlines()', 'call quarantine.load_invalid_airlines()',
         'call silver.apply_airline_overrides()'],
   'silver.airlines_clean', 'quarantine.airlines', 'quarantine.get_invalid_airlines'),
  ('silver_flights', 30, 'flights',
   array['call silver.load_flights()', 'call quarantine.load_invalid_flights()'],
   'silver.flights_clean', 'quarantine.flights', 'quarantine.get_invalid_flights'),
  ('silver_passengers', 40, 'passengers',
   array['call silver.load_passengers()', 'call quarantine.load_invalid_passengers()'],
   'silver.passengers_clean', 'quarantine.passengers', 'quarantine.get_invalid_passengers'),
  ('silver_corporate_sales', 50, 'corporate_sales',
   array['call silver.load_corporate_sales()', 'call quarantine.load_invalid_corporate_sales()'],
   'silver.corporate_sales_clean', 'quarantine.corporate_sales', 'quarantine.get_invalid_corporate_sales'),
  ('silver_travel_agency_sales', 60, 'travel_agency_sales',
   array['call silver.load_travel_agency_sales()', 'call quarantine.load_invalid_travel_agency_sales()'],
   'silver.travel_agency_sales_clean', 'quarantine.travel_agency_sales', 'quarantine.get_invalid_travel_agency_sales'),
  ('gold_dimensions', 90, null,
   array['call gold.load_dimensions()'],
   null, null, null),
  ('gold_facts', 95, null,
   array['call gold.load_facts()'],
   'gold.fact_ticket_sales', null, null)
on conflict (step) do update
  set seq = excluded.seq, dataset = excluded.dataset, commands = excluded.commands,
      rows_table = excluded.rows_table, quarantine_table = excluded.quarantine_table,
      invalid_rows_fn = excluded.invalid_rows_fn;

-- Approved airline changes (audit.approve_airline_change) are written into silver.airlines_clean,
-- but silver.load_airlines() overwrites Silver from bronze. Re-applying the approved overrides right
-- after it, in the same transaction, keeps them in force on every automatic run.
create or replace procedure silver.apply_airline_overrides()
language sql
as $$
  update silver.airlines_clean c
     set airline_name = o.airline_name,
         alliance     = o.alliance
    from audit.airline_overrides o
   where o.airline_key = c.airline_key
     and (c.airline_name, c.alliance) is distinct from (o.airline_name, o.alliance);
$$;

-- ---------------------------------------------------------------------------
-- Refresh runs
-- ---------------------------------------------------------------------------
create table if not exists audit.refresh_runs (
  run_id        bigint generated always as identity primary key,
  trigger       text   not null check (trigger in ('upload', 'full')),
  status        text   not null default 'RUNNING' check (status in ('RUNNING', 'SUCCEEDED', 'FAILED')),
  from_step     text   not null,
  steps_planned text[] not null,
  step_results  jsonb  not null default '[]',   -- [{step, ms, rows, quarantined_open}]
  upload_ids    uuid[] not null default '{}',
  started_at    timestamptz not null default now(),
  heartbeat_at  timestamptz not null default now(),
  finished_at   timestamptz,
  error         text
);
create index if not exists refresh_runs_status_idx on audit.refresh_runs (status);
alter table audit.refresh_runs enable row level security;

-- ---------------------------------------------------------------------------
-- Bronze load, now with lineage (replaces the 0002 version)
-- ---------------------------------------------------------------------------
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
  v_batch     bigint;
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
           target_table = null, processed_at = now(), error = null,
           dataset = v_route.dataset, batch_id = null,
           pipeline_status = 'skipped', pipeline_run_id = null, rows_rejected = null,
           pipeline_error = null, pipeline_finished_at = null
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
       and a.attname not in ('batch_id', 'source_file', 'source_row_no')   -- lineage, filled below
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

  -- Lineage: one audit.load_batches batch per upload; every row records its file and line.
  if exists (select 1 from pg_attribute
              where attrelid = v_target and attname = 'batch_id' and not attisdropped) then
    v_batch := audit.start_batch(v_upload.original_name, v_target::text);
    v_cols  := v_cols  || array['batch_id', 'source_file', 'source_row_no'];
    v_exprs := v_exprs || array[format('%s::bigint', v_batch), format('%L::text', v_upload.original_name), 'r.row_num'];
  end if;

  if v_route.load_mode = 'replace' then
    execute format('delete from %s', v_target);
  end if;

  execute format(
    'insert into %s (%s) select %s from landing.raw_records r where r.upload_id = $1 order by r.row_num',
    v_target, array_to_string(v_cols, ', '), array_to_string(v_exprs, ', '))
  using p_upload_id;
  get diagnostics v_loaded = row_count;

  if v_batch is not null then
    perform audit.finish_batch(v_batch);
  end if;

  insert into landing.bronze_loads (upload_id, target_table, load_mode, rows_loaded, matched_columns, unmatched_keys)
  values (p_upload_id, v_target::text, v_route.load_mode, v_loaded,
          v_cols,
          coalesce((select array_agg(k order by k) from unnest(v_keys) k where k <> all (v_used_keys)), '{}'));

  update public.file_uploads
     set status = 'processed', rows_landed = v_landed, rows_loaded = v_loaded,
         target_table = v_target::text, processed_at = now(), error = null,
         dataset = v_route.dataset, batch_id = v_batch,
         pipeline_status = 'pending',   -- picked up by etl_start_refresh
         pipeline_run_id = null, rows_rejected = null, pipeline_error = null, pipeline_finished_at = null
   where id = p_upload_id;

  return jsonb_build_object(
    'status', 'processed', 'target_table', v_target::text, 'load_mode', v_route.load_mode,
    'rows_landed', v_landed, 'rows_loaded', v_loaded, 'batch_id', v_batch);
end $$;

-- ---------------------------------------------------------------------------
-- Worker API: refresh runs
-- ---------------------------------------------------------------------------

-- Start a run for every upload waiting on silver/gold (p_full: run every step even with none waiting).
-- Returns {run_id, steps, uploads}; {busy: true} when work is waiting but another run is in progress
-- (the worker retries shortly); null when there is nothing to do.
create or replace function public.etl_start_refresh(
  p_full        boolean  default false,
  p_stale_after interval default interval '15 minutes'
) returns jsonb
language plpgsql security definer set search_path = '' as $$
declare
  v_ids    uuid[];
  v_from   integer;
  v_steps  text[];
  v_run_id bigint;
begin
  -- Serialise concurrent starts (post-upload worker and cron)
  perform pg_advisory_xact_lock(hashtext('etl_refresh'));

  -- A worker that stopped responding: fail its run and put its uploads back in the queue.
  with dead as (
    update audit.refresh_runs
       set status = 'FAILED', finished_at = now(),
           error  = coalesce(error, 'Worker stopped responding; uploads re-queued')
     where status = 'RUNNING' and heartbeat_at < now() - p_stale_after
    returning run_id
  )
  update public.file_uploads
     set pipeline_status = 'pending', pipeline_run_id = null
   where pipeline_status = 'running' and pipeline_run_id in (select run_id from dead);

  -- One run at a time.
  if exists (select 1 from audit.refresh_runs where status = 'RUNNING') then
    if p_full or exists (select 1 from public.file_uploads
                          where status = 'processed' and pipeline_status = 'pending') then
      return jsonb_build_object('busy', true);
    end if;
    return null;
  end if;

  select array_agg(u.id order by u.created_at),
         min(coalesce(
           (select min(s.seq) from landing.pipeline_steps s where s.dataset = u.dataset),
           (select min(s.seq) from landing.pipeline_steps s where s.dataset is null)))
    into v_ids, v_from
    from public.file_uploads u
   where u.status = 'processed' and u.pipeline_status = 'pending';

  if p_full then
    select min(seq) into v_from from landing.pipeline_steps;
  elsif v_ids is null then
    return null;
  end if;

  select array_agg(step order by seq) into v_steps from landing.pipeline_steps where seq >= v_from;
  if v_steps is null then
    return null;
  end if;

  insert into audit.refresh_runs (trigger, from_step, steps_planned, upload_ids)
  values (case when p_full then 'full' else 'upload' end, v_steps[1], v_steps, coalesce(v_ids, '{}'))
  returning run_id into v_run_id;

  update public.file_uploads
     set pipeline_status = 'running', pipeline_run_id = v_run_id
   where id = any (v_ids);

  return jsonb_build_object('run_id', v_run_id, 'steps', to_jsonb(v_steps), 'uploads', to_jsonb(coalesce(v_ids, '{}')));
end $$;

-- Run one step of a run. Raises on failure (the step's changes roll back; earlier steps stay).
-- search_path matches the SQL editor's, which the silver procedures were written and run under.
create or replace function public.etl_run_step(p_run_id bigint, p_step text)
returns jsonb
language plpgsql security definer set search_path = public, extensions, pg_temp as $$
declare
  v_run    audit.refresh_runs;
  v_step   landing.pipeline_steps;
  v_cmd    text;
  v_t0     timestamptz := clock_timestamp();
  v_rows   bigint;
  v_open   bigint;
  v_result jsonb;
begin
  select * into v_run from audit.refresh_runs where run_id = p_run_id for update;
  if v_run.run_id is null or v_run.status <> 'RUNNING' then
    raise exception 'Refresh run % is not running', p_run_id;
  end if;
  if not p_step = any (v_run.steps_planned) then
    raise exception 'Step % is not part of refresh run %', p_step, p_run_id;
  end if;

  select * into v_step from landing.pipeline_steps where step = p_step;
  foreach v_cmd in array v_step.commands loop
    execute v_cmd;
  end loop;

  if v_step.rows_table is not null then
    execute format('select count(*) from %s', v_step.rows_table::regclass) into v_rows;
  end if;
  if v_step.quarantine_table is not null then
    execute format('select count(*) from %s where resolved_at is null', v_step.quarantine_table::regclass) into v_open;
  end if;

  v_result := jsonb_strip_nulls(jsonb_build_object(
    'step', p_step,
    'ms', round(extract(epoch from clock_timestamp() - v_t0) * 1000),
    'rows', v_rows,
    'quarantined_open', v_open));

  update audit.refresh_runs
     set step_results = step_results || v_result, heartbeat_at = now()
   where run_id = p_run_id;

  return v_result;
end $$;

-- Close a run. p_error null = success. p_requeue: the run was cut short (e.g. out of time), so its
-- uploads go back to 'pending' for the next run instead of being marked failed.
create or replace function public.etl_finish_refresh(
  p_run_id  bigint,
  p_error   text    default null,
  p_requeue boolean default false
) returns jsonb
language plpgsql security definer set search_path = '' as $$
declare
  v_status text := case when p_error is null then 'SUCCEEDED' else 'FAILED' end;
  v_run    audit.refresh_runs;
  v_rej    bigint;
  u        record;
begin
  update audit.refresh_runs
     set status = v_status, error = left(p_error, 2000), finished_at = now(), heartbeat_at = now()
   where run_id = p_run_id and status = 'RUNNING'
  returning * into v_run;
  if v_run.run_id is null then
    raise exception 'Refresh run % is not running', p_run_id;
  end if;

  if p_error is not null and p_requeue then
    update public.file_uploads
       set pipeline_status = 'pending', pipeline_run_id = null
     where pipeline_run_id = p_run_id;
  else
    for u in
      select f.id, f.batch_id,
             (select s.invalid_rows_fn from landing.pipeline_steps s
               where s.dataset = f.dataset and s.invalid_rows_fn is not null
               order by s.seq limit 1) as invalid_rows_fn
        from public.file_uploads f
       where f.pipeline_run_id = p_run_id
    loop
      v_rej := null;
      -- Rows of this file that validation currently rejects
      if p_error is null and u.batch_id is not null and u.invalid_rows_fn is not null then
        execute format('select count(*) from %s() where batch_id = $1', u.invalid_rows_fn::regproc)
          into v_rej using u.batch_id;
      end if;
      update public.file_uploads
         set pipeline_status      = case when p_error is null then 'succeeded' else 'failed' end,
             pipeline_error       = left(p_error, 2000),
             rows_rejected        = v_rej,
             pipeline_finished_at = now()
       where id = u.id;
    end loop;
  end if;

  return jsonb_build_object('run_id', p_run_id, 'status', v_status);
end $$;

revoke all on function public.etl_start_refresh(boolean, interval)      from public, anon, authenticated;
revoke all on function public.etl_run_step(bigint, text)                 from public, anon, authenticated;
revoke all on function public.etl_finish_refresh(bigint, text, boolean)  from public, anon, authenticated;
revoke all on function public.etl_finish_upload(uuid)                    from public, anon, authenticated;
grant execute on function public.etl_start_refresh(boolean, interval)     to service_role;
grant execute on function public.etl_run_step(bigint, text)               to service_role;
grant execute on function public.etl_finish_refresh(bigint, text, boolean) to service_role;
grant execute on function public.etl_finish_upload(uuid)                  to service_role;
