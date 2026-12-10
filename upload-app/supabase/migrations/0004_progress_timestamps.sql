  -- Timestamps for the upload progress timeline on the upload page.
  --
  --   uploaded      file_uploads.created_at
  --   staging       file_uploads.started_at (worker claimed it) → landed_at (all records in landing.raw_records)
  --   bronze        landed_at → processed_at (bronze insert committed)
  --   silver, gold  audit.refresh_runs.step_results[*].started_at / finished_at, per step
  --
  -- etl_finish_upload and etl_run_step are the 0003 versions with those timestamps added.
  -- In etl_finish_upload, now() is when its transaction started, right after the last landing batch;
  -- clock_timestamp() is when the bronze insert finished.
  --
  -- Run after 0003_pipeline_to_gold.sql.

  alter table public.file_uploads add column if not exists landed_at timestamptz;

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
            target_table = null, landed_at = now(), processed_at = clock_timestamp(), error = null,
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
          target_table = v_target::text, landed_at = now(), processed_at = clock_timestamp(), error = null,
          dataset = v_route.dataset, batch_id = v_batch,
          pipeline_status = 'pending',   -- picked up by etl_start_refresh
          pipeline_run_id = null, rows_rejected = null, pipeline_error = null, pipeline_finished_at = null
    where id = p_upload_id;

    return jsonb_build_object(
      'status', 'processed', 'target_table', v_target::text, 'load_mode', v_route.load_mode,
      'rows_landed', v_landed, 'rows_loaded', v_loaded, 'batch_id', v_batch);
  end $$;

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
      'started_at', v_t0,
      'finished_at', clock_timestamp(),
      'ms', round(extract(epoch from clock_timestamp() - v_t0) * 1000),
      'rows', v_rows,
      'quarantined_open', v_open));

    update audit.refresh_runs
      set step_results = step_results || v_result, heartbeat_at = now()
    where run_id = p_run_id;

    return v_result;
  end $$;

  -- Everything the progress timeline needs for the given uploads, in one call.
  create or replace function public.etl_upload_progress(p_ids uuid[])
  returns jsonb
  language sql stable security definer set search_path = '' as $$
    select coalesce(jsonb_agg(jsonb_build_object(
            'id', u.id,
            'name', u.original_name,
            'status', u.status,
            'error', u.error,
            'dataset', u.dataset,
            'target_table', u.target_table,
            'rows_landed', u.rows_landed,
            'rows_loaded', u.rows_loaded,
            'rows_rejected', u.rows_rejected,
            'pipeline_status', u.pipeline_status,
            'pipeline_error', u.pipeline_error,
            'created_at', u.created_at,
            'started_at', u.started_at,
            'landed_at', u.landed_at,
            'processed_at', u.processed_at,
            'pipeline_finished_at', u.pipeline_finished_at,
            'run', case when r.run_id is null then null else jsonb_build_object(
                      'id', r.run_id,
                      'status', r.status,
                      'started_at', r.started_at,
                      'finished_at', r.finished_at,
                      'error', r.error,
                      'steps_planned', to_jsonb(r.steps_planned),
                      'step_results', r.step_results) end)), '[]'::jsonb)
      from public.file_uploads u
      left join audit.refresh_runs r on r.run_id = u.pipeline_run_id
    where u.id = any (p_ids);
  $$;

  revoke all on function public.etl_upload_progress(uuid[]) from public, anon, authenticated;
  grant execute on function public.etl_upload_progress(uuid[]) to service_role;
