-- Keep the replace-mode DELETE and INSERT in the same transaction.
-- CREATE OR REPLACE retains the existing function ownership and grants.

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
    -- Replace mode intentionally clears the routed table. safeupdate requires an explicit WHERE.
    execute format('delete from %s where true', v_target);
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
