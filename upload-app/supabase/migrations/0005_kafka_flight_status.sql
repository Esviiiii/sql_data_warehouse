-- Kafka flight-status stream → bronze → silver + quarantine → gold.
--
--   Confluent topic 'flight-status'
--     → consumer in the worker (src/lib/kafka/consumer.ts)
--     → etl_ingest_flight_status(): bronze.flight_status_events, marks the stream pending
--     → etl_start_refresh(): a pending stream starts a run at its silver step, like a pending upload
--     → silver_flight_status → gold_dimensions → gold_flight_status → gold_facts
--
-- etl_start_refresh and etl_finish_refresh replace the 0003 versions; the upload handling is unchanged.
--
-- Run after 0004_progress_timestamps.sql, scripts/flight_status_layers.sql and scripts/gold_layer.sql.

-- ---------------------------------------------------------------------------
-- Stream registry: one row per Kafka-fed dataset
--   pending: messages reached bronze since the last refresh that picked the stream up
-- ---------------------------------------------------------------------------
create table if not exists landing.stream_state (
  dataset            text primary key,            -- matches landing.pipeline_steps.dataset
  topic              text not null,
  target_table       text not null,
  pending            boolean not null default false,
  run_id             bigint,                      -- last refresh run that took the stream's messages
  messages_total     bigint  not null default 0,  -- messages written to bronze, all time
  last_ingest_at     timestamptz,                 -- last time messages reached bronze
  last_message_at    timestamptz,                 -- Kafka timestamp of the newest message
  last_pull_at       timestamptz,                 -- last time the consumer ran
  last_pull_received integer,                     -- messages that pull read from Kafka
  last_pull_error    text
);
alter table landing.stream_state enable row level security;

insert into landing.stream_state (dataset, topic, target_table)
values ('flight_status', 'flight-status', 'bronze.flight_status_events')
on conflict (dataset) do nothing;

-- ---------------------------------------------------------------------------
-- Pipeline steps. gold_flight_status runs before gold_facts: gold.load_facts() removes dimension rows
-- no fact uses, and must see the current flight-status fact when it does.
-- ---------------------------------------------------------------------------
insert into landing.pipeline_steps (step, seq, dataset, commands, rows_table, quarantine_table, invalid_rows_fn) values
  ('silver_flight_status', 70, 'flight_status',
   array['call silver.load_flight_status()', 'call quarantine.load_invalid_flight_status()'],
   'silver.flight_status_events_clean', 'quarantine.flight_status_events', null),
  ('gold_flight_status', 93, null,
   array['call gold.load_flight_status()'],
   'gold.fact_flight_status', null, null)
on conflict (step) do update
  set seq = excluded.seq, dataset = excluded.dataset, commands = excluded.commands,
      rows_table = excluded.rows_table, quarantine_table = excluded.quarantine_table,
      invalid_rows_fn = excluded.invalid_rows_fn;

alter table audit.refresh_runs drop constraint if exists refresh_runs_trigger_check;
alter table audit.refresh_runs add constraint refresh_runs_trigger_check
  check (trigger in ('upload', 'full', 'stream'));
alter table audit.refresh_runs add column if not exists streams text[] not null default '{}';

-- ---------------------------------------------------------------------------
-- Consumer API
-- ---------------------------------------------------------------------------

-- Write one batch of Kafka messages to bronze. p_messages: [{partition, offset, key, value, timestamp, headers}].
-- Idempotent: a message already in bronze (same topic, partition, offset) is skipped, so the consumer
-- can commit its offsets after this returns and safely re-read anything it did not commit.
create or replace function public.etl_ingest_flight_status(p_topic text, p_messages jsonb)
returns jsonb
language plpgsql security definer set search_path = '' as $$
declare
  v_batch    bigint;
  v_inserted integer;
  v_newest   timestamptz;
begin
  if jsonb_typeof(p_messages) is distinct from 'array' then
    raise exception 'p_messages must be a JSON array';
  end if;
  if jsonb_array_length(p_messages) = 0 then
    return jsonb_build_object('received', 0, 'inserted', 0);
  end if;

  v_batch := audit.start_batch(format('kafka:%s', p_topic), 'bronze.flight_status_events');

  with ins as (
    insert into bronze.flight_status_events
      (kafka_topic, kafka_partition, kafka_offset, message_key, message_value, kafka_timestamp, headers, batch_id)
    select p_topic,
           (m ->> 'partition')::integer,
           (m ->> 'offset')::bigint,
           m ->> 'key',
           m ->> 'value',
           to_timestamp((m ->> 'timestamp')::double precision / 1000),
           nullif(m -> 'headers', '{}'::jsonb),
           v_batch
      from jsonb_array_elements(p_messages) m
    on conflict (kafka_topic, kafka_partition, kafka_offset) do nothing
    returning kafka_timestamp
  )
  select count(*), max(kafka_timestamp) into v_inserted, v_newest from ins;

  if v_inserted = 0 then
    -- Every message was a re-delivery: drop the empty batch instead of logging it.
    delete from audit.load_batches where batch_id = v_batch;
    v_batch := null;
  else
    perform audit.finish_batch(v_batch);
    update landing.stream_state
       set pending         = true,
           messages_total  = messages_total + v_inserted,
           last_ingest_at  = now(),
           last_message_at = greatest(last_message_at, v_newest)
     where dataset = 'flight_status';
  end if;

  return jsonb_build_object(
    'received', jsonb_array_length(p_messages), 'inserted', v_inserted, 'batch_id', v_batch);
end $$;

-- Record the outcome of one consumer pull (p_error null = success).
create or replace function public.etl_stream_pull_finished(p_dataset text, p_received integer, p_error text default null)
returns void
language sql security definer set search_path = '' as $$
  update landing.stream_state
     set last_pull_at = now(), last_pull_received = p_received, last_pull_error = left(p_error, 2000)
   where dataset = p_dataset;
$$;

-- Where each partition stands in bronze: the next offset to read (for consumer lag).
create or replace function public.etl_stream_offsets(p_topic text)
returns jsonb
language sql stable security definer set search_path = '' as $$
  select coalesce(jsonb_agg(jsonb_build_object('partition', kafka_partition, 'next_offset', next_offset)
                            order by kafka_partition), '[]'::jsonb)
    from (select kafka_partition, max(kafka_offset) + 1 as next_offset
            from bronze.flight_status_events
           where kafka_topic = p_topic
           group by kafka_partition) p;
$$;

-- ---------------------------------------------------------------------------
-- Refresh runs: pending streams start a run too (replaces the 0003 versions)
-- ---------------------------------------------------------------------------
create or replace function public.etl_start_refresh(
  p_full        boolean  default false,
  p_stale_after interval default interval '15 minutes'
) returns jsonb
language plpgsql security definer set search_path = '' as $$
declare
  v_ids     uuid[];
  v_streams text[];
  v_from    integer;
  v_sfrom   integer;
  v_steps   text[];
  v_run_id  bigint;
begin
  -- Serialise concurrent starts (post-upload worker, cron, stream pulls)
  perform pg_advisory_xact_lock(hashtext('etl_refresh'));

  -- A worker that stopped responding: fail its run and put its uploads and streams back in the queue.
  with dead as (
    update audit.refresh_runs
       set status = 'FAILED', finished_at = now(),
           error  = coalesce(error, 'Worker stopped responding; uploads re-queued')
     where status = 'RUNNING' and heartbeat_at < now() - p_stale_after
    returning run_id
  ), requeued_streams as (
    update landing.stream_state
       set pending = true
     where run_id in (select run_id from dead)
  )
  update public.file_uploads
     set pipeline_status = 'pending', pipeline_run_id = null
   where pipeline_status = 'running' and pipeline_run_id in (select run_id from dead);

  -- One run at a time.
  if exists (select 1 from audit.refresh_runs where status = 'RUNNING') then
    if p_full
       or exists (select 1 from public.file_uploads where status = 'processed' and pipeline_status = 'pending')
       or exists (select 1 from landing.stream_state where pending) then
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

  select array_agg(st.dataset order by st.dataset),
         min((select min(s.seq) from landing.pipeline_steps s where s.dataset = st.dataset))
    into v_streams, v_sfrom
    from landing.stream_state st
   where st.pending;

  v_from := least(v_from, v_sfrom);

  if p_full then
    select min(seq) into v_from from landing.pipeline_steps;
  elsif v_ids is null and v_streams is null then
    return null;
  end if;

  select array_agg(step order by seq) into v_steps from landing.pipeline_steps where seq >= v_from;
  if v_steps is null then
    return null;
  end if;

  insert into audit.refresh_runs (trigger, from_step, steps_planned, upload_ids, streams)
  values (case when p_full then 'full' when v_ids is null then 'stream' else 'upload' end,
          v_steps[1], v_steps, coalesce(v_ids, '{}'), coalesce(v_streams, '{}'))
  returning run_id into v_run_id;

  update public.file_uploads
     set pipeline_status = 'running', pipeline_run_id = v_run_id
   where id = any (v_ids);

  -- A full run covers the streams too.
  update landing.stream_state
     set pending = false, run_id = v_run_id
   where pending or p_full;

  return jsonb_build_object(
    'run_id', v_run_id, 'steps', to_jsonb(v_steps),
    'uploads', to_jsonb(coalesce(v_ids, '{}')), 'streams', to_jsonb(coalesce(v_streams, '{}')));
end $$;

-- Close a run. p_error null = success. p_requeue: the run was cut short (e.g. out of time), so its
-- uploads go back to 'pending' and its streams are marked pending again.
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
    update landing.stream_state
       set pending = true
     where run_id = p_run_id;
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
    -- A failed stream run is not re-queued: the next message or the next full run retries it,
    -- and every silver step re-reads all of bronze.
  end if;

  return jsonb_build_object('run_id', p_run_id, 'status', v_status);
end $$;

-- ---------------------------------------------------------------------------
-- Stream panel on the upload page: everything it shows, in one call
-- ---------------------------------------------------------------------------
create or replace function public.etl_stream_status()
returns jsonb
language sql stable security definer set search_path = '' as $$
  select jsonb_build_object(
    'dataset',            st.dataset,
    'topic',              st.topic,
    'pending',            st.pending,
    'messages_total',     st.messages_total,
    'last_ingest_at',     st.last_ingest_at,
    'last_message_at',    st.last_message_at,
    'last_pull_at',       st.last_pull_at,
    'last_pull_received', st.last_pull_received,
    'last_pull_error',    st.last_pull_error,
    'bronze_messages',    (select count(*) from bronze.flight_status_events),
    'silver_events',      (select count(*) from silver.flight_status_events_clean),
    'quarantined_open',   (select count(*) from quarantine.flight_status_events where resolved_at is null),
    'quarantine_reasons', (select coalesce(jsonb_agg(jsonb_build_object('reason', rejection_reason, 'count', n)
                                                     order by n desc), '[]'::jsonb)
                             from (select rejection_reason, count(*) n
                                     from quarantine.flight_status_events
                                    where resolved_at is null
                                    group by rejection_reason) r),
    'gold', (select jsonb_build_object(
                      'flights',           count(*),
                      'on_time',           count(*) filter (where is_on_time),
                      'delayed',           count(*) filter (where is_delayed),
                      'cancelled',         count(*) filter (where is_cancelled),
                      'avg_delay_minutes', round(avg(delay_minutes) filter (where is_delayed), 1))
               from gold.fact_flight_status),
    'last_run', (select jsonb_build_object('id', r.run_id, 'status', r.status, 'started_at', r.started_at,
                                           'finished_at', r.finished_at, 'error', r.error)
                   from audit.refresh_runs r where r.run_id = st.run_id),
    -- Newest messages and what became of each one
    'recent', (select coalesce(jsonb_agg(x order by x.event_seq desc), '[]'::jsonb) from (
                 select b.event_seq, b.kafka_partition as partition, b.kafka_offset as "offset",
                        b.message_key as key, b.kafka_timestamp as produced_at, b.ingested_at,
                        coalesce(c.event_id, q.event_id) as event_id,
                        coalesce(c.status, q.status) as status,
                        coalesce(c.delay_minutes::text, q.delay_minutes) as delay_minutes,
                        coalesce(c.flight_key, q.flight_key) as flight_key,
                        coalesce(c.flight_date::text, q.flight_date) as flight_date,
                        q.rejection_reason,
                        case when c.event_id is not null then 'clean'
                             when q.rejection_reason is not null then 'quarantined'
                             when exists (select 1 from silver.flight_status_events_clean d
                                           where d.event_id = upper(btrim(silver.try_jsonb(b.message_value) ->> 'event_id')))
                               then 'duplicate'
                             else 'pending' end as outcome
                   from bronze.flight_status_events b
                   left join silver.flight_status_events_clean c
                     on c.kafka_topic = b.kafka_topic and c.kafka_partition = b.kafka_partition
                    and c.kafka_offset = b.kafka_offset
                   left join lateral (
                     -- raw values as received: they may be what failed
                     select string_agg(q.rejection_reason, '; ') as rejection_reason,
                            min(q.event_id) as event_id, min(q.flight_key) as flight_key,
                            min(q.status) as status, min(q.delay_minutes) as delay_minutes,
                            min(q.flight_date) as flight_date
                       from quarantine.flight_status_events q
                      where q.resolved_at is null and q.kafka_topic = b.kafka_topic
                        and q.kafka_partition = b.kafka_partition and q.kafka_offset = b.kafka_offset
                   ) q on true
                  order by b.event_seq desc
                  limit 8) x)
  )
  from landing.stream_state st
  where st.dataset = 'flight_status';
$$;

revoke all on function public.etl_ingest_flight_status(text, jsonb)          from public, anon, authenticated;
revoke all on function public.etl_stream_pull_finished(text, integer, text)  from public, anon, authenticated;
revoke all on function public.etl_stream_offsets(text)                      from public, anon, authenticated;
revoke all on function public.etl_stream_status()                           from public, anon, authenticated;
grant execute on function public.etl_ingest_flight_status(text, jsonb)         to service_role;
grant execute on function public.etl_stream_pull_finished(text, integer, text) to service_role;
grant execute on function public.etl_stream_offsets(text)                     to service_role;
grant execute on function public.etl_stream_status()                          to service_role;
