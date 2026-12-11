-- Record the first retained offset so a pull already in flight cannot restore deleted events.
create table if not exists landing.flight_status_reset_offsets (
  topic text not null,
  partition integer not null,
  next_offset bigint not null,
  primary key (topic, partition)
);
alter table landing.flight_status_reset_offsets enable row level security;

create or replace function landing.skip_reset_flight_status_event()
returns trigger
language plpgsql set search_path = '' as $$
begin
  if exists (
    select 1 from landing.flight_status_reset_offsets r
    where r.topic = new.kafka_topic and r.partition = new.kafka_partition
      and new.kafka_offset < r.next_offset
  ) then
    return null;
  end if;
  return new;
end;
$$;

drop trigger if exists skip_reset_flight_status_event on bronze.flight_status_events;
create trigger skip_reset_flight_status_event
before insert on bronze.flight_status_events
for each row when (new.kafka_topic like 'flight-status-test%')
execute function landing.skip_reset_flight_status_event();

-- A null offset list checks readiness before the app deletes Kafka records.
create or replace function public.etl_reset_test_flight_status(p_topic text, p_offsets jsonb)
returns jsonb
language plpgsql security definer set search_path = '' as $$
declare
  v_deleted bigint;
begin
  if p_topic is null or p_topic !~ '^flight-status-test([._-][a-zA-Z0-9._-]+)?$' then
    raise exception 'Only dedicated flight-status test topics can be reset';
  end if;

  -- Coordinate with refresh starts, and wait for any Bronze write before setting the cutoff.
  perform pg_advisory_xact_lock(hashtext('etl_refresh'));
  if exists (select 1 from audit.refresh_runs where status = 'RUNNING') then
    raise exception 'A warehouse refresh is running. Wait for it to finish before resetting.';
  end if;
  lock table bronze.flight_status_events in share row exclusive mode;

  if exists (select 1 from bronze.flight_status_events where kafka_topic <> p_topic)
    or exists (select 1 from silver.flight_status_events_clean where kafka_topic <> p_topic)
    or exists (select 1 from quarantine.flight_status_events where kafka_topic <> p_topic) then
    raise exception 'The warehouse contains events from another topic. Use a dedicated test warehouse.';
  end if;
  if p_offsets is null then
    return jsonb_build_object('ready', true);
  end if;

  if jsonb_typeof(p_offsets) is distinct from 'array' or jsonb_array_length(p_offsets) = 0 then
    raise exception 'Expected at least one Kafka partition cutoff';
  end if;

  insert into landing.flight_status_reset_offsets as current_offsets (topic, partition, next_offset)
  select p_topic, o.partition, o.next_offset
  from jsonb_to_recordset(p_offsets) as o(partition integer, next_offset bigint)
  on conflict (topic, partition) do update
    set next_offset = greatest(current_offsets.next_offset, excluded.next_offset);

  delete from bronze.flight_status_events b using landing.flight_status_reset_offsets r
  where r.topic = p_topic and b.kafka_topic = r.topic
    and b.kafka_partition = r.partition and b.kafka_offset < r.next_offset;
  get diagnostics v_deleted = row_count;

  delete from silver.flight_status_events_clean s using landing.flight_status_reset_offsets r
  where r.topic = p_topic and s.kafka_topic = r.topic
    and s.kafka_partition = r.partition and s.kafka_offset < r.next_offset;

  delete from quarantine.flight_status_events q using landing.flight_status_reset_offsets r
  where r.topic = p_topic and q.kafka_topic = r.topic
    and q.kafka_partition = r.partition and q.kafka_offset < r.next_offset;

  call gold.load_flight_status();

  update landing.stream_state
  set topic = p_topic,
      pending = remaining.events > 0,
      run_id = null,
      messages_total = remaining.events,
      last_ingest_at = remaining.last_ingest_at,
      last_message_at = remaining.last_message_at,
      last_pull_at = null,
      last_pull_received = null,
      last_pull_error = null
  from (
    select count(*) as events, max(ingested_at) as last_ingest_at, max(kafka_timestamp) as last_message_at
    from bronze.flight_status_events where kafka_topic = p_topic
  ) remaining
  where dataset = 'flight_status';

  return jsonb_build_object('deleted', v_deleted);
end;
$$;

revoke all on function public.etl_reset_test_flight_status(text, jsonb) from public, anon, authenticated;
grant execute on function public.etl_reset_test_flight_status(text, jsonb) to service_role;
