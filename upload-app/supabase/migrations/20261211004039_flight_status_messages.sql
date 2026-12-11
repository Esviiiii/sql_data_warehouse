begin;

create function public.etl_flight_status_messages(p_before bigint, p_limit integer)
returns jsonb
language sql stable security definer set search_path = '' as $$
  select coalesce(jsonb_agg(to_jsonb(m) order by m.event_seq::bigint desc), '[]'::jsonb)
  from (
    select b.event_seq::text as event_seq,
           b.kafka_partition as partition, b.kafka_offset::text as "offset",
           b.message_key as key,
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
    from (
      select event_seq, kafka_topic, kafka_partition, kafka_offset, message_key, message_value
      from bronze.flight_status_events
      where p_before is null or event_seq < p_before
      order by event_seq desc
      limit least(greatest(p_limit, 1), 101)
    ) b
    left join silver.flight_status_events_clean c
      on c.kafka_topic = b.kafka_topic and c.kafka_partition = b.kafka_partition
     and c.kafka_offset = b.kafka_offset
    left join lateral (
      select string_agg(q.rejection_reason, '; ' order by q.quarantine_id) as rejection_reason,
             min(q.event_id) as event_id, min(q.flight_key) as flight_key,
             min(q.status) as status, min(q.delay_minutes) as delay_minutes,
             min(q.flight_date) as flight_date
      from quarantine.flight_status_events q
      where q.resolved_at is null and q.kafka_topic = b.kafka_topic
        and q.kafka_partition = b.kafka_partition and q.kafka_offset = b.kafka_offset
    ) q on true
  ) m;
$$;

revoke all on function public.etl_flight_status_messages(bigint, integer) from public, anon, authenticated;
grant execute on function public.etl_flight_status_messages(bigint, integer) to service_role;

commit;
