-- Q5: has this event been processed? Written in the same batch as the state.
-- TTL 14 days is twice the topic retention: Kafka cannot redeliver an event that is already forgotten here.
CREATE TABLE IF NOT EXISTS warehouse.processed_events (
    event_id        uuid PRIMARY KEY,
    event_type      text,
    outcome         text,
    kafka_partition int,
    kafka_offset    bigint,
    processed_at    timestamp
) WITH default_time_to_live = 1209600;

-- Q6: audit, history of a product for a month, newest first. The month bucket limits the partition size.
CREATE TABLE IF NOT EXISTS warehouse.event_history_by_product (
    product_id      text,
    month           text,
    event_ts        timestamp,
    event_id        uuid,
    event_type      text,
    schema_version  int,
    outcome         text,
    order_id        text,
    changes         text,
    kafka_partition int,
    kafka_offset    bigint,
    processed_at    timestamp,
    PRIMARY KEY ((product_id, month), event_ts, event_id)
) WITH CLUSTERING ORDER BY (event_ts DESC, event_id ASC);
