-- One table per query. The same stock is stored three times; every event updates all three in one LOGGED BATCH.

-- Q1: stock of a product in one zone. One partition = one row, a point read by the full partition key.
CREATE TABLE IF NOT EXISTS warehouse.inventory_by_product_zone (
    product_id         text,
    zone_id            text,
    available_quantity bigint,
    reserved_quantity  bigint,
    last_event_ts      timestamp,
    last_event_id      uuid,
    updated_at         timestamp,
    PRIMARY KEY ((product_id, zone_id))
);

-- Q2: all zones of a product plus the totals. The totals are static columns: one value per partition, returned
-- together with the zone rows. Source of truth of the consumer: the whole state of a product is one partition,
-- so it is read with one query and written atomically.
-- last_event_id / last_reserved_delta: which event wrote the row last and what it reserved (recovery after a crash
-- in the middle of a batch).
CREATE TABLE IF NOT EXISTS warehouse.inventory_by_product (
    product_id          text,
    zone_id             text,
    total_available     bigint static,
    total_reserved      bigint static,
    available_quantity  bigint,
    reserved_quantity   bigint,
    last_event_ts       timestamp,
    last_event_id       uuid,
    last_reserved_delta bigint,
    updated_at          timestamp,
    PRIMARY KEY ((product_id), zone_id)
) WITH CLUSTERING ORDER BY (zone_id ASC);

-- Q3: all products of a zone, sorted by product.
CREATE TABLE IF NOT EXISTS warehouse.inventory_by_zone (
    zone_id            text,
    product_id         text,
    available_quantity bigint,
    reserved_quantity  bigint,
    last_event_ts      timestamp,
    last_event_id      uuid,
    updated_at         timestamp,
    PRIMARY KEY ((zone_id), product_id)
) WITH CLUSTERING ORDER BY (product_id ASC);
