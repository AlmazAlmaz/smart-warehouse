-- Q4: an order with its reserved lines. The header is stored in static columns, a line is (product, zone, quantity):
-- ORDER_COMPLETED ships exactly what ORDER_CREATED reserved.
CREATE TABLE IF NOT EXISTS warehouse.orders_by_id (
    order_id      text,
    product_id    text,
    zone_id       text,
    status        text static,
    created_at    timestamp static,
    completed_at  timestamp static,
    last_event_ts timestamp static,
    last_event_id uuid static,
    quantity      bigint,
    PRIMARY KEY ((order_id), product_id, zone_id)
) WITH CLUSTERING ORDER BY (product_id ASC, zone_id ASC);
