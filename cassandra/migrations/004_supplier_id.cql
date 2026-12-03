-- ProductReceived V2 (schema evolution): supplier of the last receipt. Rows written before V2 and by V1 events hold null.
ALTER TABLE warehouse.inventory_by_product_zone ADD IF NOT EXISTS supplier_id text;
ALTER TABLE warehouse.inventory_by_product ADD IF NOT EXISTS supplier_id text;
ALTER TABLE warehouse.inventory_by_zone ADD IF NOT EXISTS supplier_id text;
ALTER TABLE warehouse.event_history_by_product ADD IF NOT EXISTS supplier_id text;
