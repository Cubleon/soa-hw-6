ALTER TABLE warehouse.inventory_by_product_zone ADD IF NOT EXISTS supplier_id text;
ALTER TABLE warehouse.inventory_by_product ADD IF NOT EXISTS supplier_id text;
ALTER TABLE warehouse.inventory_by_zone ADD IF NOT EXISTS supplier_id text;
ALTER TABLE warehouse.events_by_id ADD IF NOT EXISTS supplier_id text;
