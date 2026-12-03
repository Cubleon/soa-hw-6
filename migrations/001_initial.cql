CREATE KEYSPACE IF NOT EXISTS warehouse
WITH replication = {'class': 'NetworkTopologyStrategy', 'warehouse_dc': 3};

CREATE TABLE IF NOT EXISTS warehouse.schema_migrations (
    version text PRIMARY KEY,
    applied_at timestamp
);

CREATE TABLE IF NOT EXISTS warehouse.inventory_by_product_zone (
    product_id text,
    zone_id text,
    available_quantity bigint,
    reserved_quantity bigint,
    order_reserved_quantity bigint,
    PRIMARY KEY ((product_id, zone_id))
);

CREATE TABLE IF NOT EXISTS warehouse.inventory_by_product (
    product_id text,
    zone_id text,
    available_quantity bigint,
    reserved_quantity bigint,
    total_available bigint STATIC,
    total_reserved bigint STATIC,
    last_event_us bigint STATIC,
    PRIMARY KEY (product_id, zone_id)
);

CREATE TABLE IF NOT EXISTS warehouse.inventory_by_zone (
    zone_id text,
    product_id text,
    available_quantity bigint,
    reserved_quantity bigint,
    PRIMARY KEY (zone_id, product_id)
);

CREATE TABLE IF NOT EXISTS warehouse.zones_by_id (
    zone_id text PRIMARY KEY,
    capacity bigint,
    occupied bigint
);

CREATE TABLE IF NOT EXISTS warehouse.orders_by_id (
    order_id text PRIMARY KEY,
    status text,
    items_json text,
    last_event_us bigint
);

CREATE TABLE IF NOT EXISTS warehouse.events_by_id (
    event_id uuid PRIMARY KEY,
    event_type text,
    event_time_us bigint,
    schema_version int,
    kafka_partition int,
    kafka_offset bigint,
    outcome text,
    payload_json text
);

CREATE TABLE IF NOT EXISTS warehouse.event_plans (
    kafka_partition int,
    offset_bucket bigint,
    kafka_offset bigint,
    plan_json text,
    PRIMARY KEY ((kafka_partition, offset_bucket), kafka_offset)
);
