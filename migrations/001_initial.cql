CREATE TABLE IF NOT EXISTS inventory_by_product_zone (
    product_id text,
    zone_id text,
    available_quantity bigint,
    reserved_quantity bigint,
    order_reserved_quantity bigint,
    event_version bigint,
    PRIMARY KEY ((product_id), zone_id)
);

CREATE TABLE IF NOT EXISTS inventory_by_product (
    product_id text PRIMARY KEY,
    total_available bigint,
    total_reserved bigint
);

CREATE TABLE IF NOT EXISTS inventory_by_zone (
    zone_id text,
    product_id text,
    available_quantity bigint,
    reserved_quantity bigint,
    PRIMARY KEY ((zone_id), product_id)
);

CREATE TABLE IF NOT EXISTS zones (
    zone_id text PRIMARY KEY,
    capacity bigint,
    occupied bigint
);

CREATE TABLE IF NOT EXISTS orders_by_id (
    order_id text PRIMARY KEY,
    status text,
    items text,
    event_version bigint
);

CREATE TABLE IF NOT EXISTS event_processing (
    event_id text PRIMARY KEY,
    event_type text,
    occurred_at text,
    schema_version int,
    kafka_offset bigint,
    outcome text,
    mutations text,
    confirmed boolean
);
