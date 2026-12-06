-- Operational (OLTP) source system: transport management / dispatch.
-- It is the *source* the platform extracts from, not part of the warehouse.
-- Vehicles and drivers are owned by other systems (ERP / HR), hence no FK here.

CREATE SCHEMA IF NOT EXISTS source_ops;

CREATE TABLE IF NOT EXISTS source_ops.driver_assignments (
    assignment_id    bigint       PRIMARY KEY,
    driver_id        varchar(10)  NOT NULL,
    vehicle_id       varchar(10)  NOT NULL,
    start_date       date         NOT NULL,
    end_date         date,
    assignment_role  varchar(20)  NOT NULL DEFAULT 'primary',
    created_at       timestamp    NOT NULL,
    updated_at       timestamp    NOT NULL
);

CREATE TABLE IF NOT EXISTS source_ops.operations (
    operation_id             bigint        PRIMARY KEY,
    vehicle_id               varchar(10)   NOT NULL,
    driver_id                varchar(10),
    department_id            varchar(10)   NOT NULL,
    operation_date           date          NOT NULL,
    operation_type           varchar(30)   NOT NULL,
    origin_location_id       varchar(10),
    destination_location_id  varchar(10),
    trip_count               integer,
    cargo_type               varchar(40),
    load_tonnes              numeric(8,2),
    distance_km              numeric(10,1),
    engine_hours             numeric(8,2),
    start_ts                 timestamp     NOT NULL,
    end_ts                   timestamp     NOT NULL,
    status                   varchar(20)   NOT NULL,
    created_at               timestamp     NOT NULL,
    updated_at               timestamp     NOT NULL
);

-- Incremental extraction reads by updated_at: index it.
CREATE INDEX IF NOT EXISTS ix_operations_updated_at ON source_ops.operations (updated_at);
CREATE INDEX IF NOT EXISTS ix_assignments_updated_at ON source_ops.driver_assignments (updated_at);
