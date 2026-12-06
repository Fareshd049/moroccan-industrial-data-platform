-- =============================================================================
-- Analytical warehouse: star schema (PostgreSQL 16, schema "warehouse")
--   Dimensions : dim_date, dim_department, dim_location, dim_vehicle, dim_driver
--   Facts      : fact_fuel_transactions, fact_vehicle_operations, fact_maintenance
--   Aggregates : agg_vehicle_daily_telemetry, agg_kpi_vehicle_monthly, fuel_anomalies
-- Surrogate keys are deterministic hashes produced by the Gold layer; -1 = Unknown member.
-- Idempotent: safe to run on every load.
-- =============================================================================
CREATE SCHEMA IF NOT EXISTS warehouse;

-- ---------------------------------------------------------------- dimensions
CREATE TABLE IF NOT EXISTS warehouse.dim_date (
    date_key           integer      PRIMARY KEY,           -- yyyymmdd
    full_date          date         NOT NULL UNIQUE,
    year               smallint     NOT NULL,
    quarter            smallint     NOT NULL CHECK (quarter BETWEEN 1 AND 4),
    month              smallint     NOT NULL CHECK (month BETWEEN 1 AND 12),
    month_name         varchar(12)  NOT NULL,
    year_month         char(7)      NOT NULL,
    iso_week           smallint     NOT NULL,
    day_of_month       smallint     NOT NULL,
    day_of_week        smallint     NOT NULL CHECK (day_of_week BETWEEN 1 AND 7),  -- 1 = Monday
    day_name           varchar(12)  NOT NULL,
    is_weekend         boolean      NOT NULL,
    is_public_holiday  boolean      NOT NULL,
    is_ramadan         boolean      NOT NULL
);

CREATE TABLE IF NOT EXISTS warehouse.dim_department (
    department_key   bigint       PRIMARY KEY,
    department_id    varchar(10)  NOT NULL UNIQUE,
    department_name  varchar(80)  NOT NULL,
    cost_center      varchar(20),
    primary_site_id  varchar(10)
);

CREATE TABLE IF NOT EXISTS warehouse.dim_location (
    location_key        bigint        PRIMARY KEY,
    location_id         varchar(10)   NOT NULL UNIQUE,
    location_name       varchar(120)  NOT NULL,
    location_type       varchar(20),
    city                varchar(60),
    region              varchar(60),
    latitude            numeric(9,6),
    longitude           numeric(9,6),
    parent_location_id  varchar(10)
);

CREATE TABLE IF NOT EXISTS warehouse.dim_vehicle (
    vehicle_key           bigint        PRIMARY KEY,
    vehicle_id            varchar(10)   NOT NULL UNIQUE,
    plate_number          varchar(20),
    vin                   varchar(17),
    vehicle_type          varchar(30)   NOT NULL,
    vehicle_category      varchar(20),
    make                  varchar(40),
    model                 varchar(40),
    model_year            smallint,
    fuel_type             varchar(10),
    tank_capacity_l       integer,
    nominal_consumption   numeric(8,2),
    consumption_unit      varchar(10),
    max_payload_t         numeric(8,2),
    service_interval      integer,
    department_id         varchar(10),
    department_key        bigint        NOT NULL REFERENCES warehouse.dim_department (department_key),
    home_location_id      varchar(10),
    home_location_key     bigint        NOT NULL REFERENCES warehouse.dim_location (location_key),
    acquisition_date      date,
    acquisition_cost_mad  numeric(14,2),
    status                varchar(20),
    retirement_date       date,
    vehicle_age_years     smallint
);

CREATE TABLE IF NOT EXISTS warehouse.dim_driver (
    driver_key           bigint        PRIMARY KEY,
    driver_id            varchar(10)   NOT NULL UNIQUE,
    full_name            varchar(120)  NOT NULL,
    license_class        varchar(10),
    license_expiry_date  date,
    birth_year           smallint,
    hire_date            date,
    tenure_years         numeric(5,1),
    department_id        varchar(10),
    department_key       bigint        NOT NULL REFERENCES warehouse.dim_department (department_key),
    home_location_id     varchar(10),
    employment_status    varchar(20)
);

-- ---------------------------------------------------------------- facts
-- Grain: one fuel purchase.
CREATE TABLE IF NOT EXISTS warehouse.fact_fuel_transactions (
    transaction_id           varchar(12)    PRIMARY KEY,   -- degenerate dimension
    date_key                 integer        NOT NULL REFERENCES warehouse.dim_date (date_key),
    vehicle_key              bigint         NOT NULL REFERENCES warehouse.dim_vehicle (vehicle_key),
    driver_key               bigint         NOT NULL REFERENCES warehouse.dim_driver (driver_key),
    station_location_key     bigint         NOT NULL REFERENCES warehouse.dim_location (location_key),
    department_key           bigint         NOT NULL REFERENCES warehouse.dim_department (department_key),
    transaction_ts_utc       timestamptz    NOT NULL,
    transaction_ts_local     timestamp      NOT NULL,
    fuel_type                varchar(10)    NOT NULL,
    quantity_l               numeric(10,2)  NOT NULL CHECK (quantity_l > 0),
    unit_price_mad           numeric(8,3)   NOT NULL,
    amount_mad               numeric(12,2)  NOT NULL,
    odometer_km              numeric(12,1),
    engine_hours             numeric(10,1),
    distance_since_prev_km   numeric(12,1),
    hours_since_prev         numeric(10,2),
    consumption_l_per_100km  numeric(10,2),
    consumption_l_per_hour   numeric(10,2),
    payment_method           varchar(20),
    is_assigned_driver       boolean,
    is_anomaly               boolean        NOT NULL DEFAULT false,
    anomaly_types            varchar(200)
);

-- Grain: one dispatched operation (trip / equipment shift).
CREATE TABLE IF NOT EXISTS warehouse.fact_vehicle_operations (
    operation_id              bigint         PRIMARY KEY,
    date_key                  integer        NOT NULL REFERENCES warehouse.dim_date (date_key),
    vehicle_key               bigint         NOT NULL REFERENCES warehouse.dim_vehicle (vehicle_key),
    driver_key                bigint         NOT NULL REFERENCES warehouse.dim_driver (driver_key),
    department_key            bigint         NOT NULL REFERENCES warehouse.dim_department (department_key),
    origin_location_key       bigint         NOT NULL REFERENCES warehouse.dim_location (location_key),
    destination_location_key  bigint         NOT NULL REFERENCES warehouse.dim_location (location_key),
    operation_type            varchar(30)    NOT NULL,
    cargo_type                varchar(40),
    status                    varchar(20)    NOT NULL,
    trip_count                integer,
    distance_km               numeric(10,1)  CHECK (distance_km >= 0),
    engine_hours              numeric(8,2),
    load_tonnes               numeric(8,2),
    tonne_km                  numeric(14,1),
    duration_hours            numeric(6,2),
    start_ts_utc              timestamptz,
    end_ts_utc                timestamptz
);

-- Grain: one maintenance work order.
CREATE TABLE IF NOT EXISTS warehouse.fact_maintenance (
    work_order_id          varchar(20)    PRIMARY KEY,
    opened_date_key        integer        NOT NULL REFERENCES warehouse.dim_date (date_key),
    closed_date_key        integer        REFERENCES warehouse.dim_date (date_key),  -- NULL = still open
    vehicle_key            bigint         NOT NULL REFERENCES warehouse.dim_vehicle (vehicle_key),
    workshop_location_key  bigint         NOT NULL REFERENCES warehouse.dim_location (location_key),
    department_key         bigint         NOT NULL REFERENCES warehouse.dim_department (department_key),
    maintenance_type       varchar(20)    NOT NULL,
    category               varchar(30),
    priority               varchar(10),
    status                 varchar(20),
    external_garage        boolean,
    downtime_hours         numeric(8,2),
    labor_hours            numeric(8,2)   CHECK (labor_hours >= 0),
    labor_cost_mad         numeric(12,2),
    parts_cost_mad         numeric(12,2),
    total_cost_mad         numeric(12,2),
    parts_lines            integer,
    opened_at_utc          timestamptz,
    closed_at_utc          timestamptz
);

-- ---------------------------------------------------------------- aggregates / analytics
CREATE TABLE IF NOT EXISTS warehouse.fuel_anomalies (
    transaction_id      varchar(12)   NOT NULL REFERENCES warehouse.fact_fuel_transactions (transaction_id),
    anomaly_type        varchar(40)   NOT NULL,
    severity            varchar(10)   NOT NULL CHECK (severity IN ('low', 'medium', 'high')),
    vehicle_id          varchar(10)   NOT NULL,
    driver_id           varchar(10),
    transaction_date    date          NOT NULL,
    transaction_ts_utc  timestamptz,
    metric_value        double precision,
    threshold           double precision,
    quantity_l          numeric(10,2),
    amount_mad          numeric(12,2),
    PRIMARY KEY (transaction_id, anomaly_type)
);

CREATE TABLE IF NOT EXISTS warehouse.agg_vehicle_daily_telemetry (
    vehicle_id            varchar(10)  NOT NULL,
    event_date            date         NOT NULL,
    pings                 integer,
    first_ping_utc        timestamptz,
    last_ping_utc         timestamptz,
    active_hours          numeric(6,2),
    telemetry_km          numeric(10,1),
    avg_moving_speed_kmh  numeric(6,1),
    max_speed_kmh         numeric(6,1),
    speeding_pings        integer,
    max_engine_temp_c     numeric(6,1),
    overheat_pings        integer,
    min_fuel_level_pct    numeric(5,1),
    PRIMARY KEY (vehicle_id, event_date)
);

CREATE TABLE IF NOT EXISTS warehouse.agg_kpi_vehicle_monthly (
    vehicle_id              varchar(10)    NOT NULL,
    vehicle_key             bigint         NOT NULL REFERENCES warehouse.dim_vehicle (vehicle_key),
    year_month              char(7)        NOT NULL,
    days_in_service         integer,
    operating_days          integer,
    downtime_days           integer,
    utilization_rate        numeric(6,4),
    availability_rate       numeric(6,4),
    operations              integer,
    distance_km             numeric(12,1),
    engine_hours            numeric(10,1),
    tonne_km                numeric(16,0),
    fuel_l                  numeric(12,1),
    fuel_cost_mad           numeric(14,2),
    fuel_transactions       integer,
    fuel_l_per_100km        numeric(8,2),
    fuel_l_per_hour         numeric(8,2),
    nominal_consumption     numeric(8,2),
    work_orders             integer,
    breakdowns              integer,
    maintenance_cost_mad    numeric(14,2),
    downtime_hours          numeric(10,1),
    anomalous_transactions  integer,
    PRIMARY KEY (vehicle_id, year_month)
);

-- ---------------------------------------------------------------- indexes on FKs (join performance)
CREATE INDEX IF NOT EXISTS ix_fft_date      ON warehouse.fact_fuel_transactions (date_key);
CREATE INDEX IF NOT EXISTS ix_fft_vehicle   ON warehouse.fact_fuel_transactions (vehicle_key);
CREATE INDEX IF NOT EXISTS ix_fft_driver    ON warehouse.fact_fuel_transactions (driver_key);
CREATE INDEX IF NOT EXISTS ix_fft_station   ON warehouse.fact_fuel_transactions (station_location_key);
CREATE INDEX IF NOT EXISTS ix_fvo_date      ON warehouse.fact_vehicle_operations (date_key);
CREATE INDEX IF NOT EXISTS ix_fvo_vehicle   ON warehouse.fact_vehicle_operations (vehicle_key);
CREATE INDEX IF NOT EXISTS ix_fvo_driver    ON warehouse.fact_vehicle_operations (driver_key);
CREATE INDEX IF NOT EXISTS ix_fm_opened     ON warehouse.fact_maintenance (opened_date_key);
CREATE INDEX IF NOT EXISTS ix_fm_vehicle    ON warehouse.fact_maintenance (vehicle_key);
CREATE INDEX IF NOT EXISTS ix_fa_vehicle    ON warehouse.fuel_anomalies (vehicle_id, transaction_date);
CREATE INDEX IF NOT EXISTS ix_kpi_month     ON warehouse.agg_kpi_vehicle_monthly (year_month);

COMMENT ON TABLE warehouse.fact_fuel_transactions IS 'Grain: one fuel purchase (fuel card / internal depot). Consumption is computed fill-to-fill.';
COMMENT ON TABLE warehouse.fact_vehicle_operations IS 'Grain: one dispatched operation (road trip or equipment shift) from the TMS.';
COMMENT ON TABLE warehouse.fact_maintenance IS 'Grain: one CMMS work order (preventive, corrective or breakdown).';
