-- Operational metadata: pipeline runs and data quality results (queried by the API / BI).
CREATE SCHEMA IF NOT EXISTS audit;

CREATE TABLE IF NOT EXISTS audit.pipeline_runs (
    run_id        varchar(80)  PRIMARY KEY,
    pipeline      varchar(60)  NOT NULL,
    step          varchar(60)  NOT NULL,
    status        varchar(20)  NOT NULL,
    started_at    timestamptz  NOT NULL,
    finished_at   timestamptz,
    rows_written  bigint,
    details       jsonb
);

CREATE TABLE IF NOT EXISTS audit.data_quality_results (
    run_id        varchar(80)   NOT NULL,
    check_name    varchar(120)  NOT NULL,
    layer         varchar(20)   NOT NULL,
    dataset       varchar(60)   NOT NULL,
    severity      varchar(10)   NOT NULL,       -- error | warn
    status        varchar(10)   NOT NULL,       -- pass | fail
    observed      double precision,
    threshold     double precision,
    details       text,
    checked_at    timestamptz   NOT NULL DEFAULT now(),
    PRIMARY KEY (run_id, check_name)
);
