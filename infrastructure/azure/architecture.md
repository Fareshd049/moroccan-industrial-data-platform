# Azure target architecture

This is a design, not a deployment: nothing here has been provisioned. It maps every local component to the
target Azure service, explains the choice and lists what changes in the code.

## Mapping

| Local (Docker) | Azure | Notes |
|---|---|---|
| `data/` lake folders | **ADLS Gen2** (hierarchical namespace), containers `bronze`, `silver`, `gold` | Delta tables unchanged; path set via `MIOP_DATA_DIR=abfss://...` |
| PySpark local mode | **Azure Databricks** (jobs compute, autoscaling 2–8 workers), alternative: Synapse Spark pools | Same `miop.processing` jobs, packaged as a wheel; Unity Catalog for governance |
| Airflow LocalExecutor | **Azure Data Factory** triggering Databricks jobs, **or** Managed Airflow (ADF Workflow Orchestration Manager) to keep the DAGs as-is | Keeping Airflow = zero DAG rewrite |
| Postgres 16 container | **Azure Database for PostgreSQL – Flexible Server** (General Purpose, zone-redundant HA) | Same DDL, same dbt project |
| dbt in a venv | dbt Core in a Databricks job task or an ADF custom activity / container job | `profiles.yml` already reads env vars |
| FastAPI container | **Azure Container Apps** (scale 1–5 on HTTP), image in **Azure Container Registry** | Read-only DB role unchanged |
| Mock source API / files | Real systems: SFTP → ADLS landing via ADF copy, REST via ADF or the existing ingestion code | |
| `.env` secrets | **Azure Key Vault** + **managed identities** (no passwords for ADLS; PG via Entra ID auth) | `get_settings()` reads env vars; Key Vault references fill them |
| Logs / notifications JSON | **Log Analytics** + **Azure Monitor** alerts (failed run, DQ gate failure, freshness) | JSON logs are already structured |
| Power BI Desktop → localhost | **Power BI Service**, Private Endpoint / VNet gateway to PostgreSQL, scheduled or incremental refresh | |

## Diagram

```mermaid
flowchart LR
  subgraph Sources
    S1[ERP / HR / CMMS exports] --> LZ
    S2[Fuel-card SFTP] --> LZ
    S3[Telematics] --> LZ
    S4[(TMS DB)]
    S5[Price / weather APIs]
  end
  LZ[(ADLS Gen2<br/>landing)]
  subgraph Platform["Azure (VNet, Private Endpoints)"]
    ADF[Data Factory / Managed Airflow] --> DBX[Databricks jobs<br/>Bronze → Silver → Gold]
    DBX <--> ADLS[(ADLS Gen2<br/>Delta bronze/silver/gold)]
    DBX --> PG[(PostgreSQL Flexible Server<br/>warehouse + marts + bi)]
    ADF --> DBT[dbt job] --> PG
    PG --> ACA[Container Apps<br/>FastAPI]
    KV[Key Vault] -.secrets.-> DBX & ACA & ADF
    MON[Monitor + Log Analytics] -.alerts.-> OPS((on-call))
  end
  LZ --> DBX
  S4 --> DBX
  S5 --> DBX
  PG --> PBI[Power BI Service]
```

## Security

* Everything sits in one VNet with Private Endpoints for ADLS, PostgreSQL and Key Vault; no public database endpoint.
* Managed identities everywhere: Databricks → ADLS (RBAC *Storage Blob Data Contributor* on its containers only),
  Container App → Key Vault.
* PostgreSQL roles keep the same split as locally: `miop_etl` (write), `miop_reader` (API + Power BI, read-only).
* PII: CIN numbers stay salted-hashed in Silver. The salt lives in Key Vault, and the raw CIN column exists only in Bronze,
  which is restricted to the data-engineering group.

## Cost-aware sizing (order of magnitude, West Europe)

| Item | Sizing | Rationale |
|---|---|---|
| ADLS Gen2 | < 50 GB hot, lifecycle to cool after 90 days | Bronze grows ~60 MB/year at this fleet size |
| Databricks | job clusters only, 1 run/day, ~20 min | no idle all-purpose cluster |
| PostgreSQL | GP_Standard_D2ds_v5, 128 GB | marts are small; HA only for prod |
| Container Apps | consumption plan, min 0–1 replica | low API traffic |

For this data volume, Databricks is more than strictly needed. A single Container Apps job running the same
local-mode Spark would work. The table keeps Databricks because it is the common platform choice at enterprise scale and leaves room to grow.

## What changes in the code

1. Storage paths: `LakePaths` accepts `abfss://` URIs. Spark handles them natively; pandas-based ingestion needs
   `adlfs`/`fsspec`. **This is the only real code change.**
2. Spark session: on Databricks, `get_spark()` must reuse the existing session (`SparkSession.getActiveSession()`)
   and skip the local jars and config.
3. Secrets: unchanged code, because env vars are injected from Key Vault.
4. CI/CD: the GitHub Actions workflow gains a deploy job that builds and pushes images to ACR and deploys Databricks
   bundles and the Container App (with an OIDC federated credential, no stored secrets).
