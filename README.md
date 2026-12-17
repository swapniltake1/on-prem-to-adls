# On-Premises PostgreSQL to Azure Data Lake Storage Gen2

[![Azure Data Factory](https://img.shields.io/badge/Azure-Data%20Factory-0078D4?logo=microsoftazure&logoColor=white)](https://azure.microsoft.com/products/data-factory/)
[![Azure Data Lake](https://img.shields.io/badge/Azure-Data%20Lake%20Storage%20Gen2-0078D4?logo=microsoftazure&logoColor=white)](https://azure.microsoft.com/products/storage/data-lake-storage/)
[![Azure Databricks](https://img.shields.io/badge/Azure-Databricks-FF3621?logo=databricks&logoColor=white)](https://azure.microsoft.com/products/databricks/)
[![PySpark](https://img.shields.io/badge/Apache-PySpark-E25A1C?logo=apachespark&logoColor=white)](https://spark.apache.org/docs/latest/api/python/)

An end-to-end data engineering project that demonstrates how to incrementally extract data from an on-premises PostgreSQL database, land it in Azure Data Lake Storage Gen2 (ADLS Gen2) using Azure Data Factory (ADF), and prepare it for downstream transformation with Azure Databricks and Delta Lake.

The solution focuses on **metadata-driven ingestion, watermark-based incremental loading, secure connectivity, and a medallion-style lakehouse design**.

---

## Table of contents

- [Solution overview](#solution-overview)
- [Architecture](#architecture)
- [Technology stack](#technology-stack)
- [Source tables and watermarks](#source-tables-and-watermarks)
- [ADF ingestion workflow](#adf-ingestion-workflow)
- [Data lake layout](#data-lake-layout)
- [Medallion transformation design](#medallion-transformation-design)
- [Repository structure](#repository-structure)
- [Prerequisites](#prerequisites)
- [Deployment and configuration](#deployment-and-configuration)
- [Incremental load logic](#incremental-load-logic)
- [Monitoring and failure handling](#monitoring-and-failure-handling)
- [Security considerations](#security-considerations)
- [Validation checklist](#validation-checklist)
- [Future enhancements](#future-enhancements)

---

## Solution overview

This project moves operational data from an on-premises PostgreSQL source into ADLS Gen2. Azure Data Factory orchestrates the ingestion and uses a PostgreSQL watermark metadata table to identify records that need to be copied on each run.

The ingestion is configured for five source entities:

- `payments`
- `ratings`
- `rides`
- `users`
- `vehicles`

Instead of reloading the complete source tables on every run, ADF reads each table's last successful watermark and extracts only records beyond that boundary. The resulting files are stored in the Bronze landing area in Parquet format.

Azure Databricks is used for downstream processing. The intended lakehouse progression is Bronze → Silver → Gold, with Delta Lake as the storage format for curated layers.

### Key engineering concepts demonstrated

- On-premises connectivity through a Self-hosted Integration Runtime (SHIR).
- Metadata-driven processing of multiple tables.
- Incremental extraction using table-specific watermark columns.
- Dynamic ADF expressions and parameterized datasets.
- Parquet landing in ADLS Gen2.
- Delta Lake transformations with PySpark.
- Unity Catalog and managed identity-based access to the lake.
- Pipeline monitoring, operational alerts, and failure handling.

---

## Architecture

### End-to-end data flow

```mermaid
flowchart LR
    A["On-premises PostgreSQL"] --> B["Self-hosted Integration Runtime"]
    B --> C["Azure Data Factory"]
    C --> D["Read watermark metadata"]
    D --> E["ForEach source table"]
    E --> F["Incremental source query"]
    F --> G["Copy activity"]
    G --> H[("ADLS Gen2 · Bronze<br/>Parquet")]
    G --> I["Update watermark<br/>after successful copy"]
    H --> J["Azure Databricks"]
    J --> K[("Silver · Delta Lake")]
    K --> L[("Gold · Delta Lake")]
    L --> M["Analytics / BI"]
```

### Incremental ingestion sequence

```mermaid
sequenceDiagram
    autonumber
    participant ADF as Azure Data Factory
    participant PG as PostgreSQL
    participant WM as Watermark table
    participant IR as Self-hosted IR
    participant Lake as ADLS Gen2

    ADF->>WM: Read table name, watermark column and last value
    WM-->>ADF: Watermark metadata
    loop For each configured table
        ADF->>PG: Select rows newer than last watermark
        PG-->>ADF: Incremental result set
        ADF->>IR: Execute copy through SHIR
        IR->>Lake: Write Parquet files to Bronze
        Lake-->>ADF: Copy result
        alt Copy succeeds
            ADF->>PG: Advance watermark to copied maximum value
            PG-->>ADF: Watermark updated
        else Copy fails
            ADF->>ADF: Preserve previous watermark and fail the run
        end
    end
```

> **Watermark safety principle:** advance a table's watermark only after its corresponding copy has completed successfully. If a copy fails, retaining the previous watermark allows the records to be picked up on a retry.

---

## Technology stack

| Component | Purpose |
|---|---|
| PostgreSQL | On-premises relational source |
| Azure Data Factory | Pipeline orchestration and copy operations |
| Self-hosted Integration Runtime | Secure connectivity from ADF to the on-premises source |
| Azure Data Lake Storage Gen2 | Scalable data lake storage |
| Parquet | Bronze-layer landing format |
| Azure Databricks | Distributed data processing |
| PySpark | Data cleansing and transformation |
| Delta Lake | ACID-enabled storage for curated data |
| Unity Catalog | Data and storage access governance |
| Azure Monitor | Operational monitoring and alerting |

---

## Source tables and watermarks

The pipeline processes the following source tables using table-specific watermark columns.

| Source table | Watermark column | Data type / behaviour |
|---|---|---|
| `payments` | `payment_time` | Timestamp |
| `ratings` | `rated_at` | Timestamp |
| `rides` | `requested_at` | Timestamp |
| `users` | `signup_date` | Date |
| `vehicles` | `vehicle_id` | Integer identifier |

The watermark metadata is maintained in PostgreSQL:

```sql
CREATE TABLE public.pipeline_watermark (
    table_name          VARCHAR(100) PRIMARY KEY,
    watermark_column    VARCHAR(100) NOT NULL,
    last_watermark_value VARCHAR(100) NOT NULL,
    last_run_status     VARCHAR(50),
    updated_on          TIMESTAMP DEFAULT NOW()
);
```

Example metadata query:

```sql
SELECT
    table_name,
    watermark_column,
    last_watermark_value,
    last_run_status,
    updated_on
FROM public.pipeline_watermark
ORDER BY table_name;
```

**Important design consideration:** the selected columns support append-style incremental extraction. A date or creation-time watermark does not automatically detect updates or deletes to older records. For full change capture, introduce a reliable `updated_at` column, CDC, or a reconciliation strategy. The `vehicles` table uses an integer identifier; this is suitable only if new records receive monotonically increasing identifiers and existing records are not updated in a way that must be captured.

---

## ADF ingestion workflow

At a high level, the pipeline follows this sequence:

1. **Lookup watermark metadata** — retrieve the configured source tables and their current watermark values.
2. **ForEach** — iterate over the table metadata.
3. **Build the incremental query** — select rows whose watermark value is greater than the stored value.
4. **Copy data** — use the Self-hosted Integration Runtime to read PostgreSQL and write Parquet data to the Bronze container.
5. **Update watermark** — after a successful copy, persist the maximum watermark value copied for that table.
6. **Failure path** — do not advance the watermark when extraction or copy fails; surface the failure for monitoring.

The dataset is parameterized by table name so the same copy pattern can be reused for multiple source tables. The destination folder is resolved dynamically for the current table.

### Expected Bronze folder layout

```text
bronze/
├── payments/
├── ratings/
├── rides/
├── users/
└── vehicles/
```

The exact number and names of files depend on the Copy activity settings and the volume of data in each run.

---

## Data lake layout

The storage account is organized into separate containers for the medallion layers.

```text
ADLS Gen2 storage account
│
├── bronze/
│   ├── payments/
│   ├── ratings/
│   ├── rides/
│   ├── users/
│   └── vehicles/
│
├── silver/
│   └── <cleansed Delta datasets>
│
└── gold/
    └── <analytics-ready Delta datasets>
```

| Layer | Responsibility | Typical format |
|---|---|---|
| Bronze | Raw source extracts, retained close to their source representation | Parquet |
| Silver | Cleaned, standardized, deduplicated and quality-checked data | Delta |
| Gold | Business-level facts, dimensions and aggregates for reporting | Delta |

---

## Medallion transformation design

The Databricks processing design follows the medallion architecture.

```mermaid
flowchart TB
    subgraph B["BRONZE · Raw ingestion"]
        B1["payments"]
        B2["ratings"]
        B3["rides"]
        B4["users"]
        B5["vehicles"]
    end

    subgraph S["SILVER · Cleansed and conformed"]
        S1["Standardize column names and types"]
        S2["Trim and normalize values"]
        S3["Remove invalid primary keys"]
        S4["Deduplicate records"]
        S5["Add ingestion metadata"]
    end

    subgraph G["GOLD · Business-ready model"]
        G1["dim_users"]
        G2["dim_vehicles"]
        G3["dim_date"]
        G4["fact_rides"]
        G5["fact_payments"]
        G6["fact_ratings"]
        G7["Daily business metrics"]
    end

    B --> S1 --> S2 --> S3 --> S4 --> S5
    S5 --> G1
    S5 --> G2
    S5 --> G3
    S5 --> G4
    S5 --> G5
    S5 --> G6
    G4 --> G7
    G5 --> G7
    G6 --> G7
```

### Silver layer

The Silver layer is responsible for preparing reliable, consistent datasets. Typical operations include:

- Standardizing column names.
- Trimming string values.
- Removing records with null primary keys.
- Deduplicating by business or primary key.
- Adding ingestion metadata where available.
- Writing curated datasets in Delta format.

### Gold layer

The proposed Gold model is designed for analytics and reporting:

| Dataset | Description |
|---|---|
| `dim_users` | User and customer attributes |
| `dim_vehicles` | Vehicle attributes |
| `dim_date` | Calendar attributes for time-based analysis |
| `fact_rides` | Ride-level measures and relationships |
| `fact_payments` | Payment transactions and amounts |
| `fact_ratings` | Ride and driver rating information |
| `agg_daily_business_metrics` | Daily operational and revenue KPIs |

Example business metrics include ride volume, completed and cancelled rides, revenue, average fare, ratings, ride duration, and daily trends.

> The Gold entities above describe the target analytical model. Confirm the actual notebook and table implementation in the deployed Databricks workspace before treating every dataset as delivered.

---

## Repository structure

The repository contains the Azure Data Factory resource definitions and supporting project configuration.

```text
on-prem-to-adls/
│
├── dataset/             # ADF datasets and dataset parameters
├── factory/             # Data Factory resource definition
├── integrationRuntime/  # Integration Runtime configuration
├── linkedService/      # Source and destination connections
├── pipeline/            # Pipeline definitions and activities
├── publish_config.json  # ADF publish configuration
└── README.md            # Project documentation
```

The deployed Azure resources, linked-service credentials, storage containers, access assignments, and Databricks workspace configuration are environment-specific and should be configured separately.

---

## Prerequisites

Before deploying or running the solution, provision:

- An on-premises PostgreSQL instance with network access from the Self-hosted Integration Runtime machine.
- An Azure Data Factory instance.
- A Windows machine or server for the Self-hosted Integration Runtime.
- A supported Java Runtime Environment if required by the installed SHIR connector/runtime configuration.
- An ADLS Gen2-enabled Azure Storage account with Bronze, Silver and Gold containers as required.
- Azure Databricks workspace and compatible compute.
- A Databricks Access Connector and Unity Catalog storage credential/external locations if using managed identity-based lake access.
- Appropriate Azure RBAC and Unity Catalog permissions.

---

## Deployment and configuration

### 1. Configure the Self-hosted Integration Runtime

1. Create or select an Azure Data Factory instance.
2. In ADF Studio, open **Manage → Integration runtimes**.
3. Create a Self-hosted Integration Runtime.
4. Download and install it on a machine that can reach the PostgreSQL server.
5. Register the runtime using the authentication key from ADF.
6. Confirm that the runtime status is **Running**.

### 2. Configure linked services

Create and test the required linked services:

- PostgreSQL source linked service, using the Self-hosted Integration Runtime.
- ADLS Gen2 destination linked service, using the approved authentication method.

Do not commit database passwords, storage account keys, client secrets, or access tokens to the repository.

### 3. Configure datasets and pipeline parameters

1. Import or deploy the ADF resources from this repository.
2. Review linked-service references and environment-specific values.
3. Confirm the source table metadata and watermark configuration.
4. Confirm the parameterized destination path resolves to the intended Bronze table folder.
5. Validate the incremental query and watermark update logic before triggering a production run.

### 4. Configure ADLS Gen2 and Databricks access

For managed identity-based access:

1. Create an Azure Databricks Access Connector.
2. Grant its managed identity the required Storage Blob Data permissions on the storage account or relevant containers.
3. Create a Unity Catalog storage credential using the Access Connector identity.
4. Create external locations for the required containers.
5. Grant the Databricks principal the necessary read and write privileges.
6. Verify access from the selected Unity Catalog-compatible compute.

Avoid mixing account-key Spark configuration with Unity Catalog managed-identity access. Keep credentials in managed secret stores or supported identity-based authentication.

### 5. Execute and validate

1. Run the pipeline manually for the initial load.
2. Confirm that all expected table folders and Parquet files are present in Bronze.
3. Compare source and destination row counts.
4. Inspect the watermark metadata after successful copies.
5. Run the pipeline again to validate incremental behaviour.
6. Confirm that a no-new-data run completes successfully without advancing a watermark incorrectly.

---

## Incremental load logic

Conceptually, each source query filters on the configured watermark:

```sql
SELECT *
FROM public.<source_table>
WHERE <watermark_column> > <last_watermark_value>;
```

The actual ADF query should use safely parameterized or validated table and column identifiers, and correctly formatted values for the underlying data types.

For each table:

- Read the previous watermark.
- Extract records beyond that value.
- Determine the maximum watermark in the successfully copied result.
- Update the metadata only after the copy succeeds.
- If no rows are returned, retain the existing watermark and complete the table iteration successfully.

**Boundary handling:** using only `>` can miss records that arrive later with the same timestamp as the last processed record. For production-grade ingestion, consider a composite watermark (timestamp plus unique key), a small overlap window with deduplication, or source CDC. Also account for timezone consistency and late-arriving records.

---

## Monitoring and failure handling

Use ADF monitoring and Azure Monitor to make pipeline execution observable.

Recommended operational controls:

- Review pipeline runs and activity runs in **ADF Studio → Monitor**.
- Configure Azure Monitor alerts for failed pipeline runs.
- Route alerts through an Action Group (for example, email notifications).
- Capture pipeline run ID, pipeline name, failed activity, error message, and execution timestamp in detailed notifications where implemented.
- Ensure a failed copy does not update its watermark.
- Retain diagnostic logs according to the environment's operational and compliance requirements.

A successful pipeline with zero copied rows can be an expected outcome when no records are newer than the stored watermarks.

---

## Security considerations

- Store secrets in Azure Key Vault or another approved secret manager.
- Prefer managed identity where supported.
- Apply least-privilege Azure RBAC and Unity Catalog grants.
- Restrict network access to PostgreSQL and storage resources.
- Never commit passwords, tokens, connection strings containing secrets, or storage account keys.
- Separate development, test, and production configuration.
- Review diagnostic logs to ensure credentials and sensitive source data are not exposed.

---

## Validation checklist

| Check | Expected result |
|---|---|
| Self-hosted Integration Runtime | Online and able to reach PostgreSQL |
| PostgreSQL linked service | Connection test succeeds |
| ADLS linked service | Authentication and write test succeed |
| Watermark Lookup | Returns configured table metadata |
| ForEach | Iterates through the expected source tables |
| Incremental Copy | Reads only rows beyond the stored watermark |
| Bronze landing | Parquet files are written to the correct table folder |
| Watermark update | Advances only after successful copy |
| No-new-data execution | Completes successfully with zero new rows |
| Databricks access | Can read Bronze and write to the configured curated layer |
| Failure alert | Notification is delivered when a pipeline run fails |

---

## Future enhancements

Potential next steps to make the platform more production-ready:

- Add CDC or reliable update/delete capture for mutable source tables.
- Implement composite watermarks or overlap-window extraction for late-arriving data.
- Replace full Silver/Gold refreshes with Delta MERGE-based incremental processing where appropriate.
- Add schema evolution controls and automated data quality assertions.
- Add reconciliation reports for source-to-lake row counts and key-level checks.
- Orchestrate Databricks Workflows from ADF with explicit dependency and retry policies.
- Centralize operational logs and metrics in Azure Monitor / Log Analytics.
- Add CI/CD deployment across development, test and production environments.

---

## Author

**Swapnil Take**

Data Engineering | Azure Data Factory | Azure Databricks | PySpark | SQL | Delta Lake

- GitHub: [swapniltake1](https://github.com/swapniltake1)

---

If you find this project useful, feel free to ⭐ the repository.
