# Airbnb Data Engineering Pipeline

A data engineering and analytics project that builds a PostgreSQL warehouse from monthly Airbnb listing snapshots and NSW Local Government Area (LGA) / Census reference data. Apache Airflow orchestrates ingestion, dbt transforms and snapshots the data, and SQL reporting models produce monthly analytical views.

> **Scope note:** This README is based on the files present in this repository archive. The archive does not include the source CSV datasets, an Airflow deployment configuration, a dbt `profiles.yml`, dbt Cloud job settings, or execution logs. The commands and setup notes below describe the intended workflow; they have not been validated against a live environment.

## Project overview

The pipeline is designed to:

1. Load monthly Airbnb listing extracts and reference CSV files into a PostgreSQL **Bronze** schema.
2. Clean and standardise source fields in dbt **Silver** models.
3. map host-reported suburbs and listing neighbourhoods to NSW LGAs.
4. Maintain historical host and listing attributes using dbt snapshots (SCD Type 2).
5. Build a **Gold** dimensional warehouse with a monthly listing fact table.
6. Publish reporting views and SQL analyses about listing activity, estimated stays and revenue, host geography, property types, and Census demographics.

The analytical SQL uses the reporting period **May 2020 to April 2021**. The Airflow ingestion DAG itself accepts a reporting month through run configuration, so the code is not intrinsically restricted to that period.

## Architecture

```text
Airbnb monthly listing CSVs       NSW reference CSVs
             |                            |
             +-------------+--------------+
                           |
                    Apache Airflow
                (manual, parameterised DAG)
                           |
                           v
                  PostgreSQL: bronze
                  raw source tables
                           |
                           v
                    dbt: Silver
             staging + intermediate models
             - type casting and cleaning
             - suburb/LGA mapping
             - host/listing snapshot inputs
                           |
                           v
                    dbt snapshots
                  snap_host / snap_listing
                    (SCD Type 2)
                           |
                           v
                     dbt: Gold
             dimensions + monthly fact table
                           |
                           v
                 Gold reporting views
             host LGA / listing LGA /
                property type marts
                           |
                           v
                 SQL analytical queries
                    part_4.sql
```

### Technology

- **Python** — ingestion and orchestration task logic.
- **Apache Airflow** — coordinates reference-data loads, monthly listing loads, and the downstream dbt Cloud job.
- **PostgreSQL** — stores the Bronze source tables and transformed warehouse models.
- **dbt** — SQL transformations, model dependencies, and snapshots.
- **dbt Cloud API** — triggered by the Airflow DAG after ingestion completes.

## Data sources and expected files

The DAG expects files beneath the Airflow/Composer data directory:

`/home/airflow/gcs/data`

| Data | Expected file | Bronze table |
|---|---|---|
| Monthly Airbnb listings | `MM_YYYY.csv` (for example, `05_2020.csv`) | `raw_listings` |
| 2016 Census G01 | `2016Census_G01_NSW_LGA.csv` | `raw_census_g01` |
| 2016 Census G02 | `2016Census_G02_NSW_LGA.csv` | `raw_census_g02` |
| NSW LGA codes | `NSW_LGA_CODE.csv` | `raw_lga_code` |
| NSW suburb-to-LGA mapping | `NSW_LGA_SUBURB.csv` | `raw_lga_suburb` |

The reference files are configured by fixed filenames in `Combined_Airflow_DAG.py`. The listing file is selected from the requested month.

The ingestion code validates CSV headers against the columns defined in PostgreSQL. It also checks row field counts and rejects non-empty unnamed columns (with a specific allowance for blank header columns in the suburb mapping file).

## Warehouse design

### Bronze — raw ingestion

`part_1.sql` creates the `bronze` schema and five raw tables. Source fields are stored primarily as text so that the original CSV values can be loaded before type conversion. The listing table also records:

- `source_file` — source-file provenance.
- `loaded_at` — database load timestamp.
- `snapshot_month` — reporting month assigned to the monthly file.

The Census and geography reference tables also retain `source_file` and `loaded_at`.

### Silver — staging and intermediate transformations

Silver models are configured as views in `dbt_project.yml`.

**Staging models**

- `stg_listings.sql` — casts IDs, dates, booleans, numeric fields and review scores; standardises geography labels; preserves monthly history and source metadata.
- `stg_census_g01.sql` — cleans the 2016 Census G01 demographic counts and converts count fields to integers.
- `stg_census_g02.sql` — cleans Census medians and averages and converts them to numeric types.
- `stg_lga_code.sql` — trims LGA codes and standardises LGA names.
- `stg_lga_suburb.sql` — standardises suburb and LGA names.
- `sources.yml` — declares the five Bronze source tables to dbt.

**Intermediate models**

- `int_suburb_lga.sql` — joins suburb-to-LGA mappings to LGA codes.
- `int_listings_geography.sql` — enriches listing records with listing-LGA and host-neighbourhood geography, while retaining missing, unmatched and overseas mapping statuses.
- `int_host_entity.sql` — selects one host observation from the latest loaded month for snapshotting.
- `int_listing_entity.sql` — selects listing attributes from the latest loaded month for snapshotting.

The transformations deliberately retain monthly listing observations rather than silently deduplicating the historical source data. Several joins are left joins so that unmatched geography remains visible instead of dropping records.

### Snapshots — historical dimensions

Two dbt snapshots are defined:

- `snap_host.sql` — tracks host attribute history using `host_id` as the unique key.
- `snap_listing.sql` — tracks listing attribute history using `listing_id` as the unique key.

Both use dbt's timestamp strategy with `observed_at` as the update timestamp. Their target schema is configured as the dbt target schema with `_silver` appended.

The snapshot input models select the latest reporting month. The comments in the models indicate that each month's snapshots should be processed before loading the following month, so historical changes can be captured sequentially.

### Gold — dimensional warehouse

Gold models are configured as tables, except the reporting datamarts, which are views.

**Dimensions and reference models**

| Model | Purpose |
|---|---|
| `dim_host.sql` | Host dimension built from snapshot history; includes version keys and validity intervals. |
| `dim_listing.sql` | Listing dimension built from snapshot history; includes version keys and validity intervals. |
| `dim_lga.sql` | LGA lookup dimension. |
| `dim_suburb.sql` | Suburb/LGA dimension with a generated key. |
| `dim_month.sql` | Reporting-month dimension derived from `snapshot_month`. |
| `ref_census_g01.sql` | Cleaned Census demographic counts. |
| `ref_census_g02.sql` | Cleaned Census medians and averages. |

**Fact table**

`fct_listing_month.sql` has the declared grain of **one listing observation per reporting month**. It includes:

- Listing, host, month and geographic keys.
- Price, availability, review counts and review scores.
- `estimated_stays` and `estimated_revenue`.

The estimates are assignment proxies derived from the 30-day availability field:

- If a listing is inactive, estimated stays and revenue are set to zero.
- If active and `availability_30` is between 0 and 30, estimated stays are `30 - availability_30`.
- Estimated revenue is estimated stays multiplied by the observed price, where the inputs are valid.
- Missing or invalid inputs remain `NULL` rather than being silently treated as zero.

These values are estimates from listing availability, **not confirmed bookings or observed Airbnb revenue**.

The fact model joins listing and host dimension versions using their SCD2 validity intervals (inclusive start, exclusive end).

**Reporting datamarts**

- `dm_host_neighbourhood.sql` — monthly host-neighbourhood LGA metrics, including distinct hosts, active listings, average estimated revenue per active listing, estimated revenue per host, and missing-revenue counts. Unknown or overseas host geography is retained in a NULL-LGA group.
- `dm_listing_neighbourhood.sql` — monthly listing-neighbourhood metrics, including listing activity, price statistics, host counts, superhost rate, review scores, estimated stays/revenue and adjacent-month activity changes.
- `dm_property_type.sql` — similar monthly metrics grouped by property type, room type and accommodation capacity.

## Orchestration: Airflow DAG

`Combined_Airflow_DAG.py` defines the DAG:

`assignment3_bronze_load`

It is manually triggered (`schedule_interval=None`) and permits one active run at a time.

### Task flow

1. Four reference-data tasks can run in parallel:
   - `load_raw_census_g01`
   - `load_raw_census_g02`
   - `load_raw_lga_code`
   - `load_raw_lga_suburb`
2. `load_listings` runs after the reference tasks finish or are intentionally skipped. It does not proceed if a reference task fails.
3. `run_dbt_cloud_job` runs after the listing load succeeds. It triggers the configured dbt Cloud job and polls for completion for up to one hour.

### Run configuration

The DAG reads configuration from the Airflow Variable `bronze_load_config` and/or the DAG trigger configuration.

Example configuration:

```json
{
  "month": "2020-05",
  "load_references": true
}
```

- `month` is required and must use zero-padded `YYYY-MM` format.
- `load_references` is an optional boolean and defaults to `true`.
- When `load_references` is `false`, the four reference tasks are skipped and the listing load can still proceed.

### Loading behaviour and safeguards

- The Airflow PostgreSQL connection ID is `postgres`.
- CSV rows are inserted in batches of 1,000.
- The loader uses a PostgreSQL transaction and rolls back on failure.
- A PostgreSQL advisory transaction lock serialises cooperating loads for the same Bronze table.
- A monthly listing load deletes and replaces only the selected `snapshot_month`.
- A reference-data load replaces the contents of its corresponding reference table.
- Empty data files are rejected.
- The DAG does not automatically retry the dbt Cloud trigger task, to reduce the risk of launching duplicate remote runs after an ambiguous API timeout.

## Setup and execution

The repository archive does not include deployment-specific credentials, connection definitions, CSV data, or dbt profile configuration. The following is therefore a setup outline rather than a verified one-command installation.

### 1. Create the Bronze schema

Connect to the PostgreSQL database used by Airflow and run:

```bash
psql -h <host> -U <user> -d <database> -f part_1.sql
```

The loader checks that the required Bronze tables and metadata columns already exist.

### 2. Configure Airflow

In the Airflow environment:

1. Make the expected CSV files available beneath `/home/airflow/gcs/data`.
2. Configure the Airflow connection named `postgres`.
3. Set the `bronze_load_config` Airflow Variable, or supply the month and reference-load flag in the DAG trigger configuration.
4. Deploy `Combined_Airflow_DAG.py` to the Airflow DAGs location.

### 3. Configure dbt Cloud

The DAG expects these Airflow Variables or worker environment variables:

- `DBT_CLOUD_ACCOUNTID`
- `DBT_CLOUD_API_TOKEN`
- `DBT_CLOUD_JOBID`
- `DBT_CLOUD_URL`

Configure the dbt Cloud job to use this dbt project and the appropriate PostgreSQL target/profile. The job must execute the Silver models, snapshots and Gold models in the intended dependency order. The repository does not include the dbt Cloud job definition, so its exact commands and environment settings must be confirmed in dbt Cloud.

### 4. Trigger the DAG

Trigger `assignment3_bronze_load` with a month, for example:

```json
{
  "month": "2020-05",
  "load_references": true
}
```

The DAG loads the references, replaces that month's listing data, then triggers the dbt Cloud job.

### 5. Run the analytical SQL

After the warehouse models have been built, `part_4.sql` contains five analytical queries. Update the schema qualifiers in that file if your dbt target schema differs from the schema names used in the supplied SQL.

## Analytical questions

`part_4.sql` contains five analyses over the May 2020–April 2021 reporting window:

- **A — LGA performance and demographics:** compares high- and low-performing LGAs by average estimated revenue per active listing and joins 2016 Census demographic measures.
- **B — Median age and revenue:** calculates a Pearson correlation between LGA median age and average estimated revenue per active listing.
- **C — Neighbourhood and property performance:** identifies the five highest-revenue listing neighbourhoods and the property/room/capacity combinations with the highest estimated stays in each.
- **D — Host portfolio geography:** classifies multi-listing hosts according to whether their properties are concentrated in one LGA or distributed across multiple LGAs, while exposing incomplete geography.
- **E — Single-listing host revenue and mortgage benchmark:** compares period estimated revenue for single-listing hosts with twelve times the corresponding LGA's 2016 median monthly mortgage repayment.

The revenue and stays measures are derived proxies, so interpretations should not describe them as actual bookings or realised income.

## Repository structure

```text
DataEngineering-main/
├── Combined_Airflow_DAG.py
├── dbt_project.yml
├── part_1.sql
├── part_4.sql
├── models/
│   ├── sources.yml
│   ├── silver/
│   │   ├── stg_*.sql
│   │   └── int_*.sql
│   └── gold/
│       ├── dim_*.sql
│       ├── fct_listing_month.sql
│       ├── ref_census_*.sql
│       └── datamarts/
│           ├── dm_host_neighbourhood.sql
│           ├── dm_listing_neighbourhood.sql
│           └── dm_property_type.sql
└── snapshots/
    ├── snap_host.sql
    └── snap_listing.sql
```

## Important assumptions and review notes

These points are visible from the supplied code and should be checked before presenting the project as a fully production-tested pipeline:

1. **Query A title/implementation mismatch:** its opening comment refers to the top 13 and lowest 13 LGAs, but the SQL currently selects `top_rank <= 3` and `bottom_rank <= 3` (three in each group). Update either the comment or the ranking filters to match the intended analysis.
2. **Query E's comparison period:** the query sums estimated revenue over the selected period but compares it with twelve times the monthly mortgage benchmark. It reports hosts with fewer than 12 observed months, but does not annualise revenue for those hosts. Interpret the comparison accordingly or add a clear eligibility rule/normalisation if a full 12-month comparison is required.
3. **Snapshot sequencing matters:** because snapshot inputs use the latest loaded month, process each month's dbt snapshots before loading the next month if you need to preserve every monthly change.
4. **Reference replacement is destructive by design:** when `load_references` is true, each reference table is replaced in full. Ensure the reference CSVs are complete and correct before triggering a load.
5. **Schema names are environment-dependent:** `dbt_project.yml` configures custom schemas, while `part_4.sql` uses explicit `dbt_jdahal_gold` qualifiers. Confirm these names against the active dbt profile/target and schema-generation behaviour.
6. **No automated tests are included in this archive:** there are no visible dbt test definitions, test files, or CI configuration in the supplied project. Consider adding uniqueness, not-null, accepted-value, relationship and fact-grain tests.
7. **Execution is not demonstrated by the archive:** the code shows an intended pipeline, but the archive does not contain run logs, database outputs or deployment configuration to establish that the full workflow has executed successfully.

## Potential next improvements

- Add dbt schema tests for natural keys, SCD2 version keys, referential integrity and the listing-month fact grain.
- Add freshness and row-count checks for source data and ingestion.
- Add explicit data-quality reporting for unmatched suburb/LGA mappings and invalid numeric/date values.
- Document the exact dbt Cloud job commands, target schema names and deployment environment.
- Add a reproducible local development setup (for example, dependency/version files and a dbt profile template with secrets kept out of source control).
- Add a data dictionary describing the fields and the assumptions behind estimated stays and estimated revenue.
- Add pipeline monitoring and alerting for failed ingestion, failed dbt runs, unexpected row-count changes and missing monthly files.

## Current repository limitations

The ZIP contains the DAG, SQL DDL, dbt project configuration, dbt models, snapshots and analytical SQL. It does **not** contain the CSV datasets, a `profiles.yml`, dependency lock/requirements files, dbt tests, macros, seeds, CI configuration, deployment manifests, or evidence of successful runs. Those items may exist in the original environment, but they are not present in this archive.
