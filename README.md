# Project 4: AlloyDB PostgreSQL 18 Lakehouse Federation, Managed Sync & Direct Apache Iceberg

**Submitted by:** Somkumar Maurya (`mauryasomkumar-pixel`)  
**Google Cloud Project:** `my-skill-ville-2026`  
**AlloyDB Cluster / Instance:** `auraretail-pg18-cluster` / `auraretail-pg18-primary` (PostgreSQL 18)  
**Region:** `us-central1` (BigQuery / GCS Lakehouse Location: `US`)

---

## Implementation Summary & Verification

This repository implements **Project 4: AlloyDB Lakehouse Sync (AuraRetail Storefront)** on Google Cloud, connecting operational OLTP workloads inside **AlloyDB for PostgreSQL 18** with **BigLake Apache Iceberg** and the **Google Columnar Engine**.

### What Was Executed & Verified
1. **APIs, Networking & IAM (`./infra/01_enable_apis_and_psa.sh`)** — Enabled required APIs, configured Private Services Access (VPC Peering), and bound least-privilege IAM roles.
2. **AlloyDB PostgreSQL 18 Cluster (`./infra/02_create_alloydb_cluster.sh`)** — Provisioned `auraretail-pg18-cluster` and `auraretail-pg18-primary` with `bigquery_fdw.enabled=on`, `alloydb_sync.enabled=on`, `google_columnar_engine.enabled=on`, `google_columnar_engine.enable_iceberg_reads=on`, and `google_columnar_engine.memory_size_in_mb=1024`.
3. **Companion BigLake Iceberg Catalog (`./infra/03_prepare_euc_iceberg_catalog.sh`)** — Created `auraretail_lakehouse_euc` (`credential-mode=end-user`) and seeded Apache Iceberg tables via PyIceberg (`fulfillment.carrier_sla_metrics`: 16 rows, `fulfillment.historical_vip_fulfillment_log`: 5,000 rows).
4. **SQL Execution in AlloyDB Studio:**
   - `01_setup_operational_storefront.sql` — Created OLTP tables and seeded 6 customers & 6 live carts (**103.1 ms**).
   - `04_pattern3_direct_iceberg_tam.sql` — Mounted `carrier_sla_metrics` via `USING iceberg` and verified live OLTP + Iceberg join (**737.7 ms**, 4 rows).
   - *(Note: `02_pattern1_bigquery_fdw.sql` and `03_pattern2_alloydb_sync.sql` depend on pre-existing BigQuery tables from earlier series parts and were skipped in this standalone run.)*

### Live Latency Benchmark (`public.verify_part4_ready_surfaces()`)

Executed directly inside **AlloyDB Studio** (total execution time: **29.1 ms**):

| `pattern_surface` | `storage_or_cache` | `latency_ms` | `result_rows` | `notes` |
| :--- | :--- | :---: | :---: | :--- |
| 1. Operational Storefront (OLTP) | Local AlloyDB heap | `0.87` | `6` | 6 customers & 6 live carts |
| 2. USING iceberg (Columnar Engine) | `status=Usable` | `6.96` | `16` | `ColumnarScan=NO` |
| 3. VIP Priority Interventions | Local OLTP audit ledger | `0.48` | `0` | Revenue protected: `$0.00` |

> **Note on `ColumnarScan=NO`:** The Columnar Engine status is `Usable`. Because the seeded `carrier_sla_metrics` table contains only 16 rows, PostgreSQL's cost-based optimizer generally selects a direct scan over an in-memory columnar scan at this scale.

### Proof Screenshots

#### 1. Operational Storefront Setup (OLTP — `103.1 ms`)
![OLTP Setup Result](./01_setup_result.jpeg)

#### 2. Pattern 3: Direct Apache Iceberg Join (`737.7 ms`)
![Pattern 3 Iceberg Join](./02_pattern3_iceberg_join.jpeg)

#### 3. Verification & Latency Benchmark (`29.1 ms`)
![Latency Benchmark Verification](./03_iceberg_verification.jpeg)

---

> **Part 4 of the 5-Part Enterprise Agentic Data Science Series on Google Cloud**
>
> **Series Arc:**
> [Part 1: Gemini Data Science Agent](https://github.com/AbiramiSukumaran/project-01-data-science-agent) → [Part 2: Knowledge Catalog & Context Sets](https://github.com/AbiramiSukumaran/project-02-knowledge-catalog-semantics) → [Part 3: Borderless Lakehouse (Iceberg)](https://github.com/AbiramiSukumaran/project-03-borderless-lakehouse) → **Part 4: AlloyDB Lakehouse Federation & Sync (This Repo)** → Part 5: ADK + MCP Toolbox (Java) Multi-Agent Research Graph

![AuraRetail Part 4 Architecture](docs/images/alloydb_lakehouse_arch.jpg)

## Business Overview

In **Part 3**, Supply Chain, Finance, and Data Science unified on a single live Apache Iceberg lakehouse and diagnosed the root cause of VIP churn: stockouts at **`WH-EU-FRA`** and **`WH-APAC-SIN`**, plus chronic SLA breaches on **`CAR-EUROFAST`** and **`CAR-APACX`**.

But diagnosing risk in a warehouse doesn't stop an Enterprise VIP customer from clicking **Place Order** on a doomed shipment *right now*.

In **Part 4**, AuraRetail bridges **analytics → live operational action** inside **AlloyDB for PostgreSQL 18 (`auraretail-pg18-cluster`)**—answering:

> *"How does a live transactional checkout and customer-support database read open Apache Iceberg and BigQuery intelligence in real time—with zero brittle ETL pipelines—to prevent stockouts, auto-reroute VIP orders, and track support interventions in milliseconds?"*

### All Three AlloyDB PostgreSQL 18 Patterns — Side by Side

![Choosing Your AlloyDB PostgreSQL 18 Lakehouse Integration Pattern](docs/images/three_patterns_matrix.jpg)

| # | Pattern | Mechanism | Reads From | Freshness & Mode | Why We Use It in AuraRetail |
|---|---|---|---|---|---|
| **1** | **Live Lakehouse Federation** | `bigquery_fdw` (`bigquery_server`) | Part 3's `auraretail_ds.v_vip_fulfillment_risk` & 4-part `auraretail_lakehouse.fulfillment.partner_shipments` (`vended-credentials`) | **Real-time**, read-only, pushdown to BigQuery | Supports `vended-credentials` catalogs, governed BigQuery views, and schema-evolved Iceberg tables (`priority_reroute_eligible`, `restock_eta_days`) in place. |
| **2** | **Managed Table Sync** | `alloydb_sync` *(PG 18 only)* | Materialized 3-part BQ tables (`vip_fulfillment_risk_snapshot` & `warehouse_inventory_snapshot`) | **One-time writable copy** (`import_bq_table`) + **1-hour periodic mirror** (`create_bq_sync_table`) | Gives checkout sub-millisecond local reads on `warehouse_inventory_mirror` and lets support agents **update** live statuses in writable `vip_reroute_queue`. |
| **3** | **Direct Apache Iceberg TAM** | `USING iceberg` + Columnar Engine *(Preview, PG 18+)* | Companion `end-user` BigLake catalog `auraretail_lakehouse_euc` (`bl://.../databases/fulfillment/tables/...`) | **Direct scan** (latest snapshot) + **in-memory `ColumnarScan`** (`google_columnar_engine_add`) | Direct Parquet reads from GCS without routing through BigQuery; sub-second in-memory analytical scans over append-only historical Iceberg data. |

![Live VIP Checkout Rescue: Before vs After](docs/images/vip_checkout_rescue_flow.jpg)

---

## Repository Structure

```text
project-04-alloydb-lakehouse-sync/
├── .agents/skills/auraretail-alloydb-lab/     # Interactive guided lab skill + troubleshooting reference
├── data/
│   └── generate_storefront_ops_data.py        # Zero-dependency generator for live carts, customers & EUC Iceberg logs
├── infra/
│   ├── 01_enable_apis_and_psa.sh              # APIs, Private Services Access (VPC peering) & user IAM (--condition=None)
│   ├── 02_create_alloydb_cluster.sh           # Creates PG 18 cluster + primary instance (all flags set) + cluster SA IAM
│   ├── 03_prepare_euc_iceberg_catalog.sh      # Creates `end-user` BigLake catalog, seeds Iceberg + BQ sync tables
│   └── 99_cleanup.sh                          # Safe teardown of Part 4 resources (preserves Parts 1–3!)
├── sql/
│   ├── 00_bq_materialize_sync_sources.sql     # BigQuery pre-step: 3-part native serving tables for alloydb_sync
│   ├── 01_setup_operational_storefront.sql    # Live OLTP tables: storefront_customers, live_checkout_carts, interventions
│   ├── 02_pattern1_bigquery_fdw.sql           # Pattern 1: bigquery_server, least-privilege FDW & live checkout join
│   ├── 03_pattern2_alloydb_sync.sql           # Pattern 2: import_bq_table (writable) + create_bq_sync_table (1h mirror)
│   ├── 04_pattern3_direct_iceberg_tam.sql     # Pattern 3: USING iceberg + Columnar Engine (Custom Scan / ColumnarScan)
│   ├── 05_part5_agent_ready_views.sql         # Unified views + transactional `trigger_vip_priority_reroute()` for Part 5
│   └── 06_verify_part4_end_to_end.sql         # Pure-SQL end-to-end verification & latency benchmark (zero proxy!)
├── scripts/
│   ├── 01_seed_euc_iceberg_table.py           # PyIceberg client (`end-user` mode) seeding append-only Parquet Iceberg tables
│   ├── 02_run_sql_suite.py                    # Renders SQL 01–06 for AlloyDB Studio UI (or runs via psycopg + Auth Proxy)
│   └── 03_verify_part4_end_to_end.py          # Optional CLI benchmark (only needed if using AlloyDB Auth Proxy)
├── okf_extension/
│   └── alloydb_operational_context.md         # OKF v0.2 context extension documenting live AlloyDB operational tables/views
├── docs/
│   ├── IMPLEMENTATION_GUIDE.md                # Step-by-step runbook (AlloyDB Studio UI + optional Auth Proxy CLI)
│   ├── BLOG_POST.md                           # Full publication-ready technical blog post
│   └── images/                                # Architecture, 3-pattern decision matrix & VIP rescue diagrams
├── tests/
│   └── validate_project.py                    # Zero-dependency checks (data, AST, bash -n, SQL, docs, zero-secret scan)
├── 01_setup_result.jpeg                       # OLTP setup verification screenshot
├── 02_pattern3_iceberg_join.jpeg              # Direct Iceberg join verification screenshot
└── 03_iceberg_verification.jpeg               # Latency benchmark (29.1 ms) screenshot
