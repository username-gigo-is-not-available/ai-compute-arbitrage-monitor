# GPU Compute Arbitrage Monitor

> **Is it profitable to rent a GPU on Vast.AI given local electricity prices?**

A full end-to-end data pipeline that ingests GPU compute market data, local electricity tariff data, and live exchange
rates — then models them into analytical outputs that answer arbitrage questions in real time.

---

## What Questions Does It Answer?

| Question                                                                       | Where to look                  |
|--------------------------------------------------------------------------------|--------------------------------|
| Which GPU is worth hosting, by its typical machine's profit per GPU?           | `mart_gpu_profitability`       |
| How big and healthy is each GPU's market, day by day (machines, verified, available)? | `mart_gpu_market` |
| Does profitability change by time of day (high vs low tariff hours)?           | `mart_gpu_history`             |

The core calculation: `profit = asking price × host share − electricity cost`. The host share is what the marketplace
pays out (75% on Vast.ai, 80% on Clore.ai, ADR-033), and electricity cost is derived from **(GPU TDP + half of the
CPU TDP per GPU) × applicable Macedonian tariff rate**, converted to USD at the current exchange rate (ADR-034).

GPU TDPs are from [GPUArk](https://gpuark.com/datasets/) (CC BY 4.0, some values corrected, see
`src/transform/seeds/gpu_tdp.csv`), CPU TDPs from [CodeCarbon](https://github.com/mlco2/codecarbon) (MIT).

---

## Architecture

![Architecture Diagram](docs/gpu_arbitrage_architecture.png)

**Data flow per source DAG:**
`ingest → zip_src → [upload_src, upload_config, upload_entrypoint] → refine (Dataproc) → dbt run → dbt test → publish Asset`

The marts DAG fires automatically (`AssetAny`) when any upstream source completes successfully.

---

## Tech Stack

| Layer              | Technology                                             |
|--------------------|--------------------------------------------------------|
| Ingestion          | Python 3.12, requests, BeautifulSoup, PyArrow          |
| Processing         | PySpark 4.1 on GCP Dataproc                            |
| Storage            | GCS, BigQuery                                          |
| Transformation     | dbt-bigquery 1.11+                                     |
| Orchestration      | Apache Airflow 3 (Docker Compose, LocalExecutor)       |
| Infrastructure     | Terraform, GCP (Dataproc, GCS, BigQuery)               |
| Package management | uv (Astral)                                            |
| Config/Validation  | Pydantic v2                                            |

---

## Quick Start

### Prerequisites

- Python 3.12+
- [uv](https://docs.astral.sh/uv/) installed
- Docker + Docker Compose
- A GCP project with BigQuery, GCS, and Dataproc APIs enabled
- `gcloud` CLI authenticated (`gcloud auth application-default login`)
- VastAI API key
- ExchangeRate API key
- Airflow keys

### 1. Clone and install

```bash
git clone <repo-url>
cd ai-compute-arbitrage-monitor
uv sync
```


### 2. Configure environment

```bash
cp .env.example .env
# Fill in: VASTAI_API_KEY, EXCHANGE_RATE_API_KEY,
#          POSTGRES_USER, POSTGRES_PASSWORD, POSTGRES_DB,
#          AIRFLOW_USER, AIRFLOW_PASSWORD, AIRFLOW_EMAIL,
#          AIRFLOW_FERNET_KEY, AIRFLOW_SECRET_KEY, AIRFLOW_JWT_SECRET,
#          GCP_APPLICATION_CREDENTIALS_PATH, GCP_PROJECT_ID,
#          BQ_DATASET_NAME, GCS_BUCKET_NAME, BQ_LOCATION
```

### 3. Generate Keys and Secrets

#### Vast.ai API Access Guide

To obtain and use a Vast.ai API key, you must access your account settings on the console. This key is essential for
authenticating requests made via
the [Vast.ai CLI](https://vast.ai/docs/cli/quickstart), [Python SDK](https://github.com/Vast-ai/vast-python), or
direct [REST API calls](https://vast.ai/docs/api-reference/intro).

##### How to Get Your API Key

1. **Log In**: Sign in to your account at the [Vast.ai Console](https://console.vast.ai/).
2. **Navigate to Keys**: Go to the [Keys](https://cloud.vast.ai/manage-keys/) section where all keys are managed. Select
   API Keys
3. **Generate a Key**: Click the **+New** button to create a new API key. You can assign a name and specific
   permissions (e.g., read-only or full access) during this step.
4. **Copy the Key**: Your key is a long hexadecimal string. Treat it like a password and do not share it.
5. **Assign**: Paste the value in the environment variable `VASTAI_API_KEY`

#### Quick Links & Documentation

* [Official Vast.ai Documentation](https://vast.ai/docs/)
* [API Reference](https://vast.ai/docs/api-reference/intro)
* [Vast.ai CLI GitHub Repository](https://github.com/Vast-ai/vast-python)
* [Pricing and Search Console](https://console.vast.ai/create/)

#### ExchangeRate API Access Guide

To integrate live currency data into your pipeline, you need to authenticate your requests using an API key from your
dashboard.

##### How to Get Your API Key

1. **Sign Up / Log In**: Access your account at
   the [ExchangeRate-API Dashboard](https://app.exchangerate-api.com/sign-in).
2. **View Dashboard**: Once logged in, your **API Key** is displayed prominently on the main landing page.
3. **Copy the Key**: Use this unique alphanumeric string for your authentication.
4. **Assign**: Paste the value in the environment variable `EXCHANGE_RATE_API_KEY`

##### Documentation & Resources

* [Official Documentation Home](https://www.exchangerate-api.com/docs/overview)
* [Standard Request Usage](https://www.exchangerate-api.com/docs/standard-requests)
* [Supported Currencies List](https://www.exchangerate-api.com/docs/supported-currencies)
* [Error Code Reference](https://www.exchangerate-api.com/docs/error-responses)

#### GPU and CPU specs

No key needed. Both lists are read from the web on every run and stored like the other datasets (`gpu_specs`, `cpu_specs`).

* [GPUArk](https://gpuark.com/datasets/) (CC BY 4.0): the TDP and TFLOPS of every NVIDIA GPU. A few wrong TDPs are corrected
  in `src/refine/seeds/gpu_specs.py`
* [CodeCarbon](https://github.com/mlco2/codecarbon/tree/master/codecarbon/data/hardware) (MIT): the TDP and cores of CPUs

#### Security Keys and Secrets

`AIRFLOW_FERNET_KEY`: Airflow uses a Fernet key to encrypt connection passwords and variables.

```python
from cryptography.fernet import Fernet

print(Fernet.generate_key().decode())
```

`AIRFLOW_SECRET_KEY`:
Airflow uses 16-bit hexadecimal key for session signing

```python
import secrets

print(secrets.token_hex(16))
```

`AIRFLOW_JWT_SECRET`:
Airflow uses 32-bit hexadecimal key for signing JWT tokens for API access

```python
import secrets

print(secrets.token_hex(32))
```

#### Google Cloud credentials

```bash
gcloud auth application-default login
```
1. Create a new project and paste the project id in the `GCP_PROJECT_ID` environment variable
2. Update the `GCP_APPLICATION_CREDENTIALS_PATH` environment variable with the path to your gcloud config directory (the one containing `application_default_credentials.json`).

##### Documentation and Resources
[How Application Default Credentials Work](https://docs.cloud.google.com/docs/authentication/application-default-credentials)

### 4. Provision GCP infrastructure

```bash
cd infra/terraform
cp terraform.tfvars.example terraform.tfvars
# Edit terraform.tfvars with your project_id, region, bucket_name, cluster_name
terraform init
# The API keys go to Secret Manager write-only, never into Terraform state
export TF_VAR_vastai_api_key=<VASTAI_API_KEY from .env>
export TF_VAR_exchange_rate_api_key=<EXCHANGE_RATE_API_KEY from .env>
terraform apply
# Wait ~5 minutes for infra to complete
```

### 5. Configure dbt

```bash
cd src/transform
# project-id, dataset, location and bucket come from GCP_PROJECT_ID, BQ_DATASET_NAME, BQ_LOCATION, GCS_BUCKET_NAME in .env
dbt debug # make sure connection works
dbt deps # install dependencies
```

### 6. Start Airflow

```bash
cd infra/airflow
docker compose --env-file ../../.env up --build -d
# Wait ~60 seconds for init to complete
# Open http://localhost:8080
```

### 7. Run pipelines

In the Airflow UI, trigger each source DAG manually for the first run (they must all complete at least once before the
marts DAG can run):

1. `gpu_arbitrage__vast_ai_offers`
2. `gpu_arbitrage__exchange_rates`
3. `gpu_arbitrage__electricity_tariff_prices`
4. `gpu_arbitrage__electricity_tariffs_schedule`

After all four complete, `gpu_arbitrage__marts` will trigger automatically.


# Dashboard
**URL:** https://datastudio.google.com/s/le_oE8-VaPM

---

## Charts

### 1. GPU Profitability Rate by Tariff

| Field        | Detail                                                              |
| :----------- | :------------------------------------------------------------------ |
| **Chart type**   | Bar chart                                                       |
| **Name**         | Profitability rate bar                                          |
| **Mart source**  | `mart_gpu_profitability`                                        |
| **What it shows**| Share of each GPU variant's machines that profit, per tariff tier |

---

### 2. Typical Profit per GPU

| Field        | Detail                                                              |
| :----------- | :------------------------------------------------------------------ |
| **Chart type**   | Bar chart                                                       |
| **Name**         | Profitability bar                                               |
| **Mart source**  | `mart_gpu_profitability`                                        |
| **What it shows**| Median profit per GPU for each GPU variant now, with how many machines it rests on |

---

### 3. Profit Over Time by GPU

| Field        | Detail                                                              |
| :----------- | :------------------------------------------------------------------ |
| **Chart type**   | Time series                                                     |
| **Name**         | Trends time series                                              |
| **Mart source**  | `mart_gpu_history`                                              |
| **What it shows**| Profitability trends over time, segmented by GPU                |

---

### 4. Profit by Day and Hour

| Field        | Detail                                                              |
| :----------- | :------------------------------------------------------------------ |
| **Chart type**   | Pivot table / heatmap                                           |
| **Name**         | Trends pivot/heatmap                                            |
| **Mart source**  | `mart_gpu_history`                                              |
| **What it shows**| Heatmap of profitability across days of week and hours of day   |

---

### 5. Profit per TFLOP — GPU Variants

| Field        | Detail                                                              |
| :----------- | :------------------------------------------------------------------ |
| **Chart type**   | Bar chart                                                       |
| **Name**         | Profit per TFLOP bar                                            |
| **Mart source**  | `mart_gpu_profitability`                                        |
| **What it shows**| Median profit per TFLOP of each GPU variant                     |

---

## Mart Sources Summary

| Mart                         | Used by charts                                      |
| :--------------------------- | :-------------------------------------------------- |
| `mart_gpu_profitability`     | GPU Profitability Rate by Tariff, Typical Profit per GPU, Profit per TFLOP |
| `mart_gpu_history`           | Profit Over Time by GPU, Profit by Day and Hour     |

## Data Lineage & Model Docs

Full model documentation — descriptions, column definitions, and lineage graph — is available via dbt docs:

```bash
cd src/transform
dbt docs generate
dbt docs serve
# Open http://localhost:8080

```
![Architecture Diagram](docs/dbt-dag.png)

## Project Structure

```
gpu-arbitrage-monitor/
│
├── src/
│   ├── config/                     # Pydantic config models + YAML loader
│   │   ├── loader.py               # ConfigLoader: settings.yaml + .env → configs
│   │   ├── apis/                   # VastAIConfig, CloreAIConfig, ExchangeRateConfig, EVNConfig, GPUArkConfig, ...
│   │   ├── http.py                 # HttpConfig
│   │   ├── big_lake.py             # GCPBigLakeConfig
│   │   ├── cloud_storage.py        # GCPCloudStorageConfig
│   │   ├── dataproc.py             # GCPDataprocConfig
│   │   ├── cloud_run.py            # GCPCloudRunConfig
│   │   ├── dbt.py                  # DbtConfig
│   │   ├── datasets.py             # DATASETS
│   │   └── versions.py             # Spark/Iceberg version pins
│   │
│   ├── ingest/                     # Bronze layer
│   │   ├── base.py                 # BatchIngestor, SyncBatchIngestor, AsyncBatchIngestor
│   │   ├── models/                 # Pydantic models (VastAIOffer, ExchangeRate, etc.)
│   │   │   ├── base.py             # BaseRecord (ingested_at)
│   │   │   ├── enums.py            # All enums
│   │   │   ├── vast_ai_offer.py
│   │   │   ├── exchange_rate.py
│   │   │   ├── electricity_tariff_price.py
│   │   │   └── electricity_tariff_schedule.py
│   │   ├── sources/
│   │   │   ├── vast_ai.py          # VastAISource
│   │   │   └── exchange_rate.py    # ExchangeRateSource
│   │   └── seeds/
│   │       ├── electricity_tariff_price.py    # ElectricityTariffPricesSeed
│   │       └── electricity_tariff_schedule.py # ElectricityTariffScheduleSeed
│   │
│   ├── refine/                     # Silver layer (PySpark)
│   │   ├── schemas.py              # PySpark StructType schemas
│   │   ├── assets/
│   │   │   ├── base.py             # Pipeline dataclass
│   │   │   ├── cleaning.py
│   │   │   ├── filtering.py
│   │   │   ├── casting.py
│   │   │   └── extract.py
│   │   └── pipelines/
│   │       ├── vast_ai_offers.py
│   │       ├── exchange_rates.py
│   │       ├── electricity_tariff_prices.py
│   │       └── electricity_tariffs_schedule.py
│   │
│   └── transform/                  # Gold layer (dbt)
│       ├── dbt_project.yml
│       ├── profiles.yml
│       ├── sources.yaml
│       ├── macros/                 # cast_utc, round_gpu_gb, translate_tariff_description, etc.
│       └── models/
│           ├── staging/            # stg_vast_ai_offers, stg_exchange_rates, ...
│           ├── intermediate/       # int_vast_ai_machines, int_exchange_rates, ...
│           ├── warehouse/          # fct_machines, dim_exchange_rates, ...
│           └── marts/              # mart_gpu_profitability, mart_gpu_history, ...
│
├── infra/
│   ├── airflow/
│   │   ├── Dockerfile
│   │   ├── docker-compose.yml
│   │   └── dags/
│   │       ├── dag.py              # DAG registration
│   │       ├── dag_factory.py      # DagFactory (per-source DAG builder)
│   │       ├── marts_dag_factory.py
│   │       └── data_source_config.py  # PipelineConfig dataclass
│   └── terraform/
│       ├── main.tf
│       ├── variables.tf
│       └── terraform.tfvars.example
│
├── settings.yaml                   # Pipeline config (paths, URLs, selectors)
├── pyproject.toml                  # Python dependencies (uv)
├── .env.example                    # Environment variable template
└── docs/
    ├── technical_documentation.docx
    ├── user_guide.md
    └── design_choices.md
```

---

## Known Limitations

**Scope**

- Cost is electricity only: the host already owns the GPU, so its purchase price is left out. The project answers "is
  my card worth renting out?", not "which card should I buy?"; a payback model needs a source of card prices (future
  work).
- The tariffs cover households and small customers (under 50 employees and €2M revenue), the only consumers on EVN's
  regulated universal supply. Larger operators buy on the open market at private contract prices, so the cost shown for
  datacenter GPUs (B200, H200) is not what their owners pay.

**Infrastructure**

- dbt's unit and data tests don't run in CI: they need BigQuery, so CI only parses the project and lints the SQL.
  They run in each DAG's dbt step and by hand. Workload Identity Federation already exists in GCP, so a CI job could
  log in to a test dataset (future work).

**Data quality**

- Cost counts the GPU at its full TDP and the CPU at half of its TDP (ADR-034). A GPU often draws less, depending on
  the workload; the CPU's half is CodeCarbon's assumption, not a measurement. The board, RAM, fans, disks and
  power-supply losses aren't counted (#43).
- A new GPU or CPU has to be added to the TDP files by hand. A GPU variant without a TDP, or without any machine whose
  CPU is known, is missing from the profit marts; a dbt test warns with its name.
- GPUArk doesn't say where its values come from.
- The tariff schedule is hardcoded based on the 2026 regulatory decision. If EVN updates their schedule and the page
  text changes, the seed will stop emitting data until manually reviewed and updated.
- `geolocation` from Vast.AI is a free-text string (e.g. "Texas, US", "Frankfurt, DE"). Country code extraction splits
  on comma and takes the last element — malformed or unexpected formats will produce NULL country codes.
- Vast.AI offer data is one census a day (ADR-020). A machine rented and released between two censuses is never seen
  as taken.
- Vast.ai machines that report no GPU power limit are left out, because their cost is unknown: about 90 per census, on
  2026-12-26 all of them the GB10 (DGX Spark).

- GPUArk doesn't say where its TDPs come from. A GPU or CPU missing from the lists has no TDP; a few cores and TDPs the
  lists lack or have wrong are set in the code (`src/refine/seeds/`).

- GPU names are matched between the sites with fixed rules, so a new spelling needs a new rule. An algorithm that suggests
  matches (entity resolution) is future work (#205).

**Marts**

- Vast.ai doesn't publish its fee. The 75% host share comes from two hosts' own figures, so Vast.ai profits are
  estimates. Clore.ai's 80% is official, but a host paid in CLORE keeps 95% (ADR-033).
- Profit assumes the on-demand price. Interruptible rentals (Vast.ai bids, Clore.ai spot) can earn the host less, and
  neither site says which kind a rented machine has.
- The marts are unranked: ranking is left to the API (ADR-026). Sorting `mart_gpu_profitability` by profit alone puts
  single-machine GPUs on top (an RTX 4090D asked at $12.92/hr by one host); check `number_of_machines` first.
- Profit per machine is in no mart, because cost depends on the host's tariff tier (ADR-027). A machine's ask ×
  `host_share` minus its variant's `median_cost_per_gpu_usd_per_hr` is within cents of it: electricity is $0.09–0.45/hr for a B200 against
  asks of $6–13/hr.
- A GPU is "taken" when no offer that can be rented now lists it: rented, switched off, or listed in no offer. Vast.ai's
  API can't tell rented from switched off (checked 2026-11-13 across all 95 offer fields), so read the share of taken
  GPUs as an upper bound on demand. A partly rented machine counts in both the available and the taken median
  (ADR-030).

**Exchange rates**

- The pipeline tracks a single currency pair (USD → MKD). Multi-currency support would require config changes across the
  ingestor, Silver schema, and all Gold cost calculations.

**Scale**

- One day is ~9,000 Vast.ai and ~3,000 Clore.ai machines, so `fct_machines` grows by ~12,000 rows/day. `fct_gpu_variants_by_tier` prices
  them per GPU variant and tier, a few thousand rows/day, and is rebuilt in full on every run (ADR-031). BigQuery handles this comfortably, but downstream tools connecting directly
  to the fact tables (rather than the marts) should always apply date range filters.
