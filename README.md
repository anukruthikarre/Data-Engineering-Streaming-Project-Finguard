# FinGuard: Real-Time Fraud Detection Streaming Project on Databricks

An end-to-end data engineering project that detects suspicious credit card transactions in real time. Transactions stream in from Kafka, are cleaned through a medallion architecture (Bronze, Silver, Gold), joined with customer and fraud watchlist data, and turned into email alerts and a dashboard.

## Business problem

Banks need to flag risky card activity within seconds, not the next day. FinGuard raises an alert when:

- a transaction **exceeds the customer's transaction limit** (high-value alert), or
- a transaction is made with a card that is **on the fraud watchlist** (fraud card alert).

It also tracks transaction volumes over time for monitoring.

## Architecture

![FinGuard architecture](images/Architecture.png)

## Tech stack

| Area | Tools |
|---|---|
| Streaming source | Confluent Cloud Kafka, Python producers |
| Ingestion | Spark Structured Streaming, Auto Loader (`cloudFiles`), Lakeflow Connect (Postgres) |
| Transformation | Lakeflow Spark Declarative Pipelines (PySpark) |
| Storage and governance | Delta tables, Unity Catalog (catalog, schemas, volumes), medallion architecture |
| Orchestration | Lakeflow Jobs |
| Alerting | `foreach_batch` sink, Gmail SMTP, Databricks secret scope |
| Analytics | Databricks dashboard (built with Genie Code) |
| Batch source | Neon Postgres |

## Data sources

| Source | Type | How it arrives |
|---|---|---|
| `credit_card_transactions` Kafka topic | Streaming | Python producers in `kafka_producer/` publish normal and fraud transactions |
| Customers table in Neon Postgres | Batch | Created from `postgres sql/customers_historic.sql`. Lakeflow Connect query-based capture, using `customer_id` as primary key and `update_timestamp` as cursor. Full load first, then incremental changes from `customers_incremental.sql` |
| Fraud watchlist JSON files | Streaming files | A generator script drops one JSON file every 5 seconds into a Unity Catalog volume, read by Auto Loader |

## Data model

Catalog `finguard`, with schemas `source` (volume), `bronze`, `silver` and `gold`.

| Layer | Tables | Notes |
|---|---|---|
| Bronze | `transactions`, `customers`, `fraud_watchlist` | Raw data plus lineage columns (`source_file`, `ingestion_timestamp`, `_rescued_data`) |
| Silver | `transactions`, `customers`, `fraud_watchlist` | Cleaned, typed, standardised, with Bronze and Silver ingestion timestamps |
| Gold | `high_value_transactions_alert`, `fraud_card_alert`, `transaction_count_by_minute`, `transaction_count_by_minute_sliding_window` | Business-ready alert and aggregate tables |

Key columns:

- **transactions:** `transaction_id`, `customer_id`, `transaction_timestamp`, `card_number`, `amount`, `currency`, `merchant_id`, `merchant_name`, `merchant_category`, `transaction_type`, `payment_channel`, `device_id`, `city`, `country`, `is_international`, `status`
- **customers:** `customer_id`, `first_name`, `last_name`, `email`, `transaction_limit`, `account_open_date`, `update_timestamp`
- **fraud_watchlist:** `watchlist_id`, `watch_type`, `entity_id` (card number), `risk_level`, `action`, `reason_code`, `reason_description`, `status`, `effective_from`, `reported_by`, `reported_source`, `country`, `city`

## Data generation

Python producers publish test transactions to Kafka from VS Code: `producer_normal.py` for regular traffic and `producer_fraud_transaction.py` for fraud test records. See [`kafka_producer/README.md`](kafka_producer/README.md) for details.

| Normal transactions | Fraud transaction |
|---|---|
| ![Normal producer output](images/producer_normal_vscode.png) | ![Fraud producer output](images/producer_fraud_transaction_vscode.png) |

## Pipelines

| Pipeline / job | What it does |
|---|---|
| `finguard_streaming` | Continuous pipeline: transactions and watchlist Bronze and Silver, all Gold tables, and the email sinks |
| `finguard_customers_ingestion` | Lakeflow Connect pipeline: Postgres to `bronze.customers` |
| `finguard_customers_silver_load` | Batch pipeline: `bronze.customers` to `silver.customers` |
| `Customer_ingestion_source_to_silver` (job) | Runs the two customer pipelines in order, on a daily trigger |

Pipeline graph of the full run:

![Pipeline graph](images/pipeline%20graph.png)

### Orchestration

The batch customers load runs as its own job, so it is not kept running inside the continuous streaming pipeline.

| Task 1: Source_to_bronze | Task 2: Bronze_to_silver |
|---|---|
| ![Orchestration task 1](images/orchestration_1.png) | ![Orchestration task 2](images/orchestration_2.png) |

## Streaming concepts implemented

- **Stream-static join:** transactions joined with customer limits to find high-value transactions.
- **Stream-stream join:** transactions joined with the fraud watchlist (card number to `entity_id`), with 5-minute watermarks on both streams.
- **Windowed aggregations:** 1-minute tumbling window and 5-minute sliding window (1-minute slide) for transaction counts.
- **Custom sinks:** `foreach_batch` sink with `append_flow` to send an HTML email per alert.
- **Incremental ingestion:** Auto Loader for files and Lakeflow Connect for Postgres changes.

## Alerts

| High-value transaction alert | Fraud watchlist alert |
|---|---|
| ![High-value transaction alert email](images/transaction%20alert.png) | ![Fraud watchlist alert email](images/fraud%20watchlist%20alert.png) |

## Project structure

```
.
├── Notebooks/
│   ├── 01_kafka_streaming_test.ipynb
│   └── 03_Autoloader_test.ipynb
├── kafka_producer/            # Python producers and generators for Kafka
│   ├── README.md
│   ├── requirements.txt
│   ├── producer_normal.py
│   ├── producer_fraud_transaction.py
│   ├── producer_fraud_card.py
│   ├── transaction_generator.py
│   ├── customer_generator.py
│   ├── merchant_generator.py
│   ├── fraud_engine.py
│   ├── consumer.py
│   ├── config.py
│   ├── models.py
│   ├── utils.py
│   ├── update_csv_email.py
│   └── data/
├── postgres sql/
│   ├── customers_historic.sql
│   └── customers_incremental.sql
├── pipeline/
│   ├── finguard_customers_silver_load/
│   │   └── customers_silver.py
│   ├── finguard_streaming/
│   │   ├── bronze/            # transactions_bronze.py, fraud_watchlist_bronze.py
│   │   ├── silver/            # transactions_silver.py, fraud_watchlist_silver.py
│   │   ├── gold/              # alerts and window aggregations
│   │   └── alert/             # email sinks
│   └── finguard_watchlist_file_generator/
├── images/                    # diagrams and screenshots used in this README
└── README.md
```

## Setup and execution

**Prerequisites:** a Databricks workspace with Unity Catalog, a Confluent Cloud Kafka cluster, a Neon Postgres database, and a Gmail app password.

1. **Get the code.** `git clone https://github.com/<your-username>/Data-Engineering-Streaming-Project-Finguard.git`, then add the `Notebooks` and `pipeline` folders to Databricks as a Git folder.
2. **Create the catalog.** Catalog `finguard` with schemas `source`, `bronze`, `silver`, `gold`, and a volume `source.fraud_watchlist`.
3. **Store secrets.** Create the secret scope `finguard-scope` with the keys `kafka_connection_details` and `gmail_api_key`.
4. **Load customers.** Run `postgres sql/customers_historic.sql` in Neon, then create a Lakeflow Connect ingestion pipeline `finguard_customers_ingestion` (query-based capture, primary key `customer_id`, cursor `update_timestamp`) that writes to `finguard.bronze.customers`. Later, run `customers_incremental.sql` and re-run the pipeline to test the incremental load.
5. **Create the pipelines.** `finguard_customers_silver_load` with `customers_silver.py`, and `finguard_streaming` with the `bronze`, `silver`, `gold` and `alert` folders.
6. **Set the email addresses.** In the two files under `alert/`, set `EMAIL` and `to_email` to your own addresses.
7. **Create the job.** `Customer_ingestion_source_to_silver` with two pipeline tasks (ingestion, then silver load) and a daily trigger.
8. **Generate data.** Install `kafka_producer/requirements.txt`, configure your Kafka connection as described in `kafka_producer/README.md`, and run `producer_normal.py`. Run `producer_fraud_transaction.py` to send a fraud test record. Run `fraud_watchlist_data_generator.py` (set `csv_path` and the volume `output_path`) to produce watchlist files.
9. **Run.** Start `finguard_streaming` in continuous mode. Alerts arrive by email and the Gold tables update.
10. **Dashboard.** Ask Genie Code to build a dashboard from the Silver and Gold schemas, then publish it and set a refresh schedule.

## Data quality and reliability

- Expectations drop invalid rows, for example `customer_id IS NOT NULL` in `silver.customers`.
- Auto Loader infers column types and keeps unparsable values in `_rescued_data`.
- Silver standardises text case and converts text dates to timestamps.
- Watermarks bound late data and the state kept for joins and windows.
- Checkpoints and schema locations are managed by the pipeline, so streams resume after a restart.
- Secrets are kept in a Databricks secret scope, not in code.

## Skills demonstrated

Real-time and batch ingestion, medallion architecture, Genie Code to improve productivity, stream-static and stream-stream joins, watermarking, windowed aggregations, Auto Loader, Lakeflow Connect (CDC-style incremental load), declarative pipelines, job orchestration, Unity Catalog, alerting, and dashboarding.
