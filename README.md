# Stock Market Analytics Dashboard

Overview
---
* Setting up the environment
* Getting source data (live or near real-time train running status)
* A clear folder structure and commands
* Processing with PySpark (batch & streaming)
* Recommended Superset visualizations

## Stock Market Project — Setup, Data, Spark Processing & Superset Visualizations

step-by-step guide to set up a reproducible project that pulls stock data (Yahoo Finance), processes it with Spark, stores results, and visualizes with Apache Superset.

## Architecture Overview

```plaintext
Input Data (API / File / Stream)
        │
        ▼
Read Source Using Spark
        │
        ▼
Write Raw Data into HDFS
        │
        ▼
Process Data in Spark
        │
        ▼
Write Processed Data into PostgreSQL
        │
        ▼
View on Superset Dashboard
```

---

## 1. Overview

This document describes how to:

* Create a local/dev environment (Python, Docker) for the project
* Ingest historical and live-ish stock data using `yfinance` (and optional alternatives)
* Process and enrich the data using PySpark (batch and micro-batch ideas)
* Store processed data in parquet / a data lake (local FS / HDFS / S3)
* Build dashboards in Apache Superset for exploration and reporting

The architecture (developer/dev-friendly):

```
yfinance (Python) --> raw CSV/Parquet --> Spark jobs (batch/stream) --> processed Parquet / Hive / PostgreSQL (warehouse)  --> Superset (visualization)
```

---

## 2. Prerequisites

* Git
* Docker & Docker Compose (recommended for Superset + optional Hive/HDFS)
* Python 3.9+ (venv)
* Java 11+ if you run Spark locally
* Apache Spark 3.x (local or cluster)
* Node + npm (optional for frontend customization of Superset)

Optional: Airflow for orchestration, HDFS or MinIO for object storage.

---

## 3. Repository layout (recommended)

```
stock-project/
├─ infra/                 # docker-compose for superset, postgres, minio, spark (optional)
├─ data/                  # raw and processed data (gitignored)
├─ notebooks/             # Jupyter notebooks for exploration
├─ pyspark_jobs/          # .py PySpark jobs
│   ├─ batch_ingest.py
│   ├─ process_daily.py
│   └─ streaming_agg.py
├─ superset/              # superset configs / dashboards export
├─ scripts/               # helper scripts (download_data.py)
├─ dags/                  # airflow DAGs (optional)
└─ README.md
```

---

## 4. Environment & quick start

### 4.1 Python local dev

1. Create venv and install dependencies:

```bash
python -m venv .venv
source .venv/bin/activate
pip install -U pip
pip install yfinance pandas pyspark pyarrow fastparquet sqlalchemy psycopg2-binary
```

2. Helper script to download historical data (example in `scripts/download_data.py`):

* Accepts a list of tickers, start/end date, and writes CSV/Parquet into `data/raw/`.

### 4.2 Docker (recommended minimal stack)

Use docker-compose to spin up:

* Postgres (for Superset metadata)
* Superset
* MinIO (S3-compatible object store) or local directory mount

Place an `infra/docker-compose.yml` that runs Superset following official quickstart. Mount `data/` into containers if needed.

---

## 5. Getting source data (yfinance)

### 5.1 Why yfinance

* Free, simple wrapper over Yahoo Finance historical API
* Good for historical OHLCV, dividends, splits

### 5.2 Example usage (download\_data.py)

```python
# scripts/download_data.py
import yfinance as yf
import pandas as pd
from pathlib import Path

out = Path('data/raw')
out.mkdir(parents=True, exist_ok=True)

def download(ticker, start, end):
    df = yf.download(ticker, start=start, end=end, progress=False)
    df.reset_index(inplace=True)
    df['ticker'] = ticker
    df.to_parquet(out/f"{ticker}.parquet", index=False)

if __name__ == '__main__':
    tickers = ['^NSEI', 'RELIANCE.NS', 'TCS.NS']
    for t in tickers:
        download(t, '2020-01-01', '2025-01-01')
```

Notes:

* Yahoo tickers for NSE often end with `.NS` (e.g., `RELIANCE.NS`). Index like NIFTY can be `^NSEI` or `^NSEI` (test first).
* Rate-limiting: yfinance can be slow for many tickers—add sleeps or batch the requests.

---

## 6. Data model and schemas

Store raw downloads with columns similar to Yahoo: `Date, Open, High, Low, Close, Adj Close, Volume, ticker`.

Processed tables to produce:

* `trades_daily` (parquet partitioned by `date` and `ticker`)

  * `date, ticker, open, high, low, close, adj_close, volume, returns_1d, sma_7, sma_21, ema_12, ema_26, macd`

* `instruments` metadata (ticker, name, sector, exchange)

Store partitioned by `date=YYYY-MM-DD` and `ticker` for efficient reads.

---

## 7. Spark processing

### 7.1 Local PySpark dev

Install PySpark (pip) in venv or use your cluster's spark-submit.

### 7.2 Example batch job `pyspark_jobs/process_daily.py`

* Reads raw parquet from `data/raw/`
* Calculates technical indicators (returns, moving averages)
* Writes partitioned parquet to `data/processed/`

```python
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, lag, to_date, avg
from pyspark.sql.window import Window

spark = SparkSession.builder.appName('process_daily').getOrCreate()
raw_path = 'data/raw'
proc_path = 'data/processed/trades_daily'

df = spark.read.parquet(raw_path)
# make sure Date is timestamp/date
df = df.withColumn('date', to_date(col('Date'))).drop('Date')

w = Window.partitionBy('ticker').orderBy('date')

# 1-day returns
from pyspark.sql.functions import (lag, when)
df = df.withColumn('prev_close', lag('Close').over(w))
df = df.withColumn('returns_1d', (col('Close')/col('prev_close') - 1))

# 7-day SMA using rolling mean of Close
w2 = Window.partitionBy('ticker').orderBy('date').rowsBetween(-6, 0)
df = df.withColumn('sma_7', avg('Close').over(w2))

# write partitioned parquet
(df
 .write
 .mode('overwrite')
 .partitionBy('date','ticker')
 .parquet(proc_path))

spark.stop()
```

Notes & improvements:

* Use vectorized libraries (pandas\_udf) for advanced indicators like MACD, RSI.
* For streaming: write raw CSVs into an input directory and use Spark Structured Streaming to read new files.

---

## 8. Orchestration (Airflow / cron)

* Create an Airflow DAG that runs `download_data.py` nightly and then triggers the Spark job `process_daily.py`.
* Use XCom or metadata DB to keep track of which tickers/dates were ingested.

Minimal schedule:

* Nightly full refresh for last 30 days + daily incremental ingest.

---

## 9. Storage and Warehouse options

* Local: Parquet files in `data/processed/` (easy, for demos)
* MinIO or S3: production-like object store
* Hive / Glue + Hive Metastore: if you use Spark SQL + partitions
* PostgreSQL: for aggregated summaries / Superset metadata (Superset also needs a metadata DB)

---

## 10. Superset setup & connecting to data

### 10.1 Run Superset (Docker compose)

Follow the official quickstart. Make sure Superset can access your processed data:

Options for Superset data source:

* Connect Superset to your Postgres/ClickHouse/Presto/Trino that reads Parquet
* Or connect Superset directly to a Postgres table that you populate with aggregated metrics

If you keep Parquet on a local filesystem, you can use DuckDB/Trino/Presto as a query engine and connect Superset to it.

### 10.2 Recommended charts / dashboards

Create the following visualizations for a stock monitoring dashboard:

Recommended charts and dashboards:

* Time series: Close price over time (per ticker)
* Time series with moving averages: Close + SMA(7) + SMA(21)
* Candle stick chart: OHLC on a daily range
* Volume histogram / bar chart: daily volume
* Heatmap: daily returns by ticker (small multiples)
* Correlation matrix: pairwise correlations of returns between tickers
* Rolling volatility: standard deviation of returns over 30-day window
* Drawdown chart: cumulative returns & max drawdown
* Top movers table: day-over-day % change, sorted
* NIFTY / Index vs Portfolio overlay: compare index vs selected tickers


Group charts into a single dashboard with a ticker filter (control) and date-range filter.

Additional visualizations:

1. **Stock % and absolute change** — Show how much a stock has changed in % and numeric value, with red/green coloring for down/up.
2. **Top 5 gainers & losers** — List stocks with highest positive and negative % changes.
3. **Most volume traded stocks** — Rank stocks by traded volume.
4. **Top 5 by market cap** — Requires joining with market cap data.
5. **Stock comparison matrix** — Compare multiple stocks with color coding for better/worse performance.
6. **Price change histogram** — Distribution of percentage price changes over a selected time window.

---

## 11. Example Superset workflows

1. Create a dataset in Superset pointing at the `trades_daily` table (or a view)
2. Add default metrics: `avg(close)`, `sum(volume)`, `stddev(returns_1d)`
3. Build a Time-series Line Chart using `date` as time column and `close` as metric; add `ticker` as groupby.
4. Create interactive filters (date picker, ticker selector) and add to dashboard layout.

---

## 12. Security, rate-limits & costs

* Yahoo Finance (via yfinance) is unofficial but widely used; it may be rate-limited. Add retries and backoff.
* For production-grade, consider licensed data providers (paid). Keep API keys/gitignored.
* Secure Docker/Superset by enabling authentication and HTTPS for public deployments.

---

## 13. Troubleshooting & tips

* If yfinance returns empty data: confirm ticker symbol and check start/end range.
* For Spark memory issues: increase executor memory or process tickers in smaller batches.
* When superset dashboards are slow: pre-aggregate data (downsample, materialized views) for dashboards.

---

## 14. Appendix: Useful snippets

### Docker-compose (minimal placeholders)

```yaml
version: '3'
services:
  postgres:
    image: postgres:14
    environment:
      POSTGRES_PASSWORD: superset
    volumes:
      - superset-postgres:/var/lib/postgresql/data
  superset:
    image: apache/superset:latest
    depends_on: [postgres]
    environment:
      SUPERSET_DATABASE_URL: postgresql+psycopg2://postgres:superset@postgres:5432/postgres
    ports:
      - '8088:8088'
volumes:
  superset-postgres:
```

### Simple Airflow DAG skeleton (dags/stock\_ingest.py)

```python
from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime

with DAG('stock_ingest', start_date=datetime(2025,1,1), schedule_interval='@daily') as dag:
    download = BashOperator(task_id='download', bash_command='python /opt/project/scripts/download_data.py')
    process = BashOperator(task_id='process', bash_command='spark-submit /opt/project/pyspark_jobs/process_daily.py')
    download >> process
```

---

## 15. Next steps & enhancements

* Add real-time streaming with Spark Structured Streaming (ingest ticks from websockets / broker)
* Build predictive models (ARIMA, LSTM) and surface model outputs in Superset
* Add alerts when indicators cross thresholds (use Superset alerts or separate notification service)


---
## Reference Links
* [Apache Spark Documentation](https://spark.apache.org/docs/latest/)
* [Apache Superset Documentation](https://superset.apache.org/docs/intro)
* [Apache Airflow Documentation](https://airflow.apache.org/docs/)
* [HDFS Overview](https://hadoop.apache.org/docs/r1.2.1/hdfs_design.html)
* [PostgreSQL Documentation](https://www.postgresql.org/docs/)
* [yfinance GitHub](https://github.com/ranaroussi/yfinance?tab=readme-ov-file)
* [yfinance Reference](https://ranaroussi.github.io/yfinance/reference/index.html)
* [Yahoo Finance Example: TATAMOTORS.NS](https://finance.yahoo.com/quote/TATAMOTORS.NS/)
* [Yahoo Finance API Guide](https://algotrading101.com/learn/yahoo-finance-api-guide/)
* [Stock Price Alerts Postman Collection](https://www.postman.com/postman/published-postman-templates/documentation/ou841nq/stock-price-alerts)
