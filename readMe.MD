# Stock Market Data Pipeline

## Overview
This project implements an **end-to-end ETL pipeline** for stock market analytics.  
It automates the process of acquiring, storing, transforming, and visualizing stock data, ensuring data consistency, scalability, and ease of analysis.

### Key Highlights:
- **Reliable Data Source**: Fetches historical stock data directly from **Yahoo Finance** using the `yfinance` API.
- **Layered Data Storage**:
  - **MySQL** for storing raw, unprocessed datasets.
  - **PostgreSQL** for refined, analytics-ready data.
- **Scalable Processing**: Utilizes **PySpark** for efficient large-scale transformations and data cleaning.
- **Business Intelligence Integration**: Connects to **Apache Superset** for interactive dashboards and visual analytics.
- **Containerized Deployment**: Fully managed with **Docker Compose** for consistent and reproducible environments.

---

## Workflow Overview
1. **Extract** – Retrieve historical stock data (Open, High, Low, Close, Volume) from Yahoo Finance.
2. **Load (Raw)** – Store raw data in MySQL for durability.
3. **Transform** – Clean, enrich, and calculate metrics using PySpark.
4. **Load (Processed)** – Save curated data into PostgreSQL for downstream analytics.
5. **Visualize** – Connect PostgreSQL to Apache Superset for reporting and dashboard creation.

---

## Project setup
- git clone <https://github.com/darshan4589/stock_operation.git>

- Navigate to Project Directory :- cd stock_operation

- Create a Virtual Environment :- 
```bash
    python -m venv venv 
    source venv/bin/activate   
    venv\Scripts\activate         
```

---

## Running the Project
1. **Build and Start Docker Services** :- 
    ```bash
    docker compose up -d --build
    ```
2. **Push Raw Data into MySQL** :- 
    ```bash
    spark-submit \
    --jars /opt/bitnami/spark/jars/mysql-connector-j-8.0.33.jar \
    /opt/spark-scripts/yahoo_finance.py
    ```
3. **Clean & Push Processed Data into PostgreSQL** :- 
      ```bash
      spark-submit \
      --jars /opt/bitnami/spark/jars/mysql-connector-j-8.0.33.jar \
      /opt/spark-scripts/data_processing.py
      ```

---

## Project Cleanup
1. **Stop and Remove Containers, Networks, and Volumes** :- 
    ```bash
    docker compose down -v
    ```
2. **Remove Docker Network (if created separately)** :- 
    ```bash
    docker network rm <network_name>
    ```
 
---

**In summary:** This pipeline provides a streamlined, automated, and scalable framework for turning raw stock market data into actionable business insights.