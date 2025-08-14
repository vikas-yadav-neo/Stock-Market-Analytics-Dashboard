import yfinance as yf
import pandas as pd
from pyspark.sql import SparkSession
from pyspark.sql.functions import when, isnan, col

spark = SparkSession.builder \
    .appName("YFinanceToMySQL") \
    .config("spark.jars.packages", "mysql:mysql-connector-java:8.0.33") \
    .getOrCreate()

def fetch_name(ticker):
    try:
        return yf.Ticker(ticker).info.get('longName', '')
    except Exception:
        return ''

def clean_columns(df):
    if isinstance(df.columns, pd.MultiIndex):
        df.columns = ['_'.join(filter(None, map(str, col))).strip() for col in df.columns]

    rename_map = {}
    for col in df.columns:
        if col.startswith("Open"):
            rename_map[col] = "Open"
        elif col.startswith("High"):
            rename_map[col] = "High"
        elif col.startswith("Low"):
            rename_map[col] = "Low"
        elif col.startswith("Close"):
            rename_map[col] = "Close"
        elif col.startswith("Volume"):
            rename_map[col] = "Volume"
        elif col == "Date":
            rename_map[col] = "Date"
    df.rename(columns=rename_map, inplace=True)
    return df


def fetch_stock_data(ticker, start, end):
    df = yf.download(ticker, start=start, end=end, progress=False)
    if df.empty:
        return None
    df.reset_index(inplace=True)
    df['Ticker'] = ticker
    df['CompanyName'] = fetch_name(ticker)
    df = clean_columns(df)
    return df

if __name__ == "__main__":
    tickers = list(set([
        # Nifty 50
        "ADANIENT.NS","ADANIPORTS.NS","APOLLOHOSP.NS","ASIANPAINT.NS","AXISBANK.NS",
        "BAJAJ-AUTO.NS","BAJFINANCE.NS","BAJAJFINSV.NS","BEL.NS","BHARTIARTL.NS",
        "CIPLA.NS","COALINDIA.NS","DRREDDY.NS","EICHERMOT.NS","GRASIM.NS","HCLTECH.NS",
        "HDFCBANK.NS","HDFCLIFE.NS","HEROMOTOCO.NS","HINDALCO.NS","HINDUNILVR.NS",
        "ICICIBANK.NS","INDUSINDBK.NS","INFY.NS","ITC.NS","JIOFIN.NS","JSWSTEEL.NS",
        "KOTAKBANK.NS","LT.NS","M&M.NS","MARUTI.NS","NESTLEIND.NS","NTPC.NS","ONGC.NS",
        "POWERGRID.NS","RELIANCE.NS","SBILIFE.NS","SHRIRAMFIN.NS","SBIN.NS","SUNPHARMA.NS",
        "TCS.NS","TATACONSUM.NS","TATAMOTORS.NS","TATASTEEL.NS","TECHM.NS","TITAN.NS",
        "TRENT.NS","ULTRACEMCO.NS","WIPRO.NS",
        # Nifty Next 50
        "AMBUJACEM.NS","BOSCHLTD.NS","BPCL.NS","BRITANNIA.NS","CANBK.NS","CGPOWER.NS",
        "CHOLAFIN.NS","DABUR.NS","DIVISLAB.NS","DLF.NS","DMART.NS","GAIL.NS","GODREJCP.NS",
        "HAL.NS","HAVELLS.NS","ICICIGI.NS","ICICIPRULI.NS","INDHOTEL.NS","INDIGO.NS",
        "IOC.NS","IRFC.NS","JINDALSTEL.NS","JSWENERGY.NS","LICI.NS","LODHA.NS","LTIM.NS",
        "MOTHERSON.NS","NAUKRI.NS","PFC.NS","PIDILITIND.NS","RECLTD.NS","SHREECEM.NS",
        "SIEMENS.NS","TVSMOTOR.NS","VEDL.NS",
        # Bank Nifty
        "BANKBARODA.NS","PNB.NS","IDFCFIRSTB.NS"
    ]))

    start_date = "2020-01-01"
    end_date = "2025-08-13"

    all_dfs = []
    for t in tickers:
        print(f"Fetching {t}...")
        try:
            df = fetch_stock_data(t, start_date, end_date)
            if df is not None:
                all_dfs.append(df)
        except Exception as e:
            print(f"Error fetching {t}: {e}")

    if all_dfs:
        combined_df = pd.concat(all_dfs, ignore_index=True)
        print("Combined columns:", combined_df.columns.tolist())

        spark_df = spark.createDataFrame(combined_df)

        numeric_cols = ["Open", "High", "Low", "Close", "Volume"]
        for c in numeric_cols:
            spark_df = spark_df.withColumn(
                c,
                when(isnan(col(c)) | col(c).isNull(), None).otherwise(col(c))
            )

        jdbc_url = "jdbc:mysql://mysql:3306/stock_db"
        properties = {
            "user": "stock_user",
            "password": "stock_password",
            "driver": "com.mysql.cj.jdbc.Driver"
        }

        spark_df.write.jdbc(url=jdbc_url, table="nifty100_full", mode="append", properties=properties)
        print(f"Data for {len(tickers)} tickers written to MySQL.")
    else:
        print("No data fetched.")
