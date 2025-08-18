from pyspark.sql import SparkSession
from pyspark.sql.functions import col, when, isnan, lit
import yfinance as yf
import logging

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s"
)
logger = logging.getLogger(__name__)

spark = SparkSession.builder \
    .appName("YFinanceETL") \
    .config("spark.jars.packages", "mysql:mysql-connector-java:8.0.33") \
    .getOrCreate()


def fetch_company_name(ticker: str) -> str:
    try:
        return yf.Ticker(ticker).info.get("longName", "")
    except Exception as e:
        logger.error(f"Failed to fetch company name for {ticker}: {e}")
        return ""


def fetch_stock_to_spark(ticker: str, start: str, end: str):
    try:
        df = yf.download(ticker, start=start, end=end, progress=False)
        if df.empty:
            logger.warning(f"No data for {ticker}")
            return None

        df.reset_index(inplace=True)
        df['Ticker'] = ticker
        df['CompanyName'] = fetch_company_name(ticker)

        new_cols = []
        for c in df.columns:
            if isinstance(c, tuple):
                c_name = "_".join([str(i) for i in c if i])
            else:
                c_name = c
            if "Open" in c_name:
                c_name = "Open"
            elif "High" in c_name:
                c_name = "High"
            elif "Low" in c_name:
                c_name = "Low"
            elif "Close" in c_name and "Adj" not in c_name:
                c_name = "Close"
            elif "Volume" in c_name:
                c_name = "Volume"
            new_cols.append(c_name)
        df.columns = new_cols

        return spark.createDataFrame(df)
    except Exception as e:
        logger.error(f"Failed to fetch data for {ticker}: {e}")
        return None


def handle_nulls(df, numeric_cols):
    for c in numeric_cols:
        df = df.withColumn(c, when(isnan(col(c)) | col(c).isNull(), None).otherwise(col(c)))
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
    end_date = "2025-08-18"

    dfs = []
    for t in tickers:
        logger.info(f"Fetching {t}...")
        df = fetch_stock_to_spark(t, start_date, end_date)
        if df:
            numeric_cols = ["Open", "High", "Low", "Close", "Volume"]
            df = handle_nulls(df, numeric_cols)
            dfs.append(df)

    if dfs:
        combined_df = dfs[0]
        for df in dfs[1:]:
            combined_df = combined_df.unionByName(df)

        jdbc_url = "jdbc:mysql://mysql:3306/stock_db"
        properties = {
            "user": "stock_user",
            "password": "stock_password",
            "driver": "com.mysql.cj.jdbc.Driver"
        }
        try:
            combined_df.write.jdbc(url=jdbc_url, table="nifty100_full", mode="overwrite", properties=properties)
            logger.info(f"Data for {len(dfs)} tickers written to MySQL successfully.")
        except Exception as e:
            logger.error(f"Failed to write data to MySQL: {e}")
    else:
        logger.warning("No data fetched for any ticker.")
