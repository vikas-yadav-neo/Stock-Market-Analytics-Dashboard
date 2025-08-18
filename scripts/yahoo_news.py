import yfinance as yf
import logging
from pyspark.sql import SparkSession
from pyspark.sql.functions import when, col
from pyspark.sql.types import StructType, StructField, StringType, TimestampType
from datetime import datetime

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s"
)
logger = logging.getLogger(__name__)

spark = SparkSession.builder \
    .appName("YFinanceNewsToMySQL") \
    .config("spark.jars", "/opt/bitnami/spark/external-jars/mysql-connector-java-8.0.33.jar") \
    .getOrCreate()

def fetch_news_records(ticker):
    try:
        ticker_obj = yf.Ticker(ticker)
        try:
            news_list = ticker_obj.news
        except Exception:
            news_list = []
        if not news_list:
            return []
        try:
            company_name = ticker_obj.info.get('longName', None)
        except Exception:
            company_name = None
        records = []
        for item in news_list:
            content = item.get("content", {}) or {}
            def pick(*paths):
                for path in paths:
                    if isinstance(path, (list, tuple)):
                        ref = item if path[0] == "item" else content
                        for k in path[1:]:
                            if isinstance(ref, dict):
                                ref = ref.get(k, None)
                            else:
                                ref = None
                            if ref is None:
                                break
                        if ref is not None:
                            return ref
                    else:
                        val = item.get(path) or content.get(path)
                        if val is not None:
                            return val
                return None
            title = pick("title")
            summary = pick("summary")
            link = pick(["item", "link"],
                        ["item", "clickThroughUrl", "url"],
                        ["item", "canonicalUrl", "url"],
                        ["content", "clickThroughUrl", "url"],
                        ["content", "canonicalUrl", "url"])
            publisher = pick("publisher",
                             ["item", "provider", "displayName"],
                             ["content", "provider", "displayName"])
            pub_date = pick("pubDate", "providerPublishTime")
            published_at = None
            if pub_date:
                try:
                    if isinstance(pub_date, int):
                        published_at = datetime.utcfromtimestamp(pub_date)
                    else:
                        published_at = datetime.fromisoformat(pub_date.replace("Z", "+00:00"))
                except Exception:
                    pass
            thumbnail_url = None
            thumb = pick("thumbnail")
            if thumb:
                thumbnail_url = thumb.get("originalUrl") or \
                                (thumb.get("resolutions", [{}])[0].get("url"))
            records.append({
                "Ticker": ticker,
                "CompanyName": company_name,
                "Title": title,
                "Summary": summary,
                "Link": link,
                "Publisher": publisher,
                "Thumbnail_URL": thumbnail_url,
                "Published_At": published_at
            })
        return records
    except Exception as e:
        logger.error(f"Error fetching news for {ticker}: {e}")
        return []

if __name__ == "__main__":
    tickers = [
        "ADANIENT.NS","ADANIPORTS.NS","APOLLOHOSP.NS","ASIANPAINT.NS","AXISBANK.NS",
        "BAJAJ-AUTO.NS","BAJFINANCE.NS","BAJAJFINSV.NS","BEL.NS","BHARTIARTL.NS",
        "CIPLA.NS","COALINDIA.NS","DRREDDY.NS","EICHERMOT.NS","GRASIM.NS","HCLTECH.NS",
        "HDFCBANK.NS","HDFCLIFE.NS","HEROMOTOCO.NS","HINDALCO.NS","HINDUNILVR.NS",
        "ICICIBANK.NS","INDUSINDBK.NS","INFY.NS","ITC.NS","JIOFIN.NS","JSWSTEEL.NS",
        "KOTAKBANK.NS","LT.NS","M&M.NS","MARUTI.NS","NESTLEIND.NS","NTPC.NS","ONGC.NS",
        "POWERGRID.NS","RELIANCE.NS","SBILIFE.NS","SHRIRAMFIN.NS","SBIN.NS","SUNPHARMA.NS",
        "TCS.NS","TATACONSUM.NS","TATAMOTORS.NS","TATASTEEL.NS","TECHM.NS","TITAN.NS",
        "TRENT.NS","ULTRACEMCO.NS","WIPRO.NS","AMBUJACEM.NS","BOSCHLTD.NS","BPCL.NS",
        "BRITANNIA.NS","CANBK.NS","CGPOWER.NS","CHOLAFIN.NS","DABUR.NS","DIVISLAB.NS",
        "DLF.NS","DMART.NS","GAIL.NS","GODREJCP.NS","HAL.NS","HAVELLS.NS","ICICIGI.NS",
        "ICICIPRULI.NS","INDHOTEL.NS","INDIGO.NS","IOC.NS","IRFC.NS","JINDALSTEL.NS",
        "JSWENERGY.NS","LICI.NS","LODHA.NS","LTIM.NS","MOTHERSON.NS","NAUKRI.NS","PFC.NS",
        "PIDILITIND.NS","RECLTD.NS","SHREECEM.NS","SIEMENS.NS","TVSMOTOR.NS","VEDL.NS",
        "BANKBARODA.NS","PNB.NS","IDFCFIRSTB.NS"
    ]
    all_records = []
    for t in tickers:
        logger.info(f"Fetching news for {t}...")
        try:
            all_records.extend(fetch_news_records(t))
        except Exception as e:
            logger.error(f"Error processing {t}: {e}")
    if all_records:
        schema = StructType([
            StructField("Ticker", StringType(), True),
            StructField("CompanyName", StringType(), True),
            StructField("Title", StringType(), True),
            StructField("Summary", StringType(), True),
            StructField("Link", StringType(), True),
            StructField("Publisher", StringType(), True),
            StructField("Thumbnail_URL", StringType(), True),
            StructField("Published_At", TimestampType(), True)
        ])
        spark_df = spark.createDataFrame(all_records, schema=schema)
        string_cols = ["Ticker", "CompanyName", "Title", "Summary", "Link", "Publisher", "Thumbnail_URL"]
        for c in string_cols:
            spark_df = spark_df.withColumn(c, when(col(c) == "", None).otherwise(col(c)))
        jdbc_url = "jdbc:mysql://mysql:3306/stock_db"
        properties = {
            "user": "stock_user",
            "password": "stock_password",
            "driver": "com.mysql.cj.jdbc.Driver"
        }
        try:
            spark_df.write.jdbc(url=jdbc_url, table="news_table", mode="append", properties=properties)
            logger.info(f"News for {len(tickers)} tickers written to MySQL table 'news_table'.")
        except Exception as e:
            logger.error(f"Failed to write news to MySQL: {e}")
    else:
        logger.warning("No news fetched.")
