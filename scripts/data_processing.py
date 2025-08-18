import logging
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, round, avg, lag
from pyspark.sql import Window

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)

def fetch_transform_save():
    spark = SparkSession.builder \
        .appName("StockMarketETL") \
        .config("spark.jars.packages", "mysql:mysql-connector-java:8.0.33,org.postgresql:postgresql:42.6.0") \
        .getOrCreate()

    mysql_jdbc_url = "jdbc:mysql://mysql:3306/stock_db"
    mysql_table = "nifty100_full"
    mysql_user = "stock_user"
    mysql_password = "stock_password"

    pg_jdbc_url = "jdbc:postgresql://postgres:5432/stock_db"
    pg_table = "stock_market_transformed"
    pg_user = "stock_user"
    pg_password = "stock_password"

    try:
        raw_df = spark.read.format("jdbc") \
            .option("url", mysql_jdbc_url) \
            .option("dbtable", mysql_table) \
            .option("user", mysql_user) \
            .option("password", mysql_password) \
            .option("driver", "com.mysql.cj.jdbc.Driver") \
            .load()
        logging.info("Raw data sample:")
        raw_df.show(5, truncate=False)
    except Exception as e:
        logging.error(f"Error reading from MySQL: {e}")
        spark.stop()
        return

    try:
        df = raw_df.withColumn("Open", col("Open").cast("double")) \
            .withColumn("High", col("High").cast("double")) \
            .withColumn("Low", col("Low").cast("double")) \
            .withColumn("Close", col("Close").cast("double")) \
            .withColumn("Volume", col("Volume").cast("long")) \
            .withColumn("Date", col("Date").cast("date")) \
            .withColumn("Ticker", col("Ticker").cast("string")) \
            .withColumn("CompanyName", col("CompanyName").cast("string"))

        df = df.na.drop(subset=["Date", "Ticker"])

        window_5d = Window.partitionBy("Ticker").orderBy("Date").rowsBetween(-4, 0)
        window_10d = Window.partitionBy("Ticker").orderBy("Date").rowsBetween(-9, 0)
        window_spec = Window.partitionBy("Ticker").orderBy("Date")

        df = df.withColumn("Daily_Change", round(col("Close") - col("Open"), 2)) \
            .withColumn("High_Low_Diff", round(col("High") - col("Low"), 2)) \
            .withColumn("Close_Perc", round(((col("Close") - col("Open")) / col("Open")) * 100, 2)) \
            .withColumn("Moving_Avg_5d", round(avg("Close").over(window_5d), 2)) \
            .withColumn("Moving_Avg_10d", round(avg("Close").over(window_10d), 2)) \
            .withColumn("Avg_Volume_10d", round(avg("Volume").over(window_10d), 0)) \
            .withColumn("Prev_Close", lag("Close").over(window_spec)) \
            .withColumn("Gap_Change", round(col("Open") - col("Prev_Close"), 2))

        df = df.filter(col("Close").isNotNull() & col("Open").isNotNull())
        logging.info("Transformed data sample:")
        df.show(5, truncate=False)

        try:
            df.write.format("jdbc") \
                .option("url", pg_jdbc_url) \
                .option("dbtable", pg_table) \
                .option("user", pg_user) \
                .option("password", pg_password) \
                .option("driver", "org.postgresql.Driver") \
                .mode("append") \
                .save()
            logging.info(f"Transformed data written to PostgreSQL table: {pg_table}")
        except Exception as e:
            logging.error(f"Error writing to PostgreSQL: {e}")

    except Exception as e:
        logging.error(f"Error transforming data: {e}")

    spark.stop()

if __name__ == "__main__":
    fetch_transform_save()
