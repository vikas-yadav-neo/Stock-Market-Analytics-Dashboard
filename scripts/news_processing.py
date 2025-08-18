import logging
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, row_number, current_timestamp
from pyspark.sql.window import Window

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)

def fetch_transform_save_news():
    spark = SparkSession.builder \
        .appName("StockNewsETL") \
        .config(
            "spark.jars.packages",
            "mysql:mysql-connector-java:8.0.33,org.postgresql:postgresql:42.6.0"
        ) \
        .getOrCreate()

    mysql_jdbc_url = "jdbc:mysql://mysql:3306/stock_db"
    mysql_table = "news_table"
    mysql_user = "stock_user"
    mysql_password = "stock_password"

    pg_jdbc_url = "jdbc:postgresql://postgres:5432/stock_db"
    pg_table = "stock_news_processed"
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
        logging.info("Raw news sample:")
        raw_df.show(5, truncate=False)
    except Exception as e:
        logging.error(f"Error reading from MySQL: {e}")
        spark.stop()
        return

    try:
        df = raw_df.select(
            col("Ticker").cast("string"),
            col("CompanyName").cast("string"),
            col("Title").cast("string"),
            col("Summary").cast("string"),
            col("Link").cast("string"),
            col("Publisher").cast("string"),
            col("Thumbnail_URL").cast("string"),
            col("Published_At").cast("timestamp")
        )

        window_spec = Window.partitionBy("Ticker").orderBy(col("Published_At").desc())
        df = df.withColumn("row_num", row_number().over(window_spec)) \
               .filter(col("row_num") <= 3) \
               .drop("row_num")

        df = df.withColumn("created_at", current_timestamp())

        try:
            df.write.format("jdbc") \
                .option("url", pg_jdbc_url) \
                .option("dbtable", pg_table) \
                .option("user", pg_user) \
                .option("password", pg_password) \
                .option("driver", "org.postgresql.Driver") \
                .mode("append") \
                .save()
            logging.info(f"Processed news written to PostgreSQL table: {pg_table}")
        except Exception as e:
            logging.error(f"Error writing to PostgreSQL: {e}")

    except Exception as e:
        logging.error(f"Error transforming news data: {e}")

    spark.stop()

if __name__ == "__main__":
    fetch_transform_save_news()
