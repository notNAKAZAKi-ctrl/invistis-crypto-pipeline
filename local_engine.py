from pyspark.sql import SparkSession
import pyspark.sql.functions as F
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, LongType

spark = SparkSession.builder \
    .appName("InvistisProductionEngine") \
    .config(
        "spark.jars.packages",
        "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,org.postgresql:postgresql:42.6.0"
    ) \
    .config("spark.sql.streaming.checkpointLocation", "/tmp/invistis_checkpoint_v2") \
    .master("local[*]") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

KAFKA_BOOTSTRAP_SERVERS = "pkc-921jm.us-east-2.aws.confluent.cloud:9092"
KAFKA_API_KEY = "QZCMJ6J3A7NGIZWX"
KAFKA_API_SECRET = "cflt+BBpcE2aiViLJiYZGcqk5KFi1IAFIuQFAGivP6TZ/1D9BHY5ru/QApwJr9Mw"

kafka_options = {
    "kafka.bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
    "kafka.security.protocol": "SASL_SSL",
    "kafka.sasl.jaas.config": f'org.apache.kafka.common.security.plain.PlainLoginModule required username="{KAFKA_API_KEY}" password="{KAFKA_API_SECRET}";',
    "kafka.sasl.mechanism": "PLAIN",
    "startingOffsets": "latest"
}

trades_schema = StructType([
    StructField("symbol", StringType(), True),
    StructField("price", DoubleType(), True),
    StructField("quantity", DoubleType(), True),
    StructField("event_time", LongType(), True)
])

news_schema = StructType([
    StructField("title", StringType(), True),
    StructField("source", StringType(), True),
    StructField("published_at", StringType(), True),
    StructField("description", StringType(), True)
])

# TRADES STREAM
parsed_trades = (
    spark.readStream
    .format("kafka")
    .options(**kafka_options)
    .option("subscribe", "trades_topic")
    .load()
    .select(F.from_json(F.col("value").cast("string"), trades_schema).alias("data"))
    .select("data.*")
    .withColumn("symbol_clean", F.upper(F.col("symbol")))
    .withColumn("trade_ts", (F.col("event_time") / 1000).cast("timestamp"))
    .withWatermark("trade_ts", "10 minutes")
)

# NEWS STREAM - filter out old NULL messages
parsed_news = (
    spark.readStream
    .format("kafka")
    .options(**kafka_options)
    .option("subscribe", "news_topic")
    .load()
    .select(F.from_json(F.col("value").cast("string"), news_schema).alias("data"))
    .select("data.*")
    .filter(F.col("published_at").isNotNull())
    .withColumn("news_ts", F.to_timestamp(F.col("published_at")))
    .withColumn(
        "match_key",
        F.when(F.col("title").rlike("(?i)Bitcoin"), "BTCUSDT")
         .when(F.col("title").rlike("(?i)Ethereum"), "ETHUSDT")
         .otherwise("OTHER")
    )
    .withWatermark("news_ts", "10 minutes")
)

print("INVISTIS PIPELINE STARTING...")

# DEBUG: show raw trades in console
parsed_trades.writeStream \
    .format("console") \
    .option("truncate", "false") \
    .outputMode("append") \
    .start()

# DEBUG: show raw news in console
parsed_news.writeStream \
    .format("console") \
    .option("truncate", "false") \
    .outputMode("append") \
    .start()

# STREAM-TO-STREAM JOIN
enriched_df = parsed_trades.join(
    parsed_news,
    F.expr("symbol_clean = match_key"),
    "inner"
)

# MULTI-SINK FAN-OUT
def multi_sink_writer(batch_df, batch_id):
    if batch_df.isEmpty():
        print(f"Batch {batch_id} empty, skipping.")
        return

    batch_df.cache()
    print(f"\n🚀 INVISTIS ENGINE: Processing Batch {batch_id} ({batch_df.count()} rows)")

    # SINK 1: Supabase
    try:
        batch_df.write.jdbc(
            url="jdbc:postgresql://db.nwhwepddhslzqkbyzigk.supabase.co:5432/postgres",
            table="crypto_alerts",
            mode="append",
            properties={
                "user": "postgres",
                "password": "leamjayfifarkh",
                "driver": "org.postgresql.Driver"
            }
        )
        print(" -> Sink 1/3: Supabase SUCCESS")
    except Exception as e:
        print(f" -> Supabase Error: {e}")

    # SINK 2: Kafka alerts_topic
    try:
        batch_df \
            .selectExpr("to_json(struct(*)) AS value") \
            .write \
            .format("kafka") \
            .options(**kafka_options) \
            .option("topic", "alerts_topic") \
            .save()
        print(" -> Sink 2/3: Kafka alerts_topic SUCCESS")
    except Exception as e:
        print(f" -> Kafka Error: {e}")

    # SINK 3: Parquet Data Lake
    try:
        batch_df.write.mode("append").parquet("./data_lake/enriched_market_data")
        print(" -> Sink 3/3: Data Lake (Parquet) SUCCESS")
    except Exception as e:
        print(f" -> Data Lake Error: {e}")

    batch_df.unpersist()

enriched_df.writeStream \
    .foreachBatch(multi_sink_writer) \
    .outputMode("append") \
    .start() \
    .awaitTermination()
