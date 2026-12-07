from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import StructType, StringType

# Kafka + MySQL packages (same style as Section 8)
PACKAGES = (
    "org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.1,"
    "com.mysql:mysql-connector-j:8.3.0"
)

# MySQL settings (match the mysql service in docker-compose.yml)
MYSQL_URL = "jdbc:mysql://mysql:3306/football"
MYSQL_USER = "root"
MYSQL_PASSWORD = "root"

# Create a Spark session with Kafka and MySQL packages
spark = SparkSession.builder \
    .appName("FootballStreaming") \
    .config("spark.jars.packages", PACKAGES) \
    .config("spark.sql.shuffle.partitions", "4") \
    .getOrCreate()

spark.sparkContext.setLogLevel('WARN')

# Schema of the events in football.processed.events (after NiFi)
# Everything is read as string, then the numbers are cast below
schema = StructType() \
    .add("fixture_id", StringType()) \
    .add("event_minute", StringType()) \
    .add("extra_minute", StringType()) \
    .add("team_id", StringType()) \
    .add("team_name", StringType()) \
    .add("home_team_id", StringType()) \
    .add("home_team_name", StringType()) \
    .add("away_team_id", StringType()) \
    .add("away_team_name", StringType()) \
    .add("team_side", StringType()) \
    .add("event_type", StringType()) \
    .add("event_detail", StringType()) \
    .add("player_id", StringType()) \
    .add("player_name", StringType()) \
    .add("assist_player_id", StringType()) \
    .add("assist_player_name", StringType()) \
    .add("comments", StringType()) \
    .add("half", StringType())


def write_to_mysql(table, mode):
    # Returns a function that writes every micro-batch to a MySQL table
    def write(batch_df, batch_id):
        batch_df.write \
            .format("jdbc") \
            .option("url", MYSQL_URL) \
            .option("driver", "com.mysql.cj.jdbc.Driver") \
            .option("dbtable", table) \
            .option("user", MYSQL_USER) \
            .option("password", MYSQL_PASSWORD) \
            .option("truncate", "true") \
            .mode(mode) \
            .save()
    return write


# Read data from the Kafka topic as a DataFrame
df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "kafka:29092") \
    .option("subscribe", "football.processed.events") \
    .option("startingOffsets", "earliest") \
    .load() \
    .select(from_json(col("value").cast("string"), schema).alias("data")) \
    .select("data.*")

# Clean the data
events = df \
    .withColumn("fixture_id", col("fixture_id").cast("int")) \
    .withColumn("event_minute", col("event_minute").cast("int")) \
    .withColumn("extra_minute", coalesce(col("extra_minute").cast("int"), lit(0))) \
    .withColumn("team_id", col("team_id").cast("int")) \
    .withColumn("home_team_id", col("home_team_id").cast("int")) \
    .withColumn("away_team_id", col("away_team_id").cast("int")) \
    .withColumn("player_id", col("player_id").cast("int")) \
    .withColumn("assist_player_id", col("assist_player_id").cast("int")) \
    .withColumn("event_type", upper(trim(col("event_type")))) \
    .withColumn("half", coalesce(col("half"),
                                 when(col("event_minute") <= 45, "First Half").otherwise("Second Half"))) \
    .filter(col("fixture_id").isNotNull() & col("event_minute").isNotNull())

# Real goals only (cancelled goals and missed penalties are ignored)
goals = events.filter(
    (col("event_type") == "GOAL") &
    col("event_detail").isin("Normal Goal", "Penalty", "Own Goal")
)
cards = events.filter(col("event_type") == "CARD")

# 1) All events (append)
# q_events = events.writeStream \
#     .outputMode("append") \
#     .foreachBatch(write_to_mysql("match_events", "append")) \
#     .option("checkpointLocation", "/opt/spark/work-dir/checkpoint/match_events") \
#     .start()

# 2) Goals per match interval
interval = when(col("event_minute") <= 15, "01-15") \
    .when(col("event_minute") <= 30, "16-30") \
    .when(col("event_minute") <= 45, "31-45") \
    .when(col("event_minute") <= 60, "46-60") \
    .when(col("event_minute") <= 75, "61-75") \
    .when(col("event_minute") <= 90, "76-90") \
    .otherwise("90+")

goals_by_interval = goals \
    .groupBy(interval.alias("time_interval")) \
    .agg(count("*").alias("goals"))

q_interval = goals_by_interval.writeStream \
    .outputMode("complete") \
    .foreachBatch(write_to_mysql("goals_by_interval", "overwrite")) \
    .start()

# 3) First half vs second half
goals_by_half = goals \
    .groupBy("half") \
    .agg(count("*").alias("goals"))

q_half = goals_by_half.writeStream \
    .outputMode("complete") \
    .foreachBatch(write_to_mysql("goals_by_half", "overwrite")) \
    .start()

# 4) Home vs away (goals and cards)
home_away_stats = events \
    .groupBy("team_side") \
    .agg(
        sum(when((col("event_type") == "GOAL") &
                 col("event_detail").isin("Normal Goal", "Penalty", "Own Goal"), 1).otherwise(0)).alias("goals"),
        sum(when(col("event_detail") == "Yellow Card", 1).otherwise(0)).alias("yellow_cards"),
        sum(when(col("event_detail") == "Red Card", 1).otherwise(0)).alias("red_cards")
    )

q_home_away = home_away_stats.writeStream \
    .outputMode("complete") \
    .foreachBatch(write_to_mysql("home_away_stats", "overwrite")) \
    .start()

# 5) Top scorers
top_scorers = goals \
    .filter(col("player_id") > 0) \
    .groupBy("player_id", "player_name", "team_name") \
    .agg(count("*").alias("goals"))

q_scorers = top_scorers.writeStream \
    .outputMode("complete") \
    .foreachBatch(write_to_mysql("top_scorers", "overwrite")) \
    .start()

# 6) Top assists
top_assists = goals \
    .filter(col("assist_player_id") > 0) \
    .groupBy("assist_player_id", "assist_player_name", "team_name") \
    .agg(count("*").alias("assists"))

q_assists = top_assists.writeStream \
    .outputMode("complete") \
    .foreachBatch(write_to_mysql("top_assists", "overwrite")) \
    .start()

# 7) Cards per team
team_cards = cards \
    .groupBy("team_id", "team_name") \
    .agg(
        sum(when(col("event_detail") == "Yellow Card", 1).otherwise(0)).alias("yellow_cards"),
        sum(when(col("event_detail") == "Red Card", 1).otherwise(0)).alias("red_cards")
    )

q_cards = team_cards.writeStream \
    .outputMode("complete") \
    .foreachBatch(write_to_mysql("team_cards", "overwrite")) \
    .start()

# Wait for the queries to finish
spark.streams.awaitAnyTermination()
