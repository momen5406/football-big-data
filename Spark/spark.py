from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import (
    StructType,
    StringType,
    IntegerType,
    LongType
)

# ==========================================
# 1. CONFIGURATION
# ==========================================

PACKAGES = (
    "org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.1,"
    "com.mysql:mysql-connector-j:8.3.0"
)

# mysql / kafka = service names in docker-compose.yml
MYSQL_URL = (
    "jdbc:mysql://mysql:3306/football"
    "?allowPublicKeyRetrieval=true&useSSL=false"
)
MYSQL_USER = "root"
MYSQL_PASSWORD = "root"

KAFKA_BOOTSTRAP_SERVERS = "kafka:29092"
KAFKA_TOPIC = "football.processed.events"

CHECKPOINT_BASE = "/opt/spark/work-dir/checkpoints"


# ==========================================
# 2. SPARK SESSION
# ==========================================

spark = (
    SparkSession.builder
    .appName("FootballStreamingAnalytics")
    .config("spark.jars.packages", PACKAGES)
    .config("spark.sql.shuffle.partitions", "4")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")


# ==========================================
# 3. DATA SCHEMA
# Must match the NiFi output schema (football_event_clean)
# ==========================================

schema = (
    StructType()
    .add("fixture_id", LongType())
    .add("event_minute", IntegerType())
    .add("extra_minute", IntegerType())
    .add("half", StringType())
    .add("team_id", LongType())
    .add("team_name", StringType())
    .add("home_team_id", LongType())
    .add("home_team_name", StringType())
    .add("away_team_id", LongType())
    .add("away_team_name", StringType())
    .add("team_side", StringType())
    .add("event_type", StringType())
    .add("event_detail", StringType())
    .add("player_id", LongType())
    .add("player_name", StringType())
    .add("comments", StringType())
)


# ==========================================
# 4. READ FROM KAFKA
# ==========================================

df = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
    .option("subscribe", KAFKA_TOPIC)
    .option("startingOffsets", "earliest")
    .load()
    .select(from_json(col("value").cast("string"), schema).alias("data"))
    .select("data.*")
    
)

events = (
    df.filter(
        col("fixture_id").isNotNull() & col("event_minute").isNotNull()
    )
    .dropDuplicates([
        "fixture_id",
        "event_minute",
        "extra_minute",
        "team_id",
        "event_type",
        "event_detail",
        "player_id",
        "player_name",
        "comments",
    ])
)


# ==========================================
# 5. FILTER EVENT TYPES
# ==========================================

goals = events.filter(
    (col("event_type") == "GOAL") &
    col("event_detail").isin(
        "NORMAL GOAL",
        "PENALTY",
        "OWN GOAL"
    )
)

cards = events.filter(
    col("event_type") == "CARD"
)


# ==========================================
# 6. MYSQL WRITE FUNCTION
# ==========================================

def write_to_mysql(table, mode):

    def write(batch_df, batch_id):

        (
            batch_df.write
            .format("jdbc")
            .option("url", MYSQL_URL)
            .option("driver", "com.mysql.cj.jdbc.Driver")
            .option("dbtable", table)
            .option("user", MYSQL_USER)
            .option("password", MYSQL_PASSWORD)
            .option("truncate", "true")
            .mode(mode)
            .save()
        )

    return write

def upsert_to_mysql(table, key_columns):

    def write(batch_df, batch_id):
        rows = batch_df.collect()
        if not rows:
            return

        cols = batch_df.columns
        col_list = ", ".join(f"`{c}`" for c in cols)
        placeholders = ", ".join(["?"] * len(cols))
        updates = ", ".join(
            f"`{c}`=VALUES(`{c}`)" for c in cols if c not in key_columns
        )
        sql = (
            f"INSERT INTO `{table}` ({col_list}) VALUES ({placeholders}) "
            f"ON DUPLICATE KEY UPDATE {updates}"
        )

        jvm = spark.sparkContext._gateway.jvm
        loader = jvm.java.lang.Thread.currentThread().getContextClassLoader()
        driver = loader.loadClass("com.mysql.cj.jdbc.Driver").newInstance()
        props = jvm.java.util.Properties()
        props.setProperty("user", MYSQL_USER)
        props.setProperty("password", MYSQL_PASSWORD)
        conn = driver.connect(MYSQL_URL, props)

        try:
            conn.setAutoCommit(False)
            stmt = conn.prepareStatement(sql)
            for r in rows:
                for i, v in enumerate(r, start=1):
                    stmt.setObject(i, v)
                stmt.addBatch()
            stmt.executeBatch()
            conn.commit()
            stmt.close()
        finally:
            conn.close()

    return write


# ==========================================
# 7. ANALYSIS 1: ALL MATCH EVENTS
# ==========================================

q_events = (
    events.writeStream
    .outputMode("append")
    .foreachBatch(
        write_to_mysql("match_events", "append")
    )
    .option(
        "checkpointLocation",
        f"{CHECKPOINT_BASE}/match_events"
    )
    .start()
)


# ==========================================
# 8. ANALYSIS 2: GOALS BY TIME INTERVAL
# ==========================================

goals_with_actual_minute = goals.withColumn(
    "actual_minute",
    coalesce(col("event_minute"), lit(0)) +
    coalesce(col("extra_minute"), lit(0))
)

interval = (
    when(col("actual_minute") <= 15, "01-15")
    .when(col("actual_minute") <= 30, "16-30")
    .when(col("actual_minute") <= 45, "31-45")
    .when(col("actual_minute") <= 60, "46-60")
    .when(col("actual_minute") <= 75, "61-75")
    .when(col("actual_minute") <= 90, "76-90")
    .otherwise("90+")
)

interval_order = (
    when(col("actual_minute") <= 15, 1)
    .when(col("actual_minute") <= 30, 2)
    .when(col("actual_minute") <= 45, 3)
    .when(col("actual_minute") <= 60, 4)
    .when(col("actual_minute") <= 75, 5)
    .when(col("actual_minute") <= 90, 6)
    .otherwise(7)
)

goals_by_interval = (
    goals_with_actual_minute
    .withColumn("time_interval", interval)
    .withColumn("interval_order", interval_order)
    .groupBy("time_interval", "interval_order")
    .agg(count("*").alias("goals"))
    .orderBy("interval_order")
)

q_interval = (
    goals_by_interval.writeStream
    .outputMode("complete")
    .foreachBatch(
        upsert_to_mysql("goals_by_interval", ["interval_order"])
    )
    .option(
        "checkpointLocation",
        f"{CHECKPOINT_BASE}/goals_by_interval"
    )
    .start()
)


# ==========================================
# 9. ANALYSIS 3: GOALS BY HALF
# ==========================================

goals_by_half = (
    goals
    .withColumn(
        "half_order",
        when(col("half") == "First Half", 1).otherwise(2)
    )
    .groupBy("half", "half_order")
    .agg(count("*").alias("goals"))
)

q_half = (
    goals_by_half.writeStream
    .outputMode("complete")
    .foreachBatch(
        upsert_to_mysql("goals_by_half", ["half_order"])
    )
    .option(
        "checkpointLocation",
        f"{CHECKPOINT_BASE}/goals_by_half"
    )
    .start()
)


# ==========================================
# 10. ANALYSIS 4: HOME VS AWAY STATISTICS
# ==========================================

home_away_stats = (
    events
    .groupBy("team_side")
    .agg(
        sum(
            when(
                (col("event_type") == "GOAL") &
                col("event_detail").isin(
                    "NORMAL GOAL",
                    "PENALTY",
                    "OWN GOAL"
                ),
                1
            ).otherwise(0)
        ).alias("goals"),

        sum(
            when(
                col("event_detail") == "YELLOW CARD",
                1
            ).otherwise(0)
        ).alias("yellow_cards"),

        sum(
            when(
                col("event_detail") == "RED CARD",
                1
            ).otherwise(0)
        ).alias("red_cards")
    )
)

q_home_away = (
    home_away_stats.writeStream
    .outputMode("complete")
    .foreachBatch(
        upsert_to_mysql("home_away_stats", ["team_side"])
    )
    .option(
        "checkpointLocation",
        f"{CHECKPOINT_BASE}/home_away_stats"
    )
    .start()
)


# ==========================================
# 11. ANALYSIS 5: TOP SCORERS
# ==========================================

top_scorers = (
    goals
    .filter(
        (col("player_id") > 0) &
        (col("event_detail") != "OWN GOAL")
    )
    .groupBy(
        "player_id",
        "player_name",
        "team_name"
    )
    .agg(
        count("*").alias("goals")
    )
)

q_scorers = (
    top_scorers.writeStream
    .outputMode("complete")
    .foreachBatch(
        upsert_to_mysql("top_scorers", ["player_id"])
    )
    .option(
        "checkpointLocation",
        f"{CHECKPOINT_BASE}/top_scorers"
    )
    .start()
)


# ==========================================
# 12. ANALYSIS 6: CARDS BY TEAM
# ==========================================

team_cards = (
    cards
    .groupBy(
        "team_id",
        "team_name"
    )
    .agg(
        sum(
            when(
                col("event_detail") == "YELLOW CARD",
                1
            ).otherwise(0)
        ).alias("yellow_cards"),

        sum(
            when(
                col("event_detail") == "RED CARD",
                1
            ).otherwise(0)
        ).alias("red_cards")
    )
)

q_cards = (
    team_cards.writeStream
    .outputMode("complete")
    .foreachBatch(
        upsert_to_mysql("team_cards", ["team_id"])
    )
    .option(
        "checkpointLocation",
        f"{CHECKPOINT_BASE}/team_cards"
    )
    .start()
)


# ==========================================
# 13. START STREAMING
# ==========================================

print("Football Streaming Analytics Started!")

spark.streams.awaitAnyTermination()
