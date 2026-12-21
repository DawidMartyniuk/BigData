from __future__ import annotations
import os
import time as pytime

os.environ["AWS_EC2_METADATA_DISABLED"] = "true"
os.environ["AWS_REGION"] = "us-east-1"

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import (
    ArrayType,
    BooleanType,
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)

S3_ENDPOINT = os.getenv("S3_ENDPOINT_URL", "http://rustfs:9000")
S3_ACCESS_KEY = os.getenv("S3_ACCESS_KEY", "ubisoftadmin")
S3_SECRET_KEY = os.getenv("S3_SECRET_KEY", "ubisoftsecret123")


def log(msg: str) -> None:
    print(msg, flush=True)


def create_spark_session() -> SparkSession:
    return (
        SparkSession.builder.appName("Ubisoft-Medallion-ETL")
        .config("spark.executorEnv.AWS_EC2_METADATA_DISABLED", "true")
        .config("spark.executorEnv.AWS_REGION", "us-east-1")
        .config("spark.hadoop.fs.s3a.endpoint", S3_ENDPOINT)
        .config("spark.hadoop.fs.s3a.endpoint.region", "us-east-1")
        .config("spark.hadoop.fs.s3a.access.key", S3_ACCESS_KEY)
        .config("spark.hadoop.fs.s3a.secret.key", S3_SECRET_KEY)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config(
            "spark.hadoop.fs.s3a.aws.credentials.provider",
            "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider",
        )
        # Obejście zawieszania rekurencyjnego ListObjectsV2 w RustFS
        .config("spark.hadoop.fs.s3a.list.version", "1")
        .config("spark.hadoop.fs.s3a.paging.maximum", "1000")
        .config("spark.hadoop.fs.s3a.connection.maximum", "16")
        .config("spark.hadoop.fs.s3a.change.detection.mode", "none")
        .config("spark.hadoop.fs.s3a.directory.marker.retention", "keep")
        .config("spark.hadoop.fs.s3a.fast.upload", "true")
        .config("spark.hadoop.fs.s3a.attempts.maximum", "3")
        .config("spark.hadoop.fs.s3a.retry.limit", "3")
        .config("spark.hadoop.fs.s3a.connection.timeout", "15000")
        .config("spark.hadoop.fs.s3a.connection.establish.timeout", "10000")
        .config("spark.hadoop.fs.s3a.threads.keepalivetime", "60")
        .config("spark.hadoop.fs.s3a.multipart.purge.age", "86400")
        .config("spark.hadoop.mapreduce.fileoutputcommitter.algorithm.version", "2")
        .config("spark.sql.parquet.compression.codec", "snappy")
        .config("spark.sql.shuffle.partitions", "8")
        .getOrCreate()
    )


def list_jsonl_files(spark: SparkSession, s3_dir: str) -> list[str]:
    """Listuje pliki .jsonl bez rekurencyjnego ListObjectsV2 (poziom ingest_date=* -> pliki)."""
    jvm = spark._jvm
    conf = spark._jsc.hadoopConfiguration()
    root_path = jvm.org.apache.hadoop.fs.Path(s3_dir)
    fs = root_path.getFileSystem(conf)
    if not fs.exists(root_path):
        return []

    files: list[str] = []
    for entry in fs.listStatus(root_path):
        if entry.isDirectory():
            for child in fs.listStatus(entry.getPath()):
                if child.isFile() and child.getPath().getName().endswith(".jsonl"):
                    files.append(child.getPath().toString())
        elif entry.isFile() and entry.getPath().getName().endswith(".jsonl"):
            files.append(entry.getPath().toString())
    return sorted(files)


def process_history_to_silver(spark: SparkSession):
    bronze_path = "s3a://bronze/players_history"
    silver_path = "s3a://silver/players_history"

    log("[1/4] Przetwarzanie players_history (Bronze -> Silver)...")
    files = list_jsonl_files(spark, bronze_path)
    log(f"   -> Znaleziono {len(files)} plików .jsonl w {bronze_path}")
    if not files:
        return None

    schema = StructType(
        [
            StructField("appid", IntegerType(), True),
            StructField("game_name", StringType(), True),
            StructField("franchise", StringType(), True),
            StructField("date", StringType(), True),
            StructField("peak_players", IntegerType(), True),
            StructField("avg_players", DoubleType(), True),
            StructField("samples_count", IntegerType(), True),
            StructField("ingested_at_utc", StringType(), True),
            StructField("source", StringType(), True),
        ]
    )

    raw_df = spark.read.schema(schema).json(files)
    raw_count = raw_df.count()

    valid_df = (
        raw_df.withColumn("event_date", F.to_date("date", "yyyy-MM-dd"))
        .withColumn("ingested_ts", F.to_timestamp("ingested_at_utc"))
        .filter(
            F.col("appid").isNotNull()
            & F.col("event_date").isNotNull()
            & F.col("franchise").isNotNull()
            & (F.col("peak_players") >= 0)
            & (F.col("avg_players") >= 0)
        )
    )

    dedup_win = Window.partitionBy("appid", "event_date").orderBy(
        F.col("ingested_ts").desc_nulls_last()
    )
    silver_df = (
        valid_df.withColumn("rn", F.row_number().over(dedup_win))
        .filter(F.col("rn") == 1)
        .drop("rn", "date")
        .withColumn("year", F.year("event_date"))
        .withColumn("month", F.month("event_date"))
        .withColumn("day_of_week", F.dayofweek("event_date"))
        .withColumn("is_weekend", F.col("day_of_week").isin(1, 7))
        .cache()
    )

    silver_count = silver_df.count()
    log(
        f"[SILVER players_history] Bronze={raw_count} -> Silver={silver_count} "
        f"(odrzucone/duplikaty={raw_count - silver_count})"
    )

    (
        silver_df.repartition("year", "franchise")
        .write.mode("overwrite")
        .partitionBy("year", "franchise")
        .parquet(silver_path)
    )
    log(f"   -> Zapisano do {silver_path}")
    return silver_df


def process_live_to_silver(spark: SparkSession):
    bronze_path = "s3a://bronze/players_live"
    silver_path = "s3a://silver/players_live"

    log("[2/4] Przetwarzanie players_live (Bronze -> Silver)...")
    files = list_jsonl_files(spark, bronze_path)
    log(f"   -> Znaleziono {len(files)} plików .jsonl w {bronze_path}")
    if not files:
        return None

    schema = StructType(
        [
            StructField("appid", IntegerType(), True),
            StructField("game_name", StringType(), True),
            StructField("franchise", StringType(), True),
            StructField("player_count", IntegerType(), True),
            StructField("observed_at_utc", StringType(), True),
            StructField("ingested_at_utc", StringType(), True),
            StructField("source", StringType(), True),
        ]
    )

    raw_df = spark.read.schema(schema).json(files)
    raw_count = raw_df.count()

    silver_df = (
        raw_df.withColumn("observed_ts", F.to_timestamp("observed_at_utc"))
        .filter(
            F.col("appid").isNotNull()
            & F.col("observed_ts").isNotNull()
            & F.col("franchise").isNotNull()
            & (F.col("player_count") >= 0)
        )
        .dropDuplicates(["appid", "observed_ts"])
        .withColumn("year", F.year("observed_ts"))
        .withColumn("month", F.month("observed_ts"))
        .withColumn("day", F.dayofmonth("observed_ts"))
        .withColumn("hour_utc", F.hour("observed_ts"))
        .cache()
    )

    silver_count = silver_df.count()
    log(
        f"[SILVER players_live] Bronze={raw_count} -> Silver={silver_count} "
        f"(odrzucone/duplikaty={raw_count - silver_count})"
    )

    (
        silver_df.coalesce(1)
        .write.mode("overwrite")
        .partitionBy("year", "month", "day", "franchise")
        .parquet(silver_path)
    )
    log(f"   -> Zapisano do {silver_path}")
    return silver_df


def process_metadata_to_silver(spark: SparkSession):
    bronze_path = "s3a://bronze/store_metadata"
    silver_path = "s3a://silver/store_metadata"

    log("[3/4] Przetwarzanie store_metadata (Bronze -> Silver)...")
    files = list_jsonl_files(spark, bronze_path)
    log(f"   -> Znaleziono {len(files)} plików .jsonl w {bronze_path}")
    if not files:
        return None

    schema = StructType(
        [
            StructField("appid", IntegerType(), True),
            StructField("game_name", StringType(), True),
            StructField("store_name", StringType(), True),
            StructField("franchise", StringType(), True),
            StructField("app_type", StringType(), True),
            StructField("is_free", BooleanType(), True),
            StructField("currency", StringType(), True),
            StructField("initial_price", DoubleType(), True),
            StructField("final_price", DoubleType(), True),
            StructField("discount_percent", IntegerType(), True),
            StructField("price_formatted", StringType(), True),
            StructField("release_date_raw", StringType(), True),
            StructField("genres", ArrayType(StringType()), True),
            StructField("metacritic_score", IntegerType(), True),
            StructField("country_code", StringType(), True),
            StructField("observed_at_utc", StringType(), True),
        ]
    )

    raw_df = spark.read.schema(schema).json(files)
    raw_count = raw_df.count()

    silver_df = (
        raw_df.withColumn("observed_ts", F.to_timestamp("observed_at_utc"))
        .filter(
            F.col("appid").isNotNull()
            & F.col("observed_ts").isNotNull()
            & (F.lower(F.col("app_type")) == "game")
        )
        .dropDuplicates(["appid", "observed_ts"])
        .withColumn("year", F.year("observed_ts"))
        .withColumn("month", F.month("observed_ts"))
        .withColumn("is_on_sale", F.col("discount_percent") > 0)
        .cache()
    )

    silver_count = silver_df.count()
    log(
        f"[SILVER store_metadata] Bronze={raw_count} -> Silver={silver_count} "
        f"(odrzucone/duplikaty={raw_count - silver_count})"
    )

    (
        silver_df.coalesce(1)
        .write.mode("overwrite")
        .partitionBy("year", "month", "franchise")
        .parquet(silver_path)
    )
    log(f"   -> Zapisano do {silver_path}")
    return silver_df


def build_gold_layer(history_df, live_df, metadata_df) -> None:
    log("[4/4] Budowanie warstwy GOLD...")

    if history_df is not None:
        monthly_stats = history_df.groupBy("year", "month", "franchise", "appid", "game_name").agg(
            F.round(F.avg("peak_players"), 2).alias("avg_daily_peak"),
            F.max("peak_players").alias("max_monthly_peak"),
            F.min("peak_players").alias("min_daily_peak"),
            F.round(F.stddev("peak_players"), 2).alias("stddev_peak"),
            F.count("*").alias("days_recorded"),
        )
        (
            monthly_stats.coalesce(4)
            .write.mode("overwrite")
            .partitionBy("year", "franchise")
            .parquet("s3a://gold/monthly_game_stats")
        )
        log(f"[GOLD monthly_game_stats] Zapisano {monthly_stats.count()} rekordów.")

        franchise_daily = history_df.groupBy("event_date", "year", "franchise").agg(
            F.sum("peak_players").alias("franchise_total_peak"),
            F.countDistinct("appid").alias("active_games_count"),
        )
        day_total_win = Window.partitionBy("event_date")
        franchise_share = (
            franchise_daily.withColumn(
                "ubisoft_day_total", F.sum("franchise_total_peak").over(day_total_win)
            )
            .withColumn(
                "share_pct",
                F.round((F.col("franchise_total_peak") / F.col("ubisoft_day_total")) * 100.0, 2),
            )
        )
        (
            franchise_share.coalesce(4)
            .write.mode("overwrite")
            .partitionBy("year", "franchise")
            .parquet("s3a://gold/franchise_daily_summary")
        )
        log(f"[GOLD franchise_daily_summary] Zapisano {franchise_share.count()} rekordów.")

        rolling_win = Window.partitionBy("appid").orderBy("event_date").rowsBetween(-30, -1)
        anomalies = (
            history_df.withColumn("rolling_avg_30d", F.avg("peak_players").over(rolling_win))
            .withColumn("rolling_std_30d", F.stddev("peak_players").over(rolling_win))
            .filter(F.col("rolling_std_30d") > 0)
            .withColumn(
                "z_score",
                F.round(
                    (F.col("peak_players") - F.col("rolling_avg_30d")) / F.col("rolling_std_30d"),
                    2,
                ),
            )
            .filter(F.abs(F.col("z_score")) >= 2.5)
            .withColumn(
                "anomaly_type",
                F.when(F.col("z_score") >= 2.5, F.lit("SPIKE")).otherwise(F.lit("DROP")),
            )
            .select(
                "appid",
                "game_name",
                "franchise",
                "event_date",
                "year",
                "peak_players",
                F.round("rolling_avg_30d", 2).alias("rolling_avg_30d"),
                "z_score",
                "anomaly_type",
            )
        )
        (
            anomalies.coalesce(4)
            .write.mode("overwrite")
            .partitionBy("year", "franchise")
            .parquet("s3a://gold/anomalies")
        )
        log(f"[GOLD anomalies] Wykryto i zapisano {anomalies.count()} anomalii.")

    if history_df is not None and live_df is not None:
        hist_summary = history_df.groupBy("appid").agg(
            F.max("peak_players").alias("all_time_peak"),
            F.round(F.avg("peak_players"), 2).alias("hist_avg_peak"),
            F.min("event_date").alias("history_from_date"),
        )

        latest_live_win = Window.partitionBy("appid").orderBy(F.col("observed_ts").desc())
        latest_live = (
            live_df.withColumn("rn", F.row_number().over(latest_live_win))
            .filter(F.col("rn") == 1)
            .select(
                "appid",
                "game_name",
                "franchise",
                F.col("player_count").alias("live_players"),
                F.col("observed_ts").alias("live_observed_ts"),
            )
        )

        comparison = (
            latest_live.join(hist_summary, on="appid", how="left")
            .withColumn(
                "pct_of_all_time_peak",
                F.round((F.col("live_players") / F.col("all_time_peak")) * 100.0, 2),
            )
            .withColumn(
                "ratio_vs_hist_avg",
                F.round(F.col("live_players") / F.col("hist_avg_peak"), 2),
            )
        )

        if metadata_df is not None:
            latest_meta_win = Window.partitionBy("appid").orderBy(F.col("observed_ts").desc())
            latest_meta = (
                metadata_df.withColumn("rn", F.row_number().over(latest_meta_win))
                .filter(F.col("rn") == 1)
                .select(
                    "appid",
                    "is_free",
                    "currency",
                    "final_price",
                    "discount_percent",
                    "is_on_sale",
                    "metacritic_score",
                )
            )
            comparison = comparison.join(latest_meta, on="appid", how="left")

        comparison.coalesce(1).write.mode("overwrite").parquet("s3a://gold/live_vs_history_comparison")
        log("\n=== PODGLĄD WARSTWY GOLD: LIVE vs HISTORIA i PROMOCJE (TOP 10) ===")
        comparison.orderBy(F.col("live_players").desc()).select(
            "game_name",
            "franchise",
            "live_players",
            "hist_avg_peak",
            "all_time_peak",
            "pct_of_all_time_peak",
            "discount_percent",
            "final_price",
        ).show(10, truncate=False)


def main() -> None:
    t0 = pytime.perf_counter()
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    try:
        history_silver = process_history_to_silver(spark)
        live_silver = process_live_to_silver(spark)
        metadata_silver = process_metadata_to_silver(spark)

        build_gold_layer(history_silver, live_silver, metadata_silver)
        log(
            f"\n[OK] Cały pipeline Bronze -> Silver -> Gold zakończony w "
            f"{pytime.perf_counter() - t0:.2f} s."
        )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
