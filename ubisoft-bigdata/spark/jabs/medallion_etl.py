import os
import time as pytime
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


def create_spark_session() -> SparkSession:
    return (
        SparkSession.builder.appName("Ubisoft-Medallion-ETL")
        .config("spark.hadoop.fs.s3a.endpoint", S3_ENDPOINT)
        .config("spark.hadoop.fs.s3a.access.key", S3_ACCESS_KEY)
        .config("spark.hadoop.fs.s3a.secret.key", S3_SECRET_KEY)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config(
            "spark.hadoop.fs.s3a.aws.credentials.provider",
            "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider",
        )
        # Jawne wartości liczbowe zapobiegają błędowi parsowania "60s" w Hadoop 3.3.4
        .config("spark.hadoop.fs.s3a.connection.timeout", "60000")
        .config("spark.hadoop.fs.s3a.connection.establish.timeout", "15000")
        .config("spark.hadoop.fs.s3a.threads.keepalivetime", "60")
        .config("spark.hadoop.fs.s3a.multipart.purge.age", "86400")
        .config("spark.sql.parquet.compression.codec", "snappy")
        .config("spark.sql.shuffle.partitions", "8")
        .getOrCreate()
    )


def path_has_data(spark: SparkSession, s3_path: str) -> bool:
    try:
        jvm = spark._jvm
        conf = spark._jsc.hadoopConfiguration()
        path = jvm.org.apache.hadoop.fs.Path(s3_path)
        fs = path.getFileSystem(conf)
        return fs.exists(path)
    except Exception:
        return False


def process_history_to_silver(spark: SparkSession):
    bronze_path = "s3a://bronze/players_history"
    silver_path = "s3a://silver/players_history"

    if not path_has_data(spark, bronze_path):
        print(f"[WARN] Brak danych w {bronze_path}")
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

    raw_df = spark.read.schema(schema).json(f"{bronze_path}/*/*.jsonl")
    raw_count = raw_df.count()

    # Oczyszczanie i walidacja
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

    # Deduplikacja: jeden rekord na (appid, event_date) - najnowszy według ingested_ts
    dedup_win = Window.partitionBy("appid", "event_date").orderBy(F.col("ingested_ts").desc_nulls_last())
    silver_df = (
        valid_df.withColumn("rn", F.row_number().over(dedup_win))
        .filter(F.col("rn") == 1)
        .drop("rn", "date")
        .withColumn("year", F.year("event_date"))
        .withColumn("month", F.month("event_date"))
        .withColumn("day_of_week", F.dayofweek("event_date"))
        .withColumn("is_weekend", F.col("day_of_week").isin(1, 7))
    )

    silver_count = silver_df.count()
    print(
        f"[SILVER players_history] Bronze={raw_count} -> Silver={silver_count} "
        f"(odrzucone/duplikaty={raw_count - silver_count})"
    )

    (
        silver_df.write.mode("overwrite")
        .partitionBy("year", "month", "franchise")
        .parquet(silver_path)
    )
    return spark.read.parquet(silver_path)


def process_live_to_silver(spark: SparkSession):
    bronze_path = "s3a://bronze/players_live"
    silver_path = "s3a://silver/players_live"

    if not path_has_data(spark, bronze_path):
        print(f"[WARN] Brak danych w {bronze_path}")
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

    raw_df = spark.read.schema(schema).json(f"{bronze_path}/*/*.jsonl")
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
    )

    silver_count = silver_df.count()
    print(
        f"[SILVER players_live] Bronze={raw_count} -> Silver={silver_count} "
        f"(odrzucone/duplikaty={raw_count - silver_count})"
    )

    (
        silver_df.write.mode("overwrite")
        .partitionBy("year", "month", "day", "franchise")
        .parquet(silver_path)
    )
    return spark.read.parquet(silver_path)


def process_metadata_to_silver(spark: SparkSession):
    bronze_path = "s3a://bronze/store_metadata"
    silver_path = "s3a://silver/store_metadata"

    if not path_has_data(spark, bronze_path):
        print(f"[WARN] Brak danych w {bronze_path}")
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

    raw_df = spark.read.schema(schema).json(f"{bronze_path}/*/*.jsonl")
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
    )

    silver_count = silver_df.count()
    print(
        f"[SILVER store_metadata] Bronze={raw_count} -> Silver={silver_count} "
        f"(odrzucone/duplikaty={raw_count - silver_count})"
    )

    (
        silver_df.write.mode("overwrite")
        .partitionBy("year", "month", "franchise")
        .parquet(silver_path)
    )
    return spark.read.parquet(silver_path)


def build_gold_layer(history_df, live_df, metadata_df) -> None:
    if history_df is not None:
        # 1. GOLD: Statystyki miesięczne dla każdej gry
        monthly_stats = (
            history_df.groupBy("year", "month", "franchise", "appid", "game_name")
            .agg(
                F.round(F.avg("peak_players"), 2).alias("avg_daily_peak"),
                F.max("peak_players").alias("max_monthly_peak"),
                F.min("peak_players").alias("min_daily_peak"),
                F.round(F.stddev("peak_players"), 2).alias("stddev_peak"),
                F.count("*").alias("days_recorded"),
            )
        )
        (
            monthly_stats.write.mode("overwrite")
            .partitionBy("year", "franchise")
            .parquet("s3a://gold/monthly_game_stats")
        )
        print(f"[GOLD monthly_game_stats] Zapisano {monthly_stats.count()} rekordów.")

        # 2. GOLD: Dzienny udział każdej franczyzy w całym ruchu Ubisoftu
        franchise_daily = history_df.groupBy("event_date", "year", "franchise").agg(
            F.sum("peak_players").alias("franchise_total_peak"),
            F.countDistinct("appid").alias("active_games_count"),
        )
        day_total_win = Window.partitionBy("event_date")
        franchise_share = (
            franchise_daily.withColumn("ubisoft_day_total", F.sum("franchise_total_peak").over(day_total_win))
            .withColumn(
                "share_pct",
                F.round((F.col("franchise_total_peak") / F.col("ubisoft_day_total")) * 100.0, 2),
            )
        )
        (
            franchise_share.write.mode("overwrite")
            .partitionBy("year", "franchise")
            .parquet("s3a://gold/franchise_daily_summary")
        )
        print(f"[GOLD franchise_daily_summary] Zapisano {franchise_share.count()} rekordów.")

        # 3. GOLD: Wykrywanie anomalii (30-dniowa średnia i odchylenie kroczące, |z-score| >= 2.5)
        rolling_win = Window.partitionBy("appid").orderBy("event_date").rowsBetween(-30, -1)
        anomalies = (
            history_df.withColumn("rolling_avg_30d", F.avg("peak_players").over(rolling_win))
            .withColumn("rolling_std_30d", F.stddev("peak_players").over(rolling_win))
            .filter(F.col("rolling_std_30d") > 0)
            .withColumn(
                "z_score",
                F.round((F.col("peak_players") - F.col("rolling_avg_30d")) / F.col("rolling_std_30d"), 2),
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
            anomalies.write.mode("overwrite")
            .partitionBy("year", "franchise")
            .parquet("s3a://gold/anomalies")
        )
        print(f"[GOLD anomalies] Wykryto i zapisano {anomalies.count()} anomalii.")

    # 4. GOLD: Porównanie aktualnego ruchu LIVE z historią oraz bieżącą ceną/promocją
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

        comparison = latest_live.join(hist_summary, on="appid", how="left").withColumn(
            "pct_of_all_time_peak",
            F.round((F.col("live_players") / F.col("all_time_peak")) * 100.0, 2),
        ).withColumn(
            "ratio_vs_hist_avg",
            F.round(F.col("live_players") / F.col("hist_avg_peak"), 2),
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

        comparison.write.mode("overwrite").parquet("s3a://gold/live_vs_history_comparison")
        print("\n=== PODGLĄD WARSTWY GOLD: LIVE vs HISTORIA i PROMOCJE (TOP 10) ===")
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
        print(f"\n[OK] Cały pipeline Bronze -> Silver -> Gold zakończony w {pytime.perf_counter() - t0:.2f} s.")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
