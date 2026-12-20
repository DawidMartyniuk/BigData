import os
import time as pytime
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

S3_ENDPOINT = os.getenv("S3_ENDPOINT_URL", "http://rustfs:9000")
S3_ACCESS_KEY = os.getenv("S3_ACCESS_KEY", "ubisoftadmin")
S3_SECRET_KEY = os.getenv("S3_SECRET_KEY", "ubisoftsecret123")


def main() -> None:
    spark = (
        SparkSession.builder.appName("Ubisoft-Partitioning-Benchmark")
        .config("spark.hadoop.fs.s3a.endpoint", S3_ENDPOINT)
        .config("spark.hadoop.fs.s3a.access.key", S3_ACCESS_KEY)
        .config("spark.hadoop.fs.s3a.secret.key", S3_SECRET_KEY)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.connection.timeout", "60000")
        .config("spark.hadoop.fs.s3a.connection.establish.timeout", "15000")
        .config("spark.hadoop.fs.s3a.threads.keepalivetime", "60")
        .config("spark.hadoop.fs.s3a.multipart.purge.age", "86400")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    try:
        df = spark.read.parquet("s3a://silver/players_history")

        # 1. Pełny skan bez filtrowania partycji (np. filtrowanie tylko po kolumnie niepartycjonowanej)
        t1 = pytime.perf_counter()
        full_scan_df = df.filter(F.col("peak_players") > 0)
        full_files = len(full_scan_df.inputFiles())
        full_res = full_scan_df.agg(F.count("*").alias("rows"), F.avg("peak_players").alias("avg")).collect()
        t_full = pytime.perf_counter() - t1

        # 2. Zapytanie z Partition Pruning (rok 2026 + marka Assassins_Creed)
        t2 = pytime.perf_counter()
        pruned_df = df.filter((F.col("year") == 2026) & (F.col("franchise") == "Assassins_Creed"))
        pruned_files = len(pruned_df.inputFiles())
        pruned_res = pruned_df.agg(F.count("*").alias("rows"), F.avg("peak_players").alias("avg")).collect()
        t_pruned = pytime.perf_counter() - t2

        reduction_pct = ((full_files - pruned_files) / full_files * 100.0) if full_files else 0.0

        print("\n================ BENCHMARK PARTYCJONOWANIA (3.5) ================")
        print(f"Pełny skan (bez Partition Pruning) : pliki={full_files:4d} | wiersze={full_res[0]['rows']:6d} | czas={t_full:.3f} s")
        print(f"Odczyt z partycji (2026 + AC)      : pliki={pruned_files:4d} | wiersze={pruned_res[0]['rows']:6d} | czas={t_pruned:.3f} s")
        print(f"Redukcja liczby skanowanych plików : {reduction_pct:.1f}%")
        print("\n--- Plan fizyczny z PartitionFilters (dowód Partition Pruning) ---")
        pruned_df.explain(mode="formatted")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
