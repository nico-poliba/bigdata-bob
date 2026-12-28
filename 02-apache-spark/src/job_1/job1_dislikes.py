import argparse
import csv
import os
import re
import time
from typing import List, Set, Tuple

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

ALL_REGIONS: List[str] = [
    "US", "GB", "DE", "CA", "FR", "RU", "MX", "KR", "JP", "IN"
]
ALL_REGIONS_SET: Set[str] = set(ALL_REGIONS)

REGION_FILE_REGEX = (
    r"(?:^|[^A-Z])(US|GB|DE|CA|FR|RU|MX|KR|JP|IN)(?:VIDEOS|[_-]|\.CSV|$)"
)


def parse_region_filter(raw_filter: str | None) -> List[str]:
    if not raw_filter:
        return list(ALL_REGIONS)

    normalized = raw_filter.strip().upper()
    if normalized in ("", "ALL", "10"):
        return list(ALL_REGIONS)
    if normalized == "3":
        return ["US", "GB", "DE"]
    if normalized == "6":
        return ["US", "GB", "DE", "CA", "FR", "RU"]

    tokens = [t.strip().upper() for t in re.split(r"[,;\s]+", normalized) if t.strip()]
    selected = [t for t in tokens if t in ALL_REGIONS_SET]
    return selected if selected else list(ALL_REGIONS)


def resolve_environment(master: str) -> str:
    m = (master or "").strip().lower()
    if m.startswith("local"):
        return "local"
    if m.startswith("spark://"):
        return "standalone"
    if m == "yarn" or m.startswith("yarn-"):
        return "yarn"
    return master or "unknown"


def estimate_input_size_mb(spark: SparkSession, input_path: str) -> tuple[int, float]:
    if os.path.exists(input_path):
        if os.path.isfile(input_path):
            return 1, os.path.getsize(input_path) / (1024.0 * 1024.0)
        csv_files = []
        for root, _, names in os.walk(input_path):
            for name in names:
                if name.lower().endswith(".csv"):
                    csv_files.append(os.path.join(root, name))
        total_bytes = sum(os.path.getsize(p) for p in csv_files)
        return len(csv_files), total_bytes / (1024.0 * 1024.0)

    jvm = spark._jvm
    conf = spark._jsc.hadoopConfiguration()
    path_obj = jvm.org.apache.hadoop.fs.Path(input_path)
    fs = path_obj.getFileSystem(conf)
    statuses = fs.globStatus(path_obj)
    if not statuses:
        return 0, 0.0

    total_bytes = 0
    file_count = 0
    for status in statuses:
        summary = fs.getContentSummary(status.getPath())
        file_count += int(summary.getFileCount())
        total_bytes += int(summary.getLength())
    return file_count, total_bytes / (1024.0 * 1024.0)


def append_benchmark_csv(csv_path: str, row: dict) -> None:
    parent = os.path.dirname(os.path.abspath(csv_path))
    if parent:
        os.makedirs(parent, exist_ok=True)
    file_exists = os.path.exists(csv_path)
    fieldnames = [
        "Dataset_Label",
        "Region_Filter",
        "Environment",
        "File_Count",
        "Size_MB",
        "Valid_Dislikes_GT_Likes_Rows",
        "Unique_Titles_Output",
        "Elapsed_Real_s",
        "Throughput_MB_s",
    ]
    with open(csv_path, "a", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        if not file_exists:
            writer.writeheader()
        writer.writerow(row)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Spark Job 1: dislikes > likes")
    parser.add_argument("--input-path", required=True)
    parser.add_argument("--output-path", required=True)
    parser.add_argument("--label", default="input_1")
    parser.add_argument("--region-filter", default="ALL")
    parser.add_argument("--benchmark-csv", default="02-apache-spark/report/raw/job_1_results.csv")
    parser.add_argument("--multiline", action="store_true")
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    allowed_regions = parse_region_filter(args.region_filter)

    spark = (
        SparkSession.builder
        .appName(f"job1-{args.label}-{args.region_filter}")
        .getOrCreate()
    )

    env_name = resolve_environment(spark.sparkContext.master)
    file_count, size_mb = estimate_input_size_mb(spark, args.input_path)
    t0 = time.perf_counter()

    reader = (
        spark.read
        .option("header", True)
        .option("escape", '"')
        .option("multiLine", str(args.multiline).lower())
    )
    raw_df = reader.csv(args.input_path).withColumn("source_file", F.input_file_name())

    upper_name = F.upper(F.regexp_extract(F.col("source_file"), r"([^/\\]+)$", 1))
    region_col = F.regexp_extract(upper_name, REGION_FILE_REGEX, 1)
    region_col = F.when(region_col == "", F.lit("UNKNOWN")).otherwise(region_col)

    cleaned_title = F.trim(
        F.regexp_replace(
            F.regexp_replace(F.coalesce(F.col("title"), F.lit("")), r'"', ""),
            r"\s+",
            " ",
        )
    )

    likes_str = F.trim(F.coalesce(F.col("likes").cast("string"), F.lit("")))
    dislikes_str = F.trim(F.coalesce(F.col("dislikes").cast("string"), F.lit("")))

    filtered_df = (
        raw_df
        .withColumn("region", region_col)
        .withColumn("title_clean", cleaned_title)
        .withColumn("likes_num", F.when(likes_str.rlike(r"^-?\d+$"), likes_str.cast("long")))
        .withColumn("dislikes_num", F.when(dislikes_str.rlike(r"^-?\d+$"), dislikes_str.cast("long")))
        .filter(F.col("region").isin(allowed_regions))
        .filter(F.col("title_clean") != "")
        .filter(F.col("title_clean").rlike(r"[A-Za-z0-9]"))
        .filter(F.col("likes_num").isNotNull() & F.col("dislikes_num").isNotNull())
        .filter(F.col("dislikes_num") > F.col("likes_num"))
        .cache()
    )

    valid_rows = filtered_df.count()

    unique_titles_df = (
        filtered_df
        .select(F.col("title_clean").alias("title"))
        .dropDuplicates(["title"])
        .cache()
    )

    unique_count = unique_titles_df.count()
    unique_titles_df.write.mode("overwrite").text(args.output_path)

    unique_titles_df.unpersist()
    filtered_df.unpersist()

    elapsed = time.perf_counter() - t0
    throughput = (size_mb / elapsed) if elapsed > 0 else 0.0

    append_benchmark_csv(
        args.benchmark_csv,
        {
            "Dataset_Label": args.label,
            "Region_Filter": args.region_filter.upper(),
            "Environment": env_name,
            "File_Count": file_count,
            "Size_MB": round(size_mb, 3),
            "Valid_Dislikes_GT_Likes_Rows": valid_rows,
            "Unique_Titles_Output": unique_count,
            "Elapsed_Real_s": round(elapsed, 3),
            "Throughput_MB_s": round(throughput, 3),
        },
    )

    print(
        f"DONE | Env={env_name} | Label={args.label} | Files={file_count} | "
        f"SizeMB={size_mb:.2f} | ValidRows={valid_rows} | UniqueTitles={unique_count} | "
        f"Time={elapsed:.3f}s"
    )
    spark.stop()


if __name__ == "__main__":
    main()
