import argparse
import glob
import os
import re
import time
from typing import List, Set
from urllib.parse import urlparse

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

ALL_REGIONS: List[str] = [
    "US", "GB", "DE", "CA", "FR", "RU", "MX", "KR", "JP", "IN"
]
ALL_REGIONS_SET: Set[str] = set(ALL_REGIONS)

REMOTE_SCHEMES = {"hdfs", "s3a", "s3", "gs", "gcs", "abfs", "abfss", "wasbs", "viewfs"}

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


def is_remote_uri(path: str) -> bool:
    return urlparse(path).scheme.lower() in REMOTE_SCHEMES


def resolve_csv_inputs(input_path: str):
    """Restituisce un pattern remoto per Spark oppure la lista di file .csv locali."""
    if is_remote_uri(input_path):
        base = input_path.rstrip("/")
        if any(ch in base for ch in ["*", "?", "["]):
            return base
        return f"{base}/*.csv"

    local_path = urlparse(input_path).path if input_path.startswith("file://") else input_path

    if os.path.isdir(local_path):
        csv_files = sorted(glob.glob(os.path.join(local_path, "*.csv")))
        if not csv_files:
            raise FileNotFoundError(f"Nessun file .csv trovato nella cartella: {local_path}")
        return csv_files

    if any(ch in local_path for ch in ["*", "?", "["]):
        matched = sorted(glob.glob(local_path))
        csv_files = [p for p in matched if p.lower().endswith(".csv") and os.path.isfile(p)]
        if not csv_files:
            raise FileNotFoundError(f"Nessun file .csv corrisponde al pattern: {local_path}")
        return csv_files

    if os.path.isfile(local_path) and local_path.lower().endswith(".csv"):
        return [local_path]

    raise ValueError(f"Percorso di input non valido o non .csv: {input_path}")


def resolve_environment(master: str) -> str:
    m = (master or "").strip().lower()
    if m.startswith("local"):
        return "local"
    if m.startswith("spark://"):
        return "standalone"
    if m == "yarn" or m.startswith("yarn-"):
        return "yarn"
    return master or "unknown"


def estimate_input_size_mb(spark: SparkSession, csv_inputs) -> tuple[int, float]:
    if isinstance(csv_inputs, list):
        total_bytes = sum(os.path.getsize(p) for p in csv_inputs if os.path.isfile(p))
        return len(csv_inputs), total_bytes / (1024.0 * 1024.0)

    jvm = spark._jvm
    conf = spark._jsc.hadoopConfiguration()
    path_obj = jvm.org.apache.hadoop.fs.Path(csv_inputs)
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


def infer_label(input_path: str, explicit_label: str | None) -> str:
    if explicit_label:
        return explicit_label
    base = os.path.basename(input_path.rstrip("/"))
    return base or "input"


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Spark Job 1: dislikes > likes")
    parser.add_argument(
        "--input",
        "--input-path",
        dest="input_path",
        required=True,
        help="Percorso locale o URI HDFS a cartella CSV, pattern (*.csv) o file .csv",
    )
    parser.add_argument(
        "--output",
        "--output-path",
        dest="output_path",
        required=False,
        default=None,
        help="Percorso di output opzionale per salvare i titoli unici",
    )
    parser.add_argument("--label", default=None)
    parser.add_argument("--region-filter", default="ALL")
    parser.add_argument("--multiline", action="store_true")
    parser.add_argument(
        "--print-top",
        type=int,
        default=0,
        help="Numero opzionale di titoli da stampare su stdout (0 = nessuno)",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    allowed_regions = parse_region_filter(args.region_filter)
    label = infer_label(args.input_path, args.label)
    csv_inputs = resolve_csv_inputs(args.input_path)

    spark = (
        SparkSession.builder
        .appName(f"job1-{label}-{args.region_filter}")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    filtered_df = None
    unique_titles_df = None

    try:
        env_name = resolve_environment(spark.sparkContext.master)
        file_count, size_mb = estimate_input_size_mb(spark, csv_inputs)
        t0 = time.perf_counter()

        raw_df = (
            spark.read
            .option("header", True)
            .option("escape", '"')
            .option("multiLine", str(args.multiline).lower())
            .csv(csv_inputs)
            .withColumn("source_file", F.input_file_name())
        )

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
            .orderBy("title")
            .cache()
        )

        unique_count = unique_titles_df.count()

        if args.output_path:
            unique_titles_df.coalesce(1).write.mode("overwrite").text(args.output_path)

        if args.print_top > 0:
            sample_rows = unique_titles_df.limit(args.print_top).collect()
            print(f"=== Sample {len(sample_rows)} Titles (dislikes > likes) ===")
            for idx, r in enumerate(sample_rows, start=1):
                print(f"{idx}. {r['title']}")

        elapsed = time.perf_counter() - t0
        throughput = (size_mb / elapsed) if elapsed > 0 else 0.0

        print(
            f"DONE | Env={env_name} | Label={label} | Files={file_count} | "
            f"SizeMB={size_mb:.2f} | ValidRows={valid_rows} | UniqueTitles={unique_count} | "
            f"ThroughputMBs={throughput:.3f} | Time={elapsed:.3f}s"
        )
    finally:
        if unique_titles_df is not None:
            unique_titles_df.unpersist()
        if filtered_df is not None:
            filtered_df.unpersist()
        spark.stop()


if __name__ == "__main__":
    main()