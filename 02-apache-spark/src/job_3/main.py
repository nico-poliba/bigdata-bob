import argparse
import os
import time
from pathlib import Path
from urllib.parse import urlparse

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    avg,
    broadcast,
    coalesce,
    col,
    concat,
    desc,
    explode,
    input_file_name,
    lit,
    regexp_extract,
    substring,
    trim,
    upper,
)

REMOTE_SCHEMES = {"hdfs", "s3a", "s3", "gs", "gcs", "abfs", "abfss", "wasbs", "viewfs"}


def is_remote_uri(path: str) -> bool:
    return urlparse(path).scheme.lower() in REMOTE_SCHEMES


def resolve_repo_root() -> Path:
    return Path(__file__).resolve().parents[3]


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Spark Job 3: category highest avg views")
    parser.add_argument(
        "--input",
        "--input-dir",
        dest="input_dir",
        required=True,
        help="Cartella locale o URI HDFS contenente *.csv e *_category_id.json",
    )
    parser.add_argument(
        "--output",
        "--output-dir",
        dest="output_dir",
        default=None,
        help="Cartella opzionale per il TSV Spark (mode overwrite)",
    )
    parser.add_argument(
        "--summary-file",
        default="02-apache-spark/report/output/job_3.txt",
        help="Percorso file TXT riepilogativo (default: 02-apache-spark/report/output/job_3.txt)",
    )
    return parser.parse_args()


def write_summary_txt(summary_path: Path, lines: list[str]) -> None:
    summary_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = summary_path.with_suffix(summary_path.suffix + ".tmp")
    tmp_path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    tmp_path.replace(summary_path)


def main() -> None:
    args = parse_args()
    input_dir = args.input_dir.rstrip("/")
    csv_pattern = f"{input_dir}/*.csv"
    json_pattern = f"{input_dir}/*_category_id.json"

    start_time = time.perf_counter()

    spark = (
        SparkSession.builder
        .appName("YouTube_Job3_Category_Highest_Avg_Views")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    try:
        # 1. Lettura dei file JSON (*_category_id.json) con supporto multi-riga
        raw_json_df = (
            spark.read
            .option("multiLine", "true")
            .json(json_pattern)
            .withColumn("file_name", regexp_extract(input_file_name(), r"([^/]+)$", 1))
            .withColumn("region", upper(substring(col("file_name"), 1, 2)))
        )

        # Esplosione dell'array "items" per ottenere (region, category_id, category_title)
        categories_df = (
            raw_json_df
            .select(col("region"), explode(col("items")).alias("item"))
            .select(
                col("region"),
                trim(col("item.id").cast("string")).alias("category_id"),
                trim(col("item.snippet.title")).alias("category_title"),
            )
            .dropDuplicates(["region", "category_id"])
        )

        # 2. Lettura dei file CSV (*videos.csv)
        videos_df = (
            spark.read
            .option("header", "true")
            .option("multiLine", "true")
            .option("quote", '"')
            .option("escape", '"')
            .csv(csv_pattern)
            .withColumn("file_name", regexp_extract(input_file_name(), r"([^/]+)$", 1))
            .withColumn("region", upper(substring(col("file_name"), 1, 2)))
            .select(
                col("region"),
                trim(col("trending_date")).alias("trending_date"),
                trim(col("category_id").cast("string")).alias("category_id"),
                col("views").cast("long").alias("views"),
            )
            .filter(
                col("trending_date").rlike(r"^\d{2}\.\d{2}\.\d{2}$")
                & col("category_id").isNotNull()
                & (col("category_id") != "")
                & col("views").isNotNull()
                & (col("views") >= 0)
            )
        )

        # 3. Broadcast Join tra video e categorie regionali + fallback su CategoryID_<id>
        enriched_df = (
            videos_df
            .join(broadcast(categories_df), on=["region", "category_id"], how="left")
            .withColumn(
                "category_title",
                coalesce(col("category_title"), concat(lit("CategoryID_"), col("category_id"))),
            )
        )

        # 4. Media views per categoria ed estrazione del massimo globale
        result_df = (
            enriched_df
            .groupBy("category_title")
            .agg(avg("views").alias("avg_views"))
            .orderBy(desc("avg_views"))
            .limit(1)
        )

        top_rows = result_df.collect()
        print("\n=== RISULTATO JOB 3 ===")
        result_df.show(truncate=False)

        if args.output_dir:
            (
                result_df
                .coalesce(1)
                .write
                .mode("overwrite")
                .option("sep", "\t")
                .option("header", "false")
                .csv(args.output_dir)
            )

        elapsed = time.perf_counter() - start_time
        print(f"Tempo di esecuzione totale (Spark Job 3): {elapsed:.3f} s\n")

        repo_root = resolve_repo_root()
        summary_path = (
            Path(args.summary_file)
            if Path(args.summary_file).is_absolute()
            else repo_root / args.summary_file
        )

        lines = [
            "JOB: job_3",
            f"INPUT: {input_dir}",
            f"MASTER: {spark.sparkContext.master}",
            f"ELAPSED_SEC: {elapsed:.3f}",
        ]
        if top_rows:
            row = top_rows[0]
            lines.append(f"TOP_CATEGORY: {row['category_title']}\t{float(row['avg_views']):.3f}")
        else:
            lines.append("TOP_CATEGORY: NONE")

        write_summary_txt(summary_path, lines)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()