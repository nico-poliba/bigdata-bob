import argparse
import csv
import os
import time
from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def build_spark_session(app_name: str, master: str) -> SparkSession:
    builder = SparkSession.builder.appName(app_name).master(master)
    if master == "yarn":
        builder = builder.config("spark.submit.deployMode", "client")
    return builder.getOrCreate()


def run_top_channels(spark: SparkSession, input_path: str, top_n: int = 5):
    df = (
        spark.read.option("header", "true")
        .option("multiLine", "true")
        .option("escape", '"')
        .csv(input_path)
    )

    top_df = (
        df.filter(F.col("channel_title").isNotNull() & (F.col("channel_title") != ""))
        .groupBy("channel_title")
        .agg(F.count("*").alias("trending_videos"))
        .orderBy(F.desc("trending_videos"), F.asc("channel_title"))
        .limit(top_n)
    )
    return top_df.collect()


def append_result(csv_path: str, row: dict):
    os.makedirs(os.path.dirname(csv_path), exist_ok=True)
    file_exists = os.path.isfile(csv_path)
    fieldnames = ["job", "dataset", "master", "elapsed_s", "top_result"]
    with open(csv_path, mode="a", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        if not file_exists:
            writer.writeheader()
        writer.writerow(row)


def main():
    parser = argparse.ArgumentParser(description="Esempio benchmark Spark su dataset YouTube")
    parser.add_argument("--job", default="job_2", help="Nome del job (es. job_1, job_2, job_3)")
    parser.add_argument("--dataset", required=True, help="Nome etichetta dataset (es. input_1)")
    parser.add_argument("--input", required=True, help="Percorso CSV (locale o hdfs://...)")
    parser.add_argument(
        "--masters",
        nargs="+",
        default=["local[*]", "spark://localhost:7077", "yarn"],
        help="Modalità Spark da testare",
    )
    parser.add_argument("--out-csv", default="02-apache-spark/report/benchmarks.csv")
    args = parser.parse_args()

    for master in args.masters:
        spark = build_spark_session(f"{args.job}-{args.dataset}-{master}", master)
        spark.sparkContext.setLogLevel("WARN")

        start = time.perf_counter()
        results = run_top_channels(spark, args.input, top_n=5)
        elapsed = time.perf_counter() - start

        spark.stop()

        formatted_top = "; ".join(f"{r['channel_title']} ({r['trending_videos']})" for r in results)
        print(f"[{args.dataset} | {master}] Tempo: {elapsed:.3f} s -> {formatted_top}")

        append_result(
            args.out_csv,
            {
                "job": args.job,
                "dataset": args.dataset,
                "master": master,
                "elapsed_s": f"{elapsed:.3f}",
                "top_result": formatted_top,
            },
        )


if __name__ == "__main__":
    main()

    
