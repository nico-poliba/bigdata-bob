import argparse
import glob
import os
from urllib.parse import urlparse
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

REMOTE_SCHEMES = {"hdfs", "s3a", "s3", "gs", "gcs", "abfs", "abfss", "wasbs", "viewfs"}


def is_remote_uri(path: str) -> bool:
    scheme = urlparse(path).scheme.lower()
    return scheme in REMOTE_SCHEMES


def resolve_csv_inputs(input_path: str):
    """Restituisce un URI/pattern remoto per Spark oppure la lista di file .csv locali."""
    if is_remote_uri(input_path):
        base = input_path.rstrip("/")
        if any(ch in base for ch in ["*", "?", "["]):
            return base
        return f"{base}/*.csv"

    if input_path.startswith("file://"):
        local_path = urlparse(input_path).path
    else:
        local_path = input_path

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


def main():
    parser = argparse.ArgumentParser(description="Job 2 (Spark): Top canali per video in tendenza")
    parser.add_argument(
        "--input",
        required=True,
        help="Percorso locale o URI HDFS/remoto a cartella CSV, pattern (*.csv) o singolo file .csv",
    )
    parser.add_argument(
        "--output",
        required=False,
        help="Cartella di output opzionale dove salvare il CSV dei risultati",
    )
    parser.add_argument(
        "--top-n",
        type=int,
        default=5,
        help="Numero di canali da restituire (default: 5)",
    )
    args = parser.parse_args()

    csv_inputs = resolve_csv_inputs(args.input)
    input_count = 1 if isinstance(csv_inputs, str) else len(csv_inputs)

    spark = SparkSession.builder.appName("YT-Job2-TopChannels").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    try:
        df = (
            spark.read.option("header", "true")
            .option("multiLine", "true")
            .option("escape", '"')
            .csv(csv_inputs)
        )

        top_channels_df = (
            df.filter(
                F.col("channel_title").isNotNull()
                & (F.trim(F.col("channel_title")) != "")
            )
            .groupBy(F.trim(F.col("channel_title")).alias("channel_title"))
            .agg(F.count("*").alias("trending_count"))
            .orderBy(F.desc("trending_count"), F.asc("channel_title"))
            .limit(args.top_n)
        )

        rows = top_channels_df.collect()
        print(f"=== Top {args.top_n} Canali ({input_count} input CSV) ===")
        for idx, row in enumerate(rows, start=1):
            print(f"{idx}. {row['channel_title']}: {row['trending_count']}")

        if args.output:
            (
                top_channels_df.coalesce(1)
                .write.mode("overwrite")
                .option("header", "true")
                .csv(args.output)
            )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()