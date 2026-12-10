import argparse
import glob
import os
from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def resolve_csv_inputs(input_path: str) -> list[str]:
    """Restituisce l'elenco dei soli file .csv a partire da un file, cartella o pattern."""
    if os.path.isdir(input_path):
        csv_files = sorted(glob.glob(os.path.join(input_path, "*.csv")))
        if not csv_files:
            raise FileNotFoundError(f"Nessun file .csv trovato nella cartella: {input_path}")
        return csv_files

    if any(ch in input_path for ch in ["*", "?", "["]):
        matched = sorted(glob.glob(input_path))
        csv_files = [p for p in matched if p.lower().endswith(".csv") and os.path.isfile(p)]
        if not csv_files:
            raise FileNotFoundError(f"Nessun file .csv corrisponde al pattern: {input_path}")
        return csv_files

    if os.path.isfile(input_path) and input_path.lower().endswith(".csv"):
        return [input_path]

    raise ValueError(f"Percorso di input non valido o non .csv: {input_path}")


def main():
    parser = argparse.ArgumentParser(description="Job 2 (Spark): Top canali per video in tendenza")
    parser.add_argument(
        "--input",
        required=True,
        help="Percorso a una cartella con CSV, pattern (*.csv) o singolo file .csv",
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

    csv_files = resolve_csv_inputs(args.input)

    spark = SparkSession.builder.appName("YT-Job2-TopChannels").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    try:
        df = (
            spark.read.option("header", "true")
            .option("multiLine", "true")
            .option("escape", '"')
            .csv(csv_files)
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
        print(f"=== Top {args.top_n} Canali ({len(csv_files)} file CSV) ===")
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
