import sys
import time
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


def main():
    if len(sys.argv) != 3:
        print("Uso: spark-submit job3_category_avg.py <input_dir> <output_dir>")
        sys.exit(1)

    input_dir = sys.argv[1].rstrip("/")
    output_dir = sys.argv[2].rstrip("/")

    csv_pattern = f"{input_dir}/*.csv"
    json_pattern = f"{input_dir}/*_category_id.json"

    start_time = time.time()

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
            # Pulizia: scarta righe corrotte/spezzate e views non valide o negative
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

        # 4. Calcolo della media delle views per categoria ed estrazione del massimo globale
        result_df = (
            enriched_df
            .groupBy("category_title")
            .agg(avg("views").alias("avg_views"))
            .orderBy(desc("avg_views"))
            .limit(1)
        )

        # Stampa a console del risultato
        print("\n=== RISULTATO JOB 3 ===")
        result_df.show(truncate=False)

        # Salvataggio in output (un singolo file TSV compatibile con lo stile MapReduce)
        (
            result_df
            .coalesce(1)
            .write
            .mode("overwrite")
            .option("sep", "\t")
            .option("header", "false")
            .csv(output_dir)
        )

        elapsed = time.time() - start_time
        print(f"Tempo di esecuzione totale (Spark Job 3): {elapsed:.3f} s\n")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
