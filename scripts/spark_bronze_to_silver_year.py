#!/usr/bin/env python3
"""Bronze -> Silver (Iceberg) pour une année entière : tous les départements présents dans l'ingest."""
import argparse
import os

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, lit


def column_exists(spark, full_table, col_name):
    for r in spark.sql(f"DESCRIBE {full_table}").collect():
        c = r[0]
        if c is None:
            continue
        c = str(c).strip()
        if not c or c.startswith("#"):
            continue
        if c == col_name:
            return True
    return False


def ensure_column_exists(spark, full_table, col_name, col_type):
    if not column_exists(spark, full_table, col_name):
        spark.sql(f"ALTER TABLE {full_table} ADD COLUMN {col_name} {col_type}")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--minio-endpoint", required=True)
    ap.add_argument("--access-key", default=os.environ.get("MINIO_ACCESS_KEY"))
    ap.add_argument("--secret-key", default=os.environ.get("MINIO_SECRET_KEY"))
    ap.add_argument("--bucket", required=True)
    ap.add_argument("--nessie", required=True)
    ap.add_argument("--ref", required=True)
    ap.add_argument("--year", required=True, type=int)
    ap.add_argument("--ingest-id", required=True)
    args = ap.parse_args()
    if not args.access_key or not args.secret_key:
        ap.error("MinIO credentials missing (MINIO_ACCESS_KEY / MINIO_SECRET_KEY)")

    nessie_uri = args.nessie.rstrip("/")
    if not (nessie_uri.endswith("/api/v2") or nessie_uri.endswith("/api/v1")):
        nessie_uri = nessie_uri + "/api/v2"

    spark = (
        SparkSession.builder.appName("dvf-bronze-to-silver-year")
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config("spark.sql.catalog.nessie", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.nessie.catalog-impl", "org.apache.iceberg.nessie.NessieCatalog")
        .config("spark.sql.catalog.nessie.uri", nessie_uri)
        .config("spark.sql.catalog.nessie.ref", args.ref)
        .config("spark.sql.catalog.nessie.warehouse", f"s3a://{args.bucket}/warehouse/iceberg")
        .config("spark.hadoop.fs.s3a.endpoint", args.minio_endpoint)
        .config("spark.hadoop.fs.s3a.access.key", args.access_key)
        .config("spark.hadoop.fs.s3a.secret.key", args.secret_key)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false" if args.minio_endpoint.startswith("http://") else "true")
        .getOrCreate()
    )

    spark.sql("CREATE DATABASE IF NOT EXISTS nessie.immo")
    full_table = "nessie.immo.dvf_silver"

    spark.sql(f"""
      CREATE TABLE IF NOT EXISTS {full_table} (
        date_mutation date,
        valeur_fonciere double,
        code_commune string,
        nom_commune string,
        type_local string,
        surface_reelle_bati double,
        dep string,
        annee int,
        ingest_id string
      )
      USING iceberg
      PARTITIONED BY (dep, annee, ingest_id)
    """)
    ensure_column_exists(spark, full_table, "ingest_id", "string")
    ensure_column_exists(spark, full_table, "nom_commune", "string")

    bronze_glob = f"s3a://{args.bucket}/raw/dvf/ingest={args.ingest_id}/year={args.year}/dep=*/*.csv.gz"
    print(f"Reading bronze from: {bronze_glob}")
    df = spark.read.option("header", True).csv(bronze_glob)

    df2 = (
        df.withColumn("date_mutation", col("date_mutation").cast("date"))
          .withColumn("valeur_fonciere", col("valeur_fonciere").cast("double"))
          .withColumn("surface_reelle_bati", col("surface_reelle_bati").cast("double"))
          .withColumn("code_commune", col("code_commune").cast("string"))
          .withColumn("nom_commune", col("nom_commune").cast("string"))
          .withColumn("type_local", col("type_local").cast("string"))
          .withColumn("dep", col("code_departement").cast("string"))
          .withColumn("annee", col("date_mutation").substr(1, 4).cast("int"))
          .withColumn("ingest_id", lit(args.ingest_id))
    )

    out_df = (
        df2.select(
            "date_mutation", "valeur_fonciere", "code_commune", "nom_commune", "type_local",
            "surface_reelle_bati", "dep", "annee", "ingest_id",
        )
        .where(col("dep").isNotNull())
        .where(col("annee") == args.year)
        .sortWithinPartitions("dep", "annee", "ingest_id")
    )

    out_df.writeTo(full_table).overwritePartitions()

    print(f"OK: wrote year={args.year} (all departments) to {full_table}")
    spark.stop()


if __name__ == "__main__":
    main()
