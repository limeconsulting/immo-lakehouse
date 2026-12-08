#!/usr/bin/env python3
import argparse
import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, month, expr, percentile_approx


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--minio-endpoint", required=True)
    ap.add_argument("--access-key", default=os.environ.get("MINIO_ACCESS_KEY"))
    ap.add_argument("--secret-key", default=os.environ.get("MINIO_SECRET_KEY"))
    ap.add_argument("--bucket", required=True)
    ap.add_argument("--nessie", required=True)
    ap.add_argument("--ref", required=True)
    ap.add_argument("--year", required=True, type=int)
    ap.add_argument("--dep", required=True)
    ap.add_argument("--ingest-id", required=True)
    ap.add_argument(
        "--gold-prefix",
        default="gold/m_price_m2_commune_month",
        help="Path prefix under bucket (default: gold/m_price_m2_commune_month)",
    )
    args = ap.parse_args()
    if not args.access_key or not args.secret_key:
        ap.error("MinIO credentials missing (MINIO_ACCESS_KEY / MINIO_SECRET_KEY)")

    nessie_uri = args.nessie.rstrip("/")
    if not (nessie_uri.endswith("/api/v2") or nessie_uri.endswith("/api/v1")):
        nessie_uri = nessie_uri + "/api/v2"

    spark = (
        SparkSession.builder.appName("dvf-silver-to-gold")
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

    df = spark.table("nessie.immo.dvf_silver")

    # Pin to ONE ingest-id + scope (this is the whole point of "clean ingest-all")
    df = (
        df.where(col("ingest_id") == args.ingest_id)
          .where(col("dep") == args.dep)
          .where(col("annee") == args.year)
    )

    # Dedup fix (keep). Add ingest_id to the key is unnecessary since we already filtered,
    # but leaving it out makes the intent clearer.
    df = df.dropDuplicates([
        "date_mutation",
        "valeur_fonciere",
        "surface_reelle_bati",
        "code_commune",
        "type_local",
        "dep",
        "annee",
    ])

    df = (
        df.where(col("valeur_fonciere").isNotNull())
          .where(col("surface_reelle_bati").isNotNull())
          .where(col("surface_reelle_bati") > 0)
          .withColumn("prix_m2", col("valeur_fonciere") / col("surface_reelle_bati"))
          .withColumn("mois", month(col("date_mutation")))
    )

    # Clamp absurd values (keep)
    df = df.where(col("prix_m2") > 200).where(col("prix_m2") < 20000)

    agg = df.groupBy("code_commune", "nom_commune", "annee", "mois", "type_local").agg(
        expr("count(1)").alias("nb_ventes"),
        percentile_approx("prix_m2", 0.5, 200).alias("prix_m2_median"),
        percentile_approx("prix_m2", 0.25, 200).alias("prix_m2_p25"),
        percentile_approx("prix_m2", 0.75, 200).alias("prix_m2_p75"),
    )

    # Gold output path: versioned by ingest_id (recommended)
    out = (
        f"s3a://{args.bucket}/"
        f"{args.gold_prefix}/"
        f"year={args.year}/dep={args.dep}"
    )

    agg.write.mode("overwrite").parquet(out)

    print(f"OK: wrote gold parquet to {out}")
    spark.stop()


if __name__ == "__main__":
    main()
