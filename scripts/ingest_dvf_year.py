#!/usr/bin/env python3
"""Ingestion DVF par année : un seul téléchargement, un fichier par département.

Même disposition dans MinIO que ingest_dvf.py :
  raw/dvf/ingest=<id>/year=<Y>/dep=<DD>/dvf_dep<DD>_<Y>.csv.gz  (+ manifest.txt)
Les départements sont lus dans les données : pas de liste à maintenir.
"""
import argparse
import csv
import gzip
import os
import re
import sys
import tempfile
from datetime import datetime, timezone

from ingest_dvf import (
    DEP_COL_CANDIDATES,
    download_with_retries,
    mk_minio_client,
    put_text_object,
    resolve_dvf_url,
    sha256_file,
)
from minio.error import S3Error

DEP_RE = re.compile(r"[0-9A-Za-z]{2,3}")  # 01..95, 2A, 2B, 971..: évite tout nom de chemin inattendu


def split_by_dep(src_gz, out_dir, year, wanted):
    """Une passe sur le fichier annuel ; écrit un .csv.gz par département.

    Retourne ({dep: (chemin, lignes)}, lignes_lues).
    """
    files = {}
    counts = {}
    total = 0
    with gzip.open(src_gz, "rt", encoding="utf-8", errors="replace", newline="") as fin:
        reader = csv.reader(fin, delimiter=",", quotechar='"')
        header = next(reader, None)
        if header is None:
            raise RuntimeError("Empty DVF file.")

        dep_idx = next((header.index(c) for c in DEP_COL_CANDIDATES if c in header), None)
        if dep_idx is None:
            raise RuntimeError(
                "Department column not found. Tried: "
                + ", ".join(DEP_COL_CANDIDATES)
                + f". Header columns sample: {header[:40]}"
            )

        try:
            for row in reader:
                total += 1
                if dep_idx >= len(row):
                    continue
                dep = (row[dep_idx] or "").strip()
                if not DEP_RE.fullmatch(dep):
                    continue
                if wanted and dep not in wanted:
                    continue
                entry = files.get(dep)
                if entry is None:
                    path = os.path.join(out_dir, f"dvf_dep{dep}_{year}.csv.gz")
                    fh = gzip.open(path, "wt", encoding="utf-8", newline="")
                    writer = csv.writer(
                        fh, delimiter=",", quotechar='"', quoting=csv.QUOTE_MINIMAL, lineterminator="\n"
                    )
                    writer.writerow(header)
                    entry = files[dep] = (path, fh, writer)
                    counts[dep] = 0
                entry[2].writerow(row)
                counts[dep] += 1
        finally:
            for _, fh, _ in files.values():
                fh.close()

    return {dep: (files[dep][0], counts[dep]) for dep in files}, total


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--year", required=True, type=int)
    ap.add_argument("--deps", default="all", help='"all" ou liste séparée par des virgules, ex. "33,40,75"')
    ap.add_argument("--ingest-id", default=None)
    ap.add_argument("--minio-endpoint", required=True)
    ap.add_argument("--access-key", default=os.environ.get("MINIO_ACCESS_KEY"))
    ap.add_argument("--secret-key", default=os.environ.get("MINIO_SECRET_KEY"))
    ap.add_argument("--bucket", required=True)
    ap.add_argument("--url-template", default=None, help="Override DVF URL template, must include {year}.")
    ap.add_argument("--timeout", type=int, default=90)
    ap.add_argument("--retries", type=int, default=3)
    args = ap.parse_args()
    if not args.access_key or not args.secret_key:
        ap.error("MinIO credentials missing: set MINIO_ACCESS_KEY / MINIO_SECRET_KEY or pass --access-key / --secret-key")

    wanted = None
    if args.deps.strip().lower() != "all":
        wanted = {d.strip() for d in args.deps.split(",") if d.strip()}

    ingest_id = args.ingest_id or datetime.now(timezone.utc).strftime("%Y-%m-%dT%H%M%SZ")
    mc = mk_minio_client(args.minio_endpoint, args.access_key, args.secret_key)

    try:
        if not mc.bucket_exists(args.bucket):
            sys.exit(f"Bucket '{args.bucket}' does not exist. Run: make bucket-init")
    except S3Error as e:
        print(f"MinIO error during bucket check: {e}", file=sys.stderr)
        sys.exit(2)

    year = args.year
    print(f"\n=== INGEST year={year} deps={'all' if wanted is None else sorted(wanted)} ingest_id={ingest_id} ===")
    url = resolve_dvf_url(year, args.url_template, timeout=args.timeout, retries=args.retries)
    print(f"Resolved DVF URL: {url}")

    with tempfile.TemporaryDirectory(prefix="immo-lake-") as td:
        raw_path = os.path.join(td, f"dvf_full_{year}.csv.gz")
        download_with_retries(url, raw_path, timeout=args.timeout, retries=args.retries)
        raw_sha = sha256_file(raw_path)
        raw_size = os.path.getsize(raw_path)
        print(f"Downloaded: size={raw_size} sha256={raw_sha}")

        out_dir = os.path.join(td, "deps")
        os.makedirs(out_dir)
        parts, total = split_by_dep(raw_path, out_dir, year, wanted)
        if not parts:
            sys.exit("No rows kept: no department matched.")
        if wanted:
            missing = sorted(wanted - set(parts))
            if missing:
                print(f"[WARN] No data for departments: {', '.join(missing)}", file=sys.stderr)
        kept_total = sum(n for _, n in parts.values())
        print(f"Split: {len(parts)} departments, kept={kept_total} total_scanned={total}")

        generated = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H%M%SZ")
        try:
            for dep, (path, kept) in sorted(parts.items()):
                key = f"raw/dvf/ingest={ingest_id}/year={year}/dep={dep}/dvf_dep{dep}_{year}.csv.gz"
                manifest_key = f"raw/dvf/ingest={ingest_id}/year={year}/dep={dep}/manifest.txt"
                manifest = (
                    f"url={url}\n"
                    f"year={year}\n"
                    f"dep={dep}\n"
                    f"ingest_id={ingest_id}\n"
                    f"raw_size_bytes={raw_size}\n"
                    f"raw_sha256={raw_sha}\n"
                    f"dep_size_bytes={os.path.getsize(path)}\n"
                    f"dep_sha256={sha256_file(path)}\n"
                    f"total_rows_scanned={total}\n"
                    f"kept_rows={kept}\n"
                    f"generated_utc={generated}\n"
                )
                mc.fput_object(args.bucket, key, path, content_type="application/gzip")
                put_text_object(mc, args.bucket, manifest_key, manifest)
        except S3Error as e:
            print(f"MinIO error during upload: {e}", file=sys.stderr)
            sys.exit(2)

    print(f"Uploaded {len(parts)} departments to s3://{args.bucket}/raw/dvf/ingest={ingest_id}/year={year}/")
    print("\nDONE.")


if __name__ == "__main__":
    main()
