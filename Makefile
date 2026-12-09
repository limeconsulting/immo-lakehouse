SHELL := /bin/bash

INGEST_ID ?= $(shell date -u +%Y-%m-%dT%H%M%SZ)
DEPARTMENTS ?= 40
YEARS ?= 2021 2022 2023 2024 2025

ifeq ($(DEPARTMENTS),all)
  DEPARTMENTS_RESOLVED := $(shell seq -w 01 95)
else
  DEPARTMENTS_RESOLVED := $(DEPARTMENTS)
endif

ENV ?= .env
include $(ENV)
export

CH_CONTAINER ?= $(shell docker ps -qf name=clickhouse | head -n 1)
SPARK_MASTER_CONTAINER ?= $(shell (docker ps -qf name=spark || true) | head -n 1)

SPARK_PACKAGES ?= org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.5.2,org.apache.hadoop:hadoop-aws:3.3.6

# Examples:
#   make plan
#   make apply
#   make apply DEPARTMENTS=40
#   make apply DEPARTMENTS="33 40 75"
#   make apply DEPARTMENTS=all YEARS="2024 2025"

.PHONY: plan apply check print spark-sync bucket-init \
        ingest ingest-all \
        silver silver-all \
        gold gold-all \
        ch-init ch-load ch-load-all \
        validate \
        clean clean-all clean-minio clean-lh clean-ch

plan: check print
	@echo "PLAN:"
	@echo "  apply -> bucket-init + ingest-all + silver-all + gold-all + ch-init + ch-load-all + validate"
	@echo "  scope: deps=$(DEPARTMENTS_RESOLVED) years=$(YEARS) ingest_id=$(INGEST_ID)"

apply:
	$(MAKE) bucket-init
	$(MAKE) ingest-all DEPARTMENTS="$(DEPARTMENTS)" YEARS="$(YEARS)" INGEST_ID="$(INGEST_ID)"
	$(MAKE) silver-all DEPARTMENTS="$(DEPARTMENTS)" YEARS="$(YEARS)" INGEST_ID="$(INGEST_ID)"
	$(MAKE) gold-all   DEPARTMENTS="$(DEPARTMENTS)" YEARS="$(YEARS)" INGEST_ID="$(INGEST_ID)"
	$(MAKE) ch-init
	$(MAKE) ch-load-all DEPARTMENTS="$(DEPARTMENTS)" YEARS="$(YEARS)" INGEST_ID="$(INGEST_ID)"
	$(MAKE) validate

check:
	@command -v mc >/dev/null || (echo "mc missing — https://min.io/docs/minio/linux/reference/minio-mc.html" && exit 1)
	@command -v docker >/dev/null || (echo "docker missing" && exit 1)
	@docker ps >/dev/null || (echo "docker not running / no permission" && exit 1)
	@command -v parallel >/dev/null || (echo "parallel missing — apt install parallel/yum install parallel/ dnf install parallel" && exit 1)
	@test -f $(ENV) || (echo "Missing $(ENV)" && exit 1)
	@test -n "$(CH_CONTAINER)" || (echo "ClickHouse container not found" && exit 1)
	@test -n "$(SPARK_MASTER_CONTAINER)" || (echo "Spark container not found" && exit 1)
	@echo "OK"

print:
	@echo "ENV=$(ENV)"
	@echo "INGEST_ID=$(INGEST_ID)"
	@echo "DEPARTMENTS=$(DEPARTMENTS)"
	@echo "DEPARTMENTS_RESOLVED=$(DEPARTMENTS_RESOLVED)"
	@echo "YEARS=$(YEARS)"
	@echo "MINIO_ENDPOINT=$(MINIO_ENDPOINT)"
	@echo "MINIO_ENDPOINT_DOCKER=$(MINIO_ENDPOINT_DOCKER)"
	@echo "MINIO_BUCKET=$(MINIO_BUCKET)"
	@echo "NESSIE_ENDPOINT=$(NESSIE_ENDPOINT)"
	@echo "NESSIE_REF=$(NESSIE_REF)"
	@echo "CH_CONTAINER=$(CH_CONTAINER)"
	@echo "SPARK_MASTER_CONTAINER=$(SPARK_MASTER_CONTAINER)"

bucket-init:
	@mc alias set lake "$(MINIO_ENDPOINT)" "$(MINIO_ACCESS_KEY)" "$(MINIO_SECRET_KEY)" >/dev/null
	@mc mb -p "lake/$(MINIO_BUCKET)"
	@for p in raw warehouse gold tmp; do \
	  echo -n | mc pipe "lake/$(MINIO_BUCKET)/$$p/.keep" >/dev/null; \
	done
	@echo "Bucket $(MINIO_BUCKET) ready (raw, warehouse, gold, tmp)."

logs:
	mkdir -p logs

ingest:
	@test -n "$(YEAR)" || (echo "Missing YEAR=YYYY" && exit 1)
	@test -n "$(DEPARTMENT)" || (echo "Missing DEPARTMENT=XX" && exit 1)
	@python3 scripts/ingest_dvf.py \
	  --year "$(YEAR)" \
	  --dep "$(DEPARTMENT)" \
	  --ingest-id "$(INGEST_ID)" \
	  --minio-endpoint "$(MINIO_ENDPOINT)" \
	  --bucket "$(MINIO_BUCKET)"

ingest-all: logs
	parallel \
        --jobs 4 \
        --halt soon,fail=1 \
        --joblog logs/ingest-$(INGEST_ID).log \
        $(MAKE) ingest YEAR={1} DEPARTMENT={2} INGEST_ID="$(INGEST_ID)" \
        ::: $(YEARS) \
        ::: $(DEPARTMENTS_RESOLVED)

silver: spark-sync
	@test -n "$(YEAR)" || (echo "Missing YEAR=YYYY" && exit 1)
	@test -n "$(DEPARTMENT)" || (echo "Missing DEPARTMENT=XX" && exit 1)
	@docker exec -i -e MINIO_ACCESS_KEY -e MINIO_SECRET_KEY $(SPARK_MASTER_CONTAINER) spark-submit \
	  --master spark://spark:7077 \
	  --packages "$(SPARK_PACKAGES)" \
	  /opt/bitnami/spark/work/spark_bronze_to_silver_iceberg.py \
	  --minio-endpoint "$(MINIO_ENDPOINT_DOCKER)" \
	  --bucket "$(MINIO_BUCKET)" \
	  --nessie "$(NESSIE_ENDPOINT)" \
	  --ref "$(NESSIE_REF)" \
	  --year "$(YEAR)" \
	  --dep "$(DEPARTMENT)" \
	  --ingest-id "$(INGEST_ID)" \
	  --mode overwrite_partitions

silver-all:
	@for d in $(DEPARTMENTS_RESOLVED); do \
	  for y in $(YEARS); do \
	    echo "== silver $$y dep=$$d ingest=$(INGEST_ID) =="; \
	    $(MAKE) silver YEAR=$$y DEPARTMENT=$$d INGEST_ID="$(INGEST_ID)" || exit 1; \
	  done; \
	done

gold: spark-sync
	@test -n "$(YEAR)" || (echo "Missing YEAR=YYYY" && exit 1)
	@test -n "$(DEPARTMENT)" || (echo "Missing DEPARTMENT=XX" && exit 1)
	@docker exec -i -e MINIO_ACCESS_KEY -e MINIO_SECRET_KEY $(SPARK_MASTER_CONTAINER) spark-submit \
	  --master spark://spark:7077 \
	  --packages "$(SPARK_PACKAGES)" \
	  /opt/bitnami/spark/work/spark_silver_to_gold_parquet.py \
	  --minio-endpoint "$(MINIO_ENDPOINT_DOCKER)" \
	  --bucket "$(MINIO_BUCKET)" \
	  --nessie "$(NESSIE_ENDPOINT)" \
	  --ref "$(NESSIE_REF)" \
	  --year "$(YEAR)" \
	  --dep "$(DEPARTMENT)" \
	  --ingest-id "$(INGEST_ID)"

gold-all:
	@for d in $(DEPARTMENTS_RESOLVED); do \
	  for y in $(YEARS); do \
	    echo "== gold $$y dep=$$d ingest=$(INGEST_ID) =="; \
	    $(MAKE) gold YEAR=$$y DEPARTMENT=$$d INGEST_ID="$(INGEST_ID)" || exit 1; \
	  done; \
	done

ch-init:
	docker exec -i $(CH_CONTAINER) clickhouse-client < sql/clickhouse_schema.sql

ch-load:
	@test -n "$(YEAR)" || (echo "Missing YEAR=YYYY" && exit 1)
	@test -n "$(DEPARTMENT)" || (echo "Missing DEPARTMENT=XX" && exit 1)
	@test -n "$(INGEST_ID)" || (echo "Missing INGEST_ID=..." && exit 1)
	@echo "CH load dep=$(DEPARTMENT) year=$(YEAR) ingest=$(INGEST_ID)"
	@docker exec -i $(CH_CONTAINER) clickhouse-client --multiquery --query "\
	SET mutations_sync = 1; \
	ALTER TABLE immo.m_price_m2_commune_month DELETE \
	  WHERE annee=toUInt16($(YEAR)) AND dep='$(DEPARTMENT)'; \
	INSERT INTO immo.m_price_m2_commune_month \
	(code_commune, nom_commune, annee, mois, type_local, nb_ventes, prix_m2_median, prix_m2_p25, prix_m2_p75, ingest_id, dep) \
	SELECT code_commune, nom_commune, annee, mois, type_local, nb_ventes, prix_m2_median, prix_m2_p25, prix_m2_p75, \
	       '$(INGEST_ID)' AS ingest_id, '$(DEPARTMENT)' AS dep \
	FROM s3( \
	  '$(MINIO_ENDPOINT_DOCKER)/$(MINIO_BUCKET)/gold/m_price_m2_commune_month/year=$(YEAR)/dep=$(DEPARTMENT)/*.parquet', \
	  '$$MINIO_ACCESS_KEY', '$$MINIO_SECRET_KEY', 'Parquet' \
	);"

ch-load-all:
	@for d in $(DEPARTMENTS_RESOLVED); do \
	  for y in $(YEARS); do \
	    echo "== ch-load $$y dep=$$d ingest=$(INGEST_ID) =="; \
	    $(MAKE) ch-load YEAR=$$y DEPARTMENT=$$d INGEST_ID="$(INGEST_ID)" || exit 1; \
	  done; \
	done

validate:
	docker exec -i $(CH_CONTAINER) clickhouse-client --query \
	"SELECT dep, annee, count() FROM immo.m_price_m2_commune_month GROUP BY dep, annee ORDER BY dep, annee;"

clean:
	$(MAKE) clean-minio
	$(MAKE) clean-lh

clean-all:
	$(MAKE) clean-minio
	$(MAKE) clean-lh
	$(MAKE) clean-ch

clean-minio:
	@echo "Cleaning MinIO prefixes raw/, warehouse/, gold/ in bucket $(MINIO_BUCKET)"
	@mc alias set lake "$(MINIO_ENDPOINT)" "$(MINIO_ACCESS_KEY)" "$(MINIO_SECRET_KEY)" >/dev/null
	@mc rm --recursive --force "lake/$(MINIO_BUCKET)/raw" || true
	@mc rm --recursive --force "lake/$(MINIO_BUCKET)/warehouse" || true
	@mc rm --recursive --force "lake/$(MINIO_BUCKET)/gold" || true
	@mc rm --recursive --force "lake/$(MINIO_BUCKET)/tmp" || true
	@echo "MinIO cleaned."

clean-lh:
	@NESSIE_CONTAINER=$$(docker ps -qf name=nessie | head -n 1); \
	test -n "$$NESSIE_CONTAINER" || (echo "Nessie container not found" && exit 1); \
	echo "Resetting Nessie $$NESSIE_CONTAINER"; \
	docker stop "$$NESSIE_CONTAINER" >/dev/null; \
	docker start "$$NESSIE_CONTAINER" >/dev/null; \
	echo "Lakehouse cleaned."

clean-ch:
	@test -n "$(CH_CONTAINER)" || (echo "ClickHouse container not found" && exit 1)
	@echo "Dropping ClickHouse database: immo"
	@docker exec -i $(CH_CONTAINER) clickhouse-client --multiquery --query "\
		DROP VIEW IF EXISTS immo.v_price_m2_commune_month_bi; \
		DROP VIEW IF EXISTS immo.v_price_m2_commune_year_current; \
		DROP VIEW IF EXISTS immo.v_price_m2_commune_year; \
		DROP VIEW IF EXISTS immo.v_price_m2_commune_month; \
		DROP TABLE IF EXISTS immo.m_price_m2_commune_month; \
		DROP TABLE IF EXISTS immo.ref_commune; \
		DROP DATABASE IF EXISTS immo;"
	@echo "ClickHouse cleaned."

spark-sync:
	@test -n "$(SPARK_MASTER_CONTAINER)" || (echo "Spark container not found" && exit 1)
	docker cp scripts/spark_bronze_to_silver_iceberg.py $(SPARK_MASTER_CONTAINER):/opt/bitnami/spark/work/spark_bronze_to_silver_iceberg.py
	docker cp scripts/spark_silver_to_gold_parquet.py $(SPARK_MASTER_CONTAINER):/opt/bitnami/spark/work/spark_silver_to_gold_parquet.py

# ============================================================================
# Chargement par année : un job par année, tous les départements (cibles *-year)
#   make apply-year DEPARTMENTS=all YEARS="2021 2022 2023 2024 2025"
#   make apply-year DEPARTMENTS="33 40 75" YEARS=2025
#   make silver-year YEAR=2025 INGEST_ID=... SPARK_EXTRA="--executor-memory 2g"
# ============================================================================
comma := ,
empty :=
space := $(empty) $(empty)
QC := ','
DEPS_CSV := $(subst $(space),$(comma),$(strip $(DEPARTMENTS)))
ifeq ($(DEPARTMENTS),all)
  CH_DEP_FILTER := 1
else
  CH_DEP_FILTER := dep IN ('$(subst $(space),$(QC),$(strip $(DEPARTMENTS)))')
endif
SPARK_EXTRA ?=
YEAR_JOBS ?= 2

.PHONY: apply-year ingest-year ingest-year-all spark-sync-year \
	    silver-year silver-year-all gold-year gold-year-all \
	    ch-load-year ch-load-year-all ch-dep-widen validate-year

apply-year:
	$(MAKE) bucket-init
	$(MAKE) ch-init
	$(MAKE) ch-dep-widen
	$(MAKE) ingest-year-all DEPARTMENTS="$(DEPARTMENTS)" YEARS="$(YEARS)" INGEST_ID="$(INGEST_ID)"
	$(MAKE) silver-year-all DEPARTMENTS="$(DEPARTMENTS)" YEARS="$(YEARS)" INGEST_ID="$(INGEST_ID)"
	$(MAKE) gold-year-all DEPARTMENTS="$(DEPARTMENTS)" YEARS="$(YEARS)" INGEST_ID="$(INGEST_ID)"
	$(MAKE) ch-load-year-all DEPARTMENTS="$(DEPARTMENTS)" YEARS="$(YEARS)" INGEST_ID="$(INGEST_ID)"
	$(MAKE) validate-year

ingest-year:
	@test -n "$(YEAR)" || (echo "Missing YEAR=YYYY" && exit 1)
	@python3 scripts/ingest_dvf_year.py \
	  --year "$(YEAR)" \
	  --deps "$(DEPS_CSV)" \
	  --ingest-id "$(INGEST_ID)" \
	  --minio-endpoint "$(MINIO_ENDPOINT)" \
	  --bucket "$(MINIO_BUCKET)"

ingest-year-all: logs
	parallel \
	  --jobs $(YEAR_JOBS) \
	  --halt soon,fail=1 \
	  --joblog logs/ingest-year-$(INGEST_ID).log \
	  $(MAKE) ingest-year YEAR={1} DEPARTMENTS="$(DEPARTMENTS)" INGEST_ID="$(INGEST_ID)" \
	  ::: $(YEARS)

spark-sync-year:
	@test -n "$(SPARK_MASTER_CONTAINER)" || (echo "Spark container not found" && exit 1)
	docker cp scripts/spark_bronze_to_silver_year.py $(SPARK_MASTER_CONTAINER):/opt/bitnami/spark/work/spark_bronze_to_silver_year.py
	docker cp scripts/spark_silver_to_gold_year.py $(SPARK_MASTER_CONTAINER):/opt/bitnami/spark/work/spark_silver_to_gold_year.py

silver-year: spark-sync-year
	@test -n "$(YEAR)" || (echo "Missing YEAR=YYYY" && exit 1)
	@docker exec -i -e MINIO_ACCESS_KEY -e MINIO_SECRET_KEY $(SPARK_MASTER_CONTAINER) spark-submit \
	  --master spark://spark:7077 \
	  --packages "$(SPARK_PACKAGES)" \
	  $(SPARK_EXTRA) \
	  /opt/bitnami/spark/work/spark_bronze_to_silver_year.py \
	  --minio-endpoint "$(MINIO_ENDPOINT_DOCKER)" \
	  --bucket "$(MINIO_BUCKET)" \
	  --nessie "$(NESSIE_ENDPOINT)" \
	  --ref "$(NESSIE_REF)" \
	  --year "$(YEAR)" \
	  --ingest-id "$(INGEST_ID)"

silver-year-all:
	@for y in $(YEARS); do \
	  echo "== silver year=$$y ingest=$(INGEST_ID) =="; \
	  $(MAKE) silver-year YEAR=$$y INGEST_ID="$(INGEST_ID)" || exit 1; \
	done

gold-year: spark-sync-year
	@test -n "$(YEAR)" || (echo "Missing YEAR=YYYY" && exit 1)
	@docker exec -i -e MINIO_ACCESS_KEY -e MINIO_SECRET_KEY $(SPARK_MASTER_CONTAINER) spark-submit \
	  --master spark://spark:7077 \
	  --packages "$(SPARK_PACKAGES)" \
	  $(SPARK_EXTRA) \
	  /opt/bitnami/spark/work/spark_silver_to_gold_year.py \
	  --minio-endpoint "$(MINIO_ENDPOINT_DOCKER)" \
	  --bucket "$(MINIO_BUCKET)" \
	  --nessie "$(NESSIE_ENDPOINT)" \
	  --ref "$(NESSIE_REF)" \
	  --year "$(YEAR)" \
	  --ingest-id "$(INGEST_ID)"

gold-year-all:
	@for y in $(YEARS); do \
	  echo "== gold year=$$y ingest=$(INGEST_ID) =="; \
	  $(MAKE) gold-year YEAR=$$y INGEST_ID="$(INGEST_ID)" || exit 1; \
	done

# dep devient String : les codes DOM (971...) ne tiennent pas dans FixedString(2)
ch-dep-widen:
	@docker exec -i $(CH_CONTAINER) clickhouse-client --mutations_sync=1 --query \
	"ALTER TABLE immo.m_price_m2_commune_month MODIFY COLUMN dep String DEFAULT ''"

ch-load-year:
	@test -n "$(YEAR)" || (echo "Missing YEAR=YYYY" && exit 1)
	@test -n "$(INGEST_ID)" || (echo "Missing INGEST_ID=..." && exit 1)
	@echo "CH load year=$(YEAR) deps=$(DEPARTMENTS) ingest=$(INGEST_ID)"
	@docker exec -i $(CH_CONTAINER) clickhouse-client --multiquery --query "\
	SET mutations_sync = 1; \
	ALTER TABLE immo.m_price_m2_commune_month DELETE \
	  WHERE annee=toUInt16($(YEAR)) AND $(CH_DEP_FILTER); \
	INSERT INTO immo.m_price_m2_commune_month \
	(code_commune, nom_commune, annee, mois, type_local, nb_ventes, prix_m2_median, prix_m2_p25, prix_m2_p75, ingest_id, dep) \
	SELECT code_commune, nom_commune, annee, mois, type_local, nb_ventes, prix_m2_median, prix_m2_p25, prix_m2_p75, \
	       '$(INGEST_ID)' AS ingest_id, extract(_path, 'dep=([^/]+)') AS dep \
	FROM s3( \
	  '$(MINIO_ENDPOINT_DOCKER)/$(MINIO_BUCKET)/gold/m_price_m2_commune_month/year=$(YEAR)/dep=*/*.parquet', \
	  '$$MINIO_ACCESS_KEY', '$$MINIO_SECRET_KEY', 'Parquet' \
	);"

ch-load-year-all:
	@for y in $(YEARS); do \
	  echo "== ch-load year=$$y deps=$(DEPARTMENTS) ingest=$(INGEST_ID) =="; \
	  $(MAKE) ch-load-year YEAR=$$y INGEST_ID="$(INGEST_ID)" || exit 1; \
	done

validate-year:
	docker exec -i $(CH_CONTAINER) clickhouse-client --query \
	"SELECT annee, uniqExact(dep) AS departements, count() AS lignes FROM immo.m_price_m2_commune_month GROUP BY annee ORDER BY annee;"
