# 🏠 Immo Lakehouse — From Raw Data to Real Estate Insights

![GitHub repo size](https://img.shields.io/github/repo-size/limeconsulting/immo-lakehouse)
![GitHub last commit](https://img.shields.io/github/last-commit/limeconsulting/immo-lakehouse)
![GitHub license](https://img.shields.io/github/license/limeconsulting/immo-lakehouse)
![GitHub stars](https://img.shields.io/github/stars/limeconsulting/immo-lakehouse)

> An open-source data product turning French DVF open data (real estate transactions) into interactive market insights, for all of metropolitan France and the overseas departments.

---

## ⚡ What you get

- 📊 Interactive dashboards (Superset), versioned in the repository
- 📈 Price per m² trends over time, by commune, month and property type
- 🗺️ Analysis across **97 departments** (93 metropolitan, 4 overseas), 2021–2025
- 🔎 Filtering by department, commune, property type and year

---

## 📸 Dashboard preview

Example dashboards built on DVF data

![Price evolution](docs/images/price_evolution.jpg)
![Top price](docs/images/top_price.jpg)
![Sales volume](docs/images/sales_volume.jpg)

---

## 🧱 End-to-end architecture

```mermaid
flowchart LR
    A[Public DVF Data] --> B[Ingestion<br/>one file per year, split by department]
    B --> C[MinIO<br/>raw CSV.gz]
    C --> D[Spark<br/>one job per year]
    D --> E[Iceberg Silver<br/>partitioned by dep, year, ingest]
    E --> F[Gold Parquet<br/>price per m² by commune and month]
    F --> G[ClickHouse]
    G --> H[Superset]

    I[Nessie] -. Catalog .-> E
```

| Layer | Technology | Content |
|---|---|---|
| Raw | MinIO | DVF files as downloaded, split by department |
| Silver | Iceberg (Nessie catalog) on MinIO | Cleaned transactions |
| Gold | Parquet on MinIO | Price per m² aggregated by commune, month and property type |
| Serving | ClickHouse | `immo.m_price_m2_commune_month` and views for Superset |
| BI | Superset | Dashboards and filters |

---

## 🚀 Key capabilities

### Whole-France ingestion, one year at a time

The pipeline works per year: one download, one Spark job for Silver, one for Gold and one load into ClickHouse, whatever the number of departments.

```bash
make apply-year DEPARTMENTS=all YEARS="2021 2022 2023 2024 2025"
```

Reference run: 5 years, 97 departments, about 1.3 million aggregated rows in roughly 9 minutes on 8 cores and 10 GB of RAM.

### Subset runs

```bash
make apply-year DEPARTMENTS="33 40 75" YEARS=2025
```

→ compare a few regions quickly, or test the pipeline on a single department before a full run

### Idempotent reloads

Each run is tied to an ingest id. Reloading a year replaces that year's data in ClickHouse, so a run can be repeated safely.

### 📊 Example use cases

#### 🏡 Investment analysis
- Identify high-growth communes
- Compare price per m² across regions

#### 🏗️ Market monitoring
- Track monthly trends
- Detect slowdowns or spikes

#### 🧭 Territorial comparison
- Compare departments (urban vs coastal vs rural)
- Analyze transaction volumes

---

## ⚙️ Quickstart

```bash
cp .env.example .env        # fill in the secrets
docker compose up -d
make apply-year DEPARTMENTS=40 YEARS=2025    # small first run
```

Then extend to the whole dataset:

```bash
make apply-year DEPARTMENTS=all YEARS="2021 2022 2023 2024 2025"
```

Access:

```
Superset   → http://localhost:8088
ClickHouse → http://localhost:8124 (HTTP interface)
```

The Superset dashboard definition lives in `superset/export/`. It can be imported on a fresh instance (create the ClickHouse tables first, then import, then re-enter the connection password).

---

## 🔐 Security

What is in place:

- Superset is bound to `127.0.0.1` and published through a reverse proxy (nginx) with HTTPS (Let's Encrypt); proxy headers and secure session cookies are enabled
- Superset reads ClickHouse through a **read-only** user (`SELECT` on the `immo` database only)
- Secrets come from the environment (`.env`), not from the repository
- Published ClickHouse and MinIO ports should be filtered at the firewall to trusted addresses

Possible extensions: SSO (OAuth / LDAP / SAML) and row-level access control, both supported by Superset.

---

## 💡 Positioning

This is not just a data pipeline. It is a data product:

```
Data → Processing → Insight → Decision
```

---

## 🧭 Roadmap

- Persistent Nessie catalog (it currently runs in memory; Gold data and ClickHouse are not affected)
- Declarative setup of the read-only ClickHouse user
- Dashboard UX improvements
- Row-level security
- Additional datasets
- Deployment templates (cloud / on-prem)

---

## 📬 Contact

Lime Consulting — https://www.lime-consulting.com
