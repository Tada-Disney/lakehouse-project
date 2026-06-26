# lakehouse-project

Medallion lakehouse architecture built with PySpark, Delta Lake, and Azure Databricks. Raw e-commerce data flows through Bronze, Silver, and Gold layers stored in Azure Data Lake Storage Gen2.

---

## Stack

| Layer | Technology |
|---|---|
| Processing | Apache Spark 4.0 (PySpark) |
| Storage Format | Delta Lake |
| Cloud Storage | Azure Data Lake Storage Gen2 |
| Compute | Azure Databricks (17.3 LTS runtime) |
| Version Control | Git / GitHub |

---

## Medallion Architecture

Bronze → Silver → Gold

**Bronze** — raw data landed exactly as generated. JSON format. No transformations. Source of truth.

**Silver** — cleaned and validated Delta tables. Type casting, deduplication, standardisation applied. Equivalent to a staging layer.

**Gold** — aggregated business metrics ready for reporting. Three analytical tables built from Silver.

---

## Project Structure

lakehouse_project/
├── notebooks/
│   └── ecommerce_lakehouse.py
├── src/
├── .gitignore
└── README.md

---

## Data

Synthetic e-commerce data generated with Faker (en_GB):

- 200 customers — UK locations, Bronze/Silver/Gold tiers
- 10 products — across 6 categories
- 1,000 orders — random assignments over the past year

---

## Pipeline Overview

### Bronze Layer
Raw data written to Azure Data Lake Storage Gen2 as JSON files. No transformations — exactly as it arrived.

### Silver Layer
Read from Bronze, cleaned with PySpark, written as Delta:
- Emails lowercased and trimmed
- Tiers uppercased and standardised
- Dates cast to date type
- Duplicates removed
- Null records filtered

### Gold Layer
Three aggregated tables written as Delta:
- `revenue_by_category` — total revenue, order count, avg order value per category
- `revenue_by_tier` — same metrics broken down by customer tier
- `monthly_revenue` — revenue trend by month and year

---

## Key Concepts Demonstrated

- Medallion architecture (Bronze/Silver/Gold) for data lake organisation
- Delta Lake for ACID transactions and schema enforcement on raw files
- PySpark DataFrame transformations at scale
- Azure Data Lake Storage Gen2 with hierarchical namespace
- Databricks notebook-based pipeline development

---

## Author

Data & Insights Analyst transitioning into Data Engineering. This project was built as part of a structured DE training programme covering the full modern data stack.