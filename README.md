# DE Mini Project: P&L and Workforce Analysis

## Overview
This project builds a **dimensional data warehouse** on **Microsoft Fabric** for consolidated financial reporting and HR workforce analysis across two companies: **TechNova Industries** and **Nova AI** for fiscal year 2025.

## Architecture — Medallion Pattern

```
CSV Source Files  ──►  Bronze (Raw)  ──►  Silver (Cleaned)  ──►  Gold (Mart)  ──►  Curated (KPIs)
```

| Layer | Purpose | Schema |
|-------|---------|--------|
| **Bronze** | Raw data ingestion as-is | `bronze.*` |
| **Silver** | Cleansed, standardized, deduplicated | `silver.*` |
| **Gold** | Star schema (Facts + Dimensions) | `gold.*` |
| **Curated** | Analytical KPI views | `curated.*` |

## Star Schema Data Model

### Dimension Tables
- `dim_company` — Company details (TechNova Industries, Nova AI)
- `dim_department` — Department info and cost centers
- `dim_account` — Chart of accounts (Revenue, COGS, Expenses)
- `dim_employee` — Employee demographics, positions, salary
- `dim_date` — Calendar dimension (year, month, quarter)

### Fact Tables
- `fact_general_ledger` — GL journal entries (debits/credits)
- `fact_payroll` — Payroll transactions per employee per period

## KPIs (Curated Layer)

| # | KPI | Description |
|---|-----|-------------|
| 1 | Monthly Consolidated Revenue | Total revenue by month with MoM growth % |
| 2 | Cost of Sales by Month | COGS tracked monthly by company |
| 3 | Monthly Gross Profit Margin | (Revenue - COGS) / Revenue × 100 |
| 4 | Operating Expense Breakdown | Overhead costs by category and company |
| 5 | Average Compensation by Position | Mean total compensation by position level |
| 6 | Net Profit by Month | Bottom-line profit after all costs |
| 7 | Overtime & Bonus Analysis | Variable pay by department + OT-to-base ratio |
| 8 | Cost per Department | Total departmental payroll cost |
| 9 | Headcount Distribution by Department | Active employee count by department |
| 10 | Payroll Cost as % of Revenue | Labor efficiency ratio |

## Source Datasets

| File | Records | Description |
|------|---------|-------------|
| `company.csv` | 2 | Company master data |
| `departments.csv` | 20 | Department reference data |
| `accounts.csv` | 157 | Chart of accounts |
| `employee.csv` | 2,000 | Employee master data |
| `payroll.csv` | 8,000 | Payroll transactions |
| `general ledgers.csv` | 20,000 | GL journal entries |

## Project Structure

```
DE - Mini Project/
├── README.md
├── .gitignore
├── Datasets/                        # Source CSV files
│   ├── accounts.csv
│   ├── company.csv
│   ├── departments.csv
│   ├── employee.csv
│   ├── general ledgers.csv
│   └── payroll.csv
├── notebooks/
│   ├── 01_bronze_ingestion.py       # Bronze layer ingestion
│   ├── 02_silver_cleansing.py       # Silver layer cleansing
│   ├── 03_gold_modeling.py          # Gold layer star schema
│   └── 04_curated_kpis.py          # Curated layer KPIs
├── docs/
│   └── technical_documentation.md   # Technical documentation
└── pipeline/
    └── orchestration_guide.md       # Pipeline setup guide
```

## How to Run

1. Create a **Microsoft Fabric Workspace**
2. Create a **Lakehouse** (e.g., `DE_MiniProject_Lakehouse`)
3. Upload all CSV files from `Datasets/` to the Lakehouse `Files/Datasets/` folder
4. Create 4 notebooks in Fabric and paste code from `notebooks/` folder
5. Attach the Lakehouse to each notebook
6. Run notebooks in order: `01` → `02` → `03` → `04`
7. Optionally, create a **Pipeline** to orchestrate all notebooks (see `pipeline/orchestration_guide.md`)

## Tech Stack
- **Microsoft Fabric** — Cloud data platform
- **PySpark** — Data processing and transformation
- **Delta Lake** — Storage format for all layers
- **Fabric Pipelines** — Orchestration

## Author
Mannipudi Prabhu Das
