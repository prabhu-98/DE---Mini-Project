# Technical Documentation: P&L and Workforce Analysis

## 1. Project Overview

This project implements a data warehouse on **Microsoft Fabric** for consolidated financial reporting across **TechNova Industries** and **Nova AI** for fiscal year 2025. It uses the **Medallion Architecture** (Bronze → Silver → Gold → Curated) to transform raw CSV data into analytical KPI views.

## 2. Architecture

### Data Flow
```
Source CSVs → Lakehouse Files → [Bronze] → [Silver] → [Gold] → [Curated KPIs]
```

### Layer Descriptions

| Layer | Schema | Purpose | Tables |
|-------|--------|---------|--------|
| **Bronze** | `bronze.*` | Raw ingestion — data stored as-is from CSVs with ingestion metadata | 6 tables |
| **Silver** | `silver.*` | Cleansed — standardized types, parsed dates, handled nulls, removed duplicates | 6 tables |
| **Gold** | `gold.*` | Mart — star schema with surrogate keys, fact-dimension relationships | 7 tables |
| **Curated** | `curated.*` | Analytics — pre-computed KPI tables for business consumption | 10 tables |

## 3. Data Model (Gold Layer)

### Star Schema

**Dimension Tables:**
- `dim_company` — Company master (company_key, company_id, company_name, industry, country)
- `dim_department` — Department reference (department_key, department_id, department_name, cost_center)
- `dim_account` — Chart of accounts (account_key, account_id, account_name, account_type, category, account_range)
- `dim_employee` — Employee demographics (employee_key, employee_id, full_name, position, hire_date, base_salary, is_active)
- `dim_date` — Calendar dimension (date_key, full_date, year, month, quarter, month_name, day_name, is_weekend)

**Fact Tables:**
- `fact_general_ledger` — GL journal entries linked to dim_company, dim_account, dim_department, dim_date
- `fact_payroll` — Payroll transactions linked to dim_employee, dim_company, dim_department, dim_date

### Surrogate Keys
All dimension tables use auto-generated integer surrogate keys (`*_key`) as primary keys, with natural keys (`*_id`) preserved for reference.

## 4. Transformations Applied

### Bronze → Silver (Cleansing)
| Transformation | Details |
|---------------|---------|
| **Date Parsing** | Converted `DD-MM-YYYY HH:mm` strings to `DateType` |
| **Type Casting** | IDs → `IntegerType`, Amounts → `DoubleType`, Flags → `BooleanType` |
| **Null Handling** | Monetary columns: NULL → 0.0; String columns: trimmed whitespace |
| **Deduplication** | Removed duplicate records by primary key (gl_id, payroll_id, etc.) |
| **Derived Columns** | `full_name`, `total_compensation`, `total_deductions`, `net_amount` |
| **Data Validation** | Filtered out records with negative salaries or null primary keys |

### Silver → Gold (Modeling)
| Transformation | Details |
|---------------|---------|
| **Surrogate Keys** | Generated integer keys using `row_number()` window function |
| **Calendar Dim** | Auto-generated from min/max dates across GL and Payroll data |
| **FK Lookups** | Joined fact tables to dimensions via natural keys to populate surrogate keys |
| **Account Classification** | Added `account_range` column for grouping accounts by P&L category |

## 5. KPI Definitions

### KPI 1: Monthly Consolidated Revenue
- **Source:** `fact_general_ledger` + `dim_account` (account_type = 'Revenue')
- **Formula:** SUM(credit_amount - debit_amount) by fiscal_year, fiscal_month
- **Extras:** MoM growth % using LAG() window function
- **Output:** Company-level + Consolidated view

### KPI 2: Cost of Sales by Month
- **Source:** `fact_general_ledger` + `dim_account` (COGS category)
- **Formula:** SUM(debit_amount - credit_amount) by month, company

### KPI 3: Monthly Gross Profit Margin
- **Source:** KPI 1 + KPI 2
- **Formula:** (Revenue - COGS) / Revenue × 100

### KPI 4: Operating Expense Breakdown
- **Source:** `fact_general_ledger` + `dim_account` (account_type = 'Expense')
- **Formula:** SUM by category, company, month

### KPI 5: Average Compensation by Position
- **Source:** `fact_payroll` + `dim_employee`
- **Formula:** AVG(total_compensation) by position, company

### KPI 6: Net Profit by Month
- **Source:** `fact_general_ledger` (all account types)
- **Formula:** Revenue - All Costs (COGS + OpEx + Other)

### KPI 7: Overtime & Bonus Analysis
- **Source:** `fact_payroll` + `dim_department`
- **Formula:** SUM(overtime, bonus) by department + overtime_to_base_ratio

### KPI 8: Cost per Department
- **Source:** `fact_payroll` + `dim_department`
- **Formula:** SUM(all payroll components) by department

### KPI 9: Headcount Distribution by Department
- **Source:** `dim_employee` (is_active = TRUE) + `dim_department`
- **Formula:** COUNT(employee_id) + percentage of total

### KPI 10: Payroll Cost as % of Company Revenue
- **Source:** `fact_payroll` + `fact_general_ledger`
- **Formula:** Total Payroll / Total Revenue × 100

## 6. Optimization Techniques

1. **Delta Format** — All tables stored as Delta for ACID transactions, time travel, and schema evolution
2. **Overwrite Mode** — Full refresh pattern for idempotent reruns
3. **Column Pruning** — Only selecting needed columns in joins
4. **Null Coalescing** — Replacing nulls early to avoid downstream computation issues
5. **Schema Enforcement** — `overwriteSchema=true` for safe schema evolution

## 7. How to Run

### Prerequisites
1. Microsoft Fabric workspace with a Lakehouse
2. CSV files uploaded to `Files/Datasets/` in the Lakehouse

### Execution Order
```
1. 01_bronze_ingestion.py    → Creates bronze.* tables
2. 02_silver_cleansing.py    → Creates silver.* tables
3. 03_gold_modeling.py       → Creates gold.* tables
4. 04_curated_kpis.py        → Creates curated.* tables
```

### Verification
Each notebook includes validation cells at the end that print:
- Table row counts
- Schema information
- Data quality reports
- Sample data
