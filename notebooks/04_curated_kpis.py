# Databricks notebook source / Microsoft Fabric Notebook
# MAGIC %md
# MAGIC # Notebook 04: Curated Layer — KPI Analytical Views
# MAGIC
# MAGIC **Purpose:** Create 9 key P&L and HR KPI tables from Gold dimensions and facts.
# MAGIC
# MAGIC **Input:** Gold Delta tables (`gold.*`)
# MAGIC **Output:** KPI Delta tables (`curated.*`)
# MAGIC
# MAGIC **KPIs:**
# MAGIC 1. Monthly Consolidated Revenue (MoM growth %)
# MAGIC 2. Cost of Sales by Month
# MAGIC 3. Monthly Gross Profit Margin
# MAGIC 4. Operating Expense Breakdown
# MAGIC 5. Average Compensation by Position
# MAGIC 6. Net Profit by Month
# MAGIC 7. Overtime & Bonus Analysis
# MAGIC 8. Cost per Department
# MAGIC 9. Headcount Distribution by Department
# MAGIC 10. Payroll Cost as % of Company Revenue

# CELL 1 — Imports and Setup
# ============================================================
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, sum as spark_sum, avg, count, round as spark_round,
    when, lit, lag, coalesce, concat, format_number,
    year, month, date_format, current_timestamp
)
from pyspark.sql.window import Window

spark = SparkSession.builder.getOrCreate()

# Create Curated schema
spark.sql("CREATE SCHEMA IF NOT EXISTS curated")

# Load Gold tables
fact_gl = spark.table("gold.fact_general_ledger")
fact_payroll = spark.table("gold.fact_payroll")
dim_company = spark.table("gold.dim_company")
dim_department = spark.table("gold.dim_department")
dim_account = spark.table("gold.dim_account")
dim_employee = spark.table("gold.dim_employee")
dim_date = spark.table("gold.dim_date")

print("✅ Curated schema ready, Gold tables loaded")

# CELL 2 — KPI 1: Monthly Consolidated Revenue
# ============================================================
# Total revenue across both companies by month with MoM growth %
# Revenue accounts: account_type = 'Revenue'
# For revenue accounts, credit_amount represents revenue earned

kpi1_base = (
    fact_gl
    .join(dim_account, on="account_key", how="inner")
    .join(dim_company, on="company_key", how="inner")
    .filter(col("account_type") == "Revenue")
    .withColumn("revenue_amount", col("credit_amount") - col("debit_amount"))
    .groupBy(
        col("fiscal_year"),
        col("fiscal_period").alias("fiscal_month"),
        col("company_name")
    )
    .agg(
        spark_round(spark_sum("revenue_amount"), 2).alias("monthly_revenue")
    )
)

# Add consolidated total
kpi1_consolidated = (
    fact_gl
    .join(dim_account, on="account_key", how="inner")
    .filter(col("account_type") == "Revenue")
    .withColumn("revenue_amount", col("credit_amount") - col("debit_amount"))
    .groupBy("fiscal_year", col("fiscal_period").alias("fiscal_month"))
    .agg(
        spark_round(spark_sum("revenue_amount"), 2).alias("monthly_revenue")
    )
    .withColumn("company_name", lit("Consolidated"))
)

# Union company-level and consolidated
kpi1_combined = kpi1_base.unionByName(kpi1_consolidated)

# Add MoM growth percentage
window_mom = Window.partitionBy("company_name").orderBy("fiscal_year", "fiscal_month")

kpi1_revenue = (
    kpi1_combined
    .withColumn("prev_month_revenue", lag("monthly_revenue").over(window_mom))
    .withColumn("mom_growth_pct",
        spark_round(
            when(col("prev_month_revenue") != 0,
                ((col("monthly_revenue") - col("prev_month_revenue")) / col("prev_month_revenue")) * 100
            ).otherwise(lit(None)),
            2
        )
    )
    .orderBy("company_name", "fiscal_year", "fiscal_month")
    .withColumn("_created_at", current_timestamp())
)

kpi1_revenue.write.mode("overwrite").format("delta").option("overwriteSchema", "true").saveAsTable("curated.kpi_monthly_consolidated_revenue")
print(f"✅ KPI 1: Monthly Consolidated Revenue — {kpi1_revenue.count()} rows")
kpi1_revenue.show(20, truncate=False)

# CELL 3 — KPI 2: Cost of Sales by Month
# ============================================================
# COGS accounts: category like 'Cost of Goods Sold' or account_type related to COGS
# Usually accounts in 5xxx range

kpi2_cogs = (
    fact_gl
    .join(dim_account, on="account_key", how="inner")
    .join(dim_company, on="company_key", how="inner")
    .filter(
        (col("account_type") == "Cost of Goods Sold") | 
        (col("category") == "Cost of Goods Sold") |
        (col("category").like("%Cost of Goods%")) |
        (col("category").like("%COGS%"))
    )
    .withColumn("cogs_amount", col("debit_amount") - col("credit_amount"))
    .groupBy("fiscal_year", col("fiscal_period").alias("fiscal_month"), "company_name")
    .agg(
        spark_round(spark_sum("cogs_amount"), 2).alias("monthly_cogs")
    )
    .orderBy("company_name", "fiscal_year", "fiscal_month")
    .withColumn("_created_at", current_timestamp())
)

kpi2_cogs.write.mode("overwrite").format("delta").option("overwriteSchema", "true").saveAsTable("curated.kpi_cost_of_sales_by_month")
print(f"✅ KPI 2: Cost of Sales by Month — {kpi2_cogs.count()} rows")
kpi2_cogs.show(20, truncate=False)

# CELL 4 — KPI 3: Monthly Gross Profit Margin
# ============================================================
# Gross Profit Margin = (Revenue - COGS) / Revenue * 100

# Get revenue by month (consolidated)
revenue_by_month = (
    fact_gl
    .join(dim_account, on="account_key", how="inner")
    .join(dim_company, on="company_key", how="inner")
    .filter(col("account_type") == "Revenue")
    .withColumn("amount", col("credit_amount") - col("debit_amount"))
    .groupBy("fiscal_year", col("fiscal_period").alias("fiscal_month"), "company_name")
    .agg(spark_round(spark_sum("amount"), 2).alias("revenue"))
)

# Get COGS by month
cogs_by_month = (
    fact_gl
    .join(dim_account, on="account_key", how="inner")
    .join(dim_company, on="company_key", how="inner")
    .filter(
        (col("account_type") == "Cost of Goods Sold") | 
        (col("category") == "Cost of Goods Sold") |
        (col("category").like("%Cost of Goods%")) |
        (col("category").like("%COGS%"))
    )
    .withColumn("amount", col("debit_amount") - col("credit_amount"))
    .groupBy("fiscal_year", col("fiscal_period").alias("fiscal_month"), "company_name")
    .agg(spark_round(spark_sum("amount"), 2).alias("cogs"))
)

kpi3_margin = (
    revenue_by_month
    .join(cogs_by_month, on=["fiscal_year", "fiscal_month", "company_name"], how="left")
    .withColumn("cogs", coalesce(col("cogs"), lit(0)))
    .withColumn("gross_profit", spark_round(col("revenue") - col("cogs"), 2))
    .withColumn("gross_profit_margin_pct",
        spark_round(
            when(col("revenue") != 0,
                ((col("revenue") - col("cogs")) / col("revenue")) * 100
            ).otherwise(lit(0)),
            2
        )
    )
    .orderBy("company_name", "fiscal_year", "fiscal_month")
    .withColumn("_created_at", current_timestamp())
)

kpi3_margin.write.mode("overwrite").format("delta").option("overwriteSchema", "true").saveAsTable("curated.kpi_monthly_gross_profit_margin")
print(f"✅ KPI 3: Monthly Gross Profit Margin — {kpi3_margin.count()} rows")
kpi3_margin.show(20, truncate=False)

# CELL 5 — KPI 4: Operating Expense Breakdown
# ============================================================
# Categorization of overhead costs by account category/range and company
# Expense accounts: account_type = 'Expense'

kpi4_opex = (
    fact_gl
    .join(dim_account, on="account_key", how="inner")
    .join(dim_company, on="company_key", how="inner")
    .filter(col("account_type") == "Expense")
    .withColumn("expense_amount", col("debit_amount") - col("credit_amount"))
    .groupBy(
        "fiscal_year",
        col("fiscal_period").alias("fiscal_month"),
        "company_name",
        "category",
        "account_range"
    )
    .agg(
        spark_round(spark_sum("expense_amount"), 2).alias("total_expense"),
        count("gl_id").alias("transaction_count")
    )
    .orderBy("company_name", "fiscal_year", "fiscal_month", "category")
    .withColumn("_created_at", current_timestamp())
)

kpi4_opex.write.mode("overwrite").format("delta").option("overwriteSchema", "true").saveAsTable("curated.kpi_operating_expense_breakdown")
print(f"✅ KPI 4: Operating Expense Breakdown — {kpi4_opex.count()} rows")
kpi4_opex.show(20, truncate=False)

# CELL 6 — KPI 5: Average Compensation by Position
# ============================================================
# Mean total compensation (salary, bonus, overtime, commission)
# grouped by position level and company

kpi5_comp = (
    fact_payroll
    .join(dim_employee, on="employee_key", how="inner")
    .join(dim_company, on="company_key", how="inner")
    .groupBy("company_name", "position")
    .agg(
        spark_round(avg("gross_salary"), 2).alias("avg_gross_salary"),
        spark_round(avg("bonus"), 2).alias("avg_bonus"),
        spark_round(avg("overtime_pay"), 2).alias("avg_overtime"),
        spark_round(avg("commission"), 2).alias("avg_commission"),
        spark_round(avg("total_compensation"), 2).alias("avg_total_compensation"),
        spark_round(avg("net_salary"), 2).alias("avg_net_salary"),
        count("payroll_id").alias("payroll_records")
    )
    .orderBy("company_name", "position")
    .withColumn("_created_at", current_timestamp())
)

kpi5_comp.write.mode("overwrite").format("delta").option("overwriteSchema", "true").saveAsTable("curated.kpi_avg_compensation_by_position")
print(f"✅ KPI 5: Average Compensation by Position — {kpi5_comp.count()} rows")
kpi5_comp.show(20, truncate=False)

# CELL 7 — KPI 6: Net Profit by Month
# ============================================================
# Net Profit = Revenue - COGS - Operating Expenses - Other Expenses

# Revenue
revenue_monthly = (
    fact_gl.join(dim_account, on="account_key", how="inner")
    .join(dim_company, on="company_key", how="inner")
    .filter(col("account_type") == "Revenue")
    .withColumn("amount", col("credit_amount") - col("debit_amount"))
    .groupBy("fiscal_year", col("fiscal_period").alias("fiscal_month"), "company_name")
    .agg(spark_round(spark_sum("amount"), 2).alias("revenue"))
)

# All costs (COGS + Operating Expenses + Other)
costs_monthly = (
    fact_gl.join(dim_account, on="account_key", how="inner")
    .join(dim_company, on="company_key", how="inner")
    .filter(col("account_type") != "Revenue")
    .withColumn("amount", col("debit_amount") - col("credit_amount"))
    .groupBy("fiscal_year", col("fiscal_period").alias("fiscal_month"), "company_name")
    .agg(spark_round(spark_sum("amount"), 2).alias("total_costs"))
)

kpi6_net_profit = (
    revenue_monthly
    .join(costs_monthly, on=["fiscal_year", "fiscal_month", "company_name"], how="left")
    .withColumn("total_costs", coalesce(col("total_costs"), lit(0)))
    .withColumn("net_profit", spark_round(col("revenue") - col("total_costs"), 2))
    .withColumn("net_profit_margin_pct",
        spark_round(
            when(col("revenue") != 0,
                (col("net_profit") / col("revenue")) * 100
            ).otherwise(lit(0)),
            2
        )
    )
    .orderBy("company_name", "fiscal_year", "fiscal_month")
    .withColumn("_created_at", current_timestamp())
)

kpi6_net_profit.write.mode("overwrite").format("delta").option("overwriteSchema", "true").saveAsTable("curated.kpi_net_profit_by_month")
print(f"✅ KPI 6: Net Profit by Month — {kpi6_net_profit.count()} rows")
kpi6_net_profit.show(20, truncate=False)

# CELL 8 — KPI 7: Overtime & Bonus Analysis
# ============================================================
# Variable compensation spending by department with overtime-to-base salary ratio

kpi7_ot_bonus = (
    fact_payroll
    .join(dim_department, on="department_key", how="inner")
    .join(dim_employee, on="employee_key", how="inner")
    .groupBy("department_name")
    .agg(
        spark_round(spark_sum("overtime_pay"), 2).alias("total_overtime"),
        spark_round(spark_sum("bonus"), 2).alias("total_bonus"),
        spark_round(spark_sum("commission"), 2).alias("total_commission"),
        spark_round(spark_sum("gross_salary"), 2).alias("total_base_salary"),
        spark_round(avg("overtime_pay"), 2).alias("avg_overtime_per_record"),
        spark_round(avg("bonus"), 2).alias("avg_bonus_per_record"),
        count("payroll_id").alias("payroll_records")
    )
    .withColumn("overtime_to_base_ratio",
        spark_round(
            when(col("total_base_salary") != 0,
                col("total_overtime") / col("total_base_salary")
            ).otherwise(lit(0)),
            4
        )
    )
    .withColumn("bonus_to_base_ratio",
        spark_round(
            when(col("total_base_salary") != 0,
                col("total_bonus") / col("total_base_salary")
            ).otherwise(lit(0)),
            4
        )
    )
    .withColumn("total_variable_pay",
        spark_round(col("total_overtime") + col("total_bonus") + col("total_commission"), 2)
    )
    .orderBy("department_name")
    .withColumn("_created_at", current_timestamp())
)

kpi7_ot_bonus.write.mode("overwrite").format("delta").option("overwriteSchema", "true").saveAsTable("curated.kpi_overtime_bonus_analysis")
print(f"✅ KPI 7: Overtime & Bonus Analysis — {kpi7_ot_bonus.count()} rows")
kpi7_ot_bonus.show(20, truncate=False)

# CELL 9 — KPI 8: Cost per Department
# ============================================================
# Total departmental cost combining payroll expenses

kpi8_dept_cost = (
    fact_payroll
    .join(dim_department, on="department_key", how="inner")
    .join(dim_company, on="company_key", how="inner")
    .groupBy("department_name", "company_name")
    .agg(
        spark_round(spark_sum("gross_salary"), 2).alias("total_gross_salary"),
        spark_round(spark_sum("bonus"), 2).alias("total_bonus"),
        spark_round(spark_sum("overtime_pay"), 2).alias("total_overtime"),
        spark_round(spark_sum("commission"), 2).alias("total_commission"),
        spark_round(spark_sum("allowances"), 2).alias("total_allowances"),
        spark_round(spark_sum("total_compensation"), 2).alias("total_compensation_cost"),
        spark_round(spark_sum("total_deductions"), 2).alias("total_deductions"),
        spark_round(spark_sum("net_salary"), 2).alias("total_net_salary"),
        count("payroll_id").alias("payroll_records")
    )
    .orderBy("company_name", "department_name")
    .withColumn("_created_at", current_timestamp())
)

kpi8_dept_cost.write.mode("overwrite").format("delta").option("overwriteSchema", "true").saveAsTable("curated.kpi_cost_per_department")
print(f"✅ KPI 8: Cost per Department — {kpi8_dept_cost.count()} rows")
kpi8_dept_cost.show(20, truncate=False)

# CELL 10 — KPI 9: Headcount Distribution by Department
# ============================================================
# Active employee count by department

kpi9_headcount = (
    dim_employee
    .filter(col("is_active") == True)
    .join(dim_department, dim_employee["department_id"] == dim_department["department_id"], how="inner")
    .join(dim_company, dim_employee["company_id"] == dim_company["company_id"], how="inner")
    .groupBy("department_name", "company_name")
    .agg(
        count("employee_id").alias("active_headcount")
    )
    .orderBy("company_name", "department_name")
    .withColumn("_created_at", current_timestamp())
)

# Calculate percentage of total
from pyspark.sql.functions import sum as spark_sum_func
total_headcount = kpi9_headcount.agg(spark_sum_func("active_headcount")).collect()[0][0]

kpi9_headcount = (
    kpi9_headcount
    .withColumn("pct_of_total",
        spark_round((col("active_headcount") / lit(total_headcount)) * 100, 2)
    )
)

kpi9_headcount.write.mode("overwrite").format("delta").option("overwriteSchema", "true").saveAsTable("curated.kpi_headcount_by_department")
print(f"✅ KPI 9: Headcount Distribution — {kpi9_headcount.count()} rows")
kpi9_headcount.show(30, truncate=False)

# CELL 11 — KPI 10: Payroll Cost as % of Company Revenue
# ============================================================
# Labor efficiency ratio = Total Payroll / Total Revenue * 100

# Total payroll by company
payroll_by_company = (
    fact_payroll
    .join(dim_company, on="company_key", how="inner")
    .groupBy("company_name")
    .agg(
        spark_round(spark_sum("total_compensation"), 2).alias("total_payroll_cost"),
        spark_round(spark_sum("net_salary"), 2).alias("total_net_payroll")
    )
)

# Total revenue by company
revenue_by_company = (
    fact_gl
    .join(dim_account, on="account_key", how="inner")
    .join(dim_company, on="company_key", how="inner")
    .filter(col("account_type") == "Revenue")
    .withColumn("revenue_amount", col("credit_amount") - col("debit_amount"))
    .groupBy("company_name")
    .agg(
        spark_round(spark_sum("revenue_amount"), 2).alias("total_revenue")
    )
)

kpi10_labor_efficiency = (
    payroll_by_company
    .join(revenue_by_company, on="company_name", how="left")
    .withColumn("payroll_pct_of_revenue",
        spark_round(
            when(col("total_revenue") != 0,
                (col("total_payroll_cost") / col("total_revenue")) * 100
            ).otherwise(lit(0)),
            2
        )
    )
    .orderBy("company_name")
    .withColumn("_created_at", current_timestamp())
)

kpi10_labor_efficiency.write.mode("overwrite").format("delta").option("overwriteSchema", "true").saveAsTable("curated.kpi_payroll_pct_of_revenue")
print(f"✅ KPI 10: Payroll Cost as % of Revenue — {kpi10_labor_efficiency.count()} rows")
kpi10_labor_efficiency.show(truncate=False)

# CELL 12 — Final Summary: All KPIs
# ============================================================

print("\n" + "=" * 70)
print("CURATED LAYER — KPI SUMMARY")
print("=" * 70)

kpi_tables = [
    ("kpi_monthly_consolidated_revenue",  "KPI 1: Monthly Consolidated Revenue"),
    ("kpi_cost_of_sales_by_month",        "KPI 2: Cost of Sales by Month"),
    ("kpi_monthly_gross_profit_margin",   "KPI 3: Monthly Gross Profit Margin"),
    ("kpi_operating_expense_breakdown",   "KPI 4: Operating Expense Breakdown"),
    ("kpi_avg_compensation_by_position",  "KPI 5: Avg Compensation by Position"),
    ("kpi_net_profit_by_month",           "KPI 6: Net Profit by Month"),
    ("kpi_overtime_bonus_analysis",       "KPI 7: Overtime & Bonus Analysis"),
    ("kpi_cost_per_department",           "KPI 8: Cost per Department"),
    ("kpi_headcount_by_department",       "KPI 9: Headcount by Department"),
    ("kpi_payroll_pct_of_revenue",        "KPI 10: Payroll Cost % of Revenue"),
]

print(f"{'#':<5} {'KPI Name':<45} {'Table':<45} {'Rows':>6}")
print("-" * 105)

for table_name, kpi_name in kpi_tables:
    row_count = spark.table(f"curated.{table_name}").count()
    print(f"  {kpi_name:<45} curated.{table_name:<38} {row_count:>6}")

print("-" * 105)
print("\n✅ ALL KPIs CREATED SUCCESSFULLY!")
print("✅ Curated Layer complete — Data warehouse ready for analysis!")
