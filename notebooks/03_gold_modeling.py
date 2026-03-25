# Databricks notebook source / Microsoft Fabric Notebook
# MAGIC %md
# MAGIC # Notebook 03: Gold Layer — Star Schema Dimensional Model
# MAGIC
# MAGIC **Purpose:** Build fact and dimension tables from Silver tables using a star schema design.
# MAGIC
# MAGIC **Input:** Silver Delta tables (`silver.*`)
# MAGIC **Output:** Dimensional model tables (`gold.*`)
# MAGIC
# MAGIC **Schema:**
# MAGIC - Dimensions: dim_company, dim_department, dim_account, dim_employee, dim_date
# MAGIC - Facts: fact_general_ledger, fact_payroll

# CELL 1 — Imports and Setup
# ============================================================
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, lit, monotonically_increasing_id, row_number, concat_ws,
    year, month, dayofmonth, dayofweek, quarter, date_format,
    when, coalesce, current_timestamp, explode, sequence,
    min as spark_min, max as spark_max, to_date
)
from pyspark.sql.window import Window
from pyspark.sql.types import DateType

spark = SparkSession.builder.getOrCreate()

# Create Gold schema
spark.sql("CREATE SCHEMA IF NOT EXISTS gold")

print("✅ Gold schema ready")

# CELL 2 — Dimension: dim_company
# ============================================================

df_company = spark.table("silver.cleaned_company")

df_dim_company = (
    df_company
    .select(
        row_number().over(Window.orderBy("company_id")).alias("company_key"),
        col("company_id"),
        col("company_name"),
        col("industry"),
        col("country"),
        col("established_date"),
        col("is_active")
    )
    .withColumn("_effective_from", current_timestamp())
    .withColumn("_is_current", lit(True))
)

df_dim_company.write.mode("overwrite").format("delta").option("overwriteSchema", "true").saveAsTable("gold.dim_company")
print(f"✅ gold.dim_company — {df_dim_company.count()} rows")
df_dim_company.show(truncate=False)

# CELL 3 — Dimension: dim_department
# ============================================================

df_departments = spark.table("silver.cleaned_departments")

df_dim_department = (
    df_departments
    .select(
        row_number().over(Window.orderBy("department_id")).alias("department_key"),
        col("department_id"),
        col("department_code"),
        col("department_name"),
        col("cost_center")
    )
    .withColumn("_effective_from", current_timestamp())
    .withColumn("_is_current", lit(True))
)

df_dim_department.write.mode("overwrite").format("delta").option("overwriteSchema", "true").saveAsTable("gold.dim_department")
print(f"✅ gold.dim_department — {df_dim_department.count()} rows")
df_dim_department.show(truncate=False)

# CELL 4 — Dimension: dim_account
# ============================================================

df_accounts = spark.table("silver.cleaned_accounts")

df_dim_account = (
    df_accounts
    .select(
        row_number().over(Window.orderBy("account_id")).alias("account_key"),
        col("account_id"),
        col("account_code"),
        col("account_name"),
        col("account_type"),
        col("category"),
        col("is_active")
    )
    # Add account range classification for KPI usage
    .withColumn("account_range",
        when((col("account_id") >= 4000) & (col("account_id") < 5000), "4xxx - Revenue")
        .when((col("account_id") >= 5000) & (col("account_id") < 6000), "5xxx - COGS")
        .when((col("account_id") >= 6000) & (col("account_id") < 7000), "6xxx - Operating Expenses")
        .when((col("account_id") >= 7000) & (col("account_id") < 8000), "7xxx - Other Expenses")
        .when((col("account_id") >= 8000) & (col("account_id") < 9000), "8xxx - Other Income/Expense")
        .otherwise("Other")
    )
    .withColumn("_effective_from", current_timestamp())
    .withColumn("_is_current", lit(True))
)

df_dim_account.write.mode("overwrite").format("delta").option("overwriteSchema", "true").saveAsTable("gold.dim_account")
print(f"✅ gold.dim_account — {df_dim_account.count()} rows")
df_dim_account.show(5, truncate=False)

# CELL 5 — Dimension: dim_employee
# ============================================================

df_employee = spark.table("silver.cleaned_employee")

df_dim_employee = (
    df_employee
    .select(
        row_number().over(Window.orderBy("employee_id")).alias("employee_key"),
        col("employee_id"),
        col("employee_code"),
        col("first_name"),
        col("last_name"),
        col("full_name"),
        col("email"),
        col("department_id"),
        col("company_id"),
        col("position"),
        col("hire_date"),
        col("termination_date"),
        col("base_salary"),
        col("is_active")
    )
    .withColumn("_effective_from", current_timestamp())
    .withColumn("_is_current", lit(True))
)

df_dim_employee.write.mode("overwrite").format("delta").option("overwriteSchema", "true").saveAsTable("gold.dim_employee")
print(f"✅ gold.dim_employee — {df_dim_employee.count()} rows")

# CELL 6 — Dimension: dim_date (Calendar Dimension)
# ============================================================

# Get date range from GL and Payroll data
df_gl = spark.table("silver.cleaned_general_ledger")
df_payroll = spark.table("silver.cleaned_payroll")

# Find min and max dates across both fact sources
gl_dates = df_gl.select(
    spark_min("entry_date").alias("min_date"),
    spark_max("entry_date").alias("max_date")
).collect()[0]

payroll_dates = df_payroll.select(
    spark_min("pay_date").alias("min_date"),
    spark_max("pay_date").alias("max_date")
).collect()[0]

# Use the broadest date range
from datetime import date
all_min_dates = [d for d in [gl_dates["min_date"], payroll_dates["min_date"]] if d is not None]
all_max_dates = [d for d in [gl_dates["max_date"], payroll_dates["max_date"]] if d is not None]

start_date = min(all_min_dates) if all_min_dates else date(2025, 1, 1)
end_date = max(all_max_dates) if all_max_dates else date(2025, 12, 31)

print(f"📅 Date range: {start_date} to {end_date}")

# Generate date dimension
df_dim_date = (
    spark.sql(f"""
        SELECT explode(sequence(
            to_date('{start_date}'), 
            to_date('{end_date}'), 
            interval 1 day
        )) AS full_date
    """)
    .withColumn("date_key", date_format(col("full_date"), "yyyyMMdd").cast("int"))
    .withColumn("year", year(col("full_date")))
    .withColumn("month", month(col("full_date")))
    .withColumn("day", dayofmonth(col("full_date")))
    .withColumn("quarter", quarter(col("full_date")))
    .withColumn("month_name", date_format(col("full_date"), "MMMM"))
    .withColumn("month_short", date_format(col("full_date"), "MMM"))
    .withColumn("day_of_week", dayofweek(col("full_date")))
    .withColumn("day_name", date_format(col("full_date"), "EEEE"))
    .withColumn("year_month", date_format(col("full_date"), "yyyy-MM"))
    .withColumn("is_weekend", 
        when(dayofweek(col("full_date")).isin(1, 7), lit(True)).otherwise(lit(False))
    )
    .select(
        "date_key", "full_date", "year", "month", "day", "quarter",
        "month_name", "month_short", "day_of_week", "day_name",
        "year_month", "is_weekend"
    )
)

df_dim_date.write.mode("overwrite").format("delta").option("overwriteSchema", "true").saveAsTable("gold.dim_date")
print(f"✅ gold.dim_date — {df_dim_date.count()} rows")

# CELL 7 — Fact: fact_general_ledger
# ============================================================

# Load dimension lookup tables
dim_company = spark.table("gold.dim_company").select("company_key", "company_id")
dim_department = spark.table("gold.dim_department").select("department_key", "department_id")
dim_account = spark.table("gold.dim_account").select("account_key", "account_id")
dim_date = spark.table("gold.dim_date").select("date_key", "full_date")

df_gl_silver = spark.table("silver.cleaned_general_ledger")

df_fact_gl = (
    df_gl_silver
    # Join to dim_company
    .join(dim_company, on="company_id", how="left")
    # Join to dim_department
    .join(dim_department, on="department_id", how="left")
    # Join to dim_account
    .join(dim_account, on="account_id", how="left")
    # Join to dim_date (on entry_date)
    .join(
        dim_date.withColumnRenamed("date_key", "entry_date_key"),
        df_gl_silver["entry_date"] == dim_date["full_date"],
        "left"
    )
    .select(
        col("gl_id"),
        col("entry_date_key").alias("date_key"),
        col("company_key"),
        col("account_key"),
        col("department_key"),
        col("entry_date"),
        col("posting_date"),
        col("fiscal_year"),
        col("fiscal_period"),
        col("transaction_type"),
        col("reference_number"),
        col("description"),
        col("debit_amount"),
        col("credit_amount"),
        col("net_amount"),
        col("created_by"),
        col("approved_by"),
        col("status")
    )
    .withColumn("_loaded_at", current_timestamp())
)

df_fact_gl.write.mode("overwrite").format("delta").option("overwriteSchema", "true").saveAsTable("gold.fact_general_ledger")
print(f"✅ gold.fact_general_ledger — {df_fact_gl.count()} rows")

# CELL 8 — Fact: fact_payroll
# ============================================================

dim_employee = spark.table("gold.dim_employee").select("employee_key", "employee_id")

df_payroll_silver = spark.table("silver.cleaned_payroll")

df_fact_payroll = (
    df_payroll_silver
    # Join to dim_employee
    .join(dim_employee, on="employee_id", how="left")
    # Join to dim_company
    .join(dim_company, on="company_id", how="left")
    # Join to dim_department
    .join(dim_department, on="department_id", how="left")
    # Join to dim_date (on pay_date)
    .join(
        dim_date.withColumnRenamed("date_key", "pay_date_key"),
        df_payroll_silver["pay_date"] == dim_date["full_date"],
        "left"
    )
    .select(
        col("payroll_id"),
        col("pay_date_key").alias("date_key"),
        col("employee_key"),
        col("company_key"),
        col("department_key"),
        col("pay_period_start"),
        col("pay_period_end"),
        col("pay_date"),
        col("gross_salary"),
        col("bonus"),
        col("overtime_pay"),
        col("commission"),
        col("allowances"),
        col("total_compensation"),
        col("tax_deduction"),
        col("social_security"),
        col("health_insurance"),
        col("retirement_contribution"),
        col("other_deductions"),
        col("total_deductions"),
        col("net_salary"),
        col("payment_method"),
        col("status")
    )
    .withColumn("_loaded_at", current_timestamp())
)

df_fact_payroll.write.mode("overwrite").format("delta").option("overwriteSchema", "true").saveAsTable("gold.fact_payroll")
print(f"✅ gold.fact_payroll — {df_fact_payroll.count()} rows")

# CELL 9 — Validation: Gold Layer Summary
# ============================================================

print("\n" + "=" * 70)
print("GOLD LAYER — STAR SCHEMA SUMMARY")
print("=" * 70)

print("\n📐 DIMENSION TABLES:")
for dim in ["dim_company", "dim_department", "dim_account", "dim_employee", "dim_date"]:
    count = spark.table(f"gold.{dim}").count()
    print(f"   gold.{dim:<20} — {count:>8,} rows")

print("\n📊 FACT TABLES:")
for fact in ["fact_general_ledger", "fact_payroll"]:
    count = spark.table(f"gold.{fact}").count()
    print(f"   gold.{fact:<20} — {count:>8,} rows")

# Check for orphan records (FK integrity)
print("\n🔗 REFERENTIAL INTEGRITY CHECKS:")

# Check GL -> company
orphan_gl_company = spark.table("gold.fact_general_ledger").filter(col("company_key").isNull()).count()
print(f"   fact_general_ledger → dim_company: {orphan_gl_company} orphan records")

# Check GL -> account
orphan_gl_account = spark.table("gold.fact_general_ledger").filter(col("account_key").isNull()).count()
print(f"   fact_general_ledger → dim_account: {orphan_gl_account} orphan records")

# Check Payroll -> employee
orphan_pay_emp = spark.table("gold.fact_payroll").filter(col("employee_key").isNull()).count()
print(f"   fact_payroll → dim_employee: {orphan_pay_emp} orphan records")

print("\n✅ Gold Layer modeling complete!")
