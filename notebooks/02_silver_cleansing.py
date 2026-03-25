# Databricks notebook source / Microsoft Fabric Notebook
# MAGIC %md
# MAGIC # Notebook 02: Silver Layer — Data Cleansing & Standardization
# MAGIC
# MAGIC **Purpose:** Read from Bronze tables, clean, standardize data types, handle nulls/duplicates, and write to Silver schema.
# MAGIC
# MAGIC **Input:** Bronze Delta tables (`bronze.*`)
# MAGIC **Output:** Cleaned Delta tables (`silver.*`)

# CELL 1 — Imports and Setup
# ============================================================
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, trim, upper, lower, when, lit, current_timestamp,
    to_date, to_timestamp, regexp_replace, coalesce, concat_ws
)
from pyspark.sql.types import (
    IntegerType, DoubleType, BooleanType, DateType, StringType
)

spark = SparkSession.builder.getOrCreate()

# Create Silver schema
spark.sql("CREATE SCHEMA IF NOT EXISTS silver")

print("✅ Silver schema ready")

# CELL 2 — Helper Function: Clean String Columns
# ============================================================

def trim_string_columns(df):
    """Trim whitespace from all string columns."""
    for field in df.schema.fields:
        if isinstance(field.dataType, StringType):
            df = df.withColumn(field.name, trim(col(field.name)))
    return df


def parse_date_column(df, col_name, formats=None):
    """
    Try parsing a date column with multiple formats.
    Handles: DD-MM-YYYY HH:mm, DD-MM-YYYY, DD/MM/YYYY
    """
    if formats is None:
        formats = ["dd-MM-yyyy HH:mm", "dd-MM-yyyy", "dd/MM/yyyy", "yyyy-MM-dd"]
    
    parsed = None
    for fmt in formats:
        attempt = to_date(col(col_name), fmt)
        if parsed is None:
            parsed = attempt
        else:
            parsed = coalesce(parsed, attempt)
    
    return df.withColumn(col_name, parsed)


print("✅ Helper functions defined")

# CELL 3 — Clean: Company Table
# ============================================================

df_company = spark.table("bronze.raw_company")

df_company_clean = (
    df_company
    .transform(trim_string_columns)
    # Cast types
    .withColumn("company_id", col("company_id").cast(IntegerType()))
    .withColumn("is_active", 
        when(upper(col("is_active")) == "TRUE", lit(True))
        .when(upper(col("is_active")) == "FALSE", lit(False))
        .otherwise(lit(None).cast(BooleanType()))
    )
    # Parse established_date
    .transform(lambda df: parse_date_column(df, "established_date"))
    # Drop ingestion metadata (will re-add)
    .drop("_ingested_at", "_source_file")
    # Add silver metadata
    .withColumn("_cleaned_at", current_timestamp())
    # Remove duplicates
    .dropDuplicates(["company_id"])
)

df_company_clean.write.mode("overwrite").format("delta").option("overwriteSchema", "true").saveAsTable("silver.cleaned_company")
print(f"✅ silver.cleaned_company — {df_company_clean.count()} rows")

# CELL 4 — Clean: Departments Table
# ============================================================

df_departments = spark.table("bronze.raw_departments")

df_departments_clean = (
    df_departments
    .transform(trim_string_columns)
    .withColumn("department_id", col("department_id").cast(IntegerType()))
    .drop("_ingested_at", "_source_file")
    .withColumn("_cleaned_at", current_timestamp())
    .dropDuplicates(["department_id"])
)

df_departments_clean.write.mode("overwrite").format("delta").option("overwriteSchema", "true").saveAsTable("silver.cleaned_departments")
print(f"✅ silver.cleaned_departments — {df_departments_clean.count()} rows")

# CELL 5 — Clean: Accounts Table
# ============================================================

df_accounts = spark.table("bronze.raw_accounts")

df_accounts_clean = (
    df_accounts
    .transform(trim_string_columns)
    .withColumn("account_id", col("account_id").cast(IntegerType()))
    .withColumn("is_active", 
        when(upper(col("is_active")) == "TRUE", lit(True))
        .when(upper(col("is_active")) == "FALSE", lit(False))
        .otherwise(lit(None).cast(BooleanType()))
    )
    .drop("_ingested_at", "_source_file")
    .withColumn("_cleaned_at", current_timestamp())
    .dropDuplicates(["account_id"])
)

df_accounts_clean.write.mode("overwrite").format("delta").option("overwriteSchema", "true").saveAsTable("silver.cleaned_accounts")
print(f"✅ silver.cleaned_accounts — {df_accounts_clean.count()} rows")

# CELL 6 — Clean: Employee Table
# ============================================================

df_employee = spark.table("bronze.raw_employee")

df_employee_clean = (
    df_employee
    .transform(trim_string_columns)
    # Cast IDs to integer
    .withColumn("employee_id", col("employee_id").cast(IntegerType()))
    .withColumn("department_id", col("department_id").cast(IntegerType()))
    .withColumn("company_id", col("company_id").cast(IntegerType()))
    # Cast salary to double
    .withColumn("base_salary", col("base_salary").cast(DoubleType()))
    # Parse dates
    .transform(lambda df: parse_date_column(df, "hire_date"))
    .transform(lambda df: parse_date_column(df, "termination_date"))
    # Boolean conversion
    .withColumn("is_active", 
        when(upper(col("is_active")) == "TRUE", lit(True))
        .when(upper(col("is_active")) == "FALSE", lit(False))
        .otherwise(lit(None).cast(BooleanType()))
    )
    # Clean email to lowercase
    .withColumn("email", lower(col("email")))
    # Create full_name column
    .withColumn("full_name", concat_ws(" ", col("first_name"), col("last_name")))
    # Filter invalid records
    .filter(col("base_salary") >= 0)
    .filter(col("employee_id").isNotNull())
    .drop("_ingested_at", "_source_file")
    .withColumn("_cleaned_at", current_timestamp())
    .dropDuplicates(["employee_id"])
)

df_employee_clean.write.mode("overwrite").format("delta").option("overwriteSchema", "true").saveAsTable("silver.cleaned_employee")
print(f"✅ silver.cleaned_employee — {df_employee_clean.count()} rows")

# CELL 7 — Clean: General Ledger Table
# ============================================================

df_gl = spark.table("bronze.raw_general_ledger")

df_gl_clean = (
    df_gl
    .transform(trim_string_columns)
    # Cast IDs
    .withColumn("gl_id", col("gl_id").cast(IntegerType()))
    .withColumn("company_id", col("company_id").cast(IntegerType()))
    .withColumn("account_id", col("account_id").cast(IntegerType()))
    .withColumn("department_id", col("department_id").cast(IntegerType()))
    .withColumn("fiscal_year", col("fiscal_year").cast(IntegerType()))
    .withColumn("fiscal_period", col("fiscal_period").cast(IntegerType()))
    # Cast amounts to double
    .withColumn("debit_amount", col("debit_amount").cast(DoubleType()))
    .withColumn("credit_amount", col("credit_amount").cast(DoubleType()))
    # Parse dates
    .transform(lambda df: parse_date_column(df, "entry_date"))
    .transform(lambda df: parse_date_column(df, "posting_date"))
    # Calculate net amount (debit - credit)
    .withColumn("net_amount", col("debit_amount") - col("credit_amount"))
    # Handle nulls in amounts (replace with 0)
    .withColumn("debit_amount", coalesce(col("debit_amount"), lit(0.0)))
    .withColumn("credit_amount", coalesce(col("credit_amount"), lit(0.0)))
    .withColumn("net_amount", coalesce(col("net_amount"), lit(0.0)))
    # Filter: only Posted entries for reliable reporting
    .filter(col("gl_id").isNotNull())
    .drop("_ingested_at", "_source_file")
    .withColumn("_cleaned_at", current_timestamp())
    .dropDuplicates(["gl_id"])
)

df_gl_clean.write.mode("overwrite").format("delta").option("overwriteSchema", "true").saveAsTable("silver.cleaned_general_ledger")
print(f"✅ silver.cleaned_general_ledger — {df_gl_clean.count()} rows")

# CELL 8 — Clean: Payroll Table
# ============================================================

df_payroll = spark.table("bronze.raw_payroll")

df_payroll_clean = (
    df_payroll
    .transform(trim_string_columns)
    # Cast IDs
    .withColumn("payroll_id", col("payroll_id").cast(IntegerType()))
    .withColumn("employee_id", col("employee_id").cast(IntegerType()))
    .withColumn("company_id", col("company_id").cast(IntegerType()))
    .withColumn("department_id", col("department_id").cast(IntegerType()))
    # Cast all monetary columns to double
    .withColumn("gross_salary", col("gross_salary").cast(DoubleType()))
    .withColumn("bonus", col("bonus").cast(DoubleType()))
    .withColumn("overtime_pay", col("overtime_pay").cast(DoubleType()))
    .withColumn("commission", col("commission").cast(DoubleType()))
    .withColumn("allowances", col("allowances").cast(DoubleType()))
    .withColumn("tax_deduction", col("tax_deduction").cast(DoubleType()))
    .withColumn("social_security", col("social_security").cast(DoubleType()))
    .withColumn("health_insurance", col("health_insurance").cast(DoubleType()))
    .withColumn("retirement_contribution", col("retirement_contribution").cast(DoubleType()))
    .withColumn("other_deductions", col("other_deductions").cast(DoubleType()))
    .withColumn("net_salary", col("net_salary").cast(DoubleType()))
    # Parse dates
    .transform(lambda df: parse_date_column(df, "pay_period_start"))
    .transform(lambda df: parse_date_column(df, "pay_period_end"))
    .transform(lambda df: parse_date_column(df, "pay_date"))
    # Handle nulls in monetary columns (replace with 0)
    .withColumn("bonus", coalesce(col("bonus"), lit(0.0)))
    .withColumn("overtime_pay", coalesce(col("overtime_pay"), lit(0.0)))
    .withColumn("commission", coalesce(col("commission"), lit(0.0)))
    .withColumn("allowances", coalesce(col("allowances"), lit(0.0)))
    .withColumn("other_deductions", coalesce(col("other_deductions"), lit(0.0)))
    # Calculate total compensation
    .withColumn("total_compensation", 
        col("gross_salary") + col("bonus") + col("overtime_pay") + col("commission") + col("allowances")
    )
    # Calculate total deductions
    .withColumn("total_deductions",
        col("tax_deduction") + col("social_security") + col("health_insurance") + 
        col("retirement_contribution") + col("other_deductions")
    )
    # Filter invalid records
    .filter(col("payroll_id").isNotNull())
    .filter(col("gross_salary") >= 0)
    .drop("_ingested_at", "_source_file")
    .withColumn("_cleaned_at", current_timestamp())
    .dropDuplicates(["payroll_id"])
)

df_payroll_clean.write.mode("overwrite").format("delta").option("overwriteSchema", "true").saveAsTable("silver.cleaned_payroll")
print(f"✅ silver.cleaned_payroll — {df_payroll_clean.count()} rows")

# CELL 9 — Validation: Silver Layer Data Quality Report
# ============================================================

print("\n" + "=" * 70)
print("SILVER LAYER CLEANSING SUMMARY")
print("=" * 70)

silver_tables = [
    "cleaned_company", "cleaned_departments", "cleaned_accounts",
    "cleaned_employee", "cleaned_general_ledger", "cleaned_payroll"
]

for table_name in silver_tables:
    df = spark.table(f"silver.{table_name}")
    total = df.count()
    
    # Count nulls in each column
    null_counts = {}
    for c in df.columns:
        if not c.startswith("_"):
            nulls = df.filter(col(c).isNull()).count()
            if nulls > 0:
                null_counts[c] = nulls
    
    print(f"\n📋 silver.{table_name} — {total:,} rows")
    if null_counts:
        print(f"   ⚠️  Null columns: {null_counts}")
    else:
        print(f"   ✅ No nulls in data columns")

# CELL 10 — Show Silver Table Schemas
# ============================================================

print("\n📊 SILVER TABLE SCHEMAS\n")

for table_name in silver_tables:
    print(f"\n--- silver.{table_name} ---")
    spark.table(f"silver.{table_name}").printSchema()

print("\n✅ Silver Layer cleansing complete!")
