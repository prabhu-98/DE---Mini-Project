# Databricks notebook source / Microsoft Fabric Notebook
# MAGIC %md
# MAGIC # Notebook 01: Bronze Layer — Raw Data Ingestion
# MAGIC
# MAGIC **Purpose:** Ingest all 6 source CSV files from the Lakehouse Files area into Delta tables in the Bronze schema.
# MAGIC
# MAGIC **Input:** CSV files in `Files/Datasets/`
# MAGIC **Output:** Delta tables in `bronze.*` schema

# CELL 1 — Configuration and Setup
# ============================================================
from pyspark.sql import SparkSession
from pyspark.sql.functions import current_timestamp, lit, input_file_name

spark = SparkSession.builder.getOrCreate()

# Lakehouse base path — update if your Lakehouse has a different name
LAKEHOUSE_FILES_PATH = "Files/Datasets"

# Create Bronze schema
spark.sql("CREATE SCHEMA IF NOT EXISTS bronze")

print("✅ Bronze schema ready")

# CELL 2 — Define Source-to-Table Mapping
# ============================================================

# Mapping: (csv_filename, target_table_name, has_header, delimiter)
source_tables = [
    ("company.csv",          "raw_company",        True, ","),
    ("departments.csv",      "raw_departments",    True, ","),
    ("accounts.csv",         "raw_accounts",       True, ","),
    ("employee.csv",         "raw_employee",       True, ","),
    ("payroll.csv",          "raw_payroll",         True, ","),
    ("general ledgers.csv",  "raw_general_ledger", True, ","),
]

print(f"📋 {len(source_tables)} source files configured for ingestion")

# CELL 3 — Ingest CSV Files into Bronze Delta Tables
# ============================================================

ingestion_results = []

for csv_file, table_name, has_header, delimiter in source_tables:
    try:
        file_path = f"{LAKEHOUSE_FILES_PATH}/{csv_file}"
        
        # Read CSV with schema inference
        df = (
            spark.read
            .option("header", str(has_header).lower())
            .option("delimiter", delimiter)
            .option("inferSchema", "true")
            .option("multiLine", "true")
            .csv(file_path)
        )
        
        # Add ingestion metadata columns
        df_with_metadata = (
            df
            .withColumn("_ingested_at", current_timestamp())
            .withColumn("_source_file", lit(csv_file))
        )
        
        # Write as Delta table in Bronze schema (overwrite for full refresh)
        (
            df_with_metadata
            .write
            .mode("overwrite")
            .format("delta")
            .option("overwriteSchema", "true")
            .saveAsTable(f"bronze.{table_name}")
        )
        
        row_count = spark.table(f"bronze.{table_name}").count()
        ingestion_results.append((csv_file, table_name, row_count, "✅ Success"))
        print(f"✅ {csv_file} → bronze.{table_name} ({row_count:,} rows)")
        
    except Exception as e:
        ingestion_results.append((csv_file, table_name, 0, f"❌ Error: {str(e)}"))
        print(f"❌ Failed to ingest {csv_file}: {str(e)}")

# CELL 4 — Validation: Verify All Bronze Tables
# ============================================================

print("\n" + "=" * 70)
print("BRONZE LAYER INGESTION SUMMARY")
print("=" * 70)
print(f"{'Source File':<25} {'Target Table':<25} {'Rows':>8} {'Status'}")
print("-" * 70)

for csv_file, table_name, row_count, status in ingestion_results:
    print(f"{csv_file:<25} bronze.{table_name:<18} {row_count:>8,} {status}")

print("-" * 70)
total_rows = sum(r[2] for r in ingestion_results)
success_count = sum(1 for r in ingestion_results if "Success" in r[3])
print(f"Total: {success_count}/{len(source_tables)} tables ingested, {total_rows:,} total rows")

# CELL 5 — Show Sample Data from Each Bronze Table
# ============================================================

print("\n📊 SAMPLE DATA FROM BRONZE TABLES\n")

for _, table_name, row_count, status in ingestion_results:
    if "Success" in status:
        print(f"\n--- bronze.{table_name} (Schema) ---")
        spark.table(f"bronze.{table_name}").printSchema()
        print(f"\n--- bronze.{table_name} (Top 3 Rows) ---")
        spark.table(f"bronze.{table_name}").show(3, truncate=False)

print("\n✅ Bronze Layer ingestion complete!")
