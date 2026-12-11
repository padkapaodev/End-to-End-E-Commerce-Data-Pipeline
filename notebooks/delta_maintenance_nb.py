# Databricks notebook source
import sys

project_root = dbutils.secrets.get(scope="project_scope", key="project_root")
if project_root not in sys.path:
    sys.path.insert(0, project_root)

from src.utilities import optimize_table, vacuum_files

# COMMAND ----------

# silver tables only: they receive MERGE upserts (small files + deletion vectors)
# gold tables are fully overwritten every run, so OPTIMIZE / VACUUM adds little there

target_list = [("fact_sales", "silver_layer"),
               ("fact_orders", "silver_layer"),
               ("dim_customers", "silver_layer"),
               ("dim_products", "silver_layer")]

# optimize tables in delta lake

for table_name, layer in target_list:
    try:
        optimize_table(table_name, layer)
    except Exception as e:
        raise Exception(f"Error optimizing table {table_name} in layer {layer}: {e}")


# COMMAND ----------

# vacuum unreferenced old files past retention

for table_name, layer in target_list:
    try:
        vacuum_files(table_name, layer)
    except Exception as e:
        raise Exception(f"Error vacuuming table {table_name} in layer {layer}: {e}")
