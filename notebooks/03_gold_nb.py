# Databricks notebook source
try:
    from src.gold_tools import goldLayer
    from src.utilities import get_schema, init_table
except ImportError:
    import os
    import sys
    current_dir = os.path.dirname(os.path.abspath(__file__))
    project_root = os.path.dirname(current_dir)
    if project_root not in sys.path:
        sys.path.insert(0, project_root)

from src.gold_tools import goldLayer
from src.utilities import get_schema, init_table

# COMMAND ----------

# MAGIC %sql
# MAGIC create schema if not exists project_cat.gold_layer;

# COMMAND ----------

# init all gold tables for accommodating new data (schemas registered in config_table)

sales_item_schema = get_schema("sales_item")
product_performance_schema = get_schema("product_performance")
monthly_summary_schema = get_schema("monthly_summary")

# gold layer
init_table("sales_item", sales_item_schema, "gold_layer")
init_table("product_performance", product_performance_schema, "gold_layer")
init_table("monthly_summary", monthly_summary_schema, "gold_layer")

# COMMAND ----------

# get gold sales item table

gold_1 = goldLayer("sales_item")
sales_item = gold_1.gold_sales_item()

# COMMAND ----------

# get gold product performance table

gold_2 = goldLayer("product_performance")
product_performance = gold_2.gold_product_performance()

# COMMAND ----------

# get gold monthly customer summary table

gold_3 = goldLayer("monthly_summary")
monthly_summary = gold_3.gold_customer_monthly_summary()

# COMMAND ----------

# DBTITLE 1,load gold tables into gold layer
# load gold tables into gold layer (columns selected and cast to the config_table schema)

gold_1.load_into_gold(sales_item, sales_item_schema)
gold_2.load_into_gold(product_performance, product_performance_schema)
gold_3.load_into_gold(monthly_summary, monthly_summary_schema)
