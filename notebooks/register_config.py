# Databricks notebook source
from pyspark.sql.functions import *
from pyspark.sql.types import *
from delta.tables import *

# COMMAND ----------

# MAGIC %sql
# MAGIC create or replace table project_cat.default.config_table(
# MAGIC     table_name string,
# MAGIC     file_path string,
# MAGIC     keys array<string>,
# MAGIC     schema_details map<string,string>,
# MAGIC     schema_location string,
# MAGIC     checkpoint_location string
# MAGIC )

# COMMAND ----------

def upsert_into (df, keys:list) ->None:
    delta_obj = DeltaTable.forName(spark, "project_cat.default.config_table")
    (delta_obj.alias("t").merge(
        df.alias("s"),
        " AND ".join([f"t.{key} = s.{key}" for key in keys]))
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute())

# COMMAND ----------

#dim_customers

data = [{
    "table_name": "dim_customers",
    "file_path": "project_cat.bronze_layer.dim_customers",
    "keys": ["customer_id"],
    "schema_details": {"customer_id": "string",
                        "customer_name": "string",
                        "customer_age": "integer",
                        "gender": "string",
                        "customer_segment": "string",
                        "customer_city":"string",
                        "customer_country":"string",
                        "region":"string",
                        "customer_postal_code":"integer",
                        "customer_acquisition_cost":"decimal(10,2)"},
    "schema_location": "/Volumes/project_cat/default/schemalocation/dim_customers/",
    "checkpoint_location": "/Volumes/project_cat/default/checkpoint/dim_customers/"
        }] 

schema = StructType([
    StructField("table_name", StringType()),
    StructField("file_path", StringType()),
    StructField("keys", ArrayType(StringType())),
    StructField("schema_details", MapType(StringType(), StringType())),
    StructField("schema_location", StringType()),
    StructField("checkpoint_location", StringType())
    ])

df = spark.createDataFrame(data, schema=schema)
upsert_into(df, ["table_name"])

# COMMAND ----------

#dim_products

data = [{
    "table_name": "dim_products",
    "file_path": "project_cat.bronze_layer.dim_products",
    "keys": ["product_id"],
    "schema_details": {"product_id": "string",
                        "product_name": "string",
                        "product_category": "string",
                        "product_subcategory": "string",
                        "brand": "string",
                        "supplier":"string",
                        "unit_price":"decimal(10,2)",
                        "product_cost":"decimal(10,2)",
                        "product_rating":"decimal(4,1)"},
    "schema_location": "/Volumes/project_cat/default/schemalocation/dim_products/",
    "checkpoint_location": "/Volumes/project_cat/default/checkpoint/dim_products/"
        }] 

schema = StructType([
    StructField("table_name", StringType()),
    StructField("file_path", StringType()),
    StructField("keys", ArrayType(StringType())),
    StructField("schema_details", MapType(StringType(), StringType())),
    StructField("schema_location", StringType()),
    StructField("checkpoint_location", StringType())
    ])

df = spark.createDataFrame(data, schema=schema)
upsert_into(df, ["table_name"])

# COMMAND ----------

#fact_orders

data = [{
    "table_name": "fact_orders",
    "file_path": "project_cat.bronze_layer.fact_orders",
    "keys": ["order_id","customer_id"],
    "schema_details": {"order_id":"string",
                        "order_date_time":"timestamp",
                        "order_status":"string",
                        "sales_channel":"string",
                        "customer_id":"string",
                        "customer_type":"string",
                        "payment_method":"string",
                        "payment_status":"string",
                        "currency":"string",
                        "shipping_method":"string",
                        "warehouse":"string",
                        "delivery_days":"decimal(6,2)",
                        "estimated_delivery_days":"decimal(6,2)",
                        "delivery_status":"string",
                        "return_status":"string",
                        "return_reason":"string",
                        "customer_rating":"decimal(4,2)",
                        "review_sentiment":"string",
                        "customer_review":"string",
                        "marketing_channel":"string",
                        "campaign_name":"string",
                        "coupon_code":"string",
                        "loyalty_points_earned":"integer",
                        "loyalty_points_redeemed":"integer",
                        "profit_margin_percentage":"decimal(4,2)",
                        "customer_lifetime_value":"decimal(16,2)",
                        "is_repeat_customer":"boolean",
                        "customer_order_count":"integer",
                        "discount_amount":"decimal(16,2)",
                        "gross_sales":"decimal(16,2)",
                        "tax_amount":"decimal(16,2)",
                        "shipping_cost":"decimal(16,2)",
                        "net_sales":"decimal(16,2)",
                        "profit":"decimal(16,2)",
                        "quantity":"integer"},
    "schema_location": "/Volumes/project_cat/default/schemalocation/fact_orders/",
    "checkpoint_location": "/Volumes/project_cat/default/checkpoint/fact_orders/"
        }]

schema = StructType([
    StructField("table_name", StringType()),
    StructField("file_path", StringType()),
    StructField("keys", ArrayType(StringType())),
    StructField("schema_details", MapType(StringType(), StringType())),
    StructField("schema_location", StringType()),
    StructField("checkpoint_location", StringType())
    ])

df = spark.createDataFrame(data, schema=schema)
upsert_into(df, ["table_name"])

# COMMAND ----------

#fact_sales

data = [{
    "table_name": "fact_sales",
    "file_path": "project_cat.bronze_layer.fact_sales",
    "keys": ["order_id","product_id"],
    "schema_details": {"order_id": "string",
                        "product_id": "string",
                        "quantity": "integer",
                        "discount_percentage": "decimal(4,2)",
                        "discount_amount":"decimal(10,2)",
                        "gross_sales":"decimal(16,2)",
                        "tax_amount":"decimal(10,2)",
                        "shipping_cost":"decimal(10,2)",
                        "net_sales":"decimal(16,2)",
                        "profit":"decimal(16,2)"},
    "schema_location": "/Volumes/project_cat/default/schemalocation/fact_sales/",
    "checkpoint_location": "/Volumes/project_cat/default/checkpoint/fact_sales/"
        }] 

schema = StructType([
    StructField("table_name", StringType()),
    StructField("file_path", StringType()),
    StructField("keys", ArrayType(StringType())),
    StructField("schema_details", MapType(StringType(), StringType())),
    StructField("schema_location", StringType()),
    StructField("checkpoint_location", StringType())
    ])

df = spark.createDataFrame(data, schema=schema)
upsert_into(df, ["table_name"])

# COMMAND ----------

# gold layer tables
# file_path / schema_location / checkpoint_location are not used for gold (built from silver joins)

data = [{
    "table_name": "sales_item",
    "file_path": None,
    "keys": ["order_id", "product_id"],
    "schema_details": {"order_id": "string",
                        "order_date_time": "timestamp",
                        "customer_id": "string",
                        "customer_name": "string",
                        "customer_segment": "string",
                        "region": "string",
                        "product_id": "string",
                        "product_name": "string",
                        "product_category": "string",
                        "brand": "string",
                        "quantity": "integer",
                        "gross_sales": "decimal(16,2)",
                        "discount_amount": "decimal(16,2)",
                        "net_sales": "decimal(16,2)",
                        "profit": "decimal(16,2)",
                        "sales_channel": "string"},
    "schema_location": None,
    "checkpoint_location": None
        },
        {
    "table_name": "product_performance",
    "file_path": None,
    "keys": [],
    "schema_details": {"product_id": "string",
                        "product_name": "string",
                        "product_category": "string",
                        "product_subcategory": "string",
                        "brand": "string",
                        "supplier": "string",
                        "unit_price": "decimal(10,2)",
                        "product_cost": "decimal(10,2)",
                        "product_rating": "decimal(4,1)",
                        "quantity": "integer",
                        "gross_sales": "decimal(16,2)"},
    "schema_location": None,
    "checkpoint_location": None
        },
        {
    "table_name": "monthly_summary",
    "file_path": None,
    "keys": ["customer_id", "order_month"],
    "schema_details": {"customer_id": "string",
                        "customer_name": "string",
                        "customer_segment": "string",
                        "region": "string",
                        "order_month": "string",
                        "total_orders": "bigint",
                        "total_quantity": "bigint",
                        "total_spend": "decimal(26,2)",
                        "total_profit": "decimal(26,2)"},
    "schema_location": None,
    "checkpoint_location": None
        }]

schema = StructType([
    StructField("table_name", StringType()),
    StructField("file_path", StringType()),
    StructField("keys", ArrayType(StringType())),
    StructField("schema_details", MapType(StringType(), StringType())),
    StructField("schema_location", StringType()),
    StructField("checkpoint_location", StringType())
    ])

df = spark.createDataFrame(data, schema=schema)
upsert_into(df, ["table_name"])