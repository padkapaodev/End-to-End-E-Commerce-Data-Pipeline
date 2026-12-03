from pyspark.sql.functions import col
from delta.tables import DeltaTable
from pyspark.sql.types import StructType
from pyspark.sql import SparkSession

def get_spark():
    return SparkSession.builder.getOrCreate()

def drop_table(table_name, layer):
    spark = get_spark()
    spark.sql(f"DROP TABLE IF EXISTS project_cat.{layer}.{table_name}")

def get_schema(table_name):
    spark = get_spark()
    details = spark.table("project_cat.default.config_table").filter(col("table_name") == table_name).first()["schema_details"]
    schema = StructType.fromDDL(", ".join(f"`{c}` {t}" for c, t in details.items()))
    return schema

def init_table(table_name, schema, layer, clusterby=None, enable_dv=True):
    spark = get_spark()
    builder = (
        DeltaTable.createIfNotExists(spark)
        .addColumns(schema)
        .tableName(f"project_cat.{layer}.{table_name}")
    )

    if clusterby:
        cols = [clusterby] if isinstance(clusterby, str) else clusterby
        builder = builder.clusterBy(*cols)

    if enable_dv:
        builder = builder.property("delta.enableDeletionVectors", "true")

    builder.execute()

def vacuum_files(table_name, layer, retention_hours=168):
    spark = get_spark()
    dt = DeltaTable.forName(spark, f"project_cat.{layer}.{table_name}")
    dt.vacuum(retention_hours)

def optimize_table(table_name, layer):
    spark = get_spark()
    dt = DeltaTable.forName(spark, f"project_cat.{layer}.{table_name}")
    dt.optimize().executeCompaction()