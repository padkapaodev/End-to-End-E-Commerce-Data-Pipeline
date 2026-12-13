import pytest
from pyspark.sql.functions import *
from datetime import date
from pyspark.sql.types import *

def test_get_key_null(spark, get_class_object, get_schema):

    # mock data
    schema = get_schema
    data = [(1, 1, 100, date(2022, 1, 1), 1),
           (None, 2, 200, date(2022, 1, 2), 2),
           (3, 3, 300, date(2022, 1, 3), 3)]
    
    df = spark.createDataFrame(data, schema)

    # expected_output
    expected_output = ([(None, 2, 200, date(2022, 1, 2), 2, ["_is_order_id_null"])])

    s = get_class_object
    
    key_null_df = s.get_key_null(df)

    actual_output = [(r["order_id"], r["qty"], r["amount"], r["order_date"], r["_sk"], r["reason"])
                   for r in key_null_df.collect()]
    
    assert actual_output == expected_output

def test_get_dup_data(spark, get_class_object, get_schema):

       # mock data
       schema = get_schema
       null_data = [(None, 2, 200, date(2022, 1, 2), 2)]
       data = [(1, 1, 100, date(2022, 1, 1), 1),
              (None, 2, 200, date(2022, 1, 2), 2),
              (3, 3, 300, date(2022, 1, 3), 3),
              (4, 4, 400, date(2022, 1, 4), 4),
              (4, 4, 400, date(2022, 1, 4), 5),
              (5, 4, 400, date(2022, 1, 4), 6),
              (5, 5, 500, date(2022, 1, 5), 7)]
       
       null_df = spark.createDataFrame(null_data, schema)
       df = spark.createDataFrame(data, schema)

       # expected_output
       expected_output = ([(4, 4, 400, date(2022, 1, 4), 5, ["_is_row_dup"]),
                           (5, 4, 400, date(2022, 1, 4), 6, ["_is_key_dup"]),
                           (5, 5, 500, date(2022, 1, 5), 7, ["_is_key_dup"])])
       
       s = get_class_object

       dup_data = s.get_dup_data(df, null_df)

       actual_output = [(r["order_id"], r["qty"], r["amount"], r["order_date"],r["_sk"], r["reason"])
                      for r in dup_data.collect()]
       
       assert actual_output == expected_output

def test_get_type_error(spark, get_class_object):

    # mock data
    schema = StructType([
        StructField("order_id", IntegerType(), True),
        StructField("qty", StringType(), True),
        StructField("amount", IntegerType(), True),
        StructField("order_date", DateType(), True),
        StructField("_rescued_data", StringType(), True),
        StructField("_sk", IntegerType(), True)
    ])
    data = [(1, "1", 100, date(2022, 1, 1), None, 1),
           (2, "abc", 200, date(2022, 1, 2), None, 2),
           (3, "3", None, date(2022, 1, 3), '{"amount":"abc"}', 3),
           (4, None, 400, date(2022, 1, 4), None, 4)]

    df = spark.createDataFrame(data, schema)

    # expected_output
    expected_output = [(2, ["_is_qty_invalid"]), (3, ["_is_data_rescued"])]

    s = get_class_object

    type_error_df = s.get_type_error(df)

    actual_output = sorted([(r["_sk"], r["reason"]) for r in type_error_df.collect()])

    assert actual_output == expected_output
