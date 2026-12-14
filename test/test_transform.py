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
                   for r in key_null_df.orderBy("_sk").collect()]
    
    assert actual_output == expected_output

def test_get_key_null_composite_key(spark, get_composite_key_object, get_schema):

    # mock data
    schema = get_schema
    data = [(1, 1, 100, date(2022, 1, 1), 1),
           (None, 2, 200, date(2022, 1, 2), 2),
           (3, None, 300, date(2022, 1, 3), 3),
           (None, None, 400, date(2022, 1, 4), 4)]
    
    df = spark.createDataFrame(data, schema)

    # expected_output
    expected_output = ([(None, 2, 200, date(2022, 1, 2), 2, ["_is_order_id_null"]),
                        (3, None, 300, date(2022, 1, 3), 3, ["_is_qty_null"]),
                        (None, None, 400, date(2022, 1, 4), 4, ["_is_order_id_null", "_is_qty_null"])])

    s = get_composite_key_object
    
    key_null_df = s.get_key_null(df)

    actual_output = [(r["order_id"], r["qty"], r["amount"], r["order_date"], r["_sk"], sorted(r["reason"]))
                   for r in key_null_df.orderBy("_sk").collect()]
    
    assert actual_output == expected_output

def test_get_dup_data(spark, get_class_object, get_schema):

       # mock data
       schema = get_schema
       null_data = [(None, 2, 200, date(2022, 1, 2), 2),
                   (None, 3, 300, date(2022, 1, 3), 13)]
       data = [(1, 1, 100, date(2022, 1, 1), 1),
              (None, 2, 200, date(2022, 1, 2), 2),
              (3, 3, 300, date(2022, 1, 3), 3),
              (4, 4, 400, date(2022, 1, 4), 4),
              (4, 4, 400, date(2022, 1, 4), 5),
              (5, 4, 400, date(2022, 1, 4), 6),
              (5, 5, 500, date(2022, 1, 5), 7),
              # two copies and a different version of the same key
              (6, 6, 600, date(2022, 1, 6), 8),
              (6, 6, 600, date(2022, 1, 6), 9),
              (6, 7, 700, date(2022, 1, 6), 10),
              # copies with a null in a non-key column
              (7, None, 700, date(2022, 1, 7), 11),
              (7, None, 700, date(2022, 1, 7), 12),
              # second null key, must not count as a duplicate
              (None, 3, 300, date(2022, 1, 3), 13)]
       
       null_df = spark.createDataFrame(null_data, schema)
       df = spark.createDataFrame(data, schema)

       # expected_output
       expected_output = ([(4, 4, 400, date(2022, 1, 4), 5, ["_is_row_dup"]),
                           (5, 4, 400, date(2022, 1, 4), 6, ["_is_key_dup"]),
                           (5, 5, 500, date(2022, 1, 5), 7, ["_is_key_dup"]),
                           (6, 6, 600, date(2022, 1, 6), 8, ["_is_key_dup"]),
                           (6, 6, 600, date(2022, 1, 6), 9, ["_is_row_dup"]),
                           (6, 7, 700, date(2022, 1, 6), 10, ["_is_key_dup"]),
                           (7, None, 700, date(2022, 1, 7), 12, ["_is_row_dup"])])
       
       s = get_class_object

       dup_data = s.get_dup_data(df, null_df)

       actual_output = [(r["order_id"], r["qty"], r["amount"], r["order_date"],r["_sk"], r["reason"])
                      for r in dup_data.orderBy("_sk").collect()]
       
       assert actual_output == expected_output

def test_get_type_error(spark, get_class_object, get_raw_schema):

    # mock data
    schema = get_raw_schema
    data = [(1, "1", 100, date(2022, 1, 1), "file_1.csv", None, 1),
           (2, "abc", 200, date(2022, 1, 2), "file_1.csv", None, 2),
           (3, "3", None, date(2022, 1, 3), "file_1.csv", '{"amount":"abc"}', 3),
           (4, None, 400, date(2022, 1, 4), "file_1.csv", None, 4),
           (5, "abc", None, date(2022, 1, 5), "file_1.csv", '{"amount":"abc"}', 5)]
    
    df = spark.createDataFrame(data, schema)

    # expected_output
    expected_output = ([(2, "abc", 200, date(2022, 1, 2), "file_1.csv", None, 2, ["_is_qty_invalid"]),
                        (3, "3", None, date(2022, 1, 3), "file_1.csv", '{"amount":"abc"}', 3, ["_is_data_rescued"]),
                        (5, "abc", None, date(2022, 1, 5), "file_1.csv", '{"amount":"abc"}', 5, ["_is_data_rescued", "_is_qty_invalid"])])

    s = get_class_object
    
    type_error_df = s.get_type_error(df)

    actual_output = [(r["order_id"], r["qty"], r["amount"], r["order_date"], r["_file_name"], r["_rescued_data"], r["_sk"], sorted(r["reason"]))
                   for r in type_error_df.orderBy("_sk").collect()]
    
    assert actual_output == expected_output

def test_get_bad_data(spark, get_class_object, get_raw_schema):

    # mock data
    schema = StructType([*get_raw_schema.fields, StructField("reason", ArrayType(StringType()), True)])
    invalid_data = [(None, "abc", 100, date(2022, 1, 1), "file_1.csv", None, 1, ["_is_order_id_null"]),
                   (None, "abc", 100, date(2022, 1, 1), "file_1.csv", None, 1, ["_is_qty_invalid"]),
                   (2, "2", None, date(2022, 1, 2), "file_1.csv", '{"amount":"abc"}', 2, ["_is_data_rescued"])]
    dup_data = [(3, "3", 300, date(2022, 1, 3), "file_2.csv", None, 3, ["_is_row_dup"])]

    invalid_df = spark.createDataFrame(invalid_data, schema)
    dup_df = spark.createDataFrame(dup_data, schema)

    # expected_output
    expected_output = ([(None, "abc", 100, date(2022, 1, 1), "file_1.csv", None, 1, ["_is_order_id_null", "_is_qty_invalid"]),
                        (2, "2", None, date(2022, 1, 2), "file_1.csv", '{"amount":"abc"}', 2, ["_is_data_rescued"]),
                        (3, "3", 300, date(2022, 1, 3), "file_2.csv", None, 3, ["_is_row_dup"])])

    s = get_class_object

    bad_data = s.get_bad_data(invalid_df, dup_df)

    actual_output = [(r["order_id"], r["qty"], r["amount"], r["order_date"], r["_file_name"], r["_rescued_data"], r["_sk"], sorted(r["reason"]))
                   for r in bad_data.orderBy("_sk").collect()]
    
    assert actual_output == expected_output

def test_get_cleaned_data(spark, get_class_object, get_raw_schema):

    # mock data
    schema = get_raw_schema
    data = [(1, "1", 100, date(2022, 1, 1), "file_1.csv", None, 1),
           (2, "abc", 200, date(2022, 1, 2), "file_1.csv", None, 2),
           (3, None, 300, date(2022, 1, 3), "file_1.csv", None, 3),
           (4, "4", 400, date(2022, 1, 4), "file_1.csv", None, 4),
           (4, "4", 400, date(2022, 1, 4), "file_1.csv", None, 5)]
    bad_rows = [(2, "abc", 200, date(2022, 1, 2), "file_1.csv", None, 2),
               (4, "4", 400, date(2022, 1, 4), "file_1.csv", None, 5)]

    df = spark.createDataFrame(data, schema)
    bad_data = spark.createDataFrame(bad_rows, schema)

    # expected_output
    expected_type = [("order_id", "int"), ("qty", "int"), ("amount", "int"), ("order_date", "date")]
    expected_output = ([(1, 1, 100, date(2022, 1, 1)),
                        (3, None, 300, date(2022, 1, 3)),
                        (4, 4, 400, date(2022, 1, 4))])

    s = get_class_object

    cleaned_data = s.get_cleaned_data(df, bad_data)

    actual_output = [(r["order_id"], r["qty"], r["amount"], r["order_date"])
                   for r in cleaned_data.orderBy("order_id").collect()]
    
    assert cleaned_data.dtypes == expected_type
    assert actual_output == expected_output
