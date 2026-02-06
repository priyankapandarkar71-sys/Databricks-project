# Databricks notebook source
from pyspark.sql.functions import col, lit, current_timestamp
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType, FloatType, TimestampType

# Paths
source_loc='/Volumes/main/ecommerce/lakehouse_vol/bronze/'
trg_loc='/Volumes/main/ecommerce/lakehouse_vol/silver'
schema_loc='/Volumes/main/ecommerce/lakehouse_vol/SharedServices/'

# Dataset list
ListofDataset=[('customers', 'CustSchema.txt', 'customer_id'),
               ('order_items', 'OrderItemSchema.txt', 'seller_id'),
               ('order_payments', 'OrderPaymentSchema.txt', 'order_id'),
               ('orders', 'OrdersSchema.txt', 'customer_id'),
               ('products', 'ProductSchema.txt', 'product_id')
               ]

# Function to align schema
def align_schema(df, schema):
    for field in schema:
        df = df.withColumn(field.name, col(field.name).cast(field.dataType))
    return df.select([col(f.name) for f in schema])


for folder, Schema, dummycol in ListofDataset:
    with open(f"{schema_loc}/{Schema}", 'r') as f:
        schema_code = f.read()
    exec(schema_code)

    df = spark.read.parquet(f"{source_loc}/{folder}", schema=schema_code)

    df_unique = df.dropDuplicates([dummycol])
    df_source = df_unique.filter(col(dummycol).isNotNull())

    df_target_scd = df_source \
        .withColumn("is_active", lit(True)) \
        .withColumn("eff_start_dt", current_timestamp().cast("timestamp")) \
        .withColumn("eff_end_dt", lit("9999-12-31").cast("timestamp"))

    table_name = f"main.ecommerce.{folder}"

    if not spark.catalog.tableExists(table_name):
        df_target_scd.write \
            .format("delta") \
            .mode("overwrite") \
            .option("overwriteSchema", "true") \
            .saveAsTable(table_name)
        print(f"The new table {table_name} created..!")
    else:
        df_target = spark.read.table(table_name)
        current_target_df = df_target.filter(col('is_active') == True)

        df_join = df_source.alias("src").join(current_target_df.alias("trg"), on=f"{dummycol}", how='left')

        # New records
        new_df = df_join.filter(col(f"trg.{dummycol}").isNull()) \
            .select(col('src.*')) \
            .withColumn('is_active', lit(True)) \
            .withColumn('eff_start_dt', current_timestamp().cast("timestamp")) \
            .withColumn('eff_end_dt', lit("9999-12-31").cast("timestamp"))

        # Changed records
        compare_cols = [c for c in df_source.columns if c not in [dummycol, "is_active", "eff_start_dt", "eff_end_dt"]]
        change_condition = None
        for c in compare_cols:
            cond = (col(f"src.{c}") != col(f"trg.{c}"))
            change_condition = cond if change_condition is None else (change_condition | cond)

        changed_df = df_join.filter(col(f"trg.{dummycol}").isNotNull() & change_condition)

        expire_version_df = changed_df.select(col("trg.*")) \
            .withColumn("is_active", lit(False)) \
            .withColumn("eff_end_dt", current_timestamp().cast("timestamp"))

        new_version_df = changed_df.select(col("src.*")) \
            .withColumn("is_active", lit(True)) \
            .withColumn("eff_start_dt", current_timestamp().cast("timestamp")) \
            .withColumn("eff_end_dt", lit("9999-12-31").cast("timestamp"))

        unchanged_df = current_target_df.join(changed_df, on=[f"{dummycol}"], how='leftanti')

        expired_existing_target_df = df_target.filter(col('is_active') == False)

        # Align schemas before union
        final_schema = df_target.schema
        expired_existing_target_df = align_schema(expired_existing_target_df, final_schema)
        new_df = align_schema(new_df, final_schema)
        expire_version_df = align_schema(expire_version_df, final_schema)
        new_version_df = align_schema(new_version_df, final_schema)
        unchanged_df = align_schema(unchanged_df, final_schema)

        # Union all
        final_df = unchanged_df \
            .union(new_df) \
            .union(expire_version_df) \
            .union(new_version_df) \
            .union(expired_existing_target_df)

        # Write back
        final_df.write \
            .format("delta") \
            .mode("overwrite") \
            .option("overwriteSchema", "true") \
            .saveAsTable(table_name)

dbutils.notebook.exit("bronze_to_silver_load completed successfully")