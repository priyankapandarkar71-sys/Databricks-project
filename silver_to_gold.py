# Databricks notebook source
from pyspark.sql.functions import sum, round

df_gold = spark.read.table("main.ecommerce.fact_sales")

# df_gold.display()

df_sales_by_state = df_gold.groupBy("customer_state").agg(round(sum("revenue"),2).alias("total_sale")).orderBy("customer_state")

#df_sales_by_state.display()

target_path="/Volumes/main/ecommerce/lakehouse_vol/gold/state_wise_sale/"

df_sales_by_state=df_sales_by_state.write\
    .mode("overwrite")\
    .format("delta")\
    .save(f"{target_path}")


dbutils.notebook.exit("Business_Aggregations completed successfully")