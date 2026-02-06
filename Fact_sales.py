# Databricks notebook source
from pyspark.sql.functions import col, to_date, lit, current_timestamp

df_customers=spark.read.table("main.ecommerce.customers").select("customer_id", "customer_state")

df_order_payments=spark.read.table("main.ecommerce.order_payments").select("order_id", "payment_value")

df_products=spark.read.table("main.ecommerce.products").select("product_id", "product_category_name")


df_order_items=spark.read.table("main.ecommerce.order_items").select("order_id", "order_item_id", "product_id", "seller_id", "price", "freight_value")\
    .withColumn("revenue", (col("price")*col("freight_value")))


df_orders = spark.read.table("main.ecommerce.orders").select("customer_id","order_id", "order_purchase_timestamp", "order_status")
df_orders = df_orders.withColumn("order_date", to_date(col("order_purchase_timestamp"),"dd-MM-yyyy HH:mm"))


# create fact dataframe 

df_sales_fact=df_customers.join(df_orders, on="customer_id", how="inner")\
    .join(df_order_items, on="order_id", how="inner")\
    .join(df_products, on="product_id", how="inner")\
    .join(df_order_payments, on="order_id", how="inner")\
    .withColumn("load", lit(current_timestamp()))

# Create as table

df_sales_fact.write\
    .format("delta")\
    .mode("overwrite")\
    .option("overwriteSchema", "true")\
    .saveAsTable("main.ecommerce.fact_sales")


dbutils.notebook.exit("fact_sales table load completed successfully")