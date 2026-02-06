# Databricks notebook source
src_loc= '/Volumes/main/ecommerce/lakehouse_vol/Raw_Ds'
trg_loc='/Volumes/main/ecommerce/lakehouse_vol/bronze'

Listdataset=[('customers','olist_customers_dataset.csv'),
             ('order_items','olist_order_items_dataset.csv'),
             ('order_payments','olist_order_payments_dataset.csv'), 
             ('orders','olist_orders_dataset.csv'), 
             ('products','olist_products_dataset.csv')
             ]


for folder, data in Listdataset:
    df=spark.read\
        .option("header", "true")\
        .option("inferSchema", 'true')\
        .option('sep', ',')\
        .csv(f"{src_loc}/{data}")
        
    dbutils.fs.mkdirs(f"{trg_loc}/{folder}")

    df.coalesce(1).write.mode('overwrite').parquet(f"{trg_loc}/{folder}")

dbutils.notebook.exit("raw_to_bronze_load completed successfully")
    