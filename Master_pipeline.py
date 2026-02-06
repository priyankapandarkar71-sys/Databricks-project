# Databricks notebook source
# Master Notebook

# Note for initial stage of project run below notebook to create required layers.
# /Workspace/Users/mhaskeakash491@gmail.com/databricks-project/ecommerceProject/00_setup

# Run Notebook raw_to_bronze_load
raw_to_bronze_load = dbutils.notebook.run("/Workspace/Users/priyankapandarkar71@gmail.com/Raw_to_Bronze", 60, {"param1": "value1"})
print("raw_to_bronze_load result:", raw_to_bronze_load)

# Run Notebook bronze_to_silver_layer
bronze_to_silver_layer = dbutils.notebook.run("/Workspace/Users/priyankapandarkar71@gmail.com/Bronze_to_silver", 60, {"param1": "value1"})
print("bronze_to_silver_layer result:", bronze_to_silver_layer)

# Run Notebook fact_sales_table
fact_sales_table = dbutils.notebook.run("/Workspace/Users/priyankapandarkar71@gmail.com/Fact_sales", 60, {"param1": "value1"})
print("fact_sales_table result:", fact_sales_table)

# Run Notebook Business_Aggregation
Business_Aggregation = dbutils.notebook.run("/Workspace/Users/priyankapandarkar71@gmail.com/silver_to_gold)", 60, {"param1": "value1"})
print("Business_Aggregation result:", Business_Aggregation)

