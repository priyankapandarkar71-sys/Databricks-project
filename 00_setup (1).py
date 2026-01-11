# Databricks notebook source
# MAGIC %sql
# MAGIC create catalog if not exists main;
# MAGIC create schema if not exists main.ecommerce;
# MAGIC create volume if not exists main.ecommerce.lakehouse_vol;
# MAGIC

# COMMAND ----------

main_path='/Volumes/main/ecommerce/lakehouse_vol'
folders = ['Raw_Ds','bronze','silver','gold']
for directory in folders:
    dbutils.fs.mkdirs(f'{main_path}/{directory}')

dbutils.fs.ls(main_path)