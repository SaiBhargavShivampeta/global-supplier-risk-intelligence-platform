# Databricks notebook source
# Example only. Configure a Unity Catalog volume or permitted cloud storage path.
from pyspark.sql import functions as F
raw_path = '/Volumes/your_catalog/your_schema/landing/orders/'
bronze_path = '/Volumes/your_catalog/your_schema/bronze/orders/'
orders = spark.read.option('header',True).option('inferSchema',True).csv(raw_path)
orders = orders.withColumn('ingested_at',F.current_timestamp()).withColumn('source_system',F.lit('synthetic_csv'))
orders.write.mode('overwrite').format('delta').save(bronze_path)
print('Bronze rows:',orders.count())
