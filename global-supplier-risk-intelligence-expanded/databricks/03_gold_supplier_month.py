# Databricks notebook source
from pyspark.sql import functions as F
silver='/Volumes/your_catalog/your_schema/silver/orders/'
gold='/Volumes/your_catalog/your_schema/gold/supplier_monthly/'
df=spark.read.format('delta').load(silver)
metrics=(df.withColumn('month',F.date_format('order_date','yyyy-MM'))
 .groupBy('supplier_id','month').agg(F.count('*').alias('order_count'),
 F.sum('units_ordered').alias('total_units'),
 F.sum('defective_units').alias('defective_units'),
 F.sum('late_flag').alias('late_orders'),
 F.sum('delay_days').alias('total_delay_days'))
 .withColumn('defect_rate',F.col('defective_units')/F.col('total_units'))
 .withColumn('late_rate',F.col('late_orders')/F.col('order_count'))
 .withColumn('avg_delay_days',F.col('total_delay_days')/F.col('order_count')))
metrics.write.mode('overwrite').format('delta').save(gold)
