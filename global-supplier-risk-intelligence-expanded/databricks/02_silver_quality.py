# Databricks notebook source
# Example only; edit volume paths for your workspace.
from pyspark.sql import functions as F
from pyspark.sql.window import Window
bronze='/Volumes/your_catalog/your_schema/bronze/orders/'
silver='/Volumes/your_catalog/your_schema/silver/orders/'
rejects='/Volumes/your_catalog/your_schema/silver/rejected_orders/'
df=spark.read.format('delta').load(bronze)
casted=(df.withColumn('order_date',F.to_date('order_date'))
  .withColumn('units_ordered',F.col('units_ordered').cast('long'))
  .withColumn('defective_units',F.col('defective_units').cast('long'))
  .withColumn('late_flag',F.col('late_flag').cast('int'))
  .withColumn('delay_days',F.col('delay_days').cast('int')))
w=Window.partitionBy('order_id').orderBy(F.col('ingested_at').desc())
casted=casted.withColumn('_rank',F.row_number().over(w))
valid=(F.col('order_id').isNotNull() & F.col('supplier_id').isNotNull() &
  F.col('order_date').isNotNull() & (F.col('units_ordered')>0) &
  (F.col('defective_units')>=0) & (F.col('defective_units')<=F.col('units_ordered')) &
  F.col('late_flag').isin(0,1) & (F.col('delay_days')>=0) &
  (((F.col('late_flag')==0)&(F.col('delay_days')==0)) |
    ((F.col('late_flag')==1)&(F.col('delay_days')>0))) & (F.col('_rank')==1))
casted.filter(~valid).drop('_rank').write.mode('overwrite').format('delta').save(rejects)
casted.filter(valid).drop('_rank').write.mode('overwrite').format('delta').save(silver)
