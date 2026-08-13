# Databricks notebook source
combined_df = spark.read.format("delta").load("/Volumes/linkedin_training/default/silver/combined_sales/")

# COMMAND ----------

from pyspark.sql.functions import sum, round, col

# COMMAND ----------

# Let's aggregate sales and quantity by store and region

store_sales_qty = combined_df\
    .groupBy("store_id",  "store_region")\
    .agg(
        round(sum("total_amount"),2).alias("total_sales"),
        sum("quantity").alias("total_quantity")
    )
display(store_sales_qty)

# COMMAND ----------

from pyspark.sql import Window
from pyspark.sql.functions import row_number, col

# COMMAND ----------

# Let's rank total sales by store 
WindowSpec  = Window.orderBy(col("total_sales").desc())
store_sales_qty_rank = store_sales_qty.withColumn(
    "rank_store",
    row_number().over(WindowSpec)
)

display(store_sales_qty_rank)

# COMMAND ----------

# Let's find top 5 stores
top5_store = store_sales_qty_rank.filter(col("rank_store") <= 5)
display(top5_store)

# COMMAND ----------

# Let's aggregate sales and quantity by product
product_qty = combined_df\
    .groupBy("product_id")\
    .agg(       
        sum("quantity").alias("total_quantity")
    )
   
display(product_qty)

# COMMAND ----------

# Let's rank product by quantity sold 
WindowSpec  = Window.orderBy(col("total_quantity").desc())
product_qty_rank = product_qty.withColumn(
    "rank_product",
    row_number().over(WindowSpec)
)

display(product_qty_rank)

# COMMAND ----------

top5_products = product_qty_rank.filter(col("rank_product") <= 5)
display(top5_products)

# COMMAND ----------

# MAGIC %md
# MAGIC #####Save the final results in a Parquet file

# COMMAND ----------

# Persist Gold analytical results as Delta
top5_store.write \
    .format("delta") \
    .mode("overwrite") \
    .save("/Volumes/linkedin_training/default/gold/top5_stores")

top5_products.write \
    .format("delta") \
    .mode("overwrite") \
    .save("/Volumes/linkedin_training/default/gold/top5_products")

# COMMAND ----------

# Write the results to parquet
top5_store\
    .write\
    .mode("overwrite")\
    .parquet("/Volumes/linkedin_training/default/gold/top5_stores_parquet")

top5_products\
    .write\
    .mode("overwrite")\
    .parquet("/Volumes/linkedin_training/default/gold/top5_products_parquet")