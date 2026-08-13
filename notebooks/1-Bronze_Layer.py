# Databricks notebook source
# Let's import necessary libraries
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    DoubleType,
    IntegerType,
    DateType
)

# COMMAND ----------

# Let's define the sales schema and load the dataframe
sales_schema = StructType([
    StructField("sale_id", StringType(), True),
    StructField("store_id", DoubleType(), True),
    StructField("product_id", IntegerType(), True),
    StructField("sale_date", DateType(), True),
    StructField("quantity", IntegerType(), True),
    StructField("total_amount", DoubleType(), True)
])

df_sales = spark.read.csv(
    "/Volumes/test-catalog/retail_test/s3_volume/linkedIn_training_databricks/sales_data.csv",
    header=True,
    schema=sales_schema
)

# COMMAND ----------

# Let's define the sales schema and load the dataframe
store_schema = StructType([
    StructField("store_id", DoubleType(), True),
    StructField("store_region", StringType(), True),
    StructField("store_size", DoubleType(), True),
    StructField("open_date", DateType(), True)
])

df_store = spark.read.csv(
    "/Volumes/test-catalog/retail_test/s3_volume/linkedIn_training_databricks/store_data.csv",
    header=True,
    schema=store_schema
)


# COMMAND ----------

# Let's check the schemas and display the dataframes
df_sales.printSchema()
df_store.printSchema()

display(df_sales)
display(df_store)

# COMMAND ----------

# Let's count the records for each dataframe
print(f"Sales record: {df_sales.count()}")
print(f"Store record: {df_store.count()}")

# COMMAND ----------

df_sales\
    .write\
    .mode("overwrite")\
    .format("delta")\
    .save("/Volumes/linkedin_training/default/bronze/sales_data")

df_store\
    .write\
    .mode("overwrite")\
    .format("delta")\
    .save("/Volumes/linkedin_training/default/bronze/store_data")