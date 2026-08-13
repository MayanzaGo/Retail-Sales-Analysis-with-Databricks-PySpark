# Databricks notebook source
from pyspark.sql.functions import col, count, when,avg
from functools import reduce

# COMMAND ----------

# MAGIC %md
# MAGIC #### Data Cleaning

# COMMAND ----------

# Let's read the dataframes
df_sales = spark.read.format("delta").load("/Volumes/linkedin_training/default/bronze/sales_data/")
df_store = spark.read.format("delta").load("/Volumes/linkedin_training/default/bronze/store_data/")

# COMMAND ----------

# Lets' find all columns that have missing values in the sales dataframe
condition = [col(c).isNull () for c in df_sales.columns]

display(df_sales.filter(reduce(lambda a, b: a | b, condition)))

# COMMAND ----------

# Let's count the number of null values in each column of the sales dataframe
display(
    df_sales.select(
    [
    count(when(col(c).isNull(), c)).alias(c) for c in df_sales.columns
    ]
)
)

# COMMAND ----------

# Let's count the number of null values in each column of the store dataframe
condition = [col(c).isNull() for c in df_store.columns]
display(df_store.filter(reduce(lambda a, b : a | b, condition)))

# COMMAND ----------

# Let's count the number of null values in each column of the store dataframe
display(
    df_store.select (
[count(when(col(c).isNull(), c)).alias(c) for c in df_store.columns]
)
    )

# COMMAND ----------

# Let's drop duplicates if any
df_sales = df_sales.dropDuplicates()
df_store = df_store.dropDuplicates()


# COMMAND ----------

# Let's filter out rows with null values  
df_sales = df_sales.filter(
    df_sales["sale_id"].isNotNull() &
    df_sales["sale_date"].isNotNull() &
    df_sales["store_id"].isNotNull()
    )

display(df_sales)

# COMMAND ----------

# Let's filter out rows with negative values in quantity and total_amount for sales dataframe 
df_sales = df_sales.filter((col("quantity") > 0) & (col("total_amount") > 0))
display(df_sales)

# COMMAND ----------

# Let's filter out rows with null values in store_id and open_date columns for store dataframe
df_store = df_store.filter(
    df_store["store_id"].isNotNull()&
    df_store["open_date"].isNotNull()
    )
# Let's get the average store size value then replace null values with the average value
avg_store_size = df_store.select(avg("store_size")).first()[0]
df_store = df_store.fillna(
    {"store_size": avg_store_size}
    )

display(df_store)


# COMMAND ----------

# Let's check our cleaned dataframes
display(df_sales)
display(df_store)

# COMMAND ----------


# Let's check the number of rows and schema 
print("Sales rows:", df_sales.count())
print("Store rows:", df_store.count())

df_sales.printSchema()
df_store.printSchema()

# Let's check if there are any null values in the cleaned dataframes
display(
    df_sales.select([
        count(when(col(c).isNull(), c)).alias(c)
        for c in df_sales.columns
    ])
)

display(
    df_store.select([
        count(when(col(c).isNull(), c)).alias(c)
        for c in df_store.columns
    ])
)

# Let's check if there are any negative values in the cleaned dataframes
display(
    df_sales.filter(
        (col("quantity") <= 0) |
        (col("total_amount") <= 0)
    )
)


# COMMAND ----------

# MAGIC %md
# MAGIC #### Data Transformation

# COMMAND ----------

# Let's join the two dataframes
combined_df = df_sales.join(df_store, on ="store_id", how = "inner")
display(combined_df)

# COMMAND ----------

# Let's import the required functions
from pyspark.sql.functions import year,round

# COMMAND ----------

# Let's check if there are any negative values on store_size in the combined dataframe
display(
    combined_df.filter(
        col("store_size") <= 0
    )
)

# COMMAND ----------

# Let's  add new columns sale_per_sqf an sale_year on the combined dataframe
combined_df = combined_df.withColumns(
    {
    "sale_per_sqft": round(col("total_amount") / col("store_size"), 2),
    "sale_year": year(col("sale_date"))
    }
    )
display(combined_df)

# COMMAND ----------

print("Sales before join:", df_sales.count())
print("Rows after join:", combined_df.count())

# COMMAND ----------

# Persist the Silver dataset as Delta for downstream Gold processing
combined_df.write \
    .format("delta") \
    .mode("overwrite") \
    .save(
        "/Volumes/linkedin_training/default/silver/combined_sales"
    )