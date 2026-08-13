# Retail Sales Analysis with Databricks & PySpark

## 📌 Project Overview

This project implements an end-to-end **retail sales data engineering pipeline using Databricks and PySpark**.

The objective is to process retail sales and store data, apply data-quality and transformation rules, generate business-level analytics, and persist the results using **Delta Lake and Parquet**.

The project follows the **Medallion Architecture**:

**Bronze → Silver → Gold**

This project demonstrates practical data engineering skills including data ingestion, explicit schema definition, data-quality validation, deduplication, data transformation, joins, aggregations, window functions, Delta Lake, and Parquet.

---

## 🎯 Business Objective

The objective is to analyze retail sales data to identify store and product performance and generate useful business metrics.

The pipeline answers questions such as:

* Which stores generate the highest total sales?
* Which products have the highest quantity sold?
* How do stores perform across regions?
* What is the sales performance relative to store size?

---

## 📊 Dataset

The project uses two CSV datasets.

### Sales Data

The sales dataset contains information such as:

* `sale_id`
* `store_id`
* `product_id`
* `sale_date`
* `quantity`
* `total_amount`

### Store Data

The store dataset contains information such as:

* `store_id`
* `store_region`
* `store_size`
* `open_date`

The datasets are loaded into Databricks using Spark and persisted as Delta data in the Bronze layer.

> **Note:** The source datasets are not included in this repository if redistribution is not permitted. The notebooks can be adapted to work with equivalent CSV files using the same schema.

---

# 🏗️ Architecture

The project follows a three-layer Medallion Architecture.

```text
                         CSV SOURCE FILES
                              │
                ┌─────────────┴─────────────┐
                │                           │
          sales_data.csv              store_data.csv
                │                           │
                └─────────────┬─────────────┘
                              ▼
                    ┌──────────────────┐
                    │  BRONZE LAYER    │
                    │                  │
                    │ Raw ingestion    │
                    │ Explicit schema  │
                    │ Delta Lake       │
                    └────────┬─────────┘
                             │
                             ▼
                    ┌──────────────────┐
                    │  SILVER LAYER    │
                    │                  │
                    │ Data cleaning    │
                    │ Validation       │
                    │ Deduplication    │
                    │ Type handling    │
                    │ Join             │
                    │ Derived columns  │
                    │ Delta Lake       │
                    └────────┬─────────┘
                             │
                             ▼
                    ┌──────────────────┐
                    │   GOLD LAYER     │
                    │                  │
                    │ Aggregations     │
                    │ Window functions │
                    │ Ranking          │
                    │ Top 5 stores     │
                    │ Top 5 products   │
                    │ Delta + Parquet  │
                    └──────────────────┘
```

---

# 🥉 Bronze Layer

The Bronze layer is responsible for ingesting the source data and preserving it in a persistent format.

### Sales ingestion

An explicit Spark schema is defined for the sales dataset:

```python
sales_schema = StructType([
    StructField("sale_id", StringType(), True),
    StructField("store_id", DoubleType(), True),
    StructField("product_id", IntegerType(), True),
    StructField("sale_date", DateType(), True),
    StructField("quantity", IntegerType(), True),
    StructField("total_amount", DoubleType(), True)
])
```

### Store ingestion

```python
store_schema = StructType([
    StructField("store_id", DoubleType(), True),
    StructField("store_region", StringType(), True),
    StructField("store_size", DoubleType(), True),
    StructField("open_date", DateType(), True)
])
```

The datasets are then persisted as Delta:

```text
/Volumes/linkedin_training/default/bronze/sales_data
/Volumes/linkedin_training/default/bronze/store_data
```

### Why Delta?

Using Delta between pipeline layers provides a persistent and reliable interface between notebooks and allows downstream processing to operate independently of the original CSV files.

---

# 🥈 Silver Layer

The Silver layer performs data cleaning, validation, standardization, enrichment, and joining.

## Data Quality

The pipeline checks for missing values in both datasets.

Null counts are calculated for each column to determine which fields require treatment.

### Duplicate handling

Duplicate records are removed using:

```python
df_sales = df_sales.dropDuplicates()
df_store = df_store.dropDuplicates()
```

### Sales validation

Sales records are filtered to remove records with missing required fields such as:

* `sale_id`
* `sale_date`
* `store_id`

Invalid sales values are also removed:

```python
df_sales = df_sales.filter(
    (col("quantity") > 0) &
    (col("total_amount") > 0)
)
```

### Store validation

Store records without a `store_id` or `open_date` are removed.

Missing `store_size` values are handled using the average valid store size.

### Data enrichment

The Sales and Store datasets are joined using `store_id`:

```python
combined_df = df_sales.join(
    df_store,
    on="store_id",
    how="inner"
)
```

Two additional columns are created:

### Sales per square foot

```python
sales_per_sqft = total_amount / store_size
```

### Sale year

The year is extracted from `sale_date`.

```python
sale_year = year(sale_date)
```

The enriched Silver dataset is persisted as Delta:

```text
/Volumes/linkedin_training/default/silver/combined_sales
```

This allows the Gold layer to read the Silver dataset directly rather than depending on Python DataFrame objects from another notebook.

---

# 🥇 Gold Layer

The Gold layer contains business-oriented aggregations and analytical outputs.

## Store Performance

Sales and quantity are aggregated by store and region:

```python
store_sales_qty = combined_df \
    .groupBy("store_id", "store_region") \
    .agg(
        round(sum("total_amount"), 2).alias("total_sales"),
        sum("quantity").alias("total_quantity")
    )
```

## Top 5 Stores

Spark window functions are used to rank stores according to total sales.

```python
WindowSpec = Window.orderBy(
    col("total_sales").desc()
)
```

The top five stores are then selected from the ranked results.

## Top 5 Products

Products are aggregated according to total quantity sold:

```python
product_qty = combined_df \
    .groupBy("product_id") \
    .agg(
        sum("quantity").alias("total_quantity")
    )
```

Window functions are then used to identify the highest-selling products by quantity.

---

# 💾 Data Storage

The Gold datasets are persisted as Delta:

```text
/Volumes/linkedin_training/default/gold/top5_stores
/Volumes/linkedin_training/default/gold/top5_products
```

The final results can also be exported as Parquet to satisfy downstream reporting or data-delivery requirements.

---

# 🛠️ Technologies Used

* **Databricks**
* **Apache Spark**
* **PySpark**
* **Delta Lake**
* **Unity Catalog Volumes**
* **Python**
* **Parquet**
* **Spark DataFrame API**
* **Spark SQL Functions**
* **Window Functions**

---

# 📁 Project Structure

```text
retail-sales-databricks/
│
├── README.md
│
├── notebooks/
│   ├── 01_Bronze_Layer
│   ├── 02_Silver_Layer
│   └── 03_Gold_Layer
│
├── data/
│   └── README.md
│
├── output/
│   ├── top5_stores/
│   └── top5_products/
│
└── docs/
    └── architecture.png
```

---

# 🔄 Pipeline Flow

```text
CSV
 │
 ▼
Bronze
 │
 ├── Explicit schema
 ├── Raw ingestion
 └── Delta
 │
 ▼
Silver
 │
 ├── Null handling
 ├── Duplicate removal
 ├── Data validation
 ├── Invalid-value filtering
 ├── Missing-value imputation
 ├── Join
 ├── Derived columns
 └── Delta
 │
 ▼
Gold
 │
 ├── Store aggregation
 ├── Product aggregation
 ├── Window functions
 ├── Ranking
 ├── Top 5 stores
 └── Top 5 products
 │
 ▼
Delta / Parquet
```

---

# 📈 Key Data Engineering Concepts Demonstrated

This project provided hands-on experience with:

### Data ingestion

Loading structured CSV data into Spark using explicit schemas.

### Data quality

Identifying and handling null values, duplicates, and invalid records.

### Schema management

Using explicit Spark schemas instead of relying exclusively on schema inference.

### Data transformation

Creating calculated columns and extracting information from date fields.

### Data integration

Joining sales and store datasets using a common business key.

### Distributed processing

Using PySpark DataFrame transformations and aggregations.

### Window functions

Ranking stores and products based on business metrics.

### Lakehouse architecture

Organizing data using Bronze, Silver, and Gold layers.

### Delta Lake

Persisting intermediate and analytical datasets in Delta format.

### Parquet

Exporting final analytical results in an efficient columnar format.

---

# 💡 Design Decisions

### Why use explicit schemas?

Schema inference is useful during exploration, but explicit schemas provide greater control and predictability in a production-oriented pipeline.

### Why use Delta between layers?

Delta provides a reliable persistent interface between pipeline stages. Each layer can be processed independently without relying on Python variables or notebook execution state.

### Why use `%run` selectively?

`%run` can be useful for reusable configuration or shared notebook logic. However, the Bronze → Silver → Gold data flow is based on persisted Delta datasets rather than passing DataFrame objects between notebooks.

### Why separate Silver and Gold?

The Silver layer focuses on creating clean, validated, enriched data that can be reused by downstream processes.

The Gold layer focuses on business-specific aggregations and analytical outputs.

---

# 🚀 Future Improvements

Potential improvements for a production implementation include:

* Add incremental data processing instead of full overwrites.
* Implement Delta `MERGE` for upsert scenarios.
* Add automated data-quality checks.
* Add logging and monitoring.
* Parameterize input and output paths using Databricks widgets.
* Orchestrate the notebooks using Databricks Workflows.
* Add automated testing for transformations.
* Add data-quality expectations.
* Connect the Gold layer to a BI tool such as Power BI or Tableau.
* Store the source data in Amazon S3 and integrate the pipeline with AWS services.

---

# 👤 Author

**Gael Mayanza-Ouamba**

Data Engineer | PySpark | Databricks | AWS | SQL | Python

This project was developed as part of my continued hands-on work building data engineering pipelines with Databricks and PySpark.
