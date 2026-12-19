# Databricks notebook source
print("Enterprise Retail Sales & Inventory Lakehouse")
print("Silver Layer - PySpark Transformation")

# COMMAND ----------

spark.version

# COMMAND ----------

spark.sql("SHOW CATALOGS").show(truncate=False)

# COMMAND ----------

spark.sql("SHOW SCHEMAS IN workspace").show(truncate=False)

# COMMAND ----------

spark.sql("SHOW TABLES IN workspace.default").show(truncate=False)

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE VOLUME IF NOT EXISTS workspace.default.retail_raw;

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW VOLUMES IN workspace.default;

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW VOLUMES IN workspace.default;

# COMMAND ----------

volume_path = "/Volumes/workspace/default/retail_raw/"

display(dbutils.fs.ls(volume_path))

# COMMAND ----------

sales_path = "/Volumes/workspace/default/retail_raw/retail_sales_ml_apl.csv"

sales_df = spark.read.option("header", True).option("inferSchema", True).csv(sales_path)

print("Sales Rows:", sales_df.count())
print("Sales Columns:", len(sales_df.columns))

display(sales_df.limit(5))

# COMMAND ----------

inventory_path = "/Volumes/workspace/default/retail_raw/retail_inventory_ml_apl.csv"

inventory_df = spark.read.option("header", True).option("inferSchema", True).csv(inventory_path)

print("Inventory Rows:", inventory_df.count())
print("Inventory Columns:", len(inventory_df.columns))

display(inventory_df.limit(5))


# COMMAND ----------

print("SALES SCHEMA")
sales_df.printSchema()

print("INVENTORY SCHEMA")
inventory_df.printSchema()

# COMMAND ----------

import re

def standardize_columns(df):
    for old_name in df.columns:
        new_name = re.sub(
            r'[^a-zA-Z0-9]+',
            '_',
            old_name.strip()
        ).strip('_').lower()

        df = df.withColumnRenamed(old_name, new_name)

    return df

sales_silver = standardize_columns(sales_df)
inventory_silver = standardize_columns(inventory_df)

print("Sales columns:", sales_silver.columns)
print("Inventory columns:", inventory_silver.columns)

# COMMAND ----------

print("Sales duplicate rows:", sales_silver.count() - sales_silver.dropDuplicates().count())

print("Inventory duplicate rows:", inventory_silver.count() - inventory_silver.dropDuplicates().count())

# COMMAND ----------

from pyspark.sql.functions import col, sum, when

def null_audit(df, dataset_name):
    print(f"\n{dataset_name} NULL AUDIT")

    result = df.select([
        sum(when(col(c).isNull(), 1).otherwise(0)).alias(c)
        for c in df.columns
    ])

    display(result)

null_audit(sales_silver, "SALES")
null_audit(inventory_silver, "INVENTORY")

# COMMAND ----------

null_audit(inventory_silver, "INVENTORY")

# COMMAND ----------

from pyspark.sql.functions import col, sum, when

print("SALES NEGATIVE VALUES")

sales_silver.select(
    sum(when(col("qty_sold") < 0, 1).otherwise(0)).alias("negative_qty"),
    sum(when(col("sales_amount") < 0, 1).otherwise(0)).alias("negative_sales"),
    sum(when(col("cogs") < 0, 1).otherwise(0)).alias("negative_cogs")
).show()

print("INVENTORY NEGATIVE VALUES")

inventory_silver.select(
    sum(when(col("qty_on_hand") < 0, 1).otherwise(0)).alias("negative_stock"),
    sum(when(col("stocks_selling_amount") < 0, 1).otherwise(0)).alias("negative_selling_amount"),
    sum(when(col("cost_of_stocks") < 0, 1).otherwise(0)).alias("negative_stock_cost")
).show()

# COMMAND ----------

from pyspark.sql.functions import col

sales_silver.groupBy("is_return").count().show()

sales_silver.filter(
    (col("sales_amount") < 0) &
    (col("is_return") != 1)
).count()

# COMMAND ----------

print(
    "Negative sales without return flag:",
    sales_silver.filter(
        (col("sales_amount") < 0) &
        (col("is_return") != 1)
    ).count()
)

# COMMAND ----------

from pyspark.sql.functions import when, col

sales_silver = sales_silver.withColumn(
    "transaction_type",
    when(col("is_return") == 1, "RETURN").otherwise("SALE")
)

sales_silver.groupBy("transaction_type").count().show()

# COMMAND ----------

sales_silver = sales_silver.withColumn(
    "net_sales_amount",
    col("sales_amount")
)

display(
    sales_silver.select(
        "transaction_type",
        "sales_amount",
        "net_sales_amount"
    ).limit(10)
)

# COMMAND ----------

from pyspark.sql.functions import when, col

inventory_silver = inventory_silver.withColumn(
    "inventory_quality_status",
    when(
        (col("qty_on_hand") < 0) |
        (col("stocks_selling_amount") < 0) |
        (col("cost_of_stocks") < 0) |
        (col("stock_unit_selling_price") < 0) |
        (col("stock_unit_cost_price") < 0),
        "REVIEW_REQUIRED"
    ).otherwise("VALID")
)

inventory_silver.groupBy("inventory_quality_status").count().show()

# COMMAND ----------

from pyspark.sql.functions import col, when, sum

inventory_silver.select(
    sum(when(col("start_date").isNull(), 1).otherwise(0)).alias("missing_start_date"),
    sum(when(col("end_date").isNull(), 1).otherwise(0)).alias("missing_end_date"),
    sum(when(col("end_date") < col("start_date"), 1).otherwise(0)).alias("invalid_date_range")
).show()

# COMMAND ----------

spark.sql("""
CREATE VOLUME IF NOT EXISTS workspace.default.retail_silver
""")

print("Silver volume created successfully")

# COMMAND ----------

sales_silver_path = "/Volumes/workspace/default/retail_silver/sales"

sales_silver.write \
    .format("delta") \
    .mode("overwrite") \
    .save(sales_silver_path)

print("Sales Silver Delta table saved successfully")

# COMMAND ----------

inventory_silver_path = "/Volumes/workspace/default/retail_silver/inventory"

inventory_silver.write \
    .format("delta") \
    .mode("overwrite") \
    .save(inventory_silver_path)

print("Inventory Silver Delta data saved successfully")

# COMMAND ----------

display(dbutils.fs.ls("/Volumes/workspace/default/retail_silver/"))

# COMMAND ----------

sales_delta = spark.read.format("delta").load(
    "/Volumes/workspace/default/retail_silver/sales"
)

inventory_delta = spark.read.format("delta").load(
    "/Volumes/workspace/default/retail_silver/inventory"
)

print("Sales Silver Rows:", sales_delta.count())
print("Inventory Silver Rows:", inventory_delta.count())

# COMMAND ----------

spark.sql("""
CREATE VOLUME IF NOT EXISTS workspace.default.retail_gold
""")

print("Gold volume created successfully")

# COMMAND ----------

from pyspark.sql.functions import (
    year, month, sum, count, round, col
)

monthly_sales = (
    sales_delta
    .filter(col("transaction_type") == "SALE")
    .groupBy(
        year("transaction_date").alias("sales_year"),
        month("transaction_date").alias("sales_month")
    )
    .agg(
        round(sum("sales_amount"), 2).alias("total_sales"),
        round(sum("cogs"), 2).alias("total_cogs"),
        sum("qty_sold").alias("total_quantity"),
        count("*").alias("total_transactions")
    )
    .orderBy("sales_year", "sales_month")
)

display(monthly_sales)

# COMMAND ----------

monthly_sales_path = "/Volumes/workspace/default/retail_gold/monthly_sales"

monthly_sales.write \
    .format("delta") \
    .mode("overwrite") \
    .save(monthly_sales_path)

print("Gold Monthly Sales Delta saved successfully")

# COMMAND ----------

from pyspark.sql.functions import sum, count, round, col

store_performance = (
    sales_delta
    .filter(col("transaction_type") == "SALE")
    .groupBy("store")
    .agg(
        round(sum("sales_amount"), 2).alias("total_sales"),
        round(sum("cogs"), 2).alias("total_cogs"),
        sum("qty_sold").alias("total_quantity"),
        count("*").alias("total_transactions")
    )
    .orderBy(col("total_sales").desc())
)

display(store_performance)

# COMMAND ----------

store_performance_path = "/Volumes/workspace/default/retail_gold/store_performance"

store_performance.write \
    .format("delta") \
    .mode("overwrite") \
    .save(store_performance_path)

print("Gold Store Performance Delta saved successfully")

# COMMAND ----------

product_performance = (
    sales_delta
    .filter(col("transaction_type") == "SALE")
    .groupBy("product_no", "product_description", "product_category")
    .agg(
        round(sum("sales_amount"), 2).alias("total_sales"),
        round(sum("cogs"), 2).alias("total_cogs"),
        sum("qty_sold").alias("total_quantity"),
        count("*").alias("total_transactions")
    )
    .orderBy(col("total_sales").desc())
)

display(product_performance.limit(20))

# COMMAND ----------


product_performance_path = "/Volumes/workspace/default/retail_gold/product_performance"

product_performance.write \
    .format("delta") \
    .mode("overwrite") \
    .save(product_performance_path)

print("Gold Product Performance Delta saved successfully")

# COMMAND ----------

inventory_summary = (
    inventory_delta
    .groupBy("store", "product_category")
    .agg(
        sum("qty_on_hand").alias("total_stock_quantity"),
        round(sum("stocks_selling_amount"), 2).alias("total_stock_selling_value"),
        round(sum("cost_of_stocks"), 2).alias("total_stock_cost"),
        count("*").alias("inventory_records")
    )
    .orderBy("store", "product_category")
)

display(inventory_summary.limit(20))

# COMMAND ----------

inventory_summary_path = "/Volumes/workspace/default/retail_gold/inventory_summary"

inventory_summary.write \
    .format("delta") \
    .mode("overwrite") \
    .save(inventory_summary_path)

print("Gold Inventory Summary Delta saved successfully")

# COMMAND ----------

display(dbutils.fs.ls("/Volumes/workspace/default/retail_gold/"))

# COMMAND ----------

gold_paths = {
    "Monthly Sales": "/Volumes/workspace/default/retail_gold/monthly_sales",
    "Store Performance": "/Volumes/workspace/default/retail_gold/store_performance",
    "Product Performance": "/Volumes/workspace/default/retail_gold/product_performance",
    "Inventory Summary": "/Volumes/workspace/default/retail_gold/inventory_summary"
}

for name, path in gold_paths.items():
    df = spark.read.format("delta").load(path)
    print(name, "Rows:", df.count())

# COMMAND ----------

sales_delta.createOrReplaceTempView("sales")
inventory_delta.createOrReplaceTempView("inventory")

print("Sales and Inventory SQL views created successfully")

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     YEAR(transaction_date) AS sales_year,
# MAGIC     MONTH(transaction_date) AS sales_month,
# MAGIC     ROUND(SUM(sales_amount), 2) AS total_sales,
# MAGIC     ROUND(SUM(cogs), 2) AS total_cogs,
# MAGIC     ROUND(SUM(sales_amount) - SUM(cogs), 2) AS sales_less_cogs
# MAGIC FROM sales
# MAGIC WHERE transaction_type = 'SALE'
# MAGIC GROUP BY
# MAGIC     YEAR(transaction_date),
# MAGIC     MONTH(transaction_date)
# MAGIC ORDER BY
# MAGIC     sales_year,
# MAGIC     sales_month;

# COMMAND ----------

# MAGIC %sql
# MAGIC WITH monthly_sales AS (
# MAGIC     SELECT
# MAGIC         YEAR(transaction_date) AS sales_year,
# MAGIC         MONTH(transaction_date) AS sales_month,
# MAGIC         SUM(sales_amount) AS total_sales
# MAGIC     FROM sales
# MAGIC     WHERE transaction_type = 'SALE'
# MAGIC     GROUP BY
# MAGIC         YEAR(transaction_date),
# MAGIC         MONTH(transaction_date)
# MAGIC ),
# MAGIC sales_growth AS (
# MAGIC     SELECT
# MAGIC         sales_year,
# MAGIC         sales_month,
# MAGIC         ROUND(total_sales, 2) AS total_sales,
# MAGIC         ROUND(
# MAGIC             LAG(total_sales) OVER (
# MAGIC                 ORDER BY sales_year, sales_month
# MAGIC             ), 2
# MAGIC         ) AS previous_month_sales
# MAGIC     FROM monthly_sales
# MAGIC )
# MAGIC SELECT
# MAGIC     sales_year,
# MAGIC     sales_month,
# MAGIC     total_sales,
# MAGIC     previous_month_sales,
# MAGIC     ROUND(
# MAGIC         ((total_sales - previous_month_sales)
# MAGIC         / previous_month_sales) * 100, 2
# MAGIC     ) AS mom_growth_percentage
# MAGIC FROM sales_growth
# MAGIC ORDER BY sales_year, sales_month;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     product_no,
# MAGIC     product_description,
# MAGIC     product_category,
# MAGIC     ROUND(SUM(sales_amount), 2) AS total_sales,
# MAGIC     SUM(qty_sold) AS total_quantity,
# MAGIC     COUNT(*) AS total_transactions
# MAGIC FROM sales
# MAGIC WHERE transaction_type = 'SALE'
# MAGIC GROUP BY
# MAGIC     product_no,
# MAGIC     product_description,
# MAGIC     product_category
# MAGIC ORDER BY total_sales DESC
# MAGIC LIMIT 10;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     store,
# MAGIC     ROUND(SUM(sales_amount), 2) AS total_sales,
# MAGIC     ROUND(SUM(cogs), 2) AS total_cogs,
# MAGIC     SUM(qty_sold) AS total_quantity,
# MAGIC     RANK() OVER (
# MAGIC         ORDER BY SUM(sales_amount) DESC
# MAGIC     ) AS sales_rank
# MAGIC FROM sales
# MAGIC WHERE transaction_type = 'SALE'
# MAGIC GROUP BY store
# MAGIC ORDER BY sales_rank;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     store,
# MAGIC     COUNT(*) AS total_transactions,
# MAGIC     SUM(CASE WHEN is_return = 1 THEN 1 ELSE 0 END) AS return_transactions,
# MAGIC     ROUND(
# MAGIC         SUM(CASE WHEN is_return = 1 THEN 1 ELSE 0 END)
# MAGIC         * 100.0 / COUNT(*), 2
# MAGIC     ) AS return_rate_percentage,
# MAGIC     ROUND(
# MAGIC         SUM(CASE WHEN is_return = 1 THEN ABS(sales_amount) ELSE 0 END), 2
# MAGIC     ) AS returned_sales_value
# MAGIC FROM sales
# MAGIC GROUP BY store
# MAGIC ORDER BY return_rate_percentage DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     store,
# MAGIC     COUNT(*) AS inventory_records,
# MAGIC     SUM(qty_on_hand) AS total_stock_quantity,
# MAGIC     ROUND(SUM(stocks_selling_amount), 2) AS stock_selling_value,
# MAGIC     ROUND(SUM(cost_of_stocks), 2) AS stock_cost_value,
# MAGIC     ROUND(
# MAGIC         SUM(stocks_selling_amount) - SUM(cost_of_stocks), 2
# MAGIC     ) AS stock_value_difference
# MAGIC FROM inventory
# MAGIC WHERE inventory_quality_status = 'VALID'
# MAGIC GROUP BY store
# MAGIC ORDER BY stock_selling_value DESC;

# COMMAND ----------

print("Completed SQL Analytics:")
print("1. Monthly Sales Performance")
print("2. Month-over-Month Growth")
print("3. Top 10 Products")
print("4. Store Performance Ranking")
print("5. Store-wise Return Rate")
print("6. Store-wise Inventory Valuation")

# COMMAND ----------

