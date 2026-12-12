# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # Fashion Retail Supply Chain — Medallion Data Pipeline
# MAGIC
# MAGIC End-to-end ingestion, validation, transformation and analytics using PySpark + Delta Lake.

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql import types as T
from pyspark.sql.window import Window

# COMMAND ----------

# Initialisation:
# Configure paths. 
CATALOG = spark.sql(
    "SELECT current_catalog()"
).first()[0]

INPUT_SCHEMA = "default"
VOLUME_NAME = "supply_chain_raw"

RAW_PATH = (
    f"/Volumes/{CATALOG}/"
    f"{INPUT_SCHEMA}/{VOLUME_NAME}"
)

BRONZE_SCHEMA = "supply_chain_bronze"
SILVER_SCHEMA = "supply_chain_silver"
GOLD_SCHEMA = "supply_chain_gold"

for schema in [
    BRONZE_SCHEMA,
    SILVER_SCHEMA,
    GOLD_SCHEMA
]:
    spark.sql(
        f"CREATE SCHEMA IF NOT EXISTS "
        f"`{CATALOG}`.`{schema}`"
    )

spark.sql(
    f"CREATE VOLUME IF NOT EXISTS "
    f"`{CATALOG}`.`{INPUT_SCHEMA}`.`{VOLUME_NAME}`"
)

print("Catalog:", CATALOG)
print("Raw data path:", RAW_PATH)

# COMMAND ----------

# Explicit schemas prevent unreliable type inference.
schemas = {
    "orders": T.StructType([
        T.StructField("Order_ID", T.StringType()),
        T.StructField("Product_ID", T.StringType()),
        T.StructField("Supplier_ID", T.StringType()),
        T.StructField("Order_Date", T.DateType()),
        T.StructField("Expected_Delivery_Date", T.DateType()),
        T.StructField("Actual_Delivery_Date", T.DateType()),
        T.StructField("Quantity_Ordered", T.IntegerType()),
        T.StructField("Order_Status", T.StringType()),
    ]),
    "inventory": T.StructType([
        T.StructField("Product_ID", T.StringType()),
        T.StructField("Warehouse", T.StringType()),
        T.StructField("Stock_On_Hand", T.IntegerType()),
        T.StructField("Reorder_Level", T.IntegerType()),
        T.StructField("Stock_Value_EUR", T.DoubleType()),
        T.StructField("Snapshot_Date", T.DateType()),
    ]),
    "products": T.StructType([
        T.StructField("Product_ID", T.StringType()),
        T.StructField("Product_Name", T.StringType()),
        T.StructField("Category", T.StringType()),
        T.StructField("Season", T.StringType()),
        T.StructField("Supplier_ID", T.StringType()),
        T.StructField("Unit_Cost_EUR", T.DoubleType()),
        T.StructField("Retail_Price_EUR", T.DoubleType()),
    ]),
    "suppliers": T.StructType([
        T.StructField("Supplier_ID", T.StringType()),
        T.StructField("Supplier_Name", T.StringType()),
        T.StructField("Country", T.StringType()),
        T.StructField("Standard_Lead_Time_Days", T.IntegerType()),
        T.StructField("Supplier_Rating", T.DoubleType()),
    ]),
}

# COMMAND ----------

# BRONZE: Data Ingestion:
# ingest source CSVs with source metadata; retain records as received.
# CSV headers are normalised to snake_case in the exported files below.
raw = {}
for name, schema in schemas.items():
    df = (spark.read
          .option("header", True)
          .option("mode", "PERMISSIVE")
          .schema(schema)
          .csv(f"{RAW_PATH}/{name}.csv"))
    df = (df.withColumn("_source_file", F.col("_metadata.file_path"))
            .withColumn("_ingested_at", F.current_timestamp()))
    raw[name] = df
    (df.write.format("delta").mode("overwrite")
       .option("overwriteSchema", "true")
       .saveAsTable(f"{CATALOG}.{BRONZE_SCHEMA}.{name}"))
    
    print(f"Bronze ingestion completed: {name}")

# COMMAND ----------

for name in raw:
    print(f"{name}: {raw[name].count()} rows")

# COMMAND ----------

# SILVER: Data Cleaning:
# standardise text, cast types (schema already applied), deduplicate by business key,
# and derive operational fields. Missing actual delivery dates are retained for open orders.
orders = raw["orders"].dropDuplicates(["Order_ID"])
orders = (orders
    .withColumn("Order_Status", F.initcap(F.trim("Order_Status")))
    .withColumn("Days_Late",
        F.when(F.col("Actual_Delivery_Date").isNotNull(),
               F.datediff("Actual_Delivery_Date", "Expected_Delivery_Date")))
    .withColumn("Is_Delivered", F.col("Actual_Delivery_Date").isNotNull())
    .withColumn("Is_Late",
        F.when(F.col("Actual_Delivery_Date").isNotNull(),
               F.col("Actual_Delivery_Date") > F.col("Expected_Delivery_Date"))
         .otherwise(F.lit(None).cast("boolean")))
    .withColumn("Order_Month", F.date_trunc("month", "Order_Date").cast("date")))

inventory = (raw["inventory"]
    .dropDuplicates(["Product_ID", "Warehouse", "Snapshot_Date"])
    .withColumn("Warehouse", F.trim("Warehouse"))
    .withColumn("Is_Below_Reorder",
        F.col("Stock_On_Hand") < F.col("Reorder_Level"))
    .withColumn("Stock_Coverage_Ratio",
        F.when(F.col("Reorder_Level") > 0,
               F.round(F.col("Stock_On_Hand") / F.col("Reorder_Level"), 2))))

products = raw["products"].dropDuplicates(["Product_ID"])
suppliers = raw["suppliers"].dropDuplicates(["Supplier_ID"])

silver = {
    "orders": orders,
    "inventory": inventory,
    "products": products,
    "suppliers": suppliers
}
for name, df in silver.items():
    (df.write.format("delta").mode("overwrite")
       .option("overwriteSchema", "true")
       .saveAsTable(f"{CATALOG}.{SILVER_SCHEMA}.{name}"))

# COMMAND ----------

# DATA QUALITY: 
# surface issues.
def count_rows(df):
    return df.count()

quality_checks = [
    ("orders_missing_actual_delivery_date",
     orders.filter(F.col("Actual_Delivery_Date").isNull()).count()),
    ("orders_duplicate_order_id",
     raw["orders"].count() - orders.count()),
    ("inventory_duplicate_business_key",
     raw["inventory"].count() - inventory.count()),
    ("orders_unknown_product_id",
     orders.join(products.select("Product_ID"), "Product_ID", "left_anti").count()),
    ("orders_unknown_supplier_id",
     orders.join(suppliers.select("Supplier_ID"), "Supplier_ID", "left_anti").count()),
    ("products_unknown_supplier_id",
     products.join(suppliers.select("Supplier_ID"), "Supplier_ID", "left_anti").count()),
    ("non_positive_order_quantity",
     orders.filter(F.col("Quantity_Ordered") <= 0).count()),
    ("negative_stock_or_stock_value",
     inventory.filter((F.col("Stock_On_Hand") < 0) |
                      (F.col("Stock_Value_EUR") < 0)).count()),
]
quality_df = spark.createDataFrame(quality_checks, ["check_name", "issue_count"])
quality_df = quality_df.withColumn("checked_at", F.current_timestamp())
quality_df.write.format("delta").mode("overwrite").saveAsTable(
    f"{CATALOG}.{SILVER_SCHEMA}.data_quality_results"
)
display(quality_df)

# COMMAND ----------

# GOLD 1: purchase-order performance by supplier.
order_supplier = (orders
    .join(products.select("Product_ID", "Product_Name", "Category"),
          "Product_ID", "left")
    .join(suppliers, "Supplier_ID", "left")
    .groupBy("Supplier_ID", "Supplier_Name", "Country")
    .agg(
        F.countDistinct("Order_ID").alias("purchase_order_count"),
        F.sum("Quantity_Ordered").alias("units_ordered"),
        F.sum(F.when(F.col("Is_Delivered"), 1).otherwise(0)).alias("delivered_orders"),
        F.avg(F.when(F.col("Is_Delivered"), F.col("Is_Late").cast("double"))).alias("late_order_rate"),
        F.avg("Days_Late").alias("average_days_late"),
        F.avg("Standard_Lead_Time_Days").alias("standard_lead_time_days"),
        F.avg("Supplier_Rating").alias("supplier_rating")
    ))
order_supplier.write.format("delta").mode("overwrite").saveAsTable(
    f"{CATALOG}.{GOLD_SCHEMA}.supplier_delivery_performance"
)

# COMMAND ----------

# GOLD 2: inventory health by product and warehouse.
inventory_health = (inventory
    .join(products, "Product_ID", "left")
    .join(suppliers.select("Supplier_ID", "Supplier_Name", "Country"),
          "Supplier_ID", "left")
    .withColumn("Inventory_Status",
        F.when(F.col("Stock_On_Hand") < F.col("Reorder_Level"), "Below Reorder Level")
         .otherwise("Healthy"))
    .select("Product_ID", "Product_Name", "Category", "Season",
            "Supplier_ID", "Supplier_Name", "Country", "Warehouse",
            "Stock_On_Hand", "Reorder_Level", "Stock_Value_EUR",
            "Snapshot_Date", "Stock_Coverage_Ratio", "Inventory_Status"))
inventory_health.write.format("delta").mode("overwrite").saveAsTable(
    f"{CATALOG}.{GOLD_SCHEMA}.inventory_health"
)

# COMMAND ----------

# GOLD 3: category-level purchasing and inventory summary.
category_summary = (orders
    .join(products.select("Product_ID", "Category", "Unit_Cost_EUR",
                          "Retail_Price_EUR"), "Product_ID", "left")
    .groupBy("Category")
    .agg(
        F.countDistinct("Order_ID").alias("purchase_order_count"),
        F.sum("Quantity_Ordered").alias("units_ordered"),
        F.round(F.sum(F.col("Quantity_Ordered") * F.col("Unit_Cost_EUR")), 2)
            .alias("ordered_cost_value_eur"),
        F.round(F.avg("Retail_Price_EUR"), 2).alias("average_retail_price_eur")
    ))
category_summary.write.format("delta").mode("overwrite").saveAsTable(
    f"{CATALOG}.{GOLD_SCHEMA}.category_purchase_summary"
)

# COMMAND ----------


# GOLD 4: order-level analytics mart for downstream BI tools.
order_mart = (
    orders
    .join(
        products.drop("Supplier_ID"),
        "Product_ID",
        "left"
    )
    .join(
        suppliers.select(
            "Supplier_ID",
            "Supplier_Name",
            "Country",
            "Standard_Lead_Time_Days"
        ),
        "Supplier_ID",
        "left"
    )
    .select(
        "Order_ID", "Order_Date", "Order_Month", "Product_ID",
        "Product_Name", "Category", "Season", "Supplier_ID",
        "Supplier_Name", "Country", "Quantity_Ordered",
        "Expected_Delivery_Date", "Actual_Delivery_Date",
        "Order_Status", "Days_Late", "Is_Delivered", "Is_Late",
        "Unit_Cost_EUR", "Retail_Price_EUR"
    )
)

order_mart.write.format("delta").mode("overwrite").saveAsTable(
    f"{CATALOG}.{GOLD_SCHEMA}.order_analytics"
)


# COMMAND ----------

# Quick validation of Gold artifacts.
for table in [
    "supplier_delivery_performance",
    "inventory_health",
    "category_purchase_summary",
    "order_analytics"
]:
    print(table, spark.table(f"{CATALOG}.{GOLD_SCHEMA}.{table}").count())

# COMMAND ----------

print("Catalog:", CATALOG)

spark.sql(f"SHOW TABLES IN {CATALOG}.{GOLD_SCHEMA}").show(
    truncate=False
)

# COMMAND ----------

order_mart = spark.table(
    f"{CATALOG}.{GOLD_SCHEMA}.order_analytics"
)

print("Row count:", order_mart.count())

order_mart.printSchema()

display(order_mart.limit(10))

# COMMAND ----------

display(
    order_mart.groupBy("Order_Status")
    .count()
    .orderBy("count", ascending=False)
)

# COMMAND ----------

display(
    order_mart.filter("Is_Late = true")
    .select(
        "Order_ID",
        "Supplier_Name",
        "Product_Name",
        "Expected_Delivery_Date",
        "Actual_Delivery_Date",
        "Days_Late"
    )
    .orderBy("Days_Late", ascending=False)
)

# COMMAND ----------

category_purchase_summary = spark.table(
    f"{CATALOG}.{GOLD_SCHEMA}.category_purchase_summary"
)

print("Row count:", category_purchase_summary.count())

category_purchase_summary.printSchema()

display(category_purchase_summary)

# COMMAND ----------

inventory_health = spark.table(
    f"{CATALOG}.{GOLD_SCHEMA}.inventory_health"
)

print("Row count:", inventory_health.count())

inventory_health.printSchema()

display(inventory_health)

# COMMAND ----------

supplier_delivery_performance = spark.table(
    f"{CATALOG}.{GOLD_SCHEMA}.supplier_delivery_performance"
)

print("Row count:", supplier_delivery_performance.count())

supplier_delivery_performance.printSchema()

display(supplier_delivery_performance)