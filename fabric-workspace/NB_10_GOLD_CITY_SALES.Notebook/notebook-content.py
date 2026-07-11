# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "97b8ea40-0860-45f0-8dbd-d844c0d262de",
# META       "default_lakehouse_name": "LH_FOOD_DEV",
# META       "default_lakehouse_workspace_id": "2fb60d3f-6925-4f1f-9f72-a1ed5d153619",
# META       "known_lakehouses": [
# META         {
# META           "id": "97b8ea40-0860-45f0-8dbd-d844c0d262de"
# META         }
# META       ]
# META     }
# META   }
# META }

# CELL ********************

# Welcome to your new notebook
# Type here in the cell editor to add code!
from pyspark.sql import functions as F


ORDERS_TABLE = "silver_orders"
CUSTOMERS_TABLE = "silver_customers"
RESTAURANTS_TABLE = "silver_restaurants"
TARGET_TABLE = "gold_city_sales"


print(
    f"Starting Gold transformation: "
    f"{ORDERS_TABLE} + {CUSTOMERS_TABLE} + {RESTAURANTS_TABLE} -> {TARGET_TABLE}"
)


# --------------------------------------------------
# Read source Silver tables
# --------------------------------------------------

orders_df = spark.table(ORDERS_TABLE)

customers_df = (
    spark.table(CUSTOMERS_TABLE)
    .select(
        "customer_id",
        F.col("city").alias("customer_city")
    )
)

restaurants_df = (
    spark.table(RESTAURANTS_TABLE)
    .select(
        "restaurant_id",
        F.col("city").alias("restaurant_city")
    )
)


# --------------------------------------------------
# Join orders with customer and restaurant city
# --------------------------------------------------

orders_with_city = (
    orders_df.alias("o")
    .join(
        customers_df.alias("c"),
        on="customer_id",
        how="left"
    )
    .join(
        restaurants_df.alias("r"),
        on="restaurant_id",
        how="left"
    )
)


# --------------------------------------------------
# Keep only delivered orders for sales metrics
# --------------------------------------------------

delivered_orders = (
    orders_with_city
    .filter(F.col("order_status") == "DELIVERED")
)


# --------------------------------------------------
# Build city-level sales summary
# --------------------------------------------------

gold_city_sales = (
    delivered_orders
    .groupBy(
        "order_date",
        "customer_city",
        "restaurant_city"
    )
    .agg(
        F.countDistinct("order_id").alias("total_orders"),
        F.countDistinct("customer_id").alias("unique_customers"),
        F.countDistinct("restaurant_id").alias("active_restaurants"),
        F.sum("quantity").alias("total_items_sold"),
        F.sum("order_amount").alias("gross_sales"),
        F.sum("discount_amount").alias("total_discount")
    )
    .withColumn(
        "net_sales",
        F.col("gross_sales") - F.col("total_discount")
    )
    .withColumn(
        "average_order_value",
        F.when(
            F.col("total_orders") > 0,
            F.col("net_sales") / F.col("total_orders")
        ).otherwise(F.lit(0))
    )
    .withColumn(
        "same_city_order_flag",
        F.when(
            F.col("customer_city") == F.col("restaurant_city"),
            F.lit("SAME_CITY")
        ).otherwise(F.lit("DIFFERENT_CITY"))
    )
    .orderBy(
        "order_date",
        "customer_city",
        "restaurant_city"
    )
)


# --------------------------------------------------
# Write Gold table
# --------------------------------------------------

(
    gold_city_sales.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(TARGET_TABLE)
)


# --------------------------------------------------
# Print summary
# --------------------------------------------------

print("--------------------------------------------------")
print("Gold City Sales Summary")
print("--------------------------------------------------")
print(f"Silver orders count        : {orders_df.count()}")
print(f"Delivered orders count     : {delivered_orders.count()}")
print(f"Gold city sales row count  : {gold_city_sales.count()}")
print(f"{TARGET_TABLE} created successfully")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
