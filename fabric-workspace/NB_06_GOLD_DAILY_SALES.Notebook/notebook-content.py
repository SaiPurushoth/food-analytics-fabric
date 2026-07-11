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


SOURCE_TABLE = "silver_orders"
TARGET_TABLE = "gold_daily_sales"


print(f"Starting Gold transformation: {SOURCE_TABLE} -> {TARGET_TABLE}")


orders_df = spark.table(SOURCE_TABLE)


delivered_orders = (
    orders_df
    .filter(F.col("order_status") == "DELIVERED")
)


gold_daily_sales = (
    delivered_orders
    .groupBy("order_date")
    .agg(
        F.countDistinct("order_id").alias("total_orders"),
        F.countDistinct("customer_id").alias("unique_customers"),
        F.countDistinct("restaurant_id").alias("active_restaurants"),
        F.sum("quantity").alias("total_items_sold"),
        F.sum("order_amount").alias("gross_order_value"),
        F.sum("discount_amount").alias("total_discount"),
    )
    .withColumn(
        "net_sales",
        F.col("gross_order_value") - F.col("total_discount")
    )
    .withColumn(
        "average_order_value",
        F.when(
            F.col("total_orders") > 0,
            F.col("net_sales") / F.col("total_orders")
        ).otherwise(F.lit(0))
    )
    .orderBy("order_date")
)


(
    gold_daily_sales.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(TARGET_TABLE)
)


source_count = orders_df.count()
delivered_count = delivered_orders.count()
target_count = gold_daily_sales.count()


print("--------------------------------------------------")
print("Gold Daily Sales Summary")
print("--------------------------------------------------")
print(f"Silver orders count    : {source_count}")
print(f"Delivered orders count : {delivered_count}")
print(f"Gold rows count        : {target_count}")
print(f"{TARGET_TABLE} created successfully")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
