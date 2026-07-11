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
TARGET_TABLE = "gold_discount_analysis"


print(f"Starting Gold transformation: {SOURCE_TABLE} -> {TARGET_TABLE}")


orders_df = spark.table(SOURCE_TABLE)


delivered_orders = (
    orders_df
    .filter(F.col("order_status") == "DELIVERED")
)


gold_discount_analysis = (
    delivered_orders
    .groupBy("order_date")
    .agg(
        F.countDistinct("order_id").alias("total_orders"),

        F.countDistinct(
            F.when(
                F.col("discount_amount") > 0,
                F.col("order_id")
            )
        ).alias("discounted_orders"),

        F.sum("order_amount").alias("gross_sales"),

        F.sum("discount_amount").alias("total_discount")
    )
    .withColumn(
        "net_sales",
        F.col("gross_sales") - F.col("total_discount")
    )
    .withColumn(
        "discounted_order_percentage",
        F.when(
            F.col("total_orders") > 0,
            F.col("discounted_orders") / F.col("total_orders")
        ).otherwise(F.lit(0))
    )
    .withColumn(
        "discount_percentage_of_sales",
        F.when(
            F.col("gross_sales") > 0,
            F.col("total_discount") / F.col("gross_sales")
        ).otherwise(F.lit(0))
    )
    .orderBy("order_date")
)


(
    gold_discount_analysis.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(TARGET_TABLE)
)


print("--------------------------------------------------")
print("Gold Discount Analysis")
print("--------------------------------------------------")
print(f"Delivered orders count : {delivered_orders.count()}")
print(f"Gold rows count        : {gold_discount_analysis.count()}")
print(f"{TARGET_TABLE} created successfully")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
