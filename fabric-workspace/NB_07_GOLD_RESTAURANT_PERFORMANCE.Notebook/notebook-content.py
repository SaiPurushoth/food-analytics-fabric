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
RESTAURANTS_TABLE = "silver_restaurants"
TARGET_TABLE = "gold_restaurant_performance"


print(
    f"Starting Gold transformation: "
    f"{ORDERS_TABLE} + {RESTAURANTS_TABLE} -> {TARGET_TABLE}"
)


orders_df = spark.table(ORDERS_TABLE)

restaurants_df = spark.table(RESTAURANTS_TABLE)


restaurant_orders = (
    orders_df.alias("o")
    .join(
        restaurants_df.alias("r"),
        on="restaurant_id",
        how="left"
    )
)


gold_restaurant_performance = (
    restaurant_orders
    .groupBy(
        "restaurant_id",
        "restaurant_name",
        "city",
        "cuisine",
        "rating"
    )
    .agg(
        F.countDistinct("order_id").alias("total_orders"),

        F.countDistinct(
            F.when(
                F.col("order_status") == "DELIVERED",
                F.col("order_id")
            )
        ).alias("delivered_orders"),

        F.countDistinct(
            F.when(
                F.col("order_status") == "CANCELLED",
                F.col("order_id")
            )
        ).alias("cancelled_orders"),

        F.countDistinct(
            F.when(
                F.col("order_status") == "PENDING",
                F.col("order_id")
            )
        ).alias("pending_orders"),

        F.sum(
            F.when(
                F.col("order_status") == "DELIVERED",
                F.col("order_amount")
            ).otherwise(F.lit(0))
        ).alias("gross_sales"),

        F.sum(
            F.when(
                F.col("order_status") == "DELIVERED",
                F.col("discount_amount")
            ).otherwise(F.lit(0))
        ).alias("discount_given"),

        F.sum(
            F.when(
                F.col("order_status") == "DELIVERED",
                F.col("quantity")
            ).otherwise(F.lit(0))
        ).alias("total_items_sold")
    )
    .withColumn(
        "net_sales",
        F.col("gross_sales") - F.col("discount_given")
    )
    .withColumn(
        "average_order_value",
        F.when(
            F.col("delivered_orders") > 0,
            F.col("net_sales") / F.col("delivered_orders")
        ).otherwise(F.lit(0))
    )
    .withColumn(
        "cancellation_rate",
        F.when(
            F.col("total_orders") > 0,
            F.col("cancelled_orders") / F.col("total_orders")
        ).otherwise(F.lit(0))
    )
    .orderBy(F.col("net_sales").desc())
)


(
    gold_restaurant_performance.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(TARGET_TABLE)
)


print("--------------------------------------------------")
print("Gold Restaurant Performance Summary")
print("--------------------------------------------------")
print(f"Source orders count : {orders_df.count()}")
print(f"Restaurant count    : {restaurants_df.count()}")
print(f"Gold rows count     : {gold_restaurant_performance.count()}")
print(f"{TARGET_TABLE} created successfully")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
