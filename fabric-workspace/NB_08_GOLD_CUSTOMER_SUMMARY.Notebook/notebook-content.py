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
TARGET_TABLE = "gold_customer_summary"


print(
    f"Starting Gold transformation: "
    f"{ORDERS_TABLE} + {CUSTOMERS_TABLE} -> {TARGET_TABLE}"
)


orders_df = spark.table(ORDERS_TABLE)

customers_df = spark.table(CUSTOMERS_TABLE)


customer_orders = (
    orders_df.alias("o")
    .join(
        customers_df.alias("c"),
        on="customer_id",
        how="left"
    )
)


gold_customer_summary = (
    customer_orders
    .groupBy(
        "customer_id",
        "customer_name",
        "city",
        "signup_date"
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

        F.sum(
            F.when(
                F.col("order_status") == "DELIVERED",
                F.col("order_amount")
            ).otherwise(F.lit(0))
        ).alias("gross_spend"),

        F.sum(
            F.when(
                F.col("order_status") == "DELIVERED",
                F.col("discount_amount")
            ).otherwise(F.lit(0))
        ).alias("total_discount_received"),

        F.max("order_date").alias("last_order_date")
    )
    .withColumn(
        "net_spend",
        F.col("gross_spend") - F.col("total_discount_received")
    )
    .withColumn(
        "average_order_value",
        F.when(
            F.col("delivered_orders") > 0,
            F.col("net_spend") / F.col("delivered_orders")
        ).otherwise(F.lit(0))
    )
    .withColumn(
        "customer_status",
        F.when(
            F.col("delivered_orders") >= 3,
            F.lit("HIGH_VALUE")
        )
        .when(
            F.col("delivered_orders") >= 1,
            F.lit("ACTIVE")
        )
        .otherwise(F.lit("NO_DELIVERED_ORDERS"))
    )
    .orderBy(F.col("net_spend").desc())
)


(
    gold_customer_summary.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(TARGET_TABLE)
)


print("--------------------------------------------------")
print("Gold Customer Summary")
print("--------------------------------------------------")
print(f"Source orders count : {orders_df.count()}")
print(f"Customer count      : {customers_df.count()}")
print(f"Gold rows count     : {gold_customer_summary.count()}")
print(f"{TARGET_TABLE} created successfully")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
