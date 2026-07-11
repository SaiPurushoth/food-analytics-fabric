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


print("Starting Data Quality checks")


# --------------------------------------------------
# Check 1: Silver orders should not have duplicate order_id
# --------------------------------------------------

silver_orders = spark.table("silver_orders")

total_orders = silver_orders.count()

unique_orders = (
    silver_orders
    .select("order_id")
    .distinct()
    .count()
)

if total_orders != unique_orders:
    raise ValueError(
        f"Duplicate order_id found. "
        f"Total={total_orders}, Unique={unique_orders}"
    )

print("DQ Passed: No duplicate order_id in silver_orders")


# --------------------------------------------------
# Check 2: No null customer_id in silver_orders
# --------------------------------------------------

null_customer_count = (
    silver_orders
    .filter(F.col("customer_id").isNull())
    .count()
)

if null_customer_count > 0:
    raise ValueError(
        f"Null customer_id found in silver_orders: {null_customer_count}"
    )

print("DQ Passed: No null customer_id in silver_orders")


# --------------------------------------------------
# Check 3: Bronze/Silver/Rejected reconciliation
# --------------------------------------------------

bronze_orders_count = spark.table("bronze_orders").count()

silver_orders_count = spark.table("silver_orders").count()

rejected_orders_count = spark.table("rejected_orders").count()

if bronze_orders_count != silver_orders_count + rejected_orders_count:
    raise ValueError(
        "Order reconciliation failed. "
        f"Bronze={bronze_orders_count}, "
        f"Silver={silver_orders_count}, "
        f"Rejected={rejected_orders_count}"
    )

print("DQ Passed: Bronze = Silver + Rejected reconciliation")


# --------------------------------------------------
# Check 4: No negative net sales in gold_daily_sales
# --------------------------------------------------

gold_daily_sales = spark.table("gold_daily_sales")

negative_sales_count = (
    gold_daily_sales
    .filter(F.col("net_sales") < 0)
    .count()
)

if negative_sales_count > 0:
    raise ValueError(
        f"Negative net sales found in gold_daily_sales: {negative_sales_count}"
    )

print("DQ Passed: No negative net sales in gold_daily_sales")


# --------------------------------------------------
# Check 5: Gold daily sales should reconcile with delivered Silver orders
# --------------------------------------------------

silver_net_sales = (
    silver_orders
    .filter(F.col("order_status") == "DELIVERED")
    .agg(
        (
            F.sum("order_amount") - F.sum("discount_amount")
        ).alias("net_sales")
    )
    .collect()[0]["net_sales"]
)

gold_net_sales = (
    gold_daily_sales
    .agg(F.sum("net_sales").alias("net_sales"))
    .collect()[0]["net_sales"]
)

silver_net_sales = silver_net_sales or 0
gold_net_sales = gold_net_sales or 0

if round(float(silver_net_sales), 2) != round(float(gold_net_sales), 2):
    raise ValueError(
        "Gold net sales reconciliation failed. "
        f"Silver={silver_net_sales}, Gold={gold_net_sales}"
    )

print("DQ Passed: Gold net sales reconciles with Silver orders")


print("All Data Quality checks passed successfully")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
