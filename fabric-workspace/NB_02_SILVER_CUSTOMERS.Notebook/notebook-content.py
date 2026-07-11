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

from pyspark.sql import functions as F
from pyspark.sql.window import Window


customers_df = spark.table("bronze_customers")


customer_window = (
    Window
    .partitionBy("customer_id")
    .orderBy(F.col("updated_at").desc())
)


silver_customers = (
    customers_df

    # Mandatory key validation
    .filter(F.col("customer_id").isNotNull())

    # Basic standardization
    .withColumn(
        "customer_name",
        F.trim(F.col("customer_name"))
    )
    .withColumn(
        "city",
        F.initcap(F.trim(F.col("city")))
    )

    # Keep latest customer record
    .withColumn(
        "_row_number",
        F.row_number().over(customer_window)
    )
    .filter(F.col("_row_number") == 1)
    .drop("_row_number")
)


(
    silver_customers.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("silver_customers")
)


print(
    f"silver_customers loaded successfully. "
    f"Row count: {silver_customers.count()}"
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
