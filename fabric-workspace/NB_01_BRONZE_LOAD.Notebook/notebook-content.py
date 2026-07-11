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
# META     },
# META     "warehouse": {
# META       "known_warehouses": []
# META     }
# META   }
# META }

# CELL ********************

from pyspark.sql import functions as F
from pyspark.sql import DataFrame


def load_bronze_table(
    source_path: str,
    target_table: str,
) -> DataFrame:
    """
    Read CSV source data, add Bronze metadata,
    and write it as a Delta table.
    """

    print(f"Starting load for {target_table}")

    source_df = (
        spark.read
        .option("header", True)
        .option("inferSchema", True)
        .csv(source_path)
    )

    bronze_df = (
        source_df
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_source_file", F.input_file_name())
        .withColumn("_load_date", F.current_date())
    )

    (
        bronze_df.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(target_table)
    )

    row_count = bronze_df.count()

    print(
        f"{target_table} loaded successfully. "
        f"Row count: {row_count}"
    )

    return bronze_df

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

load_bronze_table(
    source_path="Files/incoming/customers/*.csv",
    target_table="bronze_customers",
)

load_bronze_table(
    source_path="Files/incoming/restaurants/*.csv",
    target_table="bronze_restaurants",
)

load_bronze_table(
    source_path="Files/incoming/food_items/*.csv",
    target_table="bronze_food_items",
)

load_bronze_table(
    source_path="Files/incoming/orders/*.csv",
    target_table="bronze_orders",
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
