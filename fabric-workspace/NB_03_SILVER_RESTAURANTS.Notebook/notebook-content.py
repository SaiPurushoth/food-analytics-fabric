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
from pyspark.sql.window import Window


SOURCE_TABLE = "bronze_restaurants"
TARGET_TABLE = "silver_restaurants"


print(f"Starting Silver transformation: {SOURCE_TABLE} -> {TARGET_TABLE}")


restaurants_df = spark.table(SOURCE_TABLE)


restaurant_window = (
    Window
    .partitionBy("restaurant_id")
    .orderBy(F.col("_ingested_at").desc())
)


silver_restaurants = (
    restaurants_df

    # Basic validation
    .filter(
        F.col("restaurant_id").isNotNull()
        & F.col("restaurant_name").isNotNull()
        & F.col("rating").between(0, 5)
    )

    # Standardize text
    .withColumn(
        "restaurant_name",
        F.trim(F.col("restaurant_name"))
    )

    .withColumn(
        "city",
        F.initcap(F.trim(F.col("city")))
    )

    .withColumn(
        "cuisine",
        F.initcap(F.trim(F.col("cuisine")))
    )

    # Ensure numeric rating
    .withColumn(
        "rating",
        F.col("rating").cast("double")
    )

    # Keep latest restaurant record
    .withColumn(
        "_row_number",
        F.row_number().over(restaurant_window)
    )

    .filter(F.col("_row_number") == 1)

    .drop("_row_number")
)


(
    silver_restaurants.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(TARGET_TABLE)
)


source_count = restaurants_df.count()
target_count = silver_restaurants.count()


print(f"Source count: {source_count}")
print(f"Target count: {target_count}")
print(f"{TARGET_TABLE} created successfully")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
