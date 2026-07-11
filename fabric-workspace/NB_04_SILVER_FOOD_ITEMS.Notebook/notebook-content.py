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


SOURCE_TABLE = "bronze_food_items"
RESTAURANT_TABLE = "silver_restaurants"
TARGET_TABLE = "silver_food_items"


print(f"Starting Silver transformation: {SOURCE_TABLE} -> {TARGET_TABLE}")


food_items_df = spark.table(SOURCE_TABLE)

restaurants_df = (
    spark.table(RESTAURANT_TABLE)
    .select("restaurant_id")
    .dropDuplicates()
)


food_item_window = (
    Window
    .partitionBy("food_item_id")
    .orderBy(F.col("_ingested_at").desc())
)


clean_food_items = (
    food_items_df

    # Basic validation
    .filter(
        F.col("food_item_id").isNotNull()
        & F.col("restaurant_id").isNotNull()
        & F.col("item_name").isNotNull()
        & (F.col("price") > 0)
    )

    # Standardize text
    .withColumn(
        "item_name",
        F.trim(F.col("item_name"))
    )

    .withColumn(
        "category",
        F.initcap(F.trim(F.col("category")))
    )

    # Ensure numeric price
    .withColumn(
        "price",
        F.col("price").cast("double")
    )

    # Keep latest food item record
    .withColumn(
        "_row_number",
        F.row_number().over(food_item_window)
    )

    .filter(F.col("_row_number") == 1)

    .drop("_row_number")
)


# Referential integrity check:
# Keep only food items whose restaurant exists in Silver restaurants.
silver_food_items = (
    clean_food_items.alias("f")
    .join(
        restaurants_df.alias("r"),
        on="restaurant_id",
        how="inner"
    )
)


(
    silver_food_items.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(TARGET_TABLE)
)


source_count = food_items_df.count()
clean_count = clean_food_items.count()
target_count = silver_food_items.count()


print(f"Source count: {source_count}")
print(f"Valid after basic checks: {clean_count}")
print(f"Target count after restaurant validation: {target_count}")
print(f"{TARGET_TABLE} created successfully")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
