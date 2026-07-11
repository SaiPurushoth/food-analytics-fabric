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


SOURCE_TABLE = "bronze_orders"

CUSTOMER_TABLE = "silver_customers"
RESTAURANT_TABLE = "silver_restaurants"
FOOD_ITEM_TABLE = "silver_food_items"

TARGET_TABLE = "silver_orders"
REJECTED_TABLE = "rejected_orders"


VALID_STATUSES = [
    "DELIVERED",
    "CANCELLED",
    "PENDING",
]


print(f"Starting Silver transformation: {SOURCE_TABLE}")


# --------------------------------------------------
# Read source and reference tables
# --------------------------------------------------

orders_df = spark.table(SOURCE_TABLE)

customers_df = (
    spark.table(CUSTOMER_TABLE)
    .select("customer_id")
    .dropDuplicates()
)

restaurants_df = (
    spark.table(RESTAURANT_TABLE)
    .select("restaurant_id")
    .dropDuplicates()
)

food_items_df = (
    spark.table(FOOD_ITEM_TABLE)
    .select("food_item_id")
    .dropDuplicates()
)


# --------------------------------------------------
# Standardize source columns
# --------------------------------------------------

standardized_orders = (
    orders_df

    .withColumn(
        "order_status",
        F.upper(F.trim(F.col("order_status")))
    )

    .withColumn(
        "quantity",
        F.col("quantity").cast("integer")
    )

    .withColumn(
        "order_amount",
        F.col("order_amount").cast("double")
    )

    .withColumn(
        "discount_amount",
        F.col("discount_amount").cast("double")
    )

    .withColumn(
        "order_date",
        F.to_date(F.col("order_date"))
    )

    .withColumn(
        "updated_at",
        F.to_timestamp(F.col("updated_at"))
    )
)


# --------------------------------------------------
# Apply basic row-level validation
# --------------------------------------------------

validated_orders = (
    standardized_orders

    .withColumn(
        "rejection_reason",

        F.when(
            F.col("order_id").isNull(),
            F.lit("NULL_ORDER_ID")
        )

        .when(
            F.col("customer_id").isNull(),
            F.lit("NULL_CUSTOMER_ID")
        )

        .when(
            F.col("restaurant_id").isNull(),
            F.lit("NULL_RESTAURANT_ID")
        )

        .when(
            F.col("food_item_id").isNull(),
            F.lit("NULL_FOOD_ITEM_ID")
        )

        .when(
            F.col("quantity").isNull()
            | (F.col("quantity") <= 0),
            F.lit("INVALID_QUANTITY")
        )

        .when(
            F.col("order_amount").isNull()
            | (F.col("order_amount") < 0),
            F.lit("INVALID_ORDER_AMOUNT")
        )

        .when(
            F.col("discount_amount").isNull()
            | (F.col("discount_amount") < 0),
            F.lit("INVALID_DISCOUNT_AMOUNT")
        )

        .when(
            F.col("order_date").isNull(),
            F.lit("INVALID_ORDER_DATE")
        )

        .when(
            ~F.col("order_status").isin(VALID_STATUSES),
            F.lit("INVALID_ORDER_STATUS")
        )

        .otherwise(F.lit(None))
    )
)


base_rejected_orders = (
    validated_orders
    .filter(F.col("rejection_reason").isNotNull())
)


base_valid_orders = (
    validated_orders
    .filter(F.col("rejection_reason").isNull())
)


# --------------------------------------------------
# Validate customer references
# --------------------------------------------------

invalid_customer_orders = (
    base_valid_orders

    .join(
        customers_df,
        on="customer_id",
        how="left_anti"
    )

    .withColumn(
        "rejection_reason",
        F.lit("INVALID_CUSTOMER_ID")
    )
)


customer_valid_orders = (
    base_valid_orders

    .join(
        customers_df,
        on="customer_id",
        how="left_semi"
    )
)


# --------------------------------------------------
# Validate restaurant references
# --------------------------------------------------

invalid_restaurant_orders = (
    customer_valid_orders

    .join(
        restaurants_df,
        on="restaurant_id",
        how="left_anti"
    )

    .withColumn(
        "rejection_reason",
        F.lit("INVALID_RESTAURANT_ID")
    )
)


restaurant_valid_orders = (
    customer_valid_orders

    .join(
        restaurants_df,
        on="restaurant_id",
        how="left_semi"
    )
)


# --------------------------------------------------
# Validate food item references
# --------------------------------------------------

invalid_food_item_orders = (
    restaurant_valid_orders

    .join(
        food_items_df,
        on="food_item_id",
        how="left_anti"
    )

    .withColumn(
        "rejection_reason",
        F.lit("INVALID_FOOD_ITEM_ID")
    )
)


reference_valid_orders = (
    restaurant_valid_orders

    .join(
        food_items_df,
        on="food_item_id",
        how="left_semi"
    )
)


# --------------------------------------------------
# Deduplicate valid orders
# Latest updated_at wins
# --------------------------------------------------

order_window = (
    Window
    .partitionBy("order_id")
    .orderBy(
        F.col("updated_at").desc(),
        F.col("_ingested_at").desc(),
    )
)


silver_orders = (
    reference_valid_orders

    .withColumn(
        "_row_number",
        F.row_number().over(order_window)
    )

    .filter(F.col("_row_number") == 1)

    .drop(
        "_row_number",
        "rejection_reason"
    )
)


# --------------------------------------------------
# Combine rejected records
# --------------------------------------------------

rejected_orders = (
    base_rejected_orders

    .unionByName(
        invalid_customer_orders,
        allowMissingColumns=True
    )

    .unionByName(
        invalid_restaurant_orders,
        allowMissingColumns=True
    )

    .unionByName(
        invalid_food_item_orders,
        allowMissingColumns=True
    )
)


# --------------------------------------------------
# Write Silver orders
# --------------------------------------------------

(
    silver_orders.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(TARGET_TABLE)
)


# --------------------------------------------------
# Write rejected orders
# --------------------------------------------------

(
    rejected_orders.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(REJECTED_TABLE)
)


# --------------------------------------------------
# Reconciliation
# --------------------------------------------------

bronze_count = orders_df.count()
silver_count = silver_orders.count()
rejected_count = rejected_orders.count()


print("--------------------------------------------------")
print("Silver Orders Load Summary")
print("--------------------------------------------------")

print(f"Bronze orders   : {bronze_count}")
print(f"Silver orders   : {silver_count}")
print(f"Rejected orders : {rejected_count}")


if bronze_count != silver_count + rejected_count:
    raise ValueError(
        "Order reconciliation failed. "
        f"Bronze={bronze_count}, "
        f"Silver={silver_count}, "
        f"Rejected={rejected_count}"
    )


print("Reconciliation passed")
print(f"{TARGET_TABLE} created successfully")
print(f"{REJECTED_TABLE} created successfully")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
