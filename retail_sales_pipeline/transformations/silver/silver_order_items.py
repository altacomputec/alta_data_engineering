from pyspark import pipelines as dp
from pyspark.sql import Window
from pyspark.sql import functions as F


@dp.materialized_view(
    name="silver_order_items",
    comment="Cleaned order items: typed numerics, deduplicated on order_item_id.",
    cluster_by=["order_id"],
)
def silver_order_items():
    return (
        spark.read.table("bronze_order_items")
        .select(
            F.trim("order_item_id").alias("order_item_id"),
            F.trim("order_id").alias("order_id"),
            F.trim("product_id").alias("product_id"),
            F.col("quantity").cast("int").alias("quantity"),
            F.col("unit_price").cast("decimal(12,2)").alias("unit_price"),
            F.col("discount_pct").cast("decimal(5,4)").alias("discount_pct"),
            F.col("line_amount").cast("decimal(12,2)").alias("line_amount"),
        )
        .where(F.col("order_item_id").isNotNull() & (F.trim(F.col("order_item_id")) != ""))
        .withColumn(
            "_rn",
            F.row_number().over(
                Window.partitionBy("order_item_id").orderBy(
                    F.col("order_id").desc_nulls_last(),
                    F.col("line_amount").desc_nulls_last(),
                )
            ),
        )
        .where(F.col("_rn") == 1)
        .drop("_rn")
    )
