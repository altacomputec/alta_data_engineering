from pyspark import pipelines as dp
from pyspark.sql import Window
from pyspark.sql import functions as F


@dp.materialized_view(
    name="silver_products",
    comment="Cleaned products: typed decimals, deduplicated on product_id (keeps the highest list price).",
    cluster_by=["product_id"],
)
def silver_products():
    return (
        spark.read.table("bronze_products")
        .select(
            F.trim("product_id").alias("product_id"),
            F.trim("product_name").alias("product_name"),
            F.trim("category").alias("category"),
            F.col("unit_price").cast("decimal(12,2)").alias("unit_price"),
            F.col("standard_cost").cast("decimal(12,2)").alias("standard_cost"),
            F.trim("supplier").alias("supplier"),
        )
        .where(F.col("product_id").isNotNull() & (F.trim(F.col("product_id")) != ""))
        .withColumn(
            "_rn",
            F.row_number().over(
                Window.partitionBy("product_id").orderBy(
                    F.col("unit_price").desc_nulls_last()
                )
            ),
        )
        .where(F.col("_rn") == 1)
        .drop("_rn")
    )
