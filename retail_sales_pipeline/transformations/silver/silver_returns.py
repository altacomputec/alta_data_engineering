from pyspark import pipelines as dp
from pyspark.sql import Window
from pyspark.sql import functions as F


@dp.materialized_view(
    name="silver_returns",
    comment="Cleaned returns: typed date/decimal, deduplicated on return_id.",
    cluster_by=["order_id"],
)
def silver_returns():
    return (
        spark.read.table("bronze_returns")
        .select(
            F.trim("return_id").alias("return_id"),
            F.trim("order_id").alias("order_id"),
            F.to_date("return_date", "yyyy-MM-dd").alias("return_date"),
            F.trim("return_reason").alias("return_reason"),
            F.col("refund_amount").cast("decimal(12,2)").alias("refund_amount"),
        )
        .where(F.col("return_id").isNotNull() & (F.trim(F.col("return_id")) != ""))
        .withColumn(
            "_rn",
            F.row_number().over(
                Window.partitionBy("return_id").orderBy(
                    F.col("return_date").desc_nulls_last()
                )
            ),
        )
        .where(F.col("_rn") == 1)
        .drop("_rn")
    )
