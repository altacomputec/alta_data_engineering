from pyspark import pipelines as dp
from pyspark.sql import Window
from pyspark.sql import functions as F


@dp.materialized_view(
    name="silver_payments",
    comment="Cleaned payments: typed date/decimal, deduplicated on payment_id. One payment per order in source data.",
    cluster_by=["order_id"],
)
def silver_payments():
    return (
        spark.read.table("bronze_payments")
        .select(
            F.trim("payment_id").alias("payment_id"),
            F.trim("order_id").alias("order_id"),
            F.to_date("payment_date", "yyyy-MM-dd").alias("payment_date"),
            F.trim("payment_method").alias("payment_method"),
            F.trim("payment_status").alias("payment_status"),
            F.col("payment_amount").cast("decimal(12,2)").alias("payment_amount"),
        )
        .where(F.col("payment_id").isNotNull() & (F.trim(F.col("payment_id")) != ""))
        .withColumn(
            "_rn",
            F.row_number().over(
                Window.partitionBy("payment_id").orderBy(
                    F.col("payment_date").desc_nulls_last()
                )
            ),
        )
        .where(F.col("_rn") == 1)
        .drop("_rn")
    )
