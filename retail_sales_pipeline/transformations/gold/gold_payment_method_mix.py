from pyspark import pipelines as dp
from pyspark.sql import Window
from pyspark.sql import functions as F


@dp.materialized_view(
    name="gold_payment_method_mix",
    comment="Payment count and value by payment method and status, with each group's share of total payment value.",
)
def gold_payment_method_mix():
    return (
        spark.read.table("silver_payments")
        .groupBy("payment_method", "payment_status")
        .agg(
            F.count(F.lit(1)).alias("payment_count"),
            F.round(F.sum("payment_amount"), 2).alias("total_payment_amount"),
        )
        .withColumn(
            "value_share_pct",
            F.round(
                100
                * F.col("total_payment_amount")
                / F.sum("total_payment_amount").over(Window.partitionBy()),
                2,
            ),
        )
    )
