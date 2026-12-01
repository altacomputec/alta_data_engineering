from pyspark import pipelines as dp
from pyspark.sql import Window
from pyspark.sql import functions as F


@dp.materialized_view(
    name="gold_returns_by_reason",
    comment="Return counts, total and average refund amounts, and refund share by return reason.",
)
def gold_returns_by_reason():
    return (
        spark.read.table("silver_returns")
        .groupBy(F.coalesce(F.trim("return_reason"), F.lit("Unknown")).alias("return_reason"))
        .agg(
            F.count(F.lit(1)).alias("return_count"),
            F.round(F.sum("refund_amount"), 2).alias("total_refund_amount"),
            F.round(F.avg("refund_amount"), 2).alias("avg_refund_amount"),
        )
        .withColumn(
            "refund_share_pct",
            F.round(
                100
                * F.col("total_refund_amount")
                / F.sum("total_refund_amount").over(Window.partitionBy()),
                2,
            ),
        )
    )
