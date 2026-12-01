from pyspark import pipelines as dp
from pyspark.sql import functions as F


@dp.materialized_view(
    name="gold_monthly_revenue",
    comment="Monthly revenue, units, orders, gross profit and refunds by product category (order month derived from payment date).",
    cluster_by=["order_month"],
)
def gold_monthly_revenue():
    return (
        spark.read.table("gold_sales_fact")
        .groupBy(
            F.col("order_month"),
            F.coalesce(F.col("product_category"), F.lit("Unknown")).alias("category"),
        )
        .agg(
            F.round(F.sum("line_amount"), 2).alias("revenue"),
            F.sum("quantity").alias("units_sold"),
            F.countDistinct("order_id").alias("orders"),
            F.round(F.sum("gross_profit"), 2).alias("gross_profit"),
            F.round(F.sum("refunded_amount"), 2).alias("refunded_amount"),
        )
        .withColumn(
            "net_revenue", F.round(F.col("revenue") - F.col("refunded_amount"), 2)
        )
    )
