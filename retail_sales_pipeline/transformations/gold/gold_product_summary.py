from pyspark import pipelines as dp
from pyspark.sql import functions as F


@dp.materialized_view(
    name="gold_product_summary",
    comment="Per-product performance: units sold, revenue, cost, gross profit and profit margin.",
)
def gold_product_summary():
    return (
        spark.read.table("gold_sales_fact")
        .groupBy("product_id", "product_name", "product_category")
        .agg(
            F.sum("quantity").alias("units_sold"),
            F.round(F.sum("line_amount"), 2).alias("revenue"),
            F.round(F.sum("line_cost"), 2).alias("total_cost"),
            F.round(F.sum("gross_profit"), 2).alias("gross_profit"),
        )
        .withColumn(
            "profit_margin_pct",
            F.round(100 * F.col("gross_profit") / F.col("revenue"), 2),
        )
    )
