from pyspark import pipelines as dp
from pyspark.sql import functions as F


@dp.materialized_view(
    name="gold_sales_fact",
    comment="BI-ready sales fact: one row per order item, enriched with product details and payment info. Order date is derived from the payment date (there is no orders.csv; order_id is the join key across order_items, payments and returns). Includes line cost and gross profit from product standard_cost, plus order-level refunded amount. Note: customer attributes are NOT joinable because no table links order_id to customer_id.",
    cluster_by=["order_id"],
)
def gold_sales_fact():
    order_items = spark.read.table("silver_order_items")

    products = (
        spark.read.table("silver_products")
        .select(
            "product_id",
            "product_name",
            F.col("category").alias("product_category"),
            "supplier",
            F.col("unit_price").alias("product_list_price"),
            F.col("standard_cost").alias("unit_cost"),
        )
    )

    payments = (
        spark.read.table("silver_payments")
        .select(
            "order_id",
            F.col("payment_date").alias("order_date"),
            "payment_method",
            "payment_status",
            "payment_amount",
        )
    )

    refunds = (
        spark.read.table("silver_returns")
        .groupBy("order_id")
        .agg(F.sum("refund_amount").alias("_refunded_amount"))
    )

    return (
        order_items
        .join(products, "product_id", "left")
        .join(payments, "order_id", "left")
        .join(refunds, "order_id", "left")
        .select(
            "order_item_id",
            "order_id",
            "order_date",
            F.date_trunc("month", "order_date").alias("order_month"),
            "product_id",
            "product_name",
            "product_category",
            "supplier",
            "quantity",
            "unit_price",
            "discount_pct",
            "line_amount",
            F.round(F.col("quantity") * F.col("unit_cost"), 2).alias("line_cost"),
            F.round(
                F.col("line_amount") - F.col("quantity") * F.col("unit_cost"), 2
            ).alias("gross_profit"),
            "payment_method",
            "payment_status",
            "payment_amount",
            F.coalesce(F.col("_refunded_amount"), F.lit(0)).alias("refunded_amount"),
        )
    )
