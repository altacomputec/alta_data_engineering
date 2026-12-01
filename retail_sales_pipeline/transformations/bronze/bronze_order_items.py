from pyspark import pipelines as dp


@dp.materialized_view(
    name="bronze_order_items",
    comment="Raw order items data ingested as-is (all strings) from the retail_sales_source_data volume.",
)
def bronze_order_items():
    return (
        spark.read.format("csv")
        .option("header", True)
        .load("/Volumes/workspace/default/retail_sales_source_data/order_items")
        .select(
            "order_item_id",
            "order_id",
            "product_id",
            "quantity",
            "unit_price",
            "discount_pct",
            "line_amount",
        )
    )
