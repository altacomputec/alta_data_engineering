from pyspark import pipelines as dp


@dp.materialized_view(
    name="bronze_returns",
    comment="Raw returns data ingested as-is (all strings) from the retail_sales_source_data volume.",
)
def bronze_returns():
    return (
        spark.read.format("csv")
        .option("header", True)
        .load("/Volumes/workspace/default/retail_sales_source_data/returns")
        .select(
            "return_id",
            "order_id",
            "return_date",
            "return_reason",
            "refund_amount",
        )
    )
