from pyspark import pipelines as dp


@dp.materialized_view(
    name="bronze_payments",
    comment="Raw payments data ingested as-is (all strings) from the retail_sales_source_data volume.",
)
def bronze_payments():
    return (
        spark.read.format("csv")
        .option("header", True)
        .load("/Volumes/workspace/default/retail_sales_source_data/payments")
        .select(
            "payment_id",
            "order_id",
            "payment_date",
            "payment_method",
            "payment_status",
            "payment_amount",
        )
    )
