from pyspark import pipelines as dp


@dp.materialized_view(
    name="bronze_products",
    comment="Raw products data ingested as-is (all strings) from the retail_sales_source_data volume.",
)
def bronze_products():
    return (
        spark.read.format("csv")
        .option("header", True)
        .load("/Volumes/workspace/default/retail_sales_source_data/products")
        .select(
            "product_id",
            "product_name",
            "category",
            "unit_price",
            "standard_cost",
            "supplier",
        )
    )
