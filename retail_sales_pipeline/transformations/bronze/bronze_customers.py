from pyspark import pipelines as dp


@dp.materialized_view(
    name="bronze_customers",
    comment="Raw customers data ingested as-is (all strings) from the retail_sales_source_data volume.",
)
def bronze_customers():
    return (
        spark.read.format("csv")
        .option("header", True)
        .load("/Volumes/workspace/default/retail_sales_source_data/customers")
        .select(
            "customer_id",
            "first_name",
            "last_name",
            "email",
            "country",
            "city",
            "customer_segment",
            "signup_date",
            "is_active",
        )
    )
