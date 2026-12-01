from pyspark import pipelines as dp
from pyspark.sql import Window
from pyspark.sql import functions as F


@dp.materialized_view(
    name="silver_customers",
    comment="Cleaned customers: trimmed strings, typed date/boolean, deduplicated on customer_id (keeps the row with the most recent signup_date).",
    cluster_by=["customer_id"],
)
def silver_customers():
    return (
        spark.read.table("bronze_customers")
        .select(
            F.trim("customer_id").alias("customer_id"),
            F.trim("first_name").alias("first_name"),
            F.trim("last_name").alias("last_name"),
            F.lower(F.trim("email")).alias("email"),
            F.trim("country").alias("country"),
            F.trim("city").alias("city"),
            F.trim("customer_segment").alias("customer_segment"),
            F.to_date("signup_date", "yyyy-MM-dd").alias("signup_date"),
            (F.lower(F.trim("is_active")) == "true").alias("is_active"),
        )
        .where(F.col("customer_id").isNotNull() & (F.trim(F.col("customer_id")) != ""))
        .withColumn(
            "_rn",
            F.row_number().over(
                Window.partitionBy("customer_id").orderBy(
                    F.col("signup_date").desc_nulls_last()
                )
            ),
        )
        .where(F.col("_rn") == 1)
        .drop("_rn")
    )
