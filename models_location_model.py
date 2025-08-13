from pyspark.sql import DataFrame
from pyspark.sql.functions import col, sum as spark_sum

class LocationModel:
    def calculate_geo_metrics(self, transaction_df, user_df):
        return transaction_df.join(
            user_df,
            "user_id"
        ).groupBy("state", "city").agg(
            spark_sum("amount").alias("total_sales"),
            countDistinct("user_id").alias("unique_customers")
        )