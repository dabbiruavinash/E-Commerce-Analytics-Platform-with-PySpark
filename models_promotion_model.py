from pyspark.sql import DataFrame
from pyspark.sql.functions import col, sum as spark_sum, count

class PromotionModel:
    def calculate_promo_performance(self, transaction_df):
        return transaction_df.groupBy("promo_code").agg(
            count("*").alias("redemptions"),
            spark_sum("amount").alias("total_sales"),
            spark_sum("discount_amount").alias("total_discount")
        )