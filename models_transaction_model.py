from pyspark.sql import DataFrame
from pyspark.sql.functions import col, lit, when, sum as spark_sum

class TransactionModel:
    def create_fact(self, transaction_df, customer_df):
        return transaction_df.join(
            customer_df,
            transaction_df.customer_id == customer_df.customer_id,
            "left"
        ).select(
            transaction_df["*"],
            customer_df.customer_key,
            customer_df.loyalty_tier
        )
    
    def calculate_customer_lifetime_value(self, transaction_df):
        return transaction_df.groupBy("customer_id").agg(
            spark_sum("amount").alias("total_spend"),
            spark_sum("profit").alias("total_profit"),
            count("*").alias("transaction_count"),
            (spark_sum("amount") / count("*")).alias("average_order_value")
        )