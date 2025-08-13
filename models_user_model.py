from pyspark.sql import DataFrame
from pyspark.sql.functions import col, datediff, current_date

class UserModel:
    def calculate_user_metrics(self, user_df, transaction_df):
        return user_df.join(
            transaction_df.groupBy("user_id").agg({
                "amount": "sum",
                "transaction_date": "max"
            }),
            "user_id",
            "left"
        ).withColumn(
            "days_since_last_purchase",
            datediff(current_date(), col("max(transaction_date)"))
        )