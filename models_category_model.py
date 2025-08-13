from pyspark.sql import DataFrame
from pyspark.sql.functions import col, sum as spark_sum

class CategoryModel:
    def calculate_category_sales(self, product_df, transaction_df):
        return transaction_df.join(
            product_df,
            "product_id"
        ).groupBy("category_id").agg(
            spark_sum("amount").alias("category_sales"),
            spark_sum("quantity").alias("units_sold")
        )