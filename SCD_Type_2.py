# In customer_model.py
from pyspark.sql.functions import current_timestamp, lit

class CustomerModel:
    def create_dimension(self, sqldb_data, webshop_data):
        # Join customer data from different sources
        customer_df = sqldb_data.join(
            webshop_data,
            sqldb_data.customer_id == webshop_data.user_id,
            "left_outer"
        )
        
        # SCD Type 2 implementation
        window_spec = Window.partitionBy("customer_id").orderBy("update_timestamp")
        
        customer_df = customer_df.withColumn(
            "row_number",
            dense_rank().over(window_spec)
        
        customer_df = customer_df.withColumn(
            "is_current",
            when(col("row_number") == 1, True).otherwise(False))
        
        customer_df = customer_df.withColumn(
            "valid_from",
            when(col("row_number") == 1, col("update_timestamp"))
            .otherwise(lag("update_timestamp", 1).over(window_spec)))
        
        customer_df = customer_df.withColumn(
            "valid_to",
            when(col("is_current"), lit(None))
            .otherwise(col("update_timestamp")))
        
        return customer_df