from pyspark.sql import DataFrame
from pyspark.sql.functions import (
    col, coalesce, lit, md5, concat_ws, when, current_timestamp, 
    row_number, lag, datediff
)
from pyspark.sql.window import Window

class CustomerModel:
    def __init__(self, spark):
        self.spark = spark
        
    def create_dimension(self, sqldb_data: DataFrame, webshop_data: DataFrame) -> DataFrame:
        """Create customer dimension with SCD Type 2 handling"""
        # Join customer data from different sources
        customer_df = sqldb_data.join(
            webshop_data,
            sqldb_data.customer_id == webshop_data.user_id,
            "left_outer"
        ).select(
            coalesce(sqldb_data.customer_id, webshop_data.user_id).alias("customer_id"),
            sqldb_data.name.alias("legal_name"),
            webshop_data.username.alias("preferred_name"),
            coalesce(sqldb_data.email, webshop_data.email).alias("email"),
            sqldb_data.phone.alias("phone"),
            sqldb_data.address.alias("legal_address"),
            webshop_data.shipping_address.alias("preferred_address"),
            sqldb_data.registration_date.alias("registration_date"),
            webshop_data.last_login.alias("last_activity"),
            webshop_data.loyalty_tier.alias("loyalty_tier"),
            current_timestamp().alias("update_timestamp")
        )
        
        # Generate customer key
        customer_df = customer_df.withColumn(
            "customer_key",
            md5(concat_ws("|", col("customer_id"), col("email")))
        )
        
        # SCD Type 2 implementation
        window_spec = Window.partitionBy("customer_key").orderBy("update_timestamp")
        
        customer_df = customer_df.withColumn(
            "row_number",
            row_number().over(window_spec))
        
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
        
        # Calculate days since registration
        customer_df = customer_df.withColumn(
            "days_since_registration",
            datediff(current_timestamp(), col("registration_date")))
        
        return customer_df