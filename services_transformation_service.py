from pyspark.sql import DataFrame
from pyspark.sql.functions import (
    col, to_date, when, lit, sum as spark_sum, 
    count as spark_count, avg, round, expr, date_add,
    lag, datediff, row_number, concat_ws, md5
)
from pyspark.sql.window import Window
from datetime import datetime, timedelta

class TransformationService:
    def __init__(self, spark):
        self.spark = spark
        
    def transform_ga_data(self, ga_df: DataFrame) -> DataFrame:
        """Transform raw Google Analytics data"""
        # Sessionization with window functions
        window_spec = Window.partitionBy("client_id").orderBy("hit_timestamp")
        
        # Calculate time difference between hits
        ga_df = ga_df.withColumn(
            "time_diff",
            col("hit_timestamp").cast("long") - lag("hit_timestamp", 1)
            .over(window_spec).cast("long")
        )
        
        # Identify new sessions (30 minute inactivity threshold)
        ga_df = ga_df.withColumn(
            "new_session",
            when((col("time_diff").isNull()) | (col("time_diff") > 1800), 1).otherwise(0)
        )
        
        # Create session IDs
        window_spec_session = Window.partitionBy("client_id").orderBy("hit_timestamp")
        ga_df = ga_df.withColumn(
            "session_id",
            spark_sum("new_session").over(window_spec_session))
        
        # Session-level aggregations
        session_window = Window.partitionBy("client_id", "session_id")
        
        session_df = ga_df.groupBy("client_id", "session_id").agg(
            count("*").alias("hit_count"),
            min("hit_timestamp").alias("session_start"),
            max("hit_timestamp").alias("session_end"),
            collect_list("page_path").alias("page_sequence"),
            sum(when(col("event_action") == "purchase", 1).otherwise(0)).alias("purchase_count")
        ).withColumn(
            "session_duration",
            (col("session_end").cast("long") - col("session_start").cast("long"))
        ).withColumn(
            "session_date",
            to_date(col("session_start"))
        )
        
        return session_df
    
    def transform_transaction_data(self, transaction_df: DataFrame) -> DataFrame:
        """Transform raw transaction data"""
        # Calculate derived metrics
        transaction_df = transaction_df.withColumn(
            "gross_profit",
            col("revenue") - col("cost"))
        
        # Add date parts for time analysis
        transaction_df = transaction_df.withColumn(
            "transaction_date",
            to_date(col("transaction_timestamp")))
        
        transaction_df = transaction_df.withColumn(
            "transaction_year", 
            year(col("transaction_timestamp")))
        
        transaction_df = transaction_df.withColumn(
            "transaction_month",
            month(col("transaction_timestamp")))
        
        transaction_df = transaction_df.withColumn(
            "transaction_day",
            dayofmonth(col("transaction_timestamp")))
        
        # Add customer segmentation flags
        transaction_df = transaction_df.withColumn(
            "is_first_purchase",
            when(col("order_number") == 1, True).otherwise(False))
        
        return transaction_df
    
    def join_customer_transaction_data(self, customer_df: DataFrame, 
                                     transaction_df: DataFrame) -> DataFrame:
        """Join customer and transaction data with enrichment"""
        # Create customer key in both dataframes
        customer_df = customer_df.withColumn(
            "customer_key",
            md5(concat_ws("|", col("customer_id"), col("email")))
        )
        
        transaction_df = transaction_df.withColumn(
            "customer_key",
            md5(concat_ws("|", col("customer_id"), col("email")))
        )
        
        # Join with current customer records only
        joined_df = transaction_df.join(
            customer_df.filter(col("is_current") == True),
            on="customer_key",
            how="left"
        )
        
        # Add customer tenure at time of purchase
        joined_df = joined_df.withColumn(
            "customer_tenure_days",
            datediff(col("transaction_date"), col("registration_date")))
        
        return joined_df