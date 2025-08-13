from pyspark.sql import DataFrame
from pyspark.sql.functions import (
    col, sum as spark_sum, count, when, lit, 
    date_trunc, hour, minute, second, 
    row_number, lag, datediff, lead
)
from pyspark.sql.window import Window

class SessionModel:
    def __init__(self, spark):
        self.spark = spark
        
    def create_fact(self, ga_df: DataFrame, webshop_df: DataFrame) -> DataFrame:
        """Create session fact table with user behavior metrics"""
        # Session-level aggregations from GA data
        session_fact = ga_df.groupBy(
            "client_id",
            "session_id",
            "session_date",
            "device_category",
            "channel_grouping"
        ).agg(
            count("*").alias("hit_count"),
            min("hit_timestamp").alias("session_start"),
            max("hit_timestamp").alias("session_end"),
            sum(when(col("event_action") == "product_view", 1).otherwise(0)).alias("product_views"),
            sum(when(col("event_action") == "add_to_cart", 1).otherwise(0)).alias("add_to_carts"),
            sum(when(col("event_action") == "checkout_start", 1).otherwise(0)).alias("checkout_starts"),
            sum(when(col("event_action") == "purchase", 1).otherwise(0)).alias("purchases")
        ).withColumn(
            "session_duration",
            (col("session_end").cast("long") - col("session_start").cast("long"))
        )
        
        # Join with webshop data for authenticated sessions
        session_fact = session_fact.join(
            webshop_df.select(
                "user_id",
                "session_id",
                "is_mobile",
                "is_returning"
            ),
            on="session_id",
            how="left"
        )
        
        # Calculate conversion funnel metrics
        session_fact = session_fact.withColumn(
            "view_to_cart_rate",
            when(col("product_views") > 0,
                 col("add_to_carts") / col("product_views")).otherwise(0))
                 
        session_fact = session_fact.withColumn(
            "cart_to_checkout_rate",
            when(col("add_to_carts") > 0,
                 col("checkout_starts") / col("add_to_carts")).otherwise(0))
                 
        session_fact = session_fact.withColumn(
            "checkout_to_purchase_rate",
            when(col("checkout_starts") > 0,
                 col("purchases") / col("checkout_starts")).otherwise(0))
                 
        session_fact = session_fact.withColumn(
            "conversion_rate",
            when(col("product_views") > 0,
                 col("purchases") / col("product_views")).otherwise(0))
                 
        # Add time-based features
        session_fact = session_fact.withColumn(
            "session_hour",
            hour(col("session_start")))
            
        session_fact = session_fact.withColumn(
            "is_peak_hour",
            col("session_hour").between(10, 19))
            
        return session_fact
    
    def calculate_user_engagement(self, session_fact: DataFrame) -> DataFrame:
        """Calculate user engagement metrics across sessions"""
        window_spec = Window.partitionBy("client_id").orderBy("session_start")
        
        engagement_df = session_fact.withColumn(
            "prev_session_end",
            lag("session_end", 1).over(window_spec))
            
        engagement_df = engagement_df.withColumn(
            "time_since_last_session",
            when(col("prev_session_end").isNotNull(),
                 (col("session_start").cast("long") - col("prev_session_end").cast("long")) / 3600)
            .otherwise(lit(None)))
            
        engagement_df = engagement_df.withColumn(
            "is_bounce",
            when(col("hit_count") == 1, True).otherwise(False))
            
        # Calculate session sequence number
        engagement_df = engagement_df.withColumn(
            "session_number",
            row_number().over(window_spec))
            
        # Calculate next session start time
        engagement_df = engagement_df.withColumn(
            "next_session_start",
            lead("session_start", 1).over(window_spec))
            
        return engagement_df