from pyspark.sql import DataFrame
from pyspark.sql.functions import (
    col, sum as spark_sum, count, when, lit, 
    date_add, datediff, round, expr, row_number
)
from pyspark.sql.window import Window

class CampaignModel:
    def __init__(self, spark):
        self.spark = spark
        
    def create_fact(self, gads_df: DataFrame, ga_df: DataFrame) -> DataFrame:
        """Create campaign performance fact table"""
        # Aggregate Google Ads data at campaign level
        campaign_performance = gads_df.groupBy(
            "campaign_id",
            "campaign_name",
            "date"
        ).agg(
            sum("impressions").alias("impressions"),
            sum("clicks").alias("clicks"),
            sum("cost").alias("cost"),
            sum("conversions").alias("conversions")
        )
        
        # Calculate metrics
        campaign_performance = campaign_performance.withColumn(
            "ctr",
            when(col("impressions") > 0, 
                 col("clicks") / col("impressions")).otherwise(0))
                 
        campaign_performance = campaign_performance.withColumn(
            "cpc",
            when(col("clicks") > 0,
                 col("cost") / col("clicks")).otherwise(0))
                 
        campaign_performance = campaign_performance.withColumn(
            "conversion_rate",
            when(col("clicks") > 0,
                 col("conversions") / col("clicks")).otherwise(0))
        
        # Join with GA data for onsite metrics
        ga_campaign_metrics = ga_df.groupBy(
            "campaign",
            "date"
        ).agg(
            count("*").alias("sessions"),
            sum("transaction_revenue").alias("revenue"),
            sum(when(col("has_transaction"), 1).otherwise(0)).alias("transactions")
        )
        
        campaign_fact = campaign_performance.join(
            ga_campaign_metrics,
            (campaign_performance.campaign_name == ga_campaign_metrics.campaign) &
            (campaign_performance.date == ga_campaign_metrics.date),
            "left"
        )
        
        # Calculate ROI and other combined metrics
        campaign_fact = campaign_fact.withColumn(
            "roi",
            when(col("cost") > 0,
                 (col("revenue") - col("cost")) / col("cost")).otherwise(0))
                 
        campaign_fact = campaign_fact.withColumn(
            "revenue_per_conversion",
            when(col("conversions") > 0,
                 col("revenue") / col("conversions")).otherwise(0))
                 
        # Add campaign duration information
        window_spec = Window.partitionBy("campaign_id").orderBy("date")
        campaign_fact = campaign_fact.withColumn(
            "campaign_day",
            row_number().over(window_spec))
            
        return campaign_fact
    
    def calculate_attribution(self, campaign_fact: DataFrame, 
                            transactions_df: DataFrame, 
                            attribution_model: str = "last_click") -> DataFrame:
        """Calculate campaign attribution based on specified model"""
        if attribution_model == "last_click":
            # Last click attribution
            window_spec = Window.partitionBy("transaction_id") \
                              .orderBy(col("session_timestamp").desc())
                              
            attributed_transactions = transactions_df.withColumn(
                "row_num",
                row_number().over(window_spec)
            ).filter(col("row_num") == 1)
            
        elif attribution_model == "first_click":
            # First click attribution
            window_spec = Window.partitionBy("transaction_id") \
                              .orderBy("session_timestamp")
                              
            attributed_transactions = transactions_df.withColumn(
                "row_num",
                row_number().over(window_spec)
            ).filter(col("row_num") == 1)
            
        elif attribution_model == "linear":
            # Linear attribution (equal credit to all touchpoints)
            attributed_transactions = transactions_df.withColumn(
                "attribution_weight",
                lit(1.0) / count("*").over(
                    Window.partitionBy("transaction_id"))
            )
            
        # Aggregate attributed revenue by campaign
        attribution_df = attributed_transactions.groupBy("campaign_id").agg(
            sum("revenue").alias("attributed_revenue"),
            count("*").alias("attributed_conversions")
        )
        
        return attribution_df