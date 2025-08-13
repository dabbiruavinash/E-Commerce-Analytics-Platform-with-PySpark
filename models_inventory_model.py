from pyspark.sql import DataFrame
from pyspark.sql.functions import (
    col, lit, current_timestamp, datediff, 
    lag, lead, row_number, sum as spark_sum,
    when, avg, stddev
)
from pyspark.sql.window import Window

class InventoryModel:
    def __init__(self, spark):
        self.spark = spark
        
    def create_snapshot(self, inventory_df: DataFrame) -> DataFrame:
        """Create inventory snapshot with current stock levels"""
        # Get the latest inventory record for each product
        window_spec = Window.partitionBy("product_id").orderBy(col("snapshot_timestamp").desc())
        
        latest_inventory = inventory_df.withColumn(
            "row_num",
            row_number().over(window_spec)
        ).filter(col("row_num") == 1).drop("row_num")
        
        return latest_inventory
    
    def calculate_inventory_turnover(self, inventory_snapshot: DataFrame,
                                   transaction_fact: DataFrame,
                                   period_days: int = 30) -> DataFrame:
        """Calculate inventory turnover metrics"""
        # Aggregate transactions for the period
        recent_transactions = transaction_fact.filter(
            col("transaction_date") >= date_sub(current_timestamp(), period_days))
            
        product_sales = recent_transactions.groupBy("product_id").agg(
            sum("quantity").alias("units_sold"),
            sum("revenue").alias("period_revenue")
        )
        
        # Join with inventory data
        turnover_df = inventory_snapshot.join(
            product_sales,
            on="product_id",
            how="left"
        ).fillna(0, subset=["units_sold", "period_revenue"])
        
        # Calculate turnover metrics
        turnover_df = turnover_df.withColumn(
            "turnover_rate",
            when(col("quantity_in_stock") > 0,
                 col("units_sold") / col("quantity_in_stock")).otherwise(0))
                 
        turnover_df = turnover_df.withColumn(
            "days_of_inventory",
            when(col("units_sold") > 0,
                 col("quantity_in_stock") / (col("units_sold") / period_days))
            .otherwise(lit(None)))
            
        turnover_df = turnover_df.withColumn(
            "stockout_risk",
            when(col("days_of_inventory").isNotNull(),
                 when(col("days_of_inventory") < 7, "high")
                 .when(col("days_of_inventory") < 14, "medium")
                 .otherwise("low"))
            .otherwise("unknown"))
            
        return turnover_df
    
    def detect_abnormal_inventory(self, inventory_history: DataFrame,
                                z_score_threshold: float = 2.5) -> DataFrame:
        """Detect abnormal inventory changes using statistical methods"""
        # Calculate daily inventory changes
        window_spec = Window.partitionBy("product_id").orderBy("snapshot_date")
        
        inventory_changes = inventory_history.withColumn(
            "prev_quantity",
            lag("quantity_in_stock", 1).over(window_spec))
            
        inventory_changes = inventory_changes.withColumn(
            "inventory_change",
            col("quantity_in_stock") - col("prev_quantity"))
            
        # Calculate statistics by product
        product_stats = inventory_changes.groupBy("product_id").agg(
            avg("inventory_change").alias("avg_change"),
            stddev("inventory_change").alias("stddev_change")
        )
        
        # Join back to identify anomalies
        anomaly_df = inventory_changes.join(
            product_stats,
            on="product_id",
            how="left"
        ).withColumn(
            "z_score",
            (col("inventory_change") - col("avg_change")) / col("stddev_change"))
            
        anomaly_df = anomaly_df.filter(
            abs(col("z_score")) > z_score_threshold)
            
        return anomaly_df