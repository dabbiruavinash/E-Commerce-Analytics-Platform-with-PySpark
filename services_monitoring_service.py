from pyspark.sql import DataFrame
from pyspark.sql.functions import (
    col, lit, current_timestamp, count, sum as spark_sum,
    avg, min, max, stddev, approx_count_distinct
)
from typing import Dict, List

class MonitoringService:
    def __init__(self, spark):
        self.spark = spark
        
    def log_pipeline_execution(self, pipeline_name: str, status: str, 
                             records_processed: int, error_message: str = None):
        """Log pipeline execution details"""
        log_df = self.spark.createDataFrame([{
            "pipeline_name": pipeline_name,
            "execution_timestamp": current_timestamp(),
            "status": status,
            "records_processed": records_processed,
            "error_message": error_message
        }])
        
        log_df.write.format("delta").mode("append") \
            .saveAsTable("monitoring.pipeline_execution_logs")
            
    def track_data_lineage(self, source: str, destination: str, 
                          transformation: str, records_count: int):
        """Track data lineage between sources and destinations"""
        lineage_df = self.spark.createDataFrame([{
            "source": source,
            "destination": destination,
            "transformation": transformation,
            "records_count": records_count,
            "timestamp": current_timestamp()
        }])
        
        lineage_df.write.format("delta").mode("append") \
            .saveAsTable("monitoring.data_lineage")
            
    def generate_data_profile(self, df: DataFrame, table_name: str) -> DataFrame:
        """Generate comprehensive data profile statistics"""
        # Calculate basic statistics for all columns
        numeric_cols = [f.name for f in df.schema.fields 
                       if isinstance(f.dataType, (IntegerType, DoubleType, FloatType, LongType))]
        
        string_cols = [f.name for f in df.schema.fields 
                      if isinstance(f.dataType, (StringType))]
        
        stats = []
        
        # Numeric column statistics
        for col_name in numeric_cols:
            col_stats = df.select(
                lit(col_name).alias("column_name"),
                lit("numeric").alias("data_type"),
                count(col(col_name)).alias("count"),
                approx_count_distinct(col(col_name)).alias("distinct_count"),
                avg(col(col_name)).alias("mean"),
                min(col(col_name)).alias("min"),
                max(col(col_name)).alias("max"),
                stddev(col(col_name)).alias("stddev")
            ).collect()[0].asDict()
            
            stats.append(col_stats)
            
        # String column statistics
        for col_name in string_cols:
            col_stats = df.select(
                lit(col_name).alias("column_name"),
                lit("string").alias("data_type"),
                count(col(col_name)).alias("count"),
                approx_count_distinct(col(col_name)).alias("distinct_count"),
                lit(None).alias("mean"),
                lit(None).alias("min"),
                lit(None).alias("max"),
                lit(None).alias("stddev")
            ).collect()[0].asDict()
            
            stats.append(col_stats)
            
        # Create profile DataFrame
        profile_df = self.spark.createDataFrame(stats)
        profile_df = profile_df.withColumn("table_name", lit(table_name)) \
                              .withColumn("profile_timestamp", current_timestamp())
                              
        return profile_df
    
    def detect_anomalies(self, current_stats: DataFrame, 
                        baseline_stats: DataFrame, 
                        threshold: float = 0.2) -> DataFrame:
        """Detect anomalies compared to baseline statistics"""
        # Join current and baseline stats
        comparison_df = current_stats.join(
            baseline_stats,
            on=["table_name", "column_name"],
            how="left"
        )
        
        # Calculate differences
        anomaly_conditions = []
        for metric in ["count", "distinct_count", "mean"]:
            if metric in current_stats.columns and metric in baseline_stats.columns:
                anomaly_conditions.append(
                    (abs(col(f"current.{metric}") - col(f"baseline.{metric}")) / 
                    col(f"baseline.{metric}")) > threshold
                )
                
        # Flag anomalies
        anomaly_df = comparison_df.withColumn(
            "is_anomaly",
            when(coalesce(*anomaly_conditions), True).otherwise(False))
            
        return anomaly_df.filter(col("is_anomaly"))