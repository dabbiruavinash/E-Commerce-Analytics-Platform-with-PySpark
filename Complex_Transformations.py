# In transformation_service.py
from pyspark.sql import Window
from pyspark.sql.functions import col, lag, when, sum as spark_sum, dense_rank

class TransformationService:
    def transform_ga_data(self, ga_df):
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
            spark_sum("new_session").over(window_spec_session)
        
        # Rank hits within sessions
        window_spec_hit_rank = Window.partitionBy("client_id", "session_id").orderBy("hit_timestamp")
        ga_df = ga_df.withColumn("hit_number", dense_rank().over(window_spec_hit_rank))
        
        return ga_df