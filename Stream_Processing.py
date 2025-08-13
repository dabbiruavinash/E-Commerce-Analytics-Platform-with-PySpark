# In realtime_pipeline.py
from pyspark.sql.streaming import DataStreamReader

class RealtimePipeline:
    def __init__(self, spark):
        self.spark = spark
        
    def process_clickstream(self):
        # Read from Kafka
        kafka_df = self.spark.readStream \
            .format("kafka") \
            .option("kafka.bootstrap.servers", "kafka-server:9092") \
            .option("subscribe", "ecommerce-clicks") \
            .load()
        
        # Parse JSON data
        clickstream_schema = """
            user_id STRING, 
            session_id STRING, 
            page_url STRING, 
            event_timestamp TIMESTAMP, 
            product_id STRING
        """
        clicks_df = kafka_df.selectExpr("CAST(value AS STRING)") \
            .select(from_json("value", clickstream_schema).alias("data")) \
            .select("data.*")
        
        # Add watermark for late data handling
        clicks_with_watermark = clicks_df.withWatermark("event_timestamp", "5 minutes")
        
        # Sessionization with window
        windowed_clicks = clicks_with_watermark \
            .groupBy(
                window("event_timestamp", "30 minutes"),
                "user_id",
                "session_id"
            ) \
            .agg(
                count("*").alias("click_count"),
                collect_list("product_id").alias("viewed_products")
            )
        
        # Write to Delta Lake
        query = windowed_clicks.writeStream \
            .outputMode("append") \
            .format("delta") \
            .option("checkpointLocation", "/delta/events/_checkpoints/clickstream") \
            .start("/delta/events/clickstream")
        
        return query