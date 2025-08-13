from pyspark.sql.streaming import DataStreamWriter

class RealTimePipeline:
    def __init__(self, spark, connectors):
        self.spark = spark
        self.connectors = connectors
    
    def process_stream(self):
        stream_df = self.connectors["kafka"].read_stream("ecommerce_events")
        
        query = stream_df.writeStream \
            .outputMode("append") \
            .foreachBatch(self._process_batch) \
            .start()
        
        return query
    
    def _process_batch(self, df, batch_id):
        # Process each micro-batch
        df.write.mode("append").saveAsTable("events.raw_events")