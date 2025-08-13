from pyspark.sql import DataFrame

class KafkaConnector:
    def __init__(self, spark, config):
        self.spark = spark
        self.config = config
        
    def read_stream(self, topic):
        return self.spark.readStream \
            .format("kafka") \
            .option("kafka.bootstrap.servers", self.config.bootstrap_servers) \
            .option("subscribe", topic) \
            .option("startingOffsets", "latest") \
            .option("failOnDataLoss", "false") \
            .load()
    
    def write_stream(self, df, topic, checkpoint_location):
        return df.writeStream \
            .format("kafka") \
            .option("kafka.bootstrap.servers", self.config.bootstrap_servers) \
            .option("topic", topic) \
            .option("checkpointLocation", checkpoint_location) \
            .start()