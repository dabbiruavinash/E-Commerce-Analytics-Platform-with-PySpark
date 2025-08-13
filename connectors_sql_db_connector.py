from pyspark.sql import DataFrame

class SQLDBConnector:
    def __init__(self, spark, config):
        self.spark = spark
        self.config = config
        
    def extract_data(self, table_name):
        jdbc_url = f"jdbc:sqlserver://{self.config.server}:1433;database={self.config.database}"
        
        return self.spark.read \
            .format("jdbc") \
            .option("url", jdbc_url) \
            .option("dbtable", self.config.tables[table_name]) \
            .option("user", self.config.username) \
            .option("password", self.config.password) \
            .option("driver", self.config.driver) \
            .option("fetchSize", self.config.fetch_size) \
            .load()
    
    def write_data(self, df, table_name, mode="append"):
        jdbc_url = f"jdbc:sqlserver://{self.config.server}:1433;database={self.config.database}"
        
        df.write \
            .format("jdbc") \
            .option("url", jdbc_url) \
            .option("dbtable", self.config.tables[table_name]) \
            .option("user", self.config.username) \
            .option("password", self.config.password) \
            .option("driver", self.config.driver) \
            .mode(mode) \
            .save()