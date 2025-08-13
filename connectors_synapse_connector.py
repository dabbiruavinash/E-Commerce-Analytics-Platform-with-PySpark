from pyspark.sql import DataFrame

class SynapseConnector:
    def __init__(self, spark, config):
        self.spark = spark
        self.config = config
        
    def read_table(self, table_name):
        return self.spark.read \
            .format("com.databricks.spark.sqldw") \
            .option("url", f"jdbc:sqlserver://{self.config.sql_pool_server}") \
            .option("user", self.config.sql_pool_user) \
            .option("password", self.config.sql_pool_password) \
            .option("dbTable", self.config.tables[table_name]) \
            .option("tempDir", self.config.temp_dir) \
            .load()
    
    def write_table(self, df, table_name, mode="overwrite"):
        df.write \
            .format("com.databricks.spark.sqldw") \
            .option("url", f"jdbc:sqlserver://{self.config.sql_pool_server}") \
            .option("user", self.config.sql_pool_user) \
            .option("password", self.config.sql_pool_password) \
            .option("dbTable", self.config.tables[table_name]) \
            .option("tempDir", self.config.temp_dir) \
            .mode(mode) \
            .save()