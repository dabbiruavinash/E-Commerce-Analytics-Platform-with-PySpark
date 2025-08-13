class LoadingPipeline:
    def __init__(self, spark, datalake_connector, synapse_config):
        self.spark = spark
        self.datalake_connector = datalake_connector
        self.synapse_config = synapse_config
        
    def execute(self, transformed_datasets):
        # 1. Write transformed data to Data Lake (cleansed zone)
        self.datalake_connector.write_data(
            transformed_datasets['customer_dim'],
            "cleansed/customer_dim",
            format="delta",
            mode="overwrite",
            partitionBy=["load_date"]
        )
        
        self.datalake_connector.write_data(
            transformed_datasets['product_dim'],
            "cleansed/product_dim",
            format="delta",
            mode="overwrite",
            partitionBy=["category", "load_date"]
        )
        
        # 2. Write to Synapse
        self._write_to_synapse(transformed_datasets)
        
        # 3. Optimize Delta tables
        self._optimize_delta_tables()
    
    def _write_to_synapse(self, datasets):
        # Configure Synapse connection
        synapse_options = {
            "url": self.synapse_config.url,
            "tempDir": self.synapse_config.temp_dir,
            "user": self.synapse_config.user,
            "password": self.synapse_config.password,
            "forwardSparkAzureStorageCredentials": "true"
        }
        
        # Write each dataset to Synapse
        for name, df in datasets.items():
            df.write \
                .format("com.databricks.spark.sqldw") \
                .options(**synapse_options) \
                .option("dbTable", name) \
                .mode("overwrite") \
                .save()
    
    def _optimize_delta_tables(self):
        # Optimize Delta tables for performance
        self.spark.sql("OPTIMIZE delta.`abfss://cleansed@datalake.dfs.core.windows.net/customer_dim`")
        self.spark.sql("OPTIMIZE delta.`abfss://cleansed@datalake.dfs.core.windows.net/product_dim`")
        # Add ZORDER for frequently filtered columns
        self.spark.sql("OPTIMIZE delta.`abfss://cleansed@datalake.dfs.core.windows.net/customer_dim` ZORDER BY (customer_id)")