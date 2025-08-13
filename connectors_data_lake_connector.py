from pyspark.sql import DataFrame
from pyspark.sql.functions import lit, current_timestamp
from typing import Optional

class DataLakeConnector:
    def __init__(self, spark, config):
        self.spark = spark
        self.config = config
        self.base_path = f"abfss://{self.config.container}@{self.config.account}.dfs.core.windows.net"
        
    def read_data(self, path: str, format: str = "delta", 
                 version: Optional[int] = None) -> DataFrame:
        """Read data from Data Lake"""
        full_path = f"{self.base_path}/{path}"
        
        reader = self.spark.read.format(format)
        
        if version is not None and format == "delta":
            reader = reader.option("versionAsOf", version)
            
        return reader.load(full_path)
    
    def write_data(self, df: DataFrame, path: str, format: str = "delta",
                  mode: str = "overwrite", partition_by: Optional[list] = None,
                  merge_schema: bool = False, optimize_write: bool = True):
        """Write data to Data Lake"""
        full_path = f"{self.base_path}/{path}"
        
        writer = df.write.format(format).mode(mode)
        
        if partition_by:
            writer = writer.partitionBy(*partition_by)
            
        if format == "delta":
            writer = writer.option("mergeSchema", merge_schema)
            
        if optimize_write:
            writer = writer.option("maxRecordsPerFile", 1000000)
            
        # Add metadata columns
        df_with_metadata = df.withColumn("_load_timestamp", current_timestamp()) \
                            .withColumn("_load_process", lit("spark_etl"))
                            
        writer.save(full_path)
        
    def optimize_table(self, path: str, zorder_by: Optional[list] = None):
        """Optimize Delta table"""
        full_path = f"{self.base_path}/{path}"
        
        if zorder_by:
            self.spark.sql(f"""
                OPTIMIZE delta.`{full_path}`
                ZORDER BY ({','.join(zorder_by)})
            """)
        else:
            self.spark.sql(f"OPTIMIZE delta.`{full_path}`")
            
    def vacuum_table(self, path: str, retention_hours: int = 168):
        """Clean up Delta table versions"""
        full_path = f"{self.base_path}/{path}"
        self.spark.sql(f"""
            VACUUM delta.`{full_path}`
            RETAIN {retention_hours} HOURS
        """)