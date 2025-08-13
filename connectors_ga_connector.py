from pyspark.sql import DataFrame
from pyspark.sql.functions import col, to_date, regexp_extract
from typing import Dict, Optional
from datetime import datetime
import json

class GAConnector:
    def __init__(self, spark, config):
        self.spark = spark
        self.config = config
        self.service_account_key = self._load_service_account_key()
        
    def _load_service_account_key(self) -> Dict:
        """Load Google Service Account credentials"""
        with open(self.config.service_account_path) as f:
            return json.load(f)
    
    def extract_data(self, start_date: str = None, end_date: str = None) -> DataFrame:
        """Extract data from Google Analytics API"""
        if not start_date:
            start_date = (datetime.now() - timedelta(days=30)).strftime('%Y-%m-%d')
        if not end_date:
            end_date = datetime.now().strftime('%Y-%m-%d')
            
        # Using Spark's Google BigQuery connector
        df = self.spark.read.format("bigquery") \
            .option("credentials", json.dumps(self.service_account_key)) \
            .option("project", self.config.project_id) \
            .option("dataset", self.config.dataset) \
            .option("table", self.config.table) \
            .option("filter", f"date between '{start_date}' and '{end_date}'") \
            .load()
            
        return self._transform_raw_data(df)
    
    def _transform_raw_data(self, df: DataFrame) -> DataFrame:
        """Apply initial transformations to GA data"""
        return df.withColumn("date", to_date(col("date"))) \
            .withColumn("device_category", col("device.deviceCategory")) \
            .withColumn("source_medium", 
                       regexp_extract(col("trafficSource.source"), r"^(.*)\/(.*)$", 0)) \
            .withColumn("campaign", col("trafficSource.campaign")) \
            .drop("device", "trafficSource")