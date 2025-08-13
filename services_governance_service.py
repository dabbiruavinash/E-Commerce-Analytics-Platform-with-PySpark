from pyspark.sql import DataFrame

class GovernanceService:
    def __init__(self, spark):
        self.spark = spark
    
    def track_lineage(self, source, destination, transformation):
        self.spark.sql(f"""
            INSERT INTO governance.data_lineage 
            VALUES ('{source}', '{destination}', '{transformation}', current_timestamp())
        """)
    
    def log_sensitive_data(self, table, column, data_type):
        self.spark.sql(f"""
            INSERT INTO governance.sensitive_data 
            VALUES ('{table}', '{column}', '{data_type}', current_timestamp())
        """)