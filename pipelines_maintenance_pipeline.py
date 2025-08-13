class MaintenancePipeline:
    def __init__(self, spark, services):
        self.spark = spark
        self.services = services
    
    def optimize_tables(self):
        self.spark.sql("OPTIMIZE sales.fact_transactions")
        self.spark.sql("VACUUM sales.fact_transactions RETAIN 168 HOURS")
    
    def clean_temp_files(self):
        self.services["file"].clean_directory("/temp/spark")