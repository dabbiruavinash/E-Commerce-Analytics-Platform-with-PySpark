class ReportingPipeline:
    def __init__(self, spark, connectors):
        self.spark = spark
        self.connectors = connectors
    
    def execute(self):
        df = self.connectors["synapse"].read_table("sales_report")
        df.write.mode("overwrite").saveAsTable("reports.daily_sales")