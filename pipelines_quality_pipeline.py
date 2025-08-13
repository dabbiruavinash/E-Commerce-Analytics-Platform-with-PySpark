class QualityPipeline:
    def __init__(self, spark, services):
        self.spark = spark
        self.services = services
    
    def execute(self, df, table_name):
        report = {
            "null_counts": self.services["validation"].validate_not_null(df, df.columns),
            "unique_counts": self.services["validation"].validate_unique(df, ["id"]),
            "row_count": df.count()
        }
        self.services["logging"].info(f"Quality report for {table_name}: {report}")
        return report