class MonitoringPipeline:
    def __init__(self, spark, services):
        self.spark = spark
        self.services = services
    
    def execute(self, datasets):
        for name, df in datasets.items():
            self.services["monitoring"].log_data_quality(name, df)