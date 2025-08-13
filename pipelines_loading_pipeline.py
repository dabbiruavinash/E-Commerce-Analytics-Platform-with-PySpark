class LoadingPipeline:
    def __init__(self, spark, connectors):
        self.spark = spark
        self.connectors = connectors
    
    def execute(self, datasets):
        for name, df in datasets.items():
            self.connectors["synapse"].write_table(df, name)