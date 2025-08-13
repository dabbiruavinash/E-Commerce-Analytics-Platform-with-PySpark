from pyspark.sql import DataFrame

class TransformationPipeline:
    def __init__(self, spark, models):
        self.spark = spark
        self.models = models
    
    def execute(self, sources):
        return {
            "customer_dim": self.models["customer"].create_dimension(sources["customers"]),
            "product_dim": self.models["product"].create_dimension(sources["products"]),
            "transaction_fact": self.models["transaction"].create_fact(sources["transactions"])
        }