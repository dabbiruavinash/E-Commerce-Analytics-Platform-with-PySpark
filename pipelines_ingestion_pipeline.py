from pyspark.sql import DataFrame

class IngestionPipeline:
    def __init__(self, spark, connectors):
        self.spark = spark
        self.connectors = connectors
    
    def execute(self):
        sources = {
            "customers": self.connectors["sql_db"].extract_data("customers"),
            "products": self.connectors["sql_db"].extract_data("products"),
            "transactions": self.connectors["webshop"].extract_data("orders"),
            "campaigns": self.connectors["gads"].extract_data()
        }
        return sources