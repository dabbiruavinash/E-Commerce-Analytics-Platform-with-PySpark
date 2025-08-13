from pyspark.sql import DataFrame

def table_exists(spark, table_name):
    return spark.catalog._jcatalog.tableExists(table_name)

def create_table(spark, df, table_name):
    df.write.saveAsTable(table_name)