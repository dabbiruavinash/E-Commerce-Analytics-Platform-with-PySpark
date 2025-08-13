from pyspark.sql import SparkSession

def create_spark_session(app_name):
    return SparkSession.builder \
        .appName(app_name) \
        .config("spark.sql.shuffle.partitions", "200") \
        .config("spark.executor.memory", "8g") \
        .getOrCreate()

def show_df(df, n=5):
    return df.limit(n).toPandas()

def cache_df(df):
    return df.cache()