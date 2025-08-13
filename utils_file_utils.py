import os
from pyspark.sql import DataFrame

def read_parquet(spark, path):
    return spark.read.parquet(path)

def write_parquet(df, path, mode="overwrite"):
    df.write.mode(mode).parquet(path)

def clean_directory(path):
    if os.path.exists(path):
        for file in os.listdir(path):
            os.remove(os.path.join(path, file))