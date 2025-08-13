from pyspark.sql import DataFrame
from pyspark.sql.functions import col

def rename_columns(df, rename_map):
    for old_name, new_name in rename_map.items():
        df = df.withColumnRenamed(old_name, new_name)
    return df

def drop_columns(df, columns):
    return df.drop(*columns)

def filter_by_date(df, date_col, start_date, end_date):
    return df.filter(col(date_col).between(start_date, end_date))