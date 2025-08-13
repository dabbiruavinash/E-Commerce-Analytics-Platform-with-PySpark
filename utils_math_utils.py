from pyspark.sql.functions import col, sqrt, log

def calculate_z_score(df, value_col, mean, stddev):
    return df.withColumn("z_score", (col(value_col) - mean) / stddev)

def calculate_log_transform(df, col_name, new_col):
    return df.withColumn(new_col, log(col(col_name)))