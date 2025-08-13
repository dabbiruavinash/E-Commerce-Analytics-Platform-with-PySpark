from pyspark.sql.functions import col, date_format

def extract_date_parts(df, date_col):
    return df.withColumn("year", date_format(col(date_col), "yyyy")) \
             .withColumn("month", date_format(col(date_col), "MM")) \
             .withColumn("day", date_format(col(date_col), "dd"))

def add_date_diff(df, start_col, end_col, output_col):
    return df.withColumn(output_col, datediff(col(end_col), col(start_col)))