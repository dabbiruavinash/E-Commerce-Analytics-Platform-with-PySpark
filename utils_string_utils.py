from pyspark.sql.functions import col, trim, lower, regexp_replace

def clean_string_columns(df, columns):
    for col_name in columns:
        df = df.withColumn(col_name, trim(lower(regexp_replace(col(col_name), "[^a-zA-Z0-9 ]", ""))))
    return df

def concatenate_columns(df, new_col, cols, sep=" "):
    return df.withColumn(new_col, concat_ws(sep, *[col(c) for c in cols]))