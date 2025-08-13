from pyspark.sql import DataFrame
from pyspark.sql.functions import col, count, when, isnull

class ValidationService:
    def validate_not_null(self, df: DataFrame, columns: list) -> dict:
        return {col: df.filter(col(col).isNull()).count() for col in columns}
    
    def validate_unique(self, df: DataFrame, columns: list) -> dict:
        return {col: df.count() - df.select(col).distinct().count() for col in columns}
    
    def validate_values(self, df: DataFrame, column: str, allowed: list) -> int:
        return df.filter(~col(column).isin(allowed)).count()