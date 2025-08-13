from pyspark.sql import DataFrame
from pyspark.sql.functions import count, when, isnull, col, lit
from typing import Dict, List

class DataQualityService:
    def __init__(self, spark):
        self.spark = spark
        
    def validate_not_null(self, df: DataFrame, columns: List[str]) -> Dict[str, int]:
        """Validate that specified columns don't contain null values"""
        results = {}
        for column in columns:
            null_count = df.filter(col(column).isNull()).count()
            results[column] = null_count
        return results
    
    def validate_unique(self, df: DataFrame, columns: List[str]) -> Dict[str, int]:
        """Validate uniqueness of specified columns"""
        results = {}
        for column in columns:
            total_count = df.count()
            distinct_count = df.select(column).distinct().count()
            results[column] = total_count - distinct_count
        return results
    
    def validate_values(self, df: DataFrame, column: str, allowed_values: List) -> int:
        """Validate column values against allowed set"""
        invalid_count = df.filter(~col(column).isin(allowed_values)).count()
        return invalid_count
    
    def validate_referential_integrity(self, df: DataFrame, reference_df: DataFrame, 
                                     join_columns: List[str]) -> int:
        """Validate referential integrity between two dataframes"""
        return df.join(
            reference_df.select(*join_columns).distinct(),
            on=join_columns,
            how="left_anti"
        ).count()
    
    def generate_quality_report(self, df: DataFrame, table_name: str) -> DataFrame:
        """Generate comprehensive data quality report"""
        # Basic metrics
        total_records = df.count()
        columns = df.columns
        
        # Calculate null counts for all columns
        null_exprs = [count(when(isnull(c), c)).alias(c) for c in columns]
        null_counts = df.select(*null_exprs).collect()[0].asDict()
        
        # Calculate duplicate counts for all columns
        duplicate_counts = {}
        for column in columns:
            duplicate_counts[column] = df.count() - df.select(column).distinct().count()
        
        # Create report DataFrame
        report_data = []
        for column in columns:
            report_data.append({
                "table_name": table_name,
                "column_name": column,
                "total_records": total_records,
                "null_count": null_counts[column],
                "null_percentage": (null_counts[column] / total_records) * 100,
                "distinct_count": df.select(column).distinct().count(),
                "duplicate_count": duplicate_counts[column]
            })
            
        return self.spark.createDataFrame(report_data)