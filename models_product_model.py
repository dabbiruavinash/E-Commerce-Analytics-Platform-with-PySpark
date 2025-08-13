from pyspark.sql import DataFrame
from pyspark.sql.functions import (
    col, lit, when, md5, concat_ws, current_timestamp,
    regexp_extract, split, trim, lower
)
from typing import Dict

class ProductModel:
    def __init__(self, spark):
        self.spark = spark
        
    def create_dimension(self, product_df: DataFrame, 
                        inventory_df: DataFrame) -> DataFrame:
        """Create product dimension with inventory snapshot"""
        # Standardize product categories
        product_df = self._standardize_categories(product_df)
        
        # Join with inventory data
        product_dim = product_df.join(
            inventory_df,
            on="product_id",
            how="left"
        )
        
        # Add product key
        product_dim = product_dim.withColumn(
            "product_key",
            md5(concat_ws("|", col("product_id"), col("sku")))
        )
        
        # Add current timestamp
        product_dim = product_dim.withColumn(
            "snapshot_timestamp",
            current_timestamp())
        
        # Calculate stock status
        product_dim = product_dim.withColumn(
            "stock_status",
            when(col("quantity_in_stock") <= 0, "out_of_stock")
            .when(col("quantity_in_stock") < col("minimum_required"), "low_stock")
            .otherwise("in_stock"))
            
        # Add derived columns
        product_dim = product_dim.withColumn(
            "has_discount",
            col("discount_price").isNotNull())
            
        product_dim = product_dim.withColumn(
            "profit_margin",
            (col("price") - col("cost")) / col("price"))
            
        return product_dim
    
    def _standardize_categories(self, product_df: DataFrame) -> DataFrame:
        """Standardize product categories hierarchy"""
        # Extract main category and subcategory
        product_df = product_df.withColumn(
            "category_hierarchy",
            split(trim(col("category_path")), "/"))
            
        product_df = product_df.withColumn(
            "main_category",
            lower(col("category_hierarchy")[0]))
            
        product_df = product_df.withColumn(
            "sub_category",
            when(size(col("category_hierarchy")) > 1,
                 lower(col("category_hierarchy")[1]))
            .otherwise(lit(None)))
            
        # Clean up product names
        product_df = product_df.withColumn(
            "product_name_clean",
            regexp_extract(col("product_name"), r"^([^\[]+)", 1))
            
        return product_df
    
    def create_product_performance(self, product_dim: DataFrame, 
                                 transaction_fact: DataFrame) -> DataFrame:
        """Create product performance fact table"""
        # Aggregate transaction data by product
        product_performance = transaction_fact.groupBy("product_id").agg(
            count("*").alias("total_orders"),
            sum("quantity").alias("total_units_sold"),
            sum("revenue").alias("total_revenue"),
            avg("unit_price").alias("average_selling_price"),
            sum("profit").alias("total_profit")
        )
        
        # Join with product dimension
        product_performance = product_performance.join(
            product_dim,
            on="product_id",
            how="left"
        )
        
        # Calculate additional metrics
        product_performance = product_performance.withColumn(
            "conversion_rate",
            col("total_orders") / col("total_views")))
            
        product_performance = product_performance.withColumn(
            "profit_margin_percentage",
            (col("total_profit") / col("total_revenue")) * 100)
            
        return product_performance