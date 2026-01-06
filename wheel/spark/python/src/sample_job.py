"""
Sample PySpark Job for Wheel Product
This script demonstrates common PySpark transformations and operations
"""

import argparse
import logging
from datetime import datetime

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, lit, when, concat, upper, lower, trim,
    current_timestamp, to_date, datediff, 
    sum as spark_sum, count, avg, max as spark_max
)
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, 
    DoubleType, DateType, TimestampType
)


# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


class WheelDataProcessor:
    """
    A sample PySpark job processor for ETL operations
    """
    
    def __init__(self, spark):
        self.spark = spark
        
    def extract_data(self, source_path, target_path):
        """
        Extract data from source and perform initial validation
        """
        logger.info(f"Extracting data from {source_path}")
        
        # Read data (supports multiple formats)
        df = self.spark.read.format("parquet").load(source_path)
        
        # Log basic statistics
        logger.info(f"Record count: {df.count()}")
        logger.info(f"Schema: {df.schema}")
        
        # Add extraction metadata
        df = df.withColumn("extraction_timestamp", current_timestamp())
        
        # Write to staging area
        df.write.mode("overwrite").parquet(target_path)
        logger.info(f"Data extracted successfully to {target_path}")
        
        return df
    
    def transform_data(self, source_path, target_path):
        """
        Apply business transformations to the data
        """
        logger.info(f"Transforming data from {source_path}")
        
        # Read staging data
        df = self.spark.read.parquet(source_path)
        
        # Sample transformations
        df_transformed = df \
            .filter(col("status").isNotNull()) \
            .withColumn("customer_name_upper", upper(col("customer_name"))) \
            .withColumn("product_category", 
                when(col("product_id").startswith("A"), "Category_A")
                .when(col("product_id").startswith("B"), "Category_B")
                .otherwise("Other")) \
            .withColumn("days_since_order", 
                datediff(current_timestamp(), col("order_date"))) \
            .withColumn("high_value_flag",
                when(col("order_amount") > 1000, "Y").otherwise("N")) \
            .withColumn("processing_timestamp", current_timestamp())
        
        # Calculate aggregations
        df_aggregated = df_transformed.groupBy("product_category", "status") \
            .agg(
                count("*").alias("record_count"),
                spark_sum("order_amount").alias("total_amount"),
                avg("order_amount").alias("avg_amount"),
                spark_max("order_date").alias("latest_order_date")
            )
        
        logger.info("Sample aggregated data:")
        df_aggregated.show(10, truncate=False)
        
        # Write transformed data
        df_transformed.write.mode("overwrite") \
            .partitionBy("product_category") \
            .parquet(target_path)
        
        logger.info(f"Data transformed successfully to {target_path}")
        
        return df_transformed
    
    def load_data(self, source_path, target_table):
        """
        Load processed data into target table
        """
        logger.info(f"Loading data from {source_path} to {target_table}")
        
        # Read processed data
        df = self.spark.read.parquet(source_path)
        
        # Data quality checks
        null_check = df.filter(col("customer_name").isNull()).count()
        if null_check > 0:
            logger.warning(f"Found {null_check} records with null customer names")
        
        # Write to target table
        df.write.mode("overwrite") \
            .format("parquet") \
            .saveAsTable(target_table)
        
        logger.info(f"Data loaded successfully to {target_table}")
        logger.info(f"Final record count: {df.count()}")
        
        return df
    
    def run_data_quality_checks(self, df):
        """
        Run data quality validations
        """
        logger.info("Running data quality checks...")
        
        # Check for duplicates
        total_records = df.count()
        distinct_records = df.distinct().count()
        
        if total_records != distinct_records:
            logger.warning(f"Found {total_records - distinct_records} duplicate records")
        
        # Check for null values in critical columns
        critical_columns = ["customer_id", "order_id", "order_date"]
        for column in critical_columns:
            null_count = df.filter(col(column).isNull()).count()
            if null_count > 0:
                logger.error(f"Column {column} has {null_count} null values")
        
        logger.info("Data quality checks completed")


def parse_arguments():
    """
    Parse command line arguments
    """
    parser = argparse.ArgumentParser(description='Wheel PySpark ETL Job')
    
    parser.add_argument('--job-type', type=str, required=True,
                        choices=['extract', 'transform', 'load'],
                        help='Type of job to run')
    parser.add_argument('--source-path', type=str, required=True,
                        help='Source data path')
    parser.add_argument('--target-path', type=str, default=None,
                        help='Target data path')
    parser.add_argument('--target-table', type=str, default=None,
                        help='Target table name')
    
    return parser.parse_args()


def main():
    """
    Main entry point for the PySpark job
    """
    # Parse arguments
    args = parse_arguments()
    
    logger.info("=" * 80)
    logger.info("Starting Wheel PySpark Job")
    logger.info(f"Job Type: {args.job_type}")
    logger.info(f"Source Path: {args.source_path}")
    logger.info("=" * 80)
    
    # Initialize Spark Session
    spark = SparkSession.builder \
        .appName(f"Wheel_{args.job_type}_Job") \
        .enableHiveSupport() \
        .getOrCreate()
    
    try:
        # Set log level
        spark.sparkContext.setLogLevel("WARN")
        
        # Initialize processor
        processor = WheelDataProcessor(spark)
        
        # Execute based on job type
        if args.job_type == 'extract':
            processor.extract_data(args.source_path, args.target_path)
        
        elif args.job_type == 'transform':
            processor.transform_data(args.source_path, args.target_path)
        
        elif args.job_type == 'load':
            processor.load_data(args.source_path, args.target_table)
        
        logger.info("Job completed successfully!")
        
    except Exception as e:
        logger.error(f"Job failed with error: {str(e)}", exc_info=True)
        raise
    
    finally:
        # Stop Spark session
        spark.stop()
        logger.info("Spark session stopped")


if __name__ == "__main__":
    main()

