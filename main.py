
import sys
from datetime import datetime, timedelta
from pyspark.sql import SparkSession

# Import all config modules
from configs.ga_config import GAConfig
from configs.gads_config import GAdsConfig
from configs.sql_db_config import SQLDBConfig
from configs.webshop_config import WebshopConfig
from configs.data_lake_config import DataLakeConfig
from configs.databricks_config import DatabricksConfig
from configs.synapse_config import SynapseConfig

# Import all connector modules
from connectors.ga_connector import GAConnector
from connectors.gads_connector import GAdsConnector
from connectors.sql_db_connector import SQLDBConnector
from connectors.webshop_connector import WebshopConnector
from connectors.data_lake_connector import DataLakeConnector
from connectors.synapse_connector import SynapseConnector
from connectors.kafka_connector import KafkaConnector

# Import all model modules
from models.customer_model import CustomerModel
from models.product_model import ProductModel
from models.transaction_model import TransactionModel
from models.campaign_model import CampaignModel
from models.session_model import SessionModel
from models.inventory_model import InventoryModel
from models.user_model import UserModel
from models.category_model import CategoryModel
from models.location_model import LocationModel
from models.promotion_model import PromotionModel

# Import all service modules
from services.data_quality_service import DataQualityService
from services.monitoring_service import MonitoringService
from services.transformation_service import TransformationService
from services.orchestration_service import OrchestrationService
from services.logging_service import LoggingService
from services.validation_service import ValidationService
from services.encryption_service import EncryptionService
from services.serialization_service import SerializationService
from services.scheduling_service import SchedulingService
from services.alerting_service import AlertingService
from services.governance_service import GovernanceService
from services.security_service import SecurityService
from services.backup_service import BackupService

# Import all pipeline modules
from pipelines.ingestion_pipeline import IngestionPipeline
from pipelines.transformation_pipeline import TransformationPipeline
from pipelines.loading_pipeline import LoadingPipeline
from pipelines.monitoring_pipeline import MonitoringPipeline
from pipelines.reporting_pipeline import ReportingPipeline
from pipelines.real_time_pipeline import RealTimePipeline
from pipelines.ml_pipeline import MLPipeline
from pipelines.quality_pipeline import QualityPipeline
from pipelines.maintenance_pipeline import MaintenancePipeline
from pipelines.api_pipeline import APIPipeline

# Import all utility modules
from utils.spark_utils import create_spark_session, show_df, cache_df
from utils.data_utils import rename_columns, drop_columns, filter_by_date
from utils.date_utils import extract_date_parts, add_date_diff
from utils.string_utils import clean_string_columns, concatenate_columns
from utils.file_utils import read_parquet, write_parquet, clean_directory
from utils.math_utils import calculate_z_score, calculate_log_transform
from utils.network_utils import check_internet_connection, get_local_ip
from utils.db_utils import table_exists, create_table
from utils.test_utils import SparkTestBase
from utils.config_utils import load_json_config, load_yaml_config

class ECommerceAnalyticsPlatform:
    def __init__(self):
        """Initialize the entire platform with all modules"""
        # Initialize Spark session
        self.spark = create_spark_session("ECommerceAnalytics")
        
        # Initialize logging
        self.logger = LoggingService("ECommercePlatform")
        self.logger.info("Initializing E-Commerce Analytics Platform")
        
        # Load configurations
        self._initialize_configs()
        
        # Initialize connectors
        self._initialize_connectors()
        
        # Initialize services
        self._initialize_services()
        
        # Initialize models
        self._initialize_models()
        
        # Initialize pipelines
        self._initialize_pipelines()
        
        # Initialize utilities
        self._initialize_utilities()
        
        self.logger.info("Platform initialization completed")

    def _initialize_configs(self):
        """Initialize all configuration modules"""
        self.config = {
            'ga': GAConfig(),
            'gads': GAdsConfig(),
            'sql_db': SQLDBConfig(),
            'webshop': WebshopConfig(),
            'data_lake': DataLakeConfig(),
            'databricks': DatabricksConfig(),
            'synapse': SynapseConfig()
        }
        self.logger.info("Configuration modules initialized")

    def _initialize_connectors(self):
        """Initialize all data connectors"""
        self.connectors = {
            'ga': GAConnector(self.spark, self.config['ga']),
            'gads': GAdsConnector(self.spark, self.config['gads']),
            'sql_db': SQLDBConnector(self.spark, self.config['sql_db']),
            'webshop': WebshopConnector(self.spark, self.config['webshop']),
            'data_lake': DataLakeConnector(self.spark, self.config['data_lake']),
            'synapse': SynapseConnector(self.spark, self.config['synapse']),
            'kafka': KafkaConnector(self.spark, self.config['kafka'])
        }
        self.logger.info("Connector modules initialized")

    def _initialize_services(self):
        """Initialize all service modules"""
        self.services = {
            'data_quality': DataQualityService(self.spark),
            'monitoring': MonitoringService(self.spark),
            'transformation': TransformationService(self.spark),
            'orchestration': OrchestrationService(),
            'logging': LoggingService("PlatformServices"),
            'validation': ValidationService(),
            'encryption': EncryptionService(),
            'serialization': SerializationService(),
            'scheduling': SchedulingService(),
            'alerting': AlertingService(
                smtp_server="smtp.yourdomain.com",
                smtp_port=587,
                sender_email="alerts@yourdomain.com",
                sender_password="yourpassword"
            ),
            'governance': GovernanceService(self.spark),
            'security': SecurityService(),
            'backup': BackupService()
        }
        self.logger.info("Service modules initialized")

    def _initialize_models(self):
        """Initialize all data models"""
        self.models = {
            'customer': CustomerModel(self.spark),
            'product': ProductModel(self.spark),
            'transaction': TransactionModel(self.spark),
            'campaign': CampaignModel(self.spark),
            'session': SessionModel(self.spark),
            'inventory': InventoryModel(self.spark),
            'user': UserModel(self.spark),
            'category': CategoryModel(self.spark),
            'location': LocationModel(self.spark),
            'promotion': PromotionModel(self.spark)
        }
        self.logger.info("Model modules initialized")

    def _initialize_pipelines(self):
        """Initialize all data pipelines"""
        self.pipelines = {
            'ingestion': IngestionPipeline(self.spark, self.connectors),
            'transformation': TransformationPipeline(self.spark, self.models),
            'loading': LoadingPipeline(self.spark, self.connectors),
            'monitoring': MonitoringPipeline(self.spark, self.services),
            'reporting': ReportingPipeline(self.spark, self.connectors),
            'real_time': RealTimePipeline(self.spark, self.connectors),
            'ml': MLPipeline(),
            'quality': QualityPipeline(self.spark, self.services),
            'maintenance': MaintenancePipeline(self.spark, self.services),
            'api': APIPipeline(self.config['webshop'])
        }
        
        # Register pipelines with orchestration service
        for name, pipeline in self.pipelines.items():
            self.services['orchestration'].register_pipeline(name, pipeline.execute)
        
        self.logger.info("Pipeline modules initialized")

    def _initialize_utilities(self):
        """Initialize all utility modules"""
        self.utils = {
            'spark': {
                'create_session': create_spark_session,
                'show_df': show_df,
                'cache_df': cache_df
            },
            'data': {
                'rename': rename_columns,
                'drop': drop_columns,
                'filter_date': filter_by_date
            },
            'date': {
                'extract_parts': extract_date_parts,
                'date_diff': add_date_diff
            },
            'string': {
                'clean': clean_string_columns,
                'concat': concatenate_columns
            },
            'file': {
                'read_parquet': read_parquet,
                'write_parquet': write_parquet,
                'clean_dir': clean_directory
            },
            'math': {
                'z_score': calculate_z_score,
                'log_transform': calculate_log_transform
            },
            'network': {
                'check_connection': check_internet_connection,
                'get_ip': get_local_ip
            },
            'db': {
                'table_exists': table_exists,
                'create_table': create_table
            },
            'config': {
                'load_json': load_json_config,
                'load_yaml': load_yaml_config
            }
        }
        self.logger.info("Utility modules initialized")

    def run_batch_pipeline(self):
        """Execute the complete batch processing pipeline"""
        try:
            self.logger.info("Starting batch pipeline execution")
            
            # 1. Data Ingestion
            self.logger.info("Executing ingestion pipeline")
            raw_data = self.pipelines['ingestion'].execute()
            
            # 2. Data Transformation
            self.logger.info("Executing transformation pipeline")
            transformed_data = self.pipelines['transformation'].execute(raw_data)
            
            # 3. Data Quality Checks
            self.logger.info("Executing quality pipeline")
            quality_reports = {}
            for name, df in transformed_data.items():
                quality_reports[name] = self.pipelines['quality'].execute(df, name)
            
            # 4. Data Loading
            self.logger.info("Executing loading pipeline")
            self.pipelines['loading'].execute(transformed_data)
            
            # 5. Monitoring
            self.logger.info("Executing monitoring pipeline")
            self.pipelines['monitoring'].execute(transformed_data)
            
            # 6. Reporting
            self.logger.info("Executing reporting pipeline")
            self.pipelines['reporting'].execute()
            
            self.logger.info("Batch pipeline completed successfully")
            return True
            
        except Exception as e:
            self.logger.error(f"Batch pipeline failed: {str(e)}")
            self.services['alerting'].send_email(
                "data-team@yourdomain.com",
                "E-Commerce Pipeline Failure",
                f"The batch pipeline failed with error: {str(e)}"
            )
            return False

    def run_streaming_pipeline(self):
        """Execute the real-time streaming pipeline"""
        try:
            self.logger.info("Starting streaming pipeline")
            query = self.pipelines['real_time'].process_stream()
            
            # Keep the streaming alive for 24 hours
            query.awaitTermination(86400)
            return True
            
        except Exception as e:
            self.logger.error(f"Streaming pipeline failed: {str(e)}")
            self.services['alerting'].send_email(
                "data-team@yourdomain.com",
                "Streaming Pipeline Failure",
                f"The streaming pipeline failed with error: {str(e)}"
            )
            return False

    def run_maintenance(self):
        """Execute maintenance tasks"""
        try:
            self.logger.info("Starting maintenance tasks")
            
            # 1. Optimize tables
            self.pipelines['maintenance'].optimize_tables()
            
            # 2. Clean temp files
            self.pipelines['maintenance'].clean_temp_files()
            
            # 3. Backup critical data
            backup_path = self.services['backup'].create_backup(
                "/data/processed",
                "/backups"
            )
            
            self.logger.info(f"Maintenance tasks completed. Backup created at {backup_path}")
            return True
            
        except Exception as e:
            self.logger.error(f"Maintenance tasks failed: {str(e)}")
            return False

    def shutdown(self):
        """Gracefully shutdown the platform"""
        try:
            self.logger.info("Shutting down platform")
            
            # Stop Spark session
            self.spark.stop()
            
            # Stop any running services
            self.services['scheduling'].shutdown()
            
            self.logger.info("Platform shutdown completed")
            
        except Exception as e:
            self.logger.error(f"Error during shutdown: {str(e)}")
            sys.exit(1)

def main():
    """Main execution function"""
    platform = ECommerceAnalyticsPlatform()
    
    try:
        # Run batch processing
        batch_success = platform.run_batch_pipeline()
        
        # Run maintenance if batch was successful
        if batch_success:
            platform.run_maintenance()
        
        # Run streaming (in background if batch completed)
        # Note: In production you would run these in separate processes
        if batch_success:
            platform.run_streaming_pipeline()
        
    except KeyboardInterrupt:
        platform.logger.info("Received keyboard interrupt, shutting down")
    finally:
        platform.shutdown()

if __name__ == "__main__":
    main()