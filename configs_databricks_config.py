class DatabricksConfig:
    def __init__(self):
        self.workspace_url = "https://your-workspace.azuredatabricks.net"
        self.access_token = "your-databricks-token"
        self.cluster_id = "your-cluster-id"
        self.notebook_paths = {
            "data_quality": "/Shared/DataQualityChecks",
            "ml_models": "/Shared/MLModels"
        }
        self.job_settings = {
            "timeout_seconds": 3600,
            "max_concurrent_runs": 1,
            "retry_on_timeout": True
        }
        self.dbfs_root = "dbfs:/mnt/ecommerce/"