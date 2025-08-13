class SynapseConfig:
    def __init__(self):
        self.workspace_name = "your-synapse-workspace"
        self.sql_pool_name = "your-sql-pool"
        self.sql_pool_user = "sql-admin-user"
        self.sql_pool_password = "sql-admin-password"
        self.sql_pool_server = "your-synapse-workspace.sql.azuresynapse.net"
        self.tables = {
            "customers": "analytics.dim_customers",
            "products": "analytics.dim_products",
            "transactions": "analytics.fact_transactions"
        }
        self.staging_container = "synapse-staging"
        self.temp_dir = "abfss://staging@yourstorage.dfs.core.windows.net/temp/"