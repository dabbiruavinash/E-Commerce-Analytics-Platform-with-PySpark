class SQLDBConfig:
    def __init__(self):
        self.server = "your-sql-server.database.windows.net"
        self.database = "ecommerce-db"
        self.username = "admin-user"
        self.password = "secure-password"
        self.driver = "{ODBC Driver 17 for SQL Server}"
        self.connection_timeout = 30
        self.tables = {
            "customers": "dbo.customers",
            "products": "dbo.products",
            "transactions": "dbo.transactions",
            "inventory": "dbo.inventory"
        }
        self.fetch_size = 10000