class IngestionPipeline:
    def __init__(self, spark, connectors, datalake_connector):
        self.spark = spark
        self.connectors = connectors
        self.datalake_connector = datalake_connector
        
    def execute(self):
        # 1. Extract data from various sources
        ga_data = self.connectors['ga'].extract_data()
        gads_data = self.connectors['gads'].extract_data()
        sqldb_data = self.connectors['sqldb'].extract_data()
        webshop_data = self.connectors['webshop'].extract_data()
        
        # 2. Apply basic validation
        self._validate_data(ga_data, 'google_analytics')
        self._validate_data(gads_data, 'google_ads')
        self._validate_data(sqldb_data, 'sql_database')
        self._validate_data(webshop_data, 'webshop')
        
        # 3. Write to Data Lake (raw zone)
        self.datalake_connector.write_data(
            ga_data, 
            "raw/google_analytics", 
            format="delta", 
            mode="overwrite"
        )
        self.datalake_connector.write_data(
            gads_data, 
            "raw/google_ads", 
            format="delta", 
            mode="overwrite"
        )
        self.datalake_connector.write_data(
            sqldb_data, 
            "raw/sql_database", 
            format="delta", 
            mode="overwrite"
        )
        self.datalake_connector.write_data(
            webshop_data, 
            "raw/webshop", 
            format="delta", 
            mode="overwrite"
        )
        
        return {
            'google_analytics': ga_data,
            'google_ads': gads_data,
            'sql_database': sqldb_data,
            'webshop': webshop_data
        }
    
    def _validate_data(self, df, source_name):
        if df.count() == 0:
            raise ValueError(f"No data found for source: {source_name}")
        # Add more validation as needed