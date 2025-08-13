class TransformationPipeline:
    def __init__(self, spark, transformation_service, models):
        self.spark = spark
        self.transformation_service = transformation_service
        self.models = models
        
    def execute(self, raw_datasets):
        # 1. Transform Google Analytics data
        ga_transformed = self.transformation_service.transform_ga_data(
            raw_datasets['google_analytics']
        )
        
        # 2. Transform Google Ads data
        gads_transformed = self.transformation_service.transform_gads_data(
            raw_datasets['google_ads']
        )
        
        # 3. Transform SQL Database data
        sqldb_transformed = self.transformation_service.transform_sqldb_data(
            raw_datasets['sql_database']
        )
        
        # 4. Transform Webshop data
        webshop_transformed = self.transformation_service.transform_webshop_data(
            raw_datasets['webshop']
        )
        
        # 5. Apply business models
        customer_dim = self.models['customer'].create_dimension(sqldb_transformed, webshop_transformed)
        product_dim = self.models['product'].create_dimension(sqldb_transformed, webshop_transformed)
        transaction_fact = self.models['transaction'].create_fact(webshop_transformed, sqldb_transformed)
        campaign_fact = self.models['campaign'].create_fact(gads_transformed, ga_transformed)
        session_fact = self.models['session'].create_fact(ga_transformed, webshop_transformed)
        inventory_snapshot = self.models['inventory'].create_snapshot(sqldb_transformed)
        
        return {
            'customer_dim': customer_dim,
            'product_dim': product_dim,
            'transaction_fact': transaction_fact,
            'campaign_fact': campaign_fact,
            'session_fact': session_fact,
            'inventory_snapshot': inventory_snapshot
        }