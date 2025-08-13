from google.ads.googleads.client import GoogleAdsClient
from google.ads.googleads.errors import GoogleAdsException
from pyspark.sql import DataFrame
import pandas as pd

class GAdsConnector:
    def __init__(self, spark, config):
        self.spark = spark
        self.config = config
        self.client = self._initialize_client()
        
    def _initialize_client(self):
        credentials = {
            "developer_token": self.config.developer_token,
            "refresh_token": self.config.refresh_token,
            "client_id": self.config.client_id,
            "client_secret": self.config.client_secret,
            "use_proto_plus": True
        }
        return GoogleAdsClient.load_from_dict(credentials)
    
    def extract_data(self, start_date=None, end_date=None):
        try:
            ga_service = self.client.get_service("GoogleAdsService")
            query = f"""
                SELECT {','.join(self.config.report_fields)}
                FROM campaign
                WHERE segments.date BETWEEN '{start_date}' AND '{end_date}'
            """
            
            response = ga_service.search(
                customer_id=self.config.customer_id,
                query=query
            )
            
            data = []
            for row in response:
                data.append({
                    "campaign_id": row.campaign.id,
                    "campaign_name": row.campaign.name,
                    "date": row.segments.date,
                    "impressions": row.metrics.impressions,
                    "clicks": row.metrics.clicks,
                    "cost": row.metrics.cost_micros / 1000000,
                    "conversions": row.metrics.conversions
                })
                
            pdf = pd.DataFrame(data)
            return self.spark.createDataFrame(pdf)
            
        except GoogleAdsException as ex:
            error_messages = [error.message for error in ex.failure.errors]
            raise Exception(f"Google Ads API error: {', '.join(error_messages)}")