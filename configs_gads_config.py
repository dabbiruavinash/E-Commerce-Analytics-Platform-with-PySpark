class GAdsConfig:
    def __init__(self):
        self.client_id = "your-google-ads-client-id"
        self.client_secret = "your-google-ads-client-secret"
        self.developer_token = "your-developer-token"
        self.refresh_token = "your-refresh-token"
        self.customer_id = "your-google-ads-customer-id"
        self.login_customer_id = "your-manager-account-id"
        self.base_api_url = "https://googleads.googleapis.com/v10/"
        self.scopes = ["https://www.googleapis.com/auth/adwords"]
        self.report_fields = [
            "campaign.id", 
            "campaign.name",
            "metrics.impressions",
            "metrics.clicks",
            "metrics.cost_micros",
            "metrics.conversions"
        ]
        self.report_date_range = "LAST_30_DAYS"