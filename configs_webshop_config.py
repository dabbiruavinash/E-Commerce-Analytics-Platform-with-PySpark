class WebshopConfig:
    def __init__(self):
        self.api_base_url = "https://api.your-webshop.com/v2"
        self.api_key = "your-webshop-api-key"
        self.endpoints = {
            "users": "/users",
            "orders": "/orders",
            "products": "/products",
            "sessions": "/sessions"
        }
        self.page_size = 1000
        self.max_retries = 3
        self.retry_delay = 5
        self.timeout = 30
        self.rate_limit = 100  # requests per minute