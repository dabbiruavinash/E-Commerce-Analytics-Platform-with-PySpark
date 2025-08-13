import requests

class APIPipeline:
    def __init__(self, config):
        self.config = config
    
    def fetch_data(self, endpoint, params=None):
        response = requests.get(
            f"{self.config.base_url}{endpoint}",
            params=params,
            headers={"Authorization": f"Bearer {self.config.api_key}"}
        )
        response.raise_for_status()
        return response.json()