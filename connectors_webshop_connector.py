import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry
from pyspark.sql import DataFrame
import pandas as pd

class WebshopConnector:
    def __init__(self, spark, config):
        self.spark = spark
        self.config = config
        self.session = self._create_session()
        
    def _create_session(self):
        session = requests.Session()
        retry = Retry(
            total=self.config.max_retries,
            backoff_factor=self.config.retry_delay,
            status_forcelist=[500, 502, 503, 504]
        )
        adapter = HTTPAdapter(max_retries=retry)
        session.mount("http://", adapter)
        session.mount("https://", adapter)
        session.headers.update({"Authorization": f"Bearer {self.config.api_key}"})
        return session
    
    def _paginated_request(self, endpoint, params=None):
        all_data = []
        page = 1
        
        while True:
            params = params or {}
            params.update({
                "page": page,
                "limit": self.config.page_size
            })
            
            response = self.session.get(
                f"{self.config.api_base_url}{endpoint}",
                params=params,
                timeout=self.config.timeout
            )
            response.raise_for_status()
            
            data = response.json()
            all_data.extend(data.get("items", []))
            
            if len(data.get("items", [])) < self.config.page_size:
                break
                
            page += 1
            
        return all_data
    
    def extract_data(self, data_type):
        endpoint = self.config.endpoints.get(data_type)
        if not endpoint:
            raise ValueError(f"Unsupported data type: {data_type}")
            
        data = self._paginated_request(endpoint)
        pdf = pd.DataFrame(data)
        return self.spark.createDataFrame(pdf)