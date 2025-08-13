from datetime import datetime
from typing import Dict, Callable

class OrchestrationService:
    def __init__(self):
        self.pipelines = {}
    
    def register_pipeline(self, name: str, pipeline: Callable):
        self.pipelines[name] = pipeline
    
    def run_pipeline(self, name: str, **kwargs):
        start_time = datetime.now()
        print(f"Starting pipeline {name} at {start_time}")
        
        try:
            result = self.pipelines[name](**kwargs)
            end_time = datetime.now()
            duration = (end_time - start_time).total_seconds()
            
            print(f"Pipeline {name} completed successfully in {duration:.2f} seconds")
            return result
            
        except Exception as e:
            print(f"Pipeline {name} failed with error: {str(e)}")
            raise