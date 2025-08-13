from apscheduler.schedulers.background import BackgroundScheduler
from datetime import datetime

class SchedulingService:
    def __init__(self):
        self.scheduler = BackgroundScheduler()
        self.scheduler.start()
    
    def add_job(self, func, trigger, **kwargs):
        return self.scheduler.add_job(func, trigger, **kwargs)
    
    def list_jobs(self):
        return self.scheduler.get_jobs()
    
    def remove_job(self, job_id):
        self.scheduler.remove_job(job_id)