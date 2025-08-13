import shutil
from datetime import datetime
import os

class BackupService:
    @staticmethod
    def create_backup(source_dir, backup_dir):
        timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        backup_path = os.path.join(backup_dir, f"backup_{timestamp}")
        shutil.copytree(source_dir, backup_path)
        return backup_path
    
    @staticmethod
    def restore_backup(backup_path, target_dir):
        if os.path.exists(target_dir):
            shutil.rmtree(target_dir)
        shutil.copytree(backup_path, target_dir)