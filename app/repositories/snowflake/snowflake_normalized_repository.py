from app.repositories.interfaces.metadata_repository import MetadataRepository
from app.storage.stage_manager import StageManager
from app.storage.stage_types import StageType


class SnowflakeNormalizedRepository(MetadataRepository):

    def __init__(self, session):
        self.stage_manager = StageManager(session)

    def create_stage(self, user_id, job_id):
        return self.stage_manager.create_stage(StageType.NORMALIZED, user_id, job_id)

    def list_files(self, user_id, job_id):
        return self.stage_manager.list_files(StageType.NORMALIZED, user_id, job_id)

    def upload_json(self, user_id, job_id, filename, data):
        return self.stage_manager.upload_json(StageType.NORMALIZED, user_id, job_id, filename, data)

    def download_json(self, user_id, job_id, filename):
        return self.stage_manager.download_json(StageType.NORMALIZED, user_id, job_id, filename)

    def delete_stage(self, user_id, job_id):
        return self.stage_manager.drop_stage(StageType.NORMALIZED, user_id, job_id)
    
    def delete_file(self, user_id, job_id, filename):
        return self.stage_manager.delete_file(StageType.NORMALIZED, user_id, job_id, filename)