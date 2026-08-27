from app.repositories.interfaces.relationship_repository import (
    RelationshipRepository
)
from app.storage.stage_manager import StageManager
from app.storage.stage_types import StageType


class SnowflakeRelationshipRepository(RelationshipRepository):

    def __init__(self, session):
        self.stage_manager = StageManager(session)

    def create_stage(self, user_id, job_id):
        return self.stage_manager.create_stage(StageType.RELATIONSHIPS, user_id, job_id)

    def list_files(self, user_id, job_id):
        return self.stage_manager.list_files(StageType.RELATIONSHIPS, user_id, job_id)

    def upload_json(self, user_id, job_id, filename, data):
        return self.stage_manager.upload_json(StageType.RELATIONSHIPS, user_id, job_id, filename, data)

    def download_json(self, user_id, job_id, filename):
        return self.stage_manager.download_json(StageType.RELATIONSHIPS, user_id, job_id, filename)

    def delete_stage(self, user_id, job_id):
        return self.stage_manager.drop_stage(StageType.RELATIONSHIPS, user_id, job_id)