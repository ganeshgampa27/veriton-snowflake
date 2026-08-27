from abc import ABC, abstractmethod


class BaseRepository(ABC):

    @abstractmethod
    def create_stage(self, user_id: str, job_id: str):
        pass

    @abstractmethod
    def list_files(self, user_id: str, job_id: str):
        pass

    @abstractmethod
    def upload_json(self, user_id: str, job_id: str, filename: str, data: dict):
        pass

    @abstractmethod
    def download_json(self, user_id: str, job_id: str, filename: str):
        pass

    @abstractmethod
    def delete_stage(self, user_id: str, job_id: str):
        pass