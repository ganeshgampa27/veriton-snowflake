from .base_repository import BaseRepository


class NormalizedRepository(BaseRepository):

    def delete_file(self, user_id, job_id, filename):
        raise NotImplementedError