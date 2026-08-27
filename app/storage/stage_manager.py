from snowflake.snowpark import Session

from app.storage.stage_types import StageType
from app.storage.utils import build_stage_path
import json
import tempfile
import os
import re


class StageManager:

    def __init__(self, session: Session):
        self.session = session

    @staticmethod
    def _safe_identifier(value: str) -> str:
        """
        Convert user/job IDs into safe Snowflake identifier components.
        Example:
        59DBD213-4CE6-4666-86AA-257463E35C47
        becomes:
        59DBD213_4CE6_4666_86AA_257463E35C47
        """
        value = str(value).strip()
        value = re.sub(r"[^A-Za-z0-9_]", "_", value)
        return value

    def _build_safe_stage_path(
        self,
        stage_type: StageType,
        user_id: str,
        job_id: str,
    ):
        safe_user_id = self._safe_identifier(user_id)
        safe_job_id = self._safe_identifier(job_id)

        return build_stage_path(
            stage_type,
            safe_user_id,
            safe_job_id,
        )

    def create_stage(
        self,
        stage_type: StageType,
        user_id: str,
        job_id: str,
    ):
        stage_path = self._build_safe_stage_path(
            stage_type,
            user_id,
            job_id,
        )

        sql = f"""
            CREATE STAGE IF NOT EXISTS {stage_path}
        """

        self.session.sql(sql).collect()

        return stage_path

    def drop_stage(
        self,
        stage_type: StageType,
        user_id: str,
        job_id: str,
    ):
        stage_path = self._build_safe_stage_path(
            stage_type,
            user_id,
            job_id,
        )

        sql = f"""
            DROP STAGE IF EXISTS {stage_path}
        """

        self.session.sql(sql).collect()

    def upload_json(
        self,
        stage_type,
        user_id,
        job_id,
        filename,
        data,
    ):
        stage_path = self._build_safe_stage_path(
            stage_type,
            user_id,
            job_id,
        )

        with tempfile.TemporaryDirectory() as tmp_dir:
            local_path = os.path.join(tmp_dir, filename)

            with open(local_path, "w") as f:
                json.dump(data, f)

            self.session.file.put(
                local_path,
                f"@{stage_path}/",
                auto_compress=False,
                overwrite=True,
            )

    def download_json(
        self,
        stage_type,
        user_id,
        job_id,
        filename,
    ):
        stage_path = self._build_safe_stage_path(
            stage_type,
            user_id,
            job_id,
        )

        with tempfile.TemporaryDirectory() as tmp_dir:
            self.session.file.get(
                f"@{stage_path}/{filename}",
                tmp_dir,
            )

            local_path = os.path.join(
                tmp_dir,
                filename,
            )

            with open(local_path) as f:
                return json.load(f)

    def list_files(
        self,
        stage_type,
        user_id,
        job_id,
    ):
        stage_path = self._build_safe_stage_path(
            stage_type,
            user_id,
            job_id,
        )

        rows = self.session.sql(
            f"LIST @{stage_path}"
        ).collect()

        return [
            row.as_dict()
            for row in rows
        ]

    def delete_file(
        self,
        stage_type,
        user_id,
        job_id,
        filename,
    ):
        stage_path = self._build_safe_stage_path(
            stage_type,
            user_id,
            job_id,
        )

        sql = f"""
            REMOVE @{stage_path}/{filename}
        """

        self.session.sql(sql).collect()