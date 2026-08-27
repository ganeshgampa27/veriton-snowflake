import io
import json
import logging
import os
import re
import tempfile
import threading
from typing import Set

import pandas as pd
import snowflake.connector
from snowflake.connector import SnowflakeConnection

from app.config import Settings

logger = logging.getLogger(__name__)

_thread_local = threading.local()
_verified_stages: Set[str] = set()
_stage_lock = threading.Lock()

# Default stage location for the whole-file (CSV) read/write helpers below.
# It's config, not something every caller should have to know or repeat, so
# it's pulled from env vars with these as defaults (matches Snowsight:
# VERITON_DB -> DATASETS schema -> Stages -> DATASETS_STAGE).
_STAGE_DATABASE = os.getenv("SNOWFLAKE_STAGE_DATABASE", "VERITON_DB")
_STAGE_SCHEMA = os.getenv("SNOWFLAKE_STAGE_SCHEMA", "DATASETS")
_STAGE_NAME = os.getenv("SNOWFLAKE_STAGE_NAME", "DATASETS_STAGE")

# Callers pass the part that actually varies: "{user_id}/{job_id}/{filename}".
# Keep this reasonably strict since these values get interpolated into SQL
# (GET/PUT statements don't support bind parameters for stage paths).
_SAFE_PATH_SEGMENT_RE = re.compile(r"^[A-Za-z0-9_\-.]+$")


def _parse_snowflake_path(snowflake_path: str):
    """
    Parses "{user_id}/{job_id}/{filename}" (or any "{.../filename}" depth)
    and validates each segment.

    Returns (file_path_in_stage, filename).
    """
    if not snowflake_path or not snowflake_path.strip():
        raise ValueError("snowflake_path is required")

    parts = snowflake_path.strip().strip("/").split("/")
    if len(parts) < 2:
        raise ValueError(
            "snowflake_path must look like '{user_id}/{job_id}/{filename}', "
            f"got: {snowflake_path!r}"
        )

    for segment in parts:
        if not _SAFE_PATH_SEGMENT_RE.match(segment):
            raise ValueError(f"Invalid path segment: {segment!r}")

    file_path_in_stage = "/".join(parts)
    filename = parts[-1]

    return file_path_in_stage, filename


class SnowflakeService:

    @staticmethod
    def load_relationship_model(
        conn: SnowflakeConnection,
        database: str,
        schema: str,
        user_id: str,
        job_id: str,
    ) -> dict:
        """
        Fetches the saved ER model (tables, relationships, fact/dimension info)
        for this user's job, so the join logic knows how selected tables connect.
        Reads from a temporary RELATIONSHIP_MODELS table until the real
        modeling-output integration is wired up by the teammate's side.
        """
        fq_table = f'"{database}"."{schema}"."RELATIONSHIP_MODELS"'
        cursor = conn.cursor()
        try:
            cursor.execute(
                f"""
                SELECT model
                FROM {fq_table}
                WHERE user_id = %s AND job_id = %s
                ORDER BY created_at DESC
                LIMIT 1
                """,
                (user_id, job_id),
            )
            row = cursor.fetchone()
        finally:
            cursor.close()

        if not row:
            raise ValueError(
                f"No relationship model found for user_id={user_id}, job_id={job_id}"
            )

        # VARIANT columns come back as JSON strings via the connector
        return json.loads(row[0])

    @staticmethod
    def load_relationship_state(
        conn: SnowflakeConnection,
        database: str,
        schema: str,
        user_id: str,
        job_id: str,
    ) -> dict:
        """
        Lightweight check: does a relationship model exist at all for this job?
        Used to validate before attempting a multi-table join.
        """
        try:
            model = SnowflakeService.load_relationship_model(
                conn, database, schema, user_id, job_id
            )
            return {"is_relation_exist": bool(model.get("relationships"))}
        except ValueError:
            return {"is_relation_exist": False}

    @staticmethod
    def get_connection(settings: Settings) -> SnowflakeConnection:
        conn: SnowflakeConnection | None = getattr(_thread_local, "conn", None)

        if conn is not None:
            try:
                if not conn.is_closed():
                    return conn
            except Exception:
                pass

        conn = snowflake.connector.connect(
            user=settings.snowflake_user,
            password=settings.snowflake_password,
            account=settings.snowflake_account,
            warehouse=settings.snowflake_warehouse,
            role=settings.snowflake_role,
        )
        _thread_local.conn = conn
        return conn

    @staticmethod
    def resolve_physical_table_name(user_id: str, job_id: str, entity_name: str) -> str:
        """
        Materialized table naming convention:
        USR_{user_id}_JOB_{job_id}_{entity_name}
        Accepts user_id/job_id whether or not they already carry the
        USR_/JOB_ prefix, to avoid double-prefixing (e.g. user_id="USR_111"
        producing USR_USR_111_...).
        """
        uid = user_id.upper()
        jid = job_id.upper()

        if uid.startswith("USR_"):
            uid = uid[len("USR_"):]
        if jid.startswith("JOB_"):
            jid = jid[len("JOB_"):]

        return f"USR_{uid}_JOB_{jid}_{entity_name}".upper()

    @staticmethod
    def read_table_as_dataframe(
        conn: SnowflakeConnection,
        database: str,
        schema: str,
        table_name: str,
    ) -> pd.DataFrame:
        """
        Reads a full Snowflake table into a pandas DataFrame.
        Equivalent role to lake.read_lakehouse_table() in the OneLake version.
        """
        fq_table = f'"{database}"."{schema}"."{table_name}"'
        cursor = conn.cursor()
        try:
            cursor.execute(f"SELECT * FROM {fq_table}")
            df = cursor.fetch_pandas_all()
        finally:
            cursor.close()
        return df

    @staticmethod
    def ensure_stage(conn: SnowflakeConnection, database: str, schema: str, stage_name: str) -> None:
        key = f"{database}.{schema}.{stage_name}"
        if key in _verified_stages:
            return
        with _stage_lock:
            if key in _verified_stages:
                return
            cursor = conn.cursor()
            try:
                cursor.execute(f'CREATE STAGE IF NOT EXISTS "{database}"."{schema}"."{stage_name}"')
                _verified_stages.add(key)
            finally:
                cursor.close()

    @staticmethod
    def upload_csv_bytes_to_stage_path(
        conn: SnowflakeConnection,
        file_bytes: bytes,
        filename: str,
        database: str,
        schema: str,
        stage_name: str,
        folder_path: str,
    ) -> str:
        """
        Uploads in-memory CSV bytes to a specific folder path inside a stage.
        Used here (unlike the ingestion endpoint) because datasets need the
        {user_id}/{job_id}/ folder structure to mirror the Blob layout.
        """
        stream = io.BytesIO(file_bytes)
        folder_path = folder_path.strip("/")
        stage_ref = f'"{database}"."{schema}"."{stage_name}"'

        put_sql = (
            f"PUT file://{filename} @{stage_ref}/{folder_path} "
            f"OVERWRITE = TRUE AUTO_COMPRESS = FALSE"
        )

        cursor = conn.cursor()
        try:
            cursor.execute(put_sql, file_stream=stream)
        finally:
            cursor.close()

        return f"@{stage_name}/{folder_path}/{filename}"

    @staticmethod
    def get_table_columns_with_types(
        conn, database: str, schema: str, physical_table_name: str
    ) -> list[dict]:
        """Returns [{"name": ..., "type": ...}] for a physical table, via INFORMATION_SCHEMA."""
        cursor = conn.cursor()
        try:
            cursor.execute(
                f"""
                SELECT COLUMN_NAME, DATA_TYPE
                FROM "{database}".INFORMATION_SCHEMA.COLUMNS
                WHERE TABLE_SCHEMA = %s AND TABLE_NAME = %s
                ORDER BY ORDINAL_POSITION
                """,
                (schema.upper(), physical_table_name.upper()),
            )
            rows = cursor.fetchall()
        finally:
            cursor.close()
        return [{"name": name, "type": dtype} for name, dtype in rows]

    @staticmethod
    def read_snowflake_file(
        conn: SnowflakeConnection,
        snowflake_path: str,
        database: str = _STAGE_DATABASE,
        schema: str = _STAGE_SCHEMA,
        stage_name: str = _STAGE_NAME,
    ) -> pd.DataFrame:
        """
        Reads a CSV file off a Snowflake stage.

        snowflake_path format: "{user_id}/{job_id}/{filename}", e.g.
        "01/01/USR_01_JOB_01_dataset.csv" resolves to
        @{database}.{schema}.{stage_name}/01/01/USR_01_JOB_01_dataset.csv
        (database/schema/stage default to fixed app config but can be
        overridden per call).
        """
        file_path_in_stage, filename = _parse_snowflake_path(snowflake_path)
        stage_ref = f"@{database}.{schema}.{stage_name}/{file_path_in_stage}"

        with tempfile.TemporaryDirectory() as tmp_dir:
            # Quote the file:// location and use forward slashes - unquoted
            # paths break Snowflake's SQL parser if the local temp dir
            # contains special characters (e.g. Windows 8.3 short names
            # like "RUNNER~1", which show up as a stray '~' + digits and
            # cause a SQL compilation error).
            local_uri = tmp_dir.replace("\\", "/").rstrip("/") + "/"
            cursor = conn.cursor()
            try:
                # GET downloads the file to a local dir, preserving its name.
                cursor.execute(f"GET {stage_ref} 'file://{local_uri}'")
            finally:
                cursor.close()

            local_path = os.path.join(tmp_dir, filename)
            if not os.path.exists(local_path):
                # GET auto-decompresses gzip'd files but keeps a .gz-stripped
                # name; if the stage file was compressed, look for that too.
                gz_path = local_path + ".gz"
                if os.path.exists(gz_path):
                    local_path = gz_path
                else:
                    raise FileNotFoundError(
                        f"Downloaded file not found at {local_path} after GET {stage_ref}"
                    )

            return pd.read_csv(local_path)

    @staticmethod
    def write_snowflake_file(
        conn: SnowflakeConnection,
        df: pd.DataFrame,
        snowflake_path: str,
        database: str = _STAGE_DATABASE,
        schema: str = _STAGE_SCHEMA,
        stage_name: str = _STAGE_NAME,
        auto_create_table: bool = False,
    ) -> dict:
        """
        Writes df to the given location on a Snowflake stage as a CSV,
        overwriting whatever is there.

        snowflake_path format: same as read_snowflake_file, i.e.
        "{user_id}/{job_id}/{filename}".

        Note: auto_create_table is accepted for interface compatibility with
        the previous table-based version but is unused here - stages don't
        need to be "created" the way tables do (the stage itself must already
        exist; only the file within it is created/overwritten).
        """
        if df is None:
            raise ValueError("df is required")

        file_path_in_stage, filename = _parse_snowflake_path(snowflake_path)
        dir_in_stage = "/".join(file_path_in_stage.split("/")[:-1])
        stage_dir_ref = f"@{database}.{schema}.{stage_name}/{dir_in_stage}"

        with tempfile.TemporaryDirectory() as tmp_dir:
            # Local file must be named exactly `filename` - PUT uploads to
            # the stage keeping the local file's basename.
            local_path = os.path.join(tmp_dir, filename)
            df.to_csv(local_path, index=False)

            local_uri = local_path.replace("\\", "/")
            cursor = conn.cursor()
            try:
                cursor.execute(
                    f"PUT 'file://{local_uri}' {stage_dir_ref} "
                    f"OVERWRITE=TRUE AUTO_COMPRESS=FALSE"
                )
                result = cursor.fetchall()
            finally:
                cursor.close()

        status = result[0][6] if result and len(result[0]) > 6 else None  # "status" column
        if status not in (None, "UPLOADED", "SKIPPED"):
            # SKIPPED can happen if Snowflake thinks the file is identical;
            # OVERWRITE=TRUE should prevent that, but surface it if seen.
            raise RuntimeError(f"Unexpected PUT status for {stage_dir_ref}/{filename}: {status}")

        return {
            "success": True,
            "stage_path": f"@{database}.{schema}.{stage_name}/{file_path_in_stage}",
            "rows_written": len(df),
        }


    @staticmethod
    def download_csv_bytes(
        conn: SnowflakeConnection,
        database: str,
        schema: str,
        stage_name: str,
        folder_path: str,
        filename: str,
    ) -> bytes:
        """
        Downloads a single file from a stage folder path and returns its raw bytes.
        Mirrors upload_csv_bytes_to_stage_path's path convention
        (@"database"."schema"."stage_name"/folder_path/filename).
        """
        folder_path = folder_path.strip("/")
        stage_ref = f'"{database}"."{schema}"."{stage_name}"'

        with tempfile.TemporaryDirectory() as tmp_dir:
            # Normalize to forward slashes and quote the local path —
            # unquoted GET statements break on paths containing special
            # characters (e.g. Windows short-path segments like "RUNNER~1").
            local_uri = "file://" + tmp_dir.replace("\\", "/") + "/"
            get_sql = f"GET @{stage_ref}/{folder_path}/{filename} '{local_uri}'"

            cursor = conn.cursor()
            try:
                cursor.execute(get_sql)
                results = cursor.fetchall()
            finally:
                cursor.close()

            if not results:
                raise FileNotFoundError(
                    f"File not found: @{stage_ref}/{folder_path}/{filename}"
                )

            downloaded_files = os.listdir(tmp_dir)
            if not downloaded_files:
                raise FileNotFoundError(
                    f"File not found: @{stage_ref}/{folder_path}/{filename}"
                )

            local_path = os.path.join(tmp_dir, downloaded_files[0])
            with open(local_path, "rb") as f:
                return f.read()