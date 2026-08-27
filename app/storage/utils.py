from app.storage.stage_types import StageType
import re


MATERIALIZED_SCHEMA = "MATERIALIZED"
DATABASE = "VERITON_DB"


def _sanitize_identifier(name: str) -> str:
    return re.sub(
        r"[^A-Za-z0-9_]",
        "_",
        str(name).strip()
    ).upper()


def _sanitize_id(value: str) -> str:
    return str(value).strip().replace("-", "_").upper()


def build_stage_name(
    stage_type: StageType,
    user_id: str,
    job_id: str
):
    safe_user_id = _sanitize_id(user_id)
    safe_job_id = _sanitize_id(job_id)

    return (
        f"{stage_type.prefix}_STAGE_"
        f"USR_{safe_user_id}_"
        f"JOB_{safe_job_id}"
    )


def build_stage_path(
    stage_type: StageType,
    user_id: str,
    job_id: str
):
    return (
        f"{DATABASE}."
        f"{stage_type.schema}."
        f"{build_stage_name(stage_type, user_id, job_id)}"
    )


def build_materialized_table_name(
    user_id: str,
    job_id: str,
    table_name: str
) -> str:

    safe_user_id = _sanitize_id(user_id)
    safe_job_id = _sanitize_id(job_id)
    safe_table_name = _sanitize_identifier(table_name)

    return (
        f"{DATABASE}."
        f"{MATERIALIZED_SCHEMA}."
        f"USR_{safe_user_id}_"
        f"JOB_{safe_job_id}_"
        f"{safe_table_name}"
    )