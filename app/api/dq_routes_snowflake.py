from fastapi import APIRouter, HTTPException
import logging
from app import cosmos_client

from httpcore import request

from app.core.dq_validation import run_dq_validation
from app.core.dq_fixing import run_dq_fixing
from app.core.dq_engine import generate_rules
from app.core.dq_notifier import send_dq_issues_email
from app.core.llm_client import openai_client
from app.services.snowflake_service import SnowflakeService
from app.config import get_settings
from app.models.request_snowflake import (
    SnowflakeRulesRequest,
    SnowflakeValidationRequest,
)

router = APIRouter()
logger = logging.getLogger(__name__)

def _parse_user_job_from_stage_path(stage_path: str) -> tuple[str | None, str | None]:
    """
    Extracts (user_id, job_id) from a stage path shaped like
    "@DB.SCHEMA.STAGE/{user_id}/{job_id}/{filename}" or the relative
    "{user_id}/{job_id}/{filename}" form. Returns (None, None) if the
    path doesn't have at least user_id/job_id/filename segments.
    """
    # Strip everything up to and including the stage reference, if present
    path = stage_path.split("/", 1)[-1] if stage_path.startswith("@") else stage_path
    parts = [p for p in path.split("/") if p]
    if len(parts) < 3:
        return None, None
    return parts[-3], parts[-2]


# @router.post("/run-dq-rules-generation-snowflake")
# def run_dq_rules_generation_snowflake_api(request: SnowflakeRulesRequest):
#     try:
#         sf_conn = SnowflakeService.get_connection(get_settings())
#         df = SnowflakeService.read_snowflake_file(sf_conn, request.snowflake_path)

#         result = generate_rules(
#             df,
#             df.columns.tolist(),
#             request.snowflake_path
#         )

#         return {
#             "success": True,
#             "data": {"file": result}
#         }

#     except Exception as e:
#         logger.error(f"Snowflake DQ rules generation failed: {e}")
#         raise HTTPException(status_code=500, detail=str(e))


@router.post("/run-dq-rules-generation-snowflake")
def run_dq_rules_generation_snowflake_api(request: SnowflakeRulesRequest):
    try:
        sf_conn = SnowflakeService.get_connection(get_settings())
        df = SnowflakeService.read_snowflake_file(sf_conn, request.snowflake_path)

        result = generate_rules(
            df,
            df.columns.tolist(),
            request.snowflake_path
        )

        # Track this in Cosmos, same as /jobs/analyze - no file lands
        # here, just a generated rules list, so this is a job event.
        user_id, job_id = _parse_user_job_from_stage_path(request.snowflake_path)
        if user_id and job_id:
            try:
                cosmos_client.record_job_event(
                    user_id=user_id,
                    job_id=job_id,
                    event_type="dq_rules_generated",
                    metadata={
                        "snowflake_path": request.snowflake_path,
                        "rule_count": len(result) if isinstance(result, list) else None,
                        "rules": result,
                    },
                )
            except Exception:
                logger.exception("Failed to record Cosmos tracking for dq rules generation (rules still generated OK)")
        else:
            logger.warning(f"Could not parse user_id/job_id from snowflake_path '{request.snowflake_path}' - skipping Cosmos tracking")

        return {
            "success": True,
            "data": {"file": result}
        }

    except Exception as e:
        logger.error(f"Snowflake DQ rules generation failed: {e}")
        raise HTTPException(status_code=500, detail=str(e))



@router.post("/run-dq-validation-snowflake")
def run_dq_validation_snowflake_api(request: SnowflakeValidationRequest):
    try:
        sf_conn = SnowflakeService.get_connection(get_settings())
        df = SnowflakeService.read_snowflake_file(sf_conn, request.snowflake_path)

        issues, num_columns, proposed_solutions, updated_df = run_dq_validation(
            client=openai_client,
            original_df=df,
            rules=request.rules
        )

        # Snowflake datasets are saved back to the SAME table only - this
        # endpoint never touches Azure or OneLake.
        # NOTE: write_snowflake_file RAISES on failure (rather than
        # returning False) - so a write problem here surfaces as a 500 via
        # the outer except block, unlike the Azure/OneLake writes elsewhere
        # which degrade gracefully. This matches write_snowflake_file's own
        # docstring intent ("matching normal DQ write-back").
        snowflake_write = SnowflakeService.write_snowflake_file(sf_conn, updated_df, request.snowflake_path)

        rules_failed = len(issues)
        rules_passed = num_columns - len(issues)

        # Notify the user by email if any rule failed. This never raises -
        # a notification failure must not turn a successful validation
        # response into a 500 error.
        notification_sent = send_dq_issues_email(
            recipient_email=request.user_email,
            issues=issues,
            proposed_solutions=proposed_solutions,
            source_name=request.snowflake_path,
            rules_passed=rules_passed,
            rules_failed=rules_failed,
        )

        # Track this write-back in Cosmos, same pattern as /create-dataset -
        # the DQ-corrected file overwrote the existing dataset in place.
        # stage_path = snowflake_write.get("stage_path")
        # user_id, job_id = _parse_user_job_from_stage_path(stage_path or request.snowflake_path)
        # if user_id and job_id:
        #     filename = (stage_path or request.snowflake_path).rsplit("/", 1)[-1]
        #     try:
        #         cosmos_client.record_file_operation(
        #             user_id=user_id,
        #             job_id=job_id,
        #             source_type="dq_validated",
        #             filenames=[filename],
        #             source_path=stage_path,
        #             metadata={
        #                 "rules_failed": rules_failed,
        #                 "rules_passed": rules_passed,
        #                 "issues": issues,
        #                 "proposed_solutions": proposed_solutions,
        #                 "rows_written": snowflake_write.get("rows_written"),
        #             },
        #         )
        #     except Exception:
        #         logger.exception("Failed to record Cosmos tracking for dq validation (write still succeeded OK)")
        # else:
        #     logger.warning(f"Could not parse user_id/job_id from stage_path '{stage_path}' - skipping Cosmos tracking")
        stage_path = snowflake_write.get("stage_path")
        user_id, job_id = _parse_user_job_from_stage_path(stage_path or request.snowflake_path)
        if user_id and job_id:
            filename = (stage_path or request.snowflake_path).rsplit("/", 1)[-1]
            try:
                cosmos_client.record_file_operation(
                    user_id=user_id,
                    job_id=job_id,
                    filename=filename,
                    operation_type="dq_validated",
                    source_path=stage_path,
                    metadata={
                        "rules_failed": rules_failed,
                        "rules_passed": rules_passed,
                        "issues": issues,
                        "proposed_solutions": proposed_solutions,
                        "rows_written": snowflake_write.get("rows_written"),
                    },
                )
            except Exception:
                logger.exception("Failed to record Cosmos operation for dq validation (write still succeeded OK)")

        return {
            "rules_failed": rules_failed,
            "rules_passed": rules_passed,
            "issues": issues,
            "proposed_solutions": proposed_solutions,
            "notification_sent": notification_sent,
            "snowflake_saved": snowflake_write.get("success", False),
            "snowflake_write": snowflake_write
        }

    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


