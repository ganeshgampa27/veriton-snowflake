import logging
from fastapi import APIRouter, HTTPException
from pydantic import BaseModel, Field

from app.services.entity_resolution_service_snowflake import (
    choose_apply_dataset,
    resolve_dataset,
)
from app.utils.ids import normalize_user_id, normalize_job_id
from app import cosmos_client

logger = logging.getLogger(__name__)

router = APIRouter()


class ResolveRequest(BaseModel):
    user_id: str = Field(..., description="e.g. 'USR_02'")
    job_id: str = Field(..., description="e.g. 'JOB_02'")
    filename: str = Field(..., description="e.g. 'dataset02.csv'")


class ResolutionChoice(BaseModel):
    type: str
    column: str
    name: str
    resolved_name: str
    confidence: int | None = None


class ChooseApplyRequest(BaseModel):
    user_id: str
    job_id: str
    filename: str
    chosen: list[ResolutionChoice]


@router.post("/ner_resolve")
async def ner_resolve(req: ResolveRequest) -> dict:
    """Step 1: read the staged CSV, return place + person suggestions.
    Nothing is written back at this stage.
    """
    user_id = normalize_user_id(req.user_id)
    job_id = normalize_job_id(req.job_id)

    try:
        result = await resolve_dataset(user_id, job_id, req.filename)
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))
    except FileNotFoundError as e:
        raise HTTPException(status_code=404, detail=str(e))
    except Exception as e:
        logger.exception("resolve_dataset failed for %s/%s/%s", user_id, job_id, req.filename)
        raise HTTPException(status_code=500, detail=f"Resolution failed: {e}")

    # No file lands here - track as a job event, same pattern as
    # /jobs/analyze and dq rules generation.
    try:
        cosmos_client.record_job_event(
            user_id=user_id,
            job_id=job_id,
            event_type="ner_resolution_suggested",
            metadata={
                "filename": req.filename,
                "total_rows": result.get("total_rows"),
                "suggestion_count": len(result.get("resolutions", [])),
                "resolutions": result.get("resolutions"),
            },
        )
    except Exception:
        logger.exception("Failed to record Cosmos tracking for ner_resolve (resolution still completed OK)")

    return result


@router.post("/ner_choose-apply")
async def ner_choose_apply(req: ChooseApplyRequest) -> dict:
    """Step 2: apply exactly the resolutions the user picked in the UI,
    overwrite the same stage path.
    """
    user_id = normalize_user_id(req.user_id)
    job_id = normalize_job_id(req.job_id)

    try:
        chosen = [c.model_dump() for c in req.chosen]
        result = await choose_apply_dataset(user_id, job_id, req.filename, chosen)
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))
    except FileNotFoundError as e:
        raise HTTPException(status_code=404, detail=str(e))
    except Exception as e:
        logger.exception("choose_apply_dataset failed for %s/%s/%s", user_id, job_id, req.filename)
        raise HTTPException(status_code=500, detail=f"Apply failed: {e}")

    # This overwrites the file on the stage - track as a file update,
    # same pattern as /create-dataset and DQ validation write-back.
    # try:
    #     cosmos_client.record_ingested_files(
    #         user_id=user_id,
    #         job_id=job_id,
    #         source_type="ner_applied",
    #         filenames=[req.filename],
    #         source_path=result.get("output_path"),
    #         metadata={
    #             "applied_count": result.get("applied_count"),
    #             "chosen_resolutions": chosen,
    #         },
    #     )
    # except Exception:
    #     logger.exception("Failed to record Cosmos tracking for ner_choose_apply (apply still completed OK)")
    try:
        cosmos_client.record_file_operation(
            user_id=user_id,
            job_id=job_id,
            filename=req.filename,
            operation_type="ner_applied",
            source_path=result.get("output_path"),
            metadata={
                "applied_count": result.get("applied_count"),
                "chosen_resolutions": chosen,
            },
        )
    except Exception:
        logger.exception("Failed to record Cosmos operation for ner_choose_apply (apply still completed OK)")
    return result