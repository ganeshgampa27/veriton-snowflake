# app/api/powerbi_routes.py
import logging
import json
import re
from datetime import datetime
from fastapi import APIRouter, HTTPException
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field
from typing import List, Dict, Any
import numpy as np
import pandas as pd

from app.services.core_powerbi import (
    generate_kpis_from_csv,
    compute_selected_kpis,
    generate_dashboard_from_prompt,
    generate_visuals_from_computed_kpis,
    json_default,
    _is_stage_file_ref,
)
from app.utils.ids import normalize_user_id, normalize_job_id
from app import cosmos_client

logger = logging.getLogger(__name__)

router = APIRouter()


# ===================== REQUEST MODELS =====================
class KPIRequest(BaseModel):
    db_source: str = Field(
        ...,
        description=(
            "Snowflake input source. Accepts: a relative stage path in the form "
            "'<user_id>/<job_id>/<filename>' (e.g. 'user123/job1/orders.csv'), which "
            "resolves to VERITON_DB.DATASETS.DATASETS_STAGE/user123/job1/orders.csv, "
            "a full stage path starting with '@', a table ref ('schema.table' or bare "
            "table name), or a full SQL SELECT query"
        ),
        examples=["user123/job1/orders.csv"]
    )

class ComputeKPIsRequest(BaseModel):
    db_source: str
    selected_kpi_names: List[str]

class DashboardFromPromptRequest(BaseModel):
    db_source: str
    user_prompt: str

class VisualsFromKPIsRequest(BaseModel):
    db_source: str
    computed_kpis: List[Dict[str, Any]]


def sanitize_for_json(obj):
    if isinstance(obj, dict):
        return {k: sanitize_for_json(v) for k, v in obj.items()}
    elif isinstance(obj, list):
        return [sanitize_for_json(v) for v in obj]
    elif isinstance(obj, float):
        if np.isnan(obj) or np.isinf(obj):
            return 0.0
        return obj
    elif isinstance(obj, (np.integer,)):
        return int(obj)
    elif isinstance(obj, (np.floating,)):
        val = float(obj)
        return 0.0 if np.isnan(val) or np.isinf(val) else val
    elif isinstance(obj, (pd.Timestamp, datetime)):
        return obj.isoformat()
    else:
        return obj


def _parse_user_job_from_db_source(db_source: str) -> tuple[str | None, str | None]:
    """
    Extracts (user_id, job_id) from db_source ONLY when it's a stage-file
    reference shaped like "{user_id}/{job_id}/{filename}" (relative) or
    "@DB.SCHEMA.STAGE/{user_id}/{job_id}/{filename}" (full). Returns
    (None, None) for table refs and raw SQL queries, since there's no
    user_id/job_id to key Cosmos tracking on in those cases - callers
    should skip tracking gracefully rather than error.
    """
    ref = (db_source or "").strip()
    if not ref or ref.lower().startswith("select"):
        return None, None
    if not _is_stage_file_ref(ref):
        return None, None

    path = ref.split("/", 1)[-1] if ref.startswith("@") else ref
    parts = [p for p in path.split("/") if p]
    if len(parts) < 3:
        return None, None
    return parts[-3], parts[-2]


def _record_powerbi_event(db_source: str, event_type: str, metadata: dict) -> None:
    """Best-effort Cosmos tracking - never raises, never blocks the response."""
    user_id, job_id = _parse_user_job_from_db_source(db_source)
    if not user_id or not job_id:
        logger.info(
            "Skipping Cosmos tracking for %s - db_source %r is not a "
            "{user_id}/{job_id}/{filename} stage path",
            event_type, db_source,
        )
        return

    user_id = normalize_user_id(user_id)
    job_id = normalize_job_id(job_id)

    try:
        cosmos_client.record_job_event(
            user_id=user_id,
            job_id=job_id,
            event_type=event_type,
            metadata=metadata,
        )
    except Exception:
        logger.exception(f"Failed to record Cosmos tracking for {event_type} (request still completed OK)")


# ===================== ROUTES =====================
@router.post("/discover_kpis")
def discover_kpis(req: KPIRequest):
    """Discover all possible KPIs from the Snowflake stage file/table/query"""
    try:
        result = generate_kpis_from_csv(req.db_source)
    except Exception as e:
        logging.exception("Error in discover_kpis")
        raise HTTPException(status_code=500, detail=str(e))

    _record_powerbi_event(
        req.db_source,
        event_type="kpis_discovered",
        metadata={
            "db_source": req.db_source,
            "kpi_count": len(result.get("available_kpis", [])),
            "available_kpis": result.get("available_kpis"),
        },
    )

    return JSONResponse(content=json.loads(json.dumps(result, default=json_default)))


@router.post("/compute_kpis")
def compute_kpis(req: ComputeKPIsRequest):
    """Compute actual values for selected KPIs"""
    try:
        result = compute_selected_kpis(req.db_source, req.selected_kpi_names)
    except Exception as e:
        logging.exception("Error in compute_kpis")
        raise HTTPException(status_code=500, detail=str(e))

    _record_powerbi_event(
        req.db_source,
        event_type="kpis_computed",
        metadata={
            "db_source": req.db_source,
            "selected_kpi_names": req.selected_kpi_names,
            "result": result,
        },
    )

    return JSONResponse(content=json.loads(json.dumps(result, default=json_default)))


@router.post("/generate_visuals")
def generate_visuals(req: VisualsFromKPIsRequest):
    """
    Third API: Takes output of /compute_kpis and generates full visuals
    """
    try:
        result = generate_visuals_from_computed_kpis(req.db_source, req.computed_kpis)
    except Exception as e:
        logging.exception("Error in generate_visuals")
        raise HTTPException(status_code=500, detail=str(e))

    safe_result = sanitize_for_json(result)

    _record_powerbi_event(
        req.db_source,
        event_type="visuals_generated",
        metadata={
            "db_source": req.db_source,
            "total_visuals_generated": result.get("total_visuals_generated"),
            "detected_structure": result.get("detected_structure"),
        },
    )

    return JSONResponse(content=safe_result)


@router.post("/generate_dashboard_from_prompt")
def generate_from_prompt(req: DashboardFromPromptRequest):
    """Generate full dashboard from natural language prompt"""
    try:
        result = generate_dashboard_from_prompt(req.db_source, req.user_prompt)
    except Exception as e:
        logging.exception("Error in generate_dashboard_from_prompt")
        raise HTTPException(status_code=500, detail=str(e))

    _record_powerbi_event(
        req.db_source,
        event_type="dashboard_generated",
        metadata={
            "db_source": req.db_source,
            "user_prompt": req.user_prompt,
            "table_name": result.get("table_name"),
            "total_rows": result.get("total_rows"),
            "chart_count": len(result.get("charts", {})),
            "status": result.get("status"),
        },
    )

    return JSONResponse(content=json.loads(json.dumps(result, default=json_default)))