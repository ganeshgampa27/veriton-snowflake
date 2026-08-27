import logging
import os
import shutil
import tempfile
import uuid
from datetime import datetime
from pathlib import Path
from typing import List, Optional, Union
from dotenv import load_dotenv
from fastapi import FastAPI, File, HTTPException, Query, UploadFile
from fastapi.middleware.cors import CORSMiddleware
from app.services.business_rules import router as business_rules_router
from dateutil import parser as date_parser



from app.models.schemas import (
    BatchIngestResponse,
    BatchIngestResult,
    BlobIngestRequest,
    CustomTableRequest,
    DatabricksIngestRequest,
    DatasetCreationResult,
    SAPIngestRequest,
    DeleteFilesResponse,
    FilesListResponse,
    IngestRequest,
    IngestResponse,
    IngestStatusResponse,
    ListedDocument,
    ListFilesResponse,
    OneLakeIngestRequest,
    PreviewFileResponse,
    S3IngestRequest,
    SnowflakeIngestRequest,
    SQLServerIngestRequest,
    StageListResponse,
)
from app import snowflake_client
from . import snowflake_client
from . import cosmos_client


# --- Data Modeling Engine imports ---
from app.models.models import (
    DeleteRelationshipPayload,
    EntityPatchPayload,
    MaterializeRequest,
    ProcessJobRequest,
    RelationshipPayload,
)
import pandas as pd
from app.configuration.snowflake import get_session

from app.engine.pipeline import DataModelingPipeline
from app.engine.relationship_editor import RelationshipEditor
from app.repositories.snowflake.snowflake_metadata_repository import SnowflakeMetadataRepository
from app.repositories.snowflake.snowflake_normalized_repository import SnowflakeNormalizedRepository
from app.repositories.snowflake.snowflake_relationship_repository import SnowflakeRelationshipRepository
# --- Create Dataset Service imports ---
from app.config import get_settings
from app.services.relationship_graph import (
    build_relationship_graph,
    choose_best_root,
    find_join_path,
)
from app.services.relationships_service import RelationshipsService
from app.services.snowflake_service import SnowflakeService
from app.api.powerbi_routes import router as powerbi_router
from app.api.dq_routes_snowflake import router as dq_snowflake_router
from app.api.entity_resolution_routes import router as entity_resolution_router


# --- Shared ID normalization (single source of truth) ---
from app.utils.ids import normalize_user_id, normalize_job_id

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("veriton_api")

load_dotenv()

app = FastAPI(
    title="Veriton Data Modeling & Ingest API",
    description=(
        "Combined service: copies raw files from S3 / Azure Blob / OneLake / "
        "SQL Server / Databricks / Snowflake / local upload into a Snowflake "
        "internal stage (ingest), then runs the data modeling engine "
        "(entity/relationship analysis, materialization, custom dataset "
        "creation) on top of the landed data."
    ),
    version="1.0.0",
)

# Lets a frontend on a different origin call this API directly from the
# browser. allow_origins=["*"] is fine for local dev; lock this down to
# your actual frontend domain(s) before production.
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

settings = get_settings()

SETUP_SQL_PATH = Path(__file__).resolve().parent.parent / "setup.sql"


@app.on_event("startup")
def run_setup_sql():
    """
    Runs setup.sql automatically when the server starts, so a single
    `uvicorn app.main:app` is enough — no separate manual step in Snowsight.
    Safe to run every time the server restarts: RELATIONSHIP_MODELS uses
    DELETE+INSERT (not CREATE OR REPLACE) so it never wipes other jobs'
    rows, and every CREATE ... IF NOT EXISTS is a no-op if already present.
    """
    if not SETUP_SQL_PATH.exists():
        logger.warning(f"setup.sql not found at {SETUP_SQL_PATH} — skipping auto-setup.")
        return

    logger.info("Running setup.sql against Snowflake...")
    sql_text = SETUP_SQL_PATH.read_text()

    conn = SnowflakeService.get_connection(settings)
    try:
        conn.execute_string(sql_text)
        logger.info("setup.sql completed successfully.")
    except Exception as e:
        logger.error(f"setup.sql failed: {e}")
        raise


@app.get("/health")
def health():
    return {"status": "ok"}


# Maps each source_type value to the handler that does the actual work.
# The unified endpoint below and each individual endpoint further down
# both call into these same functions, so behavior is identical either way.
_INGEST_HANDLERS = {
    "s3": snowflake_client.ingest_from_s3,
    "blob": snowflake_client.ingest_from_blob,
    "onelake": snowflake_client.ingest_from_onelake,
    "sqlserver": snowflake_client.ingest_from_sqlserver,
    "databricks": snowflake_client.ingest_from_databricks,
    "snowflake": snowflake_client.ingest_from_snowflake,
    "sap": snowflake_client.ingest_from_sap,
}

# Which field on each request type identifies "where this came from" -
# used to populate SOURCE_PATH in the tracking table. s3path/blobpath/
# file_path can be a single string or a list (multi-file ingest); table
# name fields are always a single string or a list of table names.
_SOURCE_PATH_FIELD = {
    "s3": "s3path",
    "blob": "blobpath",
    "onelake": "file_path",  # falls back to table_name below if this is unset (copy_type == "table")
    "sqlserver": "table",
    "databricks": "table",
    "snowflake": "snowflake_table",
    "sap": "table",
}


def _extract_source_path(item) -> str | None:
    """
    Returns a human-readable string of what was actually ingested (e.g.
    's3://bucket/file.csv', or 'a.csv, b.csv' for a multi-file request),
    for the tracking table's SOURCE_PATH column. None if nothing relevant
    is set (shouldn't normally happen, but request validation doesn't
    guarantee it for every source/copy_type combination).
    """
    field = _SOURCE_PATH_FIELD.get(item.source_type)
    value = getattr(item, field, None) if field else None
    if not value and item.source_type == "onelake":
        value = getattr(item, "table_name", None)
    if value is None:
        return None
    if isinstance(value, list):
        return ", ".join(value)
    return value


def _run_one(req) -> dict:
    """
    Runs the handler for a single request and lets exceptions propagate -
    callers decide whether that means a 500 (single-item call) or gets
    caught and recorded per-item (batch call).
    """
    if not req.destination_path:
        # destination_path is optional at the schema level so /ingest-now
        # can fill it in from user_id/job_id - every other caller (the
        # per-source /ingest/<source> endpoints) still needs to supply it.
        raise ValueError("destination_path is required (or call /ingest-now with user_id/job_id instead)")
    handler = _INGEST_HANDLERS.get(req.source_type)
    if handler is None:
        # Shouldn't happen - the discriminated union already rejects
        # unknown source_type values before we get here - but kept as a
        # safety net.
        raise ValueError(f"Unsupported source_type: {req.source_type}")
    return handler(req)


def _run_batch(items: List[IngestRequest], user_id: str, job_id: str) -> BatchIngestResponse:
    """
    Runs each item independently - one item failing doesn't stop the
    rest - and returns a per-item success/error breakdown. Successful
    items get recorded in the file-source tracking table so /list-files
    can report which connector landed each file.
    """
    results: List[BatchIngestResult] = []
    for item in items:
        try:
            result = _run_one(item)
        except Exception as exc:
            logger.exception(f"{item.source_type} ingest failed in batch")
            results.append(
                BatchIngestResult(
                    source_type=item.source_type,
                    destination_path=item.destination_path,
                    status="error",
                    error_detail=str(exc),
                )
            )
            continue

        results.append(
            BatchIngestResult(
                source_type=item.source_type,
                destination_path=item.destination_path,
                status="success",
                **result,
            )
        )
        # Tracking-table write is best-effort - the files already landed
        # successfully, so a hiccup here (permissions, connection) should
        # only cost the /list-files "source" lookup, never flip this item
        # to an error after the fact.
        try:
            filenames = [os.path.basename(f) for f in result.get("file_list", [])]
            cosmos_client.record_ingested_files(
                user_id,
                job_id,
                item.source_type,
                filenames,
                source_path=_extract_source_path(item),
                metadata=snowflake_client.extract_request_metadata(item),
            )
        except Exception:
            logger.exception(f"Failed to record ingest tracking for {item.source_type} (files still landed OK)")
    succeeded = sum(1 for r in results if r.status == "success")
    return BatchIngestResponse(
        total=len(results),
        succeeded=succeeded,
        failed=len(results) - succeeded,
        results=results,
    )


@app.post("/ingest-now", response_model=Union[IngestResponse, BatchIngestResponse])
def ingest(user_id: str, job_id: str, req: Union[List[IngestRequest], IngestRequest]):
    user_id = normalize_user_id(user_id)
    job_id = normalize_job_id(job_id)
    """
    Single entry point for every source. Every item in the request always
    lands under "{user_id}/{job_id}" - whatever destination_path a caller
    sets on an individual item is ignored and overwritten. This endpoint
    is the one place that's supposed to guarantee "everything from this
    call ends up in one job folder", so there's no partial-override path
    left for a per-item value to slip through and land files somewhere
    else. If you need to land files under an arbitrary/different folder,
    use the per-source /ingest/<source> endpoints instead, which honor
    destination_path as given.
    Accepts either:
    - One request object -> validated/routed by its "source_type" field,
      same as calling the matching /ingest/<source> endpoint directly.
    - A JSON array of request objects (any mix of source types) -> each
      item is run independently; one item failing doesn't stop the rest.
      Returns a per-item breakdown instead of a single result.
    """

    items = req if isinstance(req, list) else [req]
    destination_path = f"{user_id}/{job_id}"

    for item in items:
        item.destination_path = destination_path

    if isinstance(req, list):
        return _run_batch(items, user_id, job_id)

    try:
        result = _run_one(items[0])
    except Exception as exc:
        logger.exception(f"{req.source_type} ingest failed")
        raise HTTPException(status_code=500, detail=str(exc))

    filenames = [os.path.basename(f) for f in result.get("file_list", [])]
    try:
        cosmos_client.record_ingested_files(
            user_id,
            job_id,
            items[0].source_type,
            filenames,
            source_path=_extract_source_path(items[0]),
            metadata=snowflake_client.extract_request_metadata(items[0]),
        )
    except Exception:
        logger.exception(f"Failed to record ingest tracking for {items[0].source_type} (files still landed OK)")
    return IngestResponse(status="success", **result)


@app.post("/ingest-now/local", response_model=IngestResponse)
async def ingest_local(
    user_id: str = Query(...),
    job_id: str = Query(...),
    files: List[UploadFile] = File(...),
):
    user_id = normalize_user_id(user_id)
    job_id = normalize_job_id(job_id)
    """
    Uploads one or more files that live locally (on whatever machine is
    calling this API) directly into the internal stage at
    "{user_id}/{job_id}" - unlike every other source, Snowflake can't
    reach these on its own, so the file bytes travel in this request as
    multipart/form-data instead of a JSON body. user_id/job_id stay
    query params (matching /ingest-now) rather than form fields - FastAPI
    would otherwise pull them into the multipart body by default whenever
    a File(...) param is present.
    """
    destination_path = f"{user_id}/{job_id}"
    try:
        with tempfile.TemporaryDirectory() as tmp_dir:
            saved_paths = []
            for f in files:
                local_path = os.path.join(tmp_dir, f.filename)
                with open(local_path, "wb") as out:
                    shutil.copyfileobj(f.file, out)
                saved_paths.append(local_path)

            result = snowflake_client.ingest_from_local(saved_paths, destination_path)
    except Exception as exc:
        logger.exception("Local ingest failed")
        raise HTTPException(status_code=500, detail=str(exc))

    filenames = [os.path.basename(f) for f in result.get("file_list", [])]
    try:
        original_filenames = ", ".join(f.filename for f in files)
        cosmos_client.record_ingested_files(
            user_id,
            job_id,
            "local",
            filenames,
            source_path=original_filenames,
            metadata={"original_filenames": [f.filename for f in files]},
        )
    except Exception:
        logger.exception("Failed to record ingest tracking for local (files still landed OK)")
    return IngestResponse(status="success", **result)


@app.post("/ingest/s3", response_model=IngestResponse)
def ingest_s3(req: S3IngestRequest):
    try:
        result = snowflake_client.ingest_from_s3(req)
    except Exception as exc:
        logger.exception("S3 ingest failed")
        raise HTTPException(status_code=500, detail=str(exc))
    return IngestResponse(status="success", **result)


@app.post("/ingest/blob", response_model=IngestResponse)
def ingest_blob(req: BlobIngestRequest):
    try:
        result = snowflake_client.ingest_from_blob(req)
    except Exception as exc:
        logger.exception("Blob ingest failed")
        raise HTTPException(status_code=500, detail=str(exc))
    return IngestResponse(status="success", **result)


@app.post("/ingest/onelake", response_model=IngestResponse)
def ingest_onelake(req: OneLakeIngestRequest):
    try:
        result = snowflake_client.ingest_from_onelake(req)
    except Exception as exc:
        logger.exception("OneLake ingest failed")
        raise HTTPException(status_code=500, detail=str(exc))
    return IngestResponse(status="success", **result)


@app.post("/ingest/sqlserver", response_model=IngestResponse)
def ingest_sqlserver(req: SQLServerIngestRequest):
    try:
        result = snowflake_client.ingest_from_sqlserver(req)
    except Exception as exc:
        logger.exception("SQL Server ingest failed")
        raise HTTPException(status_code=500, detail=str(exc))
    return IngestResponse(status="success", **result)


@app.post("/ingest/databricks", response_model=IngestResponse)
def ingest_databricks(req: DatabricksIngestRequest):
    try:
        result = snowflake_client.ingest_from_databricks(req)
    except Exception as exc:
        logger.exception("Databricks ingest failed")
        raise HTTPException(status_code=500, detail=str(exc))
    return IngestResponse(status="success", **result)


@app.post("/ingest/snowflake", response_model=IngestResponse)
def ingest_snowflake(req: SnowflakeIngestRequest):
    try:
        result = snowflake_client.ingest_from_snowflake(req)
    except Exception as exc:
        logger.exception("Snowflake ingest failed")
        raise HTTPException(status_code=500, detail=str(exc))
    return IngestResponse(status="success", **result)


@app.post("/ingest/sap", response_model=IngestResponse)
def ingest_sap(req: SAPIngestRequest):
    try:
        result = snowflake_client.ingest_from_sap(req)
    except Exception as exc:
        logger.exception("SAP ingest failed")
        raise HTTPException(status_code=500, detail=str(exc))
    return IngestResponse(status="success", **result)


@app.get("/list-files/{user_id}/{job_id}", response_model=ListFilesResponse)
def list_files(user_id: str, job_id: str):
    user_id = normalize_user_id(user_id)
    job_id = normalize_job_id(job_id)
    """
    Returns every file currently ingested under this user's job (i.e.
    everything landed at destination_path = "{user_id}/{job_id}").

    'source' comes from the file-source tracking table (populated by
    /ingest-now and /ingest-now/local as they land files) - falls back to
    'unknown' for any file not found there (e.g. landed via one of the
    legacy per-source endpoints, or ingested before this tracking existed).
    'created_at' is the earliest tracking-table record for this job, or -
    if the table has nothing for it - the earliest file timestamp from
    the stage listing instead.
    """
    destination_path = f"{user_id}/{job_id}"
    try:
        files = snowflake_client.list_ingested_files(destination_path)
    except Exception as exc:
        logger.exception("List files failed")
        raise HTTPException(status_code=500, detail=str(exc))

    try:
        metadata = cosmos_client.get_job_file_metadata(user_id, job_id)
    except Exception as exc:
        logger.exception("Job file metadata lookup failed")
        metadata = {"files": {}, "earliest_created_at": None}

    file_metadata = metadata["files"]

    # list_ingested_files already sorts most-recent-first, so the last
    # entry (if any) is the earliest - used only if the tracking table has
    # nothing for this job (e.g. files that predate this feature).
    fallback_created_at = files[-1]["last_modified"] if files else None
    created_at = metadata["earliest_created_at"] or fallback_created_at

    documents = [
        ListedDocument(
            source=file_metadata.get(f["file_name"], {}).get("source_type", "unknown"),
            source_path=file_metadata.get(f["file_name"], {}).get("source_path"),
            filename=f["file_name"],
            file_type=f".{f['file_type']}" if f["file_type"] != "unknown" else "unknown",
            metadata=file_metadata.get(f["file_name"], {}).get("metadata"),
        )
        for f in files
    ]

    return ListFilesResponse(
        user_id=user_id,
        job_id=job_id,
        created_at=created_at,
        status="completed" if files else "not_found",
        documents=documents,
    )


@app.delete("/delete-file/{user_id}/{job_id}/{filename}", response_model=DeleteFilesResponse)
def delete_files(user_id: str, job_id: str, filename: str):
    user_id = normalize_user_id(user_id)
    job_id = normalize_job_id(job_id)
    """
    Deletes one file from the internal stage (landing zone) at
    "{user_id}/{job_id}/{filename}".
    """
    relative_path = f"{user_id}/{job_id}/{filename}"
    try:
        result = snowflake_client.delete_files(relative_path, None)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))
    except Exception as exc:
        logger.exception("Delete files failed")
        raise HTTPException(status_code=500, detail=str(exc))

    # Best-effort - the file is already gone from the stage either way,
    # so a hiccup here should only leave a stale metadata doc behind, not
    # fail the delete the caller actually asked for.
    try:
        cosmos_client.delete_file_metadata(user_id, job_id, filename)
    except Exception:
        logger.exception("Failed to delete Cosmos metadata for %s (file still removed from stage)", filename)

    return DeleteFilesResponse(**result)


@app.get(
    "/preview-file/{user_id}/{job_id}/{filename}",
    response_model=PreviewFileResponse,
    response_model_exclude_none=True,
)
def preview_file(user_id: str, job_id: str, filename: str):
    user_id = normalize_user_id(user_id)
    job_id = normalize_job_id(job_id)
    """
    Returns a preview of one ingested file at "{user_id}/{job_id}/{filename}":
    - csv/tsv/parquet are parsed and returned as columns + row records
      (total_rows_in_file covers the whole file, not just the preview;
      preview_rows is fixed at 10).
    - Other text-ish types (json, txt, xml, log, md, yaml, sql) come back
      as plain text.
    - Everything else (images, PDFs, xlsx, ...) comes back base64-encoded.
    response_model_exclude_none drops whichever set of fields doesn't
    apply (tabular vs. text/binary) instead of sending them as nulls.
    """
    try:
        result = snowflake_client.preview_file(user_id, job_id, filename)
    except ValueError as exc:
        raise HTTPException(status_code=404, detail=str(exc))
    except Exception as exc:
        logger.exception("Preview file failed")
        raise HTTPException(status_code=500, detail=str(exc))
    return PreviewFileResponse(**result)


@app.get("/ingest-now/status/{job_id}", response_model=IngestStatusResponse)
def ingest_status(job_id: str, user_id: str):
    user_id = normalize_user_id(user_id)
    job_id = normalize_job_id(job_id)
    """
    Reports ingest status for a job. /ingest-now runs synchronously and
    returns its full result immediately, so there's no separate
    in-progress state to track here - "status" is derived from whether
    any files currently exist at "{user_id}/{job_id}" in the internal
    stage: "completed" if at least one does, "not_found" otherwise
    (nothing landed yet, or it was already deleted/never run).
    """
    destination_path = f"{user_id}/{job_id}"
    try:
        files = snowflake_client.list_ingested_files(destination_path)
    except Exception as exc:
        logger.exception("Ingest status check failed")
        raise HTTPException(status_code=500, detail=str(exc))

    return IngestStatusResponse(
        user_id=user_id,
        job_id=job_id,
        status="completed" if files else "not_found",
        files_found=len(files),
        total_size_bytes=sum(f["size_bytes"] for f in files),
        files=files,
    )


@app.get("/verify", response_model=StageListResponse)
def verify(pattern: Optional[str] = None):
    """
    Lists what's currently sitting in the internal landing stage - lets a
    caller confirm files actually arrived without needing direct Snowsight
    access. Optional ?pattern= to filter (same regex syntax as LIST ...
    PATTERN=).
    """
    try:
        files = snowflake_client.list_internal_stage(pattern)
    except Exception as exc:
        logger.exception("Verify failed")
        raise HTTPException(status_code=500, detail=str(exc))
    return StageListResponse(files=files)


# =============================================================
# DATA MODELING ENGINE ROUTES
# =============================================================



@app.post("/jobs/analyze")
def analyze_job(request: ProcessJobRequest):
    user_id = normalize_user_id(request.user_id)
    job_id = normalize_job_id(request.job_id)
    session = get_session()
    pipeline = DataModelingPipeline(session)

    try:
        result = pipeline.analyze(
            request.ingestion_stage_name,
            user_id,
            job_id
        )

        # Extract a lightweight summary instead of dumping the full
        # metadata payload into Cosmos - table names + column names only.
        tables_detected = None
        if isinstance(result, dict) and "metadata" in result:
            tables_detected = {
                table_name: [col["name"] for col in table_meta.get("columns", [])]
                for table_name, table_meta in result["metadata"].items()
            }

        try:
            cosmos_client.record_job_event(
                user_id=user_id,
                job_id=job_id,
                event_type="schema_analyzed",
                metadata={
                    "ingestion_stage_name": request.ingestion_stage_name,
                    "tables_detected": tables_detected,
                    "table_count": len(result.get("metadata", {})) if isinstance(result, dict) else None,
                },
            )
        except Exception:
            logger.exception(f"Failed to record Cosmos tracking for analyze (analysis still completed OK)")

        return {"status": "success", "data": result}

    except Exception as e:
        logger.exception(
            f"Analyze failed for user_id={user_id}, job_id={job_id}"
        )
        raise HTTPException(
            status_code=500,
            detail=f"Analyze failed: {type(e).__name__}: {str(e)}"
        )

    finally:
        try:
            session.close()
        except Exception:
            pass





@app.get("/api/status/{user_id}/{job_id}")
def get_status(user_id: str, job_id: str):
    user_id = normalize_user_id(user_id)
    job_id = normalize_job_id(job_id)
    session = get_session()
    metadata_repo = SnowflakeMetadataRepository(session)
    relationship_repo = SnowflakeRelationshipRepository(session)
    normalized_repo = SnowflakeNormalizedRepository(session)

    try:
        metadata = metadata_repo.download_json(user_id, job_id, "metadata.json")
        relationships = relationship_repo.download_json(user_id, job_id, "relationships.json")
        normalized_schema = normalized_repo.download_json(user_id, job_id, "normalized_schema.json")
    except Exception as e:
        raise HTTPException(status_code=404, detail=f"No modeling data found: {e}")

    return {
        "status": "success",
        "data": {
            "entities": metadata,
            "relationships": relationships["relationships"],
            "summary": {
                "total_tables": len(metadata),
                "total_relationships": len(relationships["relationships"]),
            },
            "model": {"type": "STAR_SCHEMA"},
            "normalized_schema": normalized_schema,
        },
    }


@app.post("/api/relationships/{user_id}/{job_id}")
def add_relationship(user_id: str, job_id: str, payload: RelationshipPayload):
    user_id = normalize_user_id(user_id)
    job_id = normalize_job_id(job_id)
    session = get_session()
    editor = RelationshipEditor(session)
    try:
        result = editor.add_relationship(user_id, job_id, payload.dict())
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))
    return {"status": "success", "normalized_schema": result}


@app.delete("/api/relationships/{user_id}/{job_id}")
def delete_relationship(user_id: str, job_id: str, payload: DeleteRelationshipPayload):
    user_id = normalize_user_id(user_id)
    job_id = normalize_job_id(job_id)
    session = get_session()
    editor = RelationshipEditor(session)
    try:
        result = editor.delete_relationship(user_id, job_id, payload.relationship_id)
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))
    return {"status": "success", "normalized_schema": result}



@app.post("/api/materialize")
def materialize(user_id: str, job_id: str, request: MaterializeRequest):
    user_id = normalize_user_id(user_id)
    job_id = normalize_job_id(job_id)

    session = get_session()
    pipeline = DataModelingPipeline(session)
    try:
        result = pipeline.materialize(request.ingestion_stage_name, user_id, job_id)
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))

    # materialize() lands normalized_schema.json on a dedicated per-job
    # stage (NORM_STAGE_USR_{user_id}_JOB_{job_id}), not a shared stage
    # with folder paths - track it accordingly.
    stage_name = f"NORM_STAGE_USR_{user_id}_JOB_{job_id}"
    # Build table_count defensively - don't let a shape mismatch in
    # `result` silently prevent the Cosmos tracking call below.
    table_count = None

    try:
        if isinstance(result, dict):
            table_count = len(result.get("table_locations", {}))
        elif hasattr(result, "table_locations"):
            table_count = len(result.table_locations)
    except Exception:
        logger.exception("Failed to compute table_count for materialize tracking metadata")
    try:
        cosmos_client.record_ingested_files(
            user_id=user_id,
            job_id=job_id,
            source_type="schema_materialized",
            filenames=["normalized_schema.json"],
            source_path=f"@{stage_name}/normalized_schema.json",
            metadata={
                "ingestion_stage_name": request.ingestion_stage_name,
                "normalized_stage_name": stage_name,
                "table_count": len(result.get("table_locations", {})) if isinstance(result, dict) else None,
            },
        )
    except Exception:
        logger.exception(f"Failed to record Cosmos tracking for materialize (schema still landed OK)")

    return {"status": "success", "normalized_schema": result}



@app.get("/api/preview/tables")
def preview_tables(user_id: str, job_id: str):
    user_id = normalize_user_id(user_id)
    job_id = normalize_job_id(job_id)
    session = get_session()
    metadata_repo = SnowflakeMetadataRepository(session)
    normalized_repo = SnowflakeNormalizedRepository(session)

    try:
        metadata = metadata_repo.download_json(user_id, job_id, "metadata.json")
        normalized_schema = normalized_repo.download_json(user_id, job_id, "normalized_schema.json")
    except Exception as e:
        raise HTTPException(status_code=404, detail=f"No preview data found: {e}")

    fact_tables = set(normalized_schema["fact_tables"])

    tables = []
    for table_name, table_meta in metadata.items():
        tables.append(
            {
                "table_name": table_name,
                "entity_name": table_name,
                "table_type": "FACT" if table_name in fact_tables else "DIM",
                "row_count": table_meta["row_count"],
                "column_count": len(table_meta["columns"]),
                "columns": [c["name"] for c in table_meta["columns"]],
            }
        )

    return tables


@app.get("/api/preview/table")
def preview_table(user_id: str, job_id: str, table_name: str):
    user_id = normalize_user_id(user_id)
    job_id = normalize_job_id(job_id)
    session = get_session()
    metadata_repo = SnowflakeMetadataRepository(session)
    normalized_repo = SnowflakeNormalizedRepository(session)

    try:
        metadata = metadata_repo.download_json(user_id, job_id, "metadata.json")
        normalized_schema = normalized_repo.download_json(user_id, job_id, "normalized_schema.json")
    except Exception as e:
        raise HTTPException(status_code=404, detail=f"No preview data found: {e}")

    if table_name not in metadata:
        raise HTTPException(status_code=404, detail=f"Table '{table_name}' not found")

    qualified_name = normalized_schema.get("table_locations", {}).get(table_name)
    if not qualified_name:
        raise HTTPException(status_code=400, detail=f"Table '{table_name}' has not been materialized yet")

    rows = session.sql(f"SELECT * FROM {qualified_name} LIMIT 5").collect()
    row_dicts = [r.as_dict() for r in rows]

    fact_tables = set(normalized_schema["fact_tables"])
    table_meta = metadata[table_name]

    return {
        "table_name": table_name,
        "entity_name": table_name,
        "table_type": "FACT" if table_name in fact_tables else "DIM",
        "row_count": table_meta["row_count"],
        "column_count": len(table_meta["columns"]),
        "columns": [c["name"] for c in table_meta["columns"]],
        "data": row_dicts,
    }


@app.patch("/api/entities/{user_id}/{job_id}/{entity_name}")
def patch_entity(user_id: str, job_id: str, entity_name: str, payload: EntityPatchPayload):
    user_id = normalize_user_id(user_id)
    job_id = normalize_job_id(job_id)
    session = get_session()
    editor = RelationshipEditor(session)
    try:
        result = editor.patch_entity(user_id, job_id, entity_name, payload.dict(exclude_unset=True))
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))
    return {"status": "success", "normalized_schema": result}



@app.get("/jobs/{user_id}/{job_id}/detected-tables")
def get_detected_tables(user_id: str, job_id: str):
    """
    Returns the table/column schema detected by /jobs/analyze for this
    job, as recorded in Cosmos under the "schema_analyzed" event.
    404 if analysis hasn't been run for this user/job yet.
    """
    user_id = normalize_user_id(user_id)
    job_id = normalize_job_id(job_id)

    try:
        analyzed_metadata = cosmos_client.get_job_event_metadata(
            user_id, job_id, event_type="schema_analyzed"
        )
    except Exception as e:
        logger.exception("Failed to fetch detected tables from Cosmos")
        raise HTTPException(status_code=500, detail=f"Error fetching detected tables: {str(e)}")

    if analyzed_metadata is None:
        raise HTTPException(
            status_code=404,
            detail=f"No schema analysis found for user '{user_id}', job '{job_id}'. Run /jobs/analyze first."
        )

    tables_detected = analyzed_metadata.get("tables_detected") or {}

    return {
        "user_id": user_id,
        "job_id": job_id,
        "table_count": len(tables_detected),
        "tables": [
            {"table_name": table_name, "columns": columns}
            for table_name, columns in tables_detected.items()
        ],
    }

# =============================================================
# CREATE DATASET SERVICE ROUTE
# =============================================================

@app.post("/create-dataset", response_model=DatasetCreationResult)
def create_dataset(req: CustomTableRequest):
    try:
        req.user_id = normalize_user_id(req.user_id)
        req.job_id = normalize_job_id(req.job_id)

        sf_conn = SnowflakeService.get_connection(settings)
        session = get_session()

        normalized_repo = SnowflakeNormalizedRepository(session)
        normalized_schema = normalized_repo.download_json(req.user_id, req.job_id, "normalized_schema.json")
        table_locations = normalized_schema["table_locations"]

        relationships_json = RelationshipsService.fetch_relationships_json(
            sf_conn,
            settings.SNOWFLAKE_SOURCE_DATABASE,
            settings.SNOWFLAKE_RELATIONSHIPS_SCHEMA,
            req.user_id,
            req.job_id,
            settings.RELATIONSHIPS_FILENAME,
        )

        model = RelationshipsService.build_model(
            relationships_json,
            settings.SNOWFLAKE_SOURCE_DATABASE,
            settings.SNOWFLAKE_SOURCE_SCHEMA,
            req.user_id,
            req.job_id,
        )

        relationships = model["relationships"]
        fact_entity_override = model["fact_entity_override"]

        if len(req.column_mappings) > 1 and not relationships:
            raise HTTPException(
                status_code=400,
                detail={
                    "error_code": 1601,
                    "message": "Chosen columns are not related to each other, please select other columns.",
                },
            )

        graph = build_relationship_graph(relationships)

        dfs = {}
        requested_cols = {}
        selected_tables = set()

        for m in req.column_mappings:
            location = table_locations.get(m.table_name)
            if not location:
                raise HTTPException(
                    status_code=400,
                    detail={
                        "error_code": 1024,
                        "message": f"Unknown table '{m.table_name}' for this job — not found in table_locations.",
                    },
                )

            database, schema, physical_table = location.split(".")

            dfs[m.table_name] = SnowflakeService.read_table_as_dataframe(
                conn=sf_conn,
                database=database,
                schema=schema,
                table_name=physical_table,
            )
            requested_cols[m.table_name] = m.columns
            selected_tables.add(m.table_name)

        root_table = choose_best_root(graph, selected_tables, fact_entity_override=fact_entity_override)

        if not root_table:
            raise HTTPException(
                status_code=400,
                detail={"error_code": 1024, "message": "No valid root table found for join."},
            )

        unique_join_plan = []

        for table in selected_tables:
            if table == root_table:
                continue

            path = find_join_path(graph, root_table, table)

            if not path:
                raise HTTPException(
                    status_code=400,
                    detail={
                        "error_code": 1024,
                        "message": f"No join path found between '{root_table}' and '{table}'.",
                    },
                )

            for rel in path:
                if rel not in unique_join_plan:
                    unique_join_plan.append(rel)

        join_how = req.join_type.lower()

        result = dfs[root_table]
        column_source_map = {(root_table, col): col for col in result.columns}

        for rel in unique_join_plan:
            left_table = rel["from_table"]
            right_table = rel["to_table"]
            left_col = rel["from_column"]
            right_col = rel["to_column"]

            if left_col in result.columns:
                other_table, merge_left_on, merge_right_on = right_table, left_col, right_col
            elif right_col in result.columns:
                other_table, merge_left_on, merge_right_on = left_table, right_col, left_col
            else:
                raise HTTPException(
                    status_code=400,
                    detail={
                        "error_code": 1024,
                        "message": (
                            f"Neither join column '{left_col}' nor '{right_col}' found in result "
                            f"while joining '{left_table}' and '{right_table}'."
                        ),
                    },
                )

            if other_table not in dfs:
                continue

            other_df = dfs[other_table].copy()

            rename_map = {
                col: f"{col}__{other_table}"
                for col in other_df.columns
                if col != merge_right_on and col in result.columns
            }
            other_df = other_df.rename(columns=rename_map)

            result = result.merge(
                other_df,
                left_on=merge_left_on,
                right_on=merge_right_on,
                how=join_how,
            )

            if merge_left_on != merge_right_on and merge_right_on in result.columns:
                result.drop(columns=[merge_right_on], inplace=True)

            for col in dfs[other_table].columns:
                if col == merge_right_on and merge_left_on != merge_right_on:
                    column_source_map[(other_table, col)] = merge_left_on
                else:
                    column_source_map[(other_table, col)] = rename_map.get(col, col)

            if len(result) == 0:
                raise HTTPException(
                    status_code=400,
                    detail={
                        "error_code": 1024,
                        "message": f"No matching records found between '{left_table}' and '{right_table}'.",
                    },
                )

        final_columns = []
        output_rename_map = {}
        missing_cols = []

        for table, cols in requested_cols.items():
            is_root = table == root_table
            for c in cols:
                actual = column_source_map.get((table, c))
                if not actual or actual not in result.columns:
                    missing_cols.append(f"{table}.{c}")
                    continue

                desired_name = c.lower() if is_root else f"{table.lower()}_{c.lower()}"
                final_columns.append(actual)
                output_rename_map[actual] = desired_name

        if missing_cols:
            raise HTTPException(
                status_code=400,
                detail={"error_code": 1024, "message": f"Columns {missing_cols} not available after join."},
            )

        # Remove duplicate columns while preserving order
        unique_final_columns = list(dict.fromkeys(final_columns))

        result = result[unique_final_columns]

        if req.drop_nulls:
            result = result.dropna(subset=unique_final_columns)

        result = result.rename(columns=output_rename_map)

        # Ensure final output column names are unique
        seen = {}
        unique_columns = []

        for col in result.columns:
            if col not in seen:
                seen[col] = 0
                unique_columns.append(col)
            else:
                seen[col] += 1
                unique_columns.append(f"{col}_{seen[col]}")

        result.columns = unique_columns

        final_df = result

        job_id = req.job_id or str(uuid.uuid4())
        filename = f"{req.custom_table_name}.csv"
        folder_path = f"{req.user_id}/{job_id}"

        csv_bytes = final_df.to_csv(index=False).encode("utf-8")

        SnowflakeService.ensure_stage(
            sf_conn,
            settings.SNOWFLAKE_DATASETS_DATABASE,
            settings.SNOWFLAKE_DATASETS_SCHEMA,
            settings.SNOWFLAKE_DATASETS_STAGE,
        )

        stage_path = SnowflakeService.upload_csv_bytes_to_stage_path(
            conn=sf_conn,
            file_bytes=csv_bytes,
            filename=filename,
            database=settings.SNOWFLAKE_DATASETS_DATABASE,
            schema=settings.SNOWFLAKE_DATASETS_SCHEMA,
            stage_name=settings.SNOWFLAKE_DATASETS_STAGE,
            folder_path=folder_path,
        )

        # Record this created dataset in Cosmos, same tracking format as
        # ingested files / materialized schema.
        try:
            cosmos_client.record_ingested_files(
                user_id=req.user_id,
                job_id=job_id,
                source_type="dataset_created",
                filenames=[filename],
                source_path=stage_path,
                metadata={
                    "custom_table_name": req.custom_table_name,
                    "root_table": root_table,
                    "source_tables": list(selected_tables),
                    "join_type": req.join_type,
                    "drop_nulls": req.drop_nulls,
                    "rows": len(final_df),
                    "columns": list(final_df.columns),
                },
            )
        except Exception:
            logger.exception(
                f"Failed to record Cosmos tracking for created dataset '{filename}' "
                f"(file still landed OK on stage)"
            )

        return DatasetCreationResult(
            status="success",
            message="Custom dataset created successfully",
            user_id=req.user_id,
            job_id=job_id,
            custom_table_name=req.custom_table_name,
            stage_path=stage_path,
            rows=len(final_df),
            columns=list(final_df.columns),
            timestamp=datetime.utcnow().isoformat(),
        )

    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Error creating dataset: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail=f"Error creating dataset: {type(e).__name__}: {str(e)}")
    


@app.get("/snowflake/get-all-job-tables")
def get_all_job_tables(
    user_id: str = Query(...),
    job_id: str = Query(...),
):
    conn = None
    try:
        user_id = normalize_user_id(user_id)
        job_id = normalize_job_id(job_id)

        settings = get_settings()
        conn = snowflake_client.get_connection()

        relationships_json = RelationshipsService.fetch_relationships_json(
            conn,
            settings.SNOWFLAKE_SOURCE_DATABASE,
            settings.SNOWFLAKE_RELATIONSHIPS_SCHEMA,
            user_id,
            job_id,
            settings.RELATIONSHIPS_FILENAME,
        )

        model = RelationshipsService.build_model(
            relationships_json,
            settings.SNOWFLAKE_SOURCE_DATABASE,
            settings.SNOWFLAKE_SOURCE_SCHEMA,
            user_id,
            job_id,
        )

        table_locations = model["table_locations"]
        fact_entity = model["fact_entity_override"]

        tables = []
        for entity_name, location in table_locations.items():
            database, schema, physical_table = location.split(".")

            columns = SnowflakeService.get_table_columns_with_types(
                conn, database, schema, physical_table
            )

            tables.append({
                "table_name": entity_name,
                "table_type": "FACT" if entity_name == fact_entity else "DIM",
                "columns": columns,
            })

        return {"tables": tables}

    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to list job tables: {str(e)}"
        )
    finally:
        if conn is not None:
            conn.close()

from email.utils import parsedate_to_datetime


@app.get("/list-datasets")
def list_datasets(user_id: str, job_id: Optional[str] = None):
    """
    Lists dataset files for this user/job, read entirely from Cosmos
    tracking metadata (not a direct Snowflake stage LIST). Only .csv
    files are included, since this endpoint is specifically about
    datasets, not every tracked artifact (e.g. normalized_schema.json).
    """
    try:
        if not job_id:
            return {
                "datasets": [],
                "count": 0,
                "message": "job_id is required to list datasets from Cosmos tracking metadata"
            }

        try:
            cosmos_meta = cosmos_client.get_job_file_metadata(user_id, job_id)
        except Exception:
            logger.exception("Job file metadata lookup failed")
            raise HTTPException(status_code=500, detail="Error fetching dataset metadata from Cosmos")

        file_metadata = cosmos_meta["files"]

        if not file_metadata:
            return {
                "datasets": [],
                "count": 0,
                "message": f"No tracked files found for user '{user_id}', job '{job_id}'"
            }

        datasets = []
        for filename, meta in file_metadata.items():
            if not filename.lower().endswith(".csv"):
                continue
            if meta.get("source_type") not in ("dataset_created", "microdataset_created"):
                continue

            name_without_ext = filename[:-4]

            created_at_raw = meta.get("created_at")
            if created_at_raw:
                try:
                    modified_str = date_parser.parse(str(created_at_raw)).strftime("%m/%d/%Y, %I:%M:%S %p")
                except (ValueError, TypeError):
                    modified_str = str(created_at_raw)
            else:
                modified_str = "Unknown"

            datasets.append({
                "filename": name_without_ext,
                "date_modified": modified_str,
                "source": meta.get("source_type", "unknown"),
                "source_path": meta.get("source_path"),
                "metadata": meta.get("metadata"),
            })

        datasets.sort(key=lambda d: d["date_modified"], reverse=True)

        return {
            "user_id": user_id,
            "job_id": job_id,
            "datasets": datasets,
            "count": len(datasets),
        }

    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Error listing datasets: {e}")
        raise HTTPException(status_code=500, detail=f"Error listing datasets: {str(e)}")

    
import io
import pandas as pd
@app.get("/preview-dataset")
def preview_dataset(
    user_id: str,
    job_id: str,
    datasetname: str  # without .csv extension
):
    """
    Returns a preview of the dataset: columns, row count, and first 20 rows.
    """
    try:
        csv_filename = f"{datasetname}"
        folder_path = f"{user_id}/{job_id}"

        sf_conn = SnowflakeService.get_connection(settings)

        try:
            file_bytes = SnowflakeService.download_csv_bytes(
                conn=sf_conn,
                database=settings.SNOWFLAKE_DATASETS_DATABASE,
                schema=settings.SNOWFLAKE_DATASETS_SCHEMA,
                stage_name=settings.SNOWFLAKE_DATASETS_STAGE,
                folder_path=folder_path,
                filename=csv_filename,
            )
        except FileNotFoundError:
            raise HTTPException(
                status_code=404,
                detail=f"Dataset '{csv_filename}' not found for user '{user_id}' and job '{job_id}'"
            )

        buf = io.BytesIO(file_bytes)
        df = pd.read_csv(buf)

        # Basic info
        total_rows = len(df)
        columns = list(df.columns)

        # Infer types (same logic as before)
        def infer_type(series):
            clean = series.dropna()
            if clean.empty:
                return "VARCHAR"
            if pd.api.types.is_integer_dtype(clean):
                return "INT"
            elif pd.api.types.is_float_dtype(clean):
                return "DECIMAL"
            elif pd.api.types.is_bool_dtype(clean):
                return "BOOL"
            elif pd.api.types.is_datetime64_any_dtype(clean):
                return "DATETIME"
            else:
                if pd.to_numeric(clean, errors='coerce').notna().all():
                    return "DECIMAL" if clean.astype(str).str.contains(r'\.').any() else "INT"
                return "VARCHAR"

        column_types = {col: infer_type(df[col]) for col in columns}

        # Preview rows (first 20)
        preview_rows = df.head(20).replace({pd.NA: None, float('nan'): None}).to_dict(orient="records")

        return {
            "dataset": datasetname,
            "user_id": user_id,
            "job_id": job_id,
            "total_rows": total_rows,
            "total_columns": len(columns),
            "columns": columns,
            "column_types": column_types,
            "preview_rows": preview_rows,
            "preview_row_count": len(preview_rows)
        }

    except HTTPException as he:
        raise he
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Error previewing dataset: {str(e)}")

@app.get("/dataset-list-columns")
def dataset_list_columns(
    user_id: str,
    job_id: str,
    filename: str  # without .csv extension
):
    """
    Returns column names (and, when available, inferred types) for a
    dataset. Tries Cosmos tracking metadata first (fast, no Snowflake
    round-trip) — falls back to reading the actual CSV off the stage only
    if Cosmos has no column info recorded for this file (e.g. ingested
    before column tracking existed, or via a source type that doesn't
    record columns).
    """
    user_id = normalize_user_id(user_id)
    job_id = normalize_job_id(job_id)
    csv_filename = f"{filename}"

    # ── Try Cosmos first ────────────────────────────────────────────
    try:
        job_metadata = cosmos_client.get_job_file_metadata(user_id, job_id)
        file_entry = job_metadata.get("files", {}).get(csv_filename)
        entry_metadata = (file_entry or {}).get("metadata") or {}
        tracked_columns = entry_metadata.get("columns")
    except Exception:
        logger.exception(f"Cosmos metadata lookup failed for {user_id}/{job_id}/{csv_filename}")
        tracked_columns = None

    if tracked_columns:
        return {
            "dataset": filename,
            "user_id": user_id,
            "job_id": job_id,
            "column_count": len(tracked_columns),
            "columns": [{"name": c, "type": entry_metadata.get("column_types", {}).get(c)} for c in tracked_columns],
            "source": "cosmos",
        }

    # ── Fallback: read the actual file (unchanged from before) ────────
    folder_path = f"{user_id}/{job_id}"
    sf_conn = SnowflakeService.get_connection(settings)

    try:
        file_bytes = SnowflakeService.download_csv_bytes(
            conn=sf_conn,
            database=settings.SNOWFLAKE_DATASETS_DATABASE,
            schema=settings.SNOWFLAKE_DATASETS_SCHEMA,
            stage_name=settings.SNOWFLAKE_DATASETS_STAGE,
            folder_path=folder_path,
            filename=csv_filename,
        )
    except FileNotFoundError:
        raise HTTPException(
            status_code=404,
            detail=f"Dataset '{csv_filename}' not found for user '{user_id}' and job '{job_id}'"
        )
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Error reading dataset columns: {str(e)}")

    buf = io.BytesIO(file_bytes)
    df = pd.read_csv(buf)

    def infer_fabric_type(series):
        clean = series.dropna()
        if clean.empty:
            return "VARCHAR"
        if pd.api.types.is_integer_dtype(clean):
            return "INT"
        elif pd.api.types.is_float_dtype(clean):
            return "DECIMAL"
        elif pd.api.types.is_bool_dtype(clean):
            return "BOOL"
        elif pd.api.types.is_datetime64_any_dtype(clean):
            return "DATETIME"
        else:
            if pd.to_numeric(clean, errors="coerce").notna().all():
                return "DECIMAL" if clean.astype(str).str.contains(r"\.").any() else "INT"
            return "VARCHAR"

    columns = [{"name": c, "type": infer_fabric_type(df[c])} for c in df.columns]

    return {
        "dataset": filename,
        "user_id": user_id,
        "job_id": job_id,
        "column_count": len(columns),
        "columns": columns,
        "source": "snowflake_fallback",
    }

from datetime import datetime
import re
from pydantic import BaseModel

class MicroDatasetColumnSelection(BaseModel):
    dataset_name: str  # filename without .csv
    columns: List[str]   # list of column names to include from this dataset

class CreateMicroDatasetRequest(BaseModel):
    user_id: str
    job_id: str
    microdataset_name: Optional[str] = None  # optional custom name
    selections: List[MicroDatasetColumnSelection]

@app.post("/createmicrodataset")
def create_microdataset(request: CreateMicroDatasetRequest):
    """
    Creates a new microdataset by selecting specific columns from multiple existing datasets.
    Saves it to @DATASETS_STAGE/{user_id}/{job_id}/
    """
    try:
        if not request.selections or len(request.selections) == 0:
            raise HTTPException(status_code=400, detail="At least one dataset selection is required")

        folder_path = f"{request.user_id}/{request.job_id}"
        dataframes = {}
        used_column_names = set()

        sf_conn = SnowflakeService.get_connection(settings)

        for selection in request.selections:
            dataset_name = selection.dataset_name.strip()
            csv_filename = f"{dataset_name}"

            # Locate and read the source dataset
            try:
                file_bytes = SnowflakeService.download_csv_bytes(
                    conn=sf_conn,
                    database=settings.SNOWFLAKE_DATASETS_DATABASE,
                    schema=settings.SNOWFLAKE_DATASETS_SCHEMA,
                    stage_name=settings.SNOWFLAKE_DATASETS_STAGE,
                    folder_path=folder_path,
                    filename=csv_filename,
                )
            except FileNotFoundError:
                raise HTTPException(
                    status_code=404,
                    detail=f"Dataset '{csv_filename}' not found in your folder"
                )

            buf = io.BytesIO(file_bytes)
            df = pd.read_csv(buf)

            # Validate requested columns exist
            missing_cols = [col for col in selection.columns if col not in df.columns]
            if missing_cols:
                raise HTTPException(
                    status_code=400,
                    detail=f"Columns not found in '{dataset_name}': {missing_cols}"
                )

            # Select only requested columns
            selected_df = df[selection.columns].copy()

            # Make column names unique across all datasets (e.g., revenue → revenue_1 if duplicate)
            new_columns = []
            for col in selected_df.columns:
                base_name = col
                suffix = 0
                candidate = base_name
                while candidate in used_column_names:
                    suffix += 1
                    candidate = f"{base_name}_{suffix}"
                used_column_names.add(candidate)
                new_columns.append(candidate)
            selected_df.columns = new_columns

            dataframes[dataset_name] = selected_df

        # Combine all selected data side-by-side (horizontal concat)
        if len(dataframes) == 1:
            final_df = next(iter(dataframes.values()))
        else:
            final_df = pd.concat(dataframes.values(), axis=1)

        # Clean up: drop fully empty rows
        final_df = final_df.dropna(how="all").reset_index(drop=True)

        if final_df.empty:
            raise HTTPException(status_code=400, detail="Resulting microdataset has no data rows")

        # Generate filename
        custom_name = request.microdataset_name
        if custom_name:
            # Sanitize custom name
            safe_name = re.sub(r'[^\w\-_.]', '_', custom_name)
            new_filename = f"{safe_name}.csv"
        else:
            new_filename = f"microdataset.csv"

        # Write to Snowflake stage
        csv_bytes = final_df.to_csv(index=False).encode("utf-8")

        SnowflakeService.ensure_stage(
            sf_conn,
            settings.SNOWFLAKE_DATASETS_DATABASE,
            settings.SNOWFLAKE_DATASETS_SCHEMA,
            settings.SNOWFLAKE_DATASETS_STAGE,
        )

        written_path = SnowflakeService.upload_csv_bytes_to_stage_path(
            conn=sf_conn,
            file_bytes=csv_bytes,
            filename=new_filename,
            database=settings.SNOWFLAKE_DATASETS_DATABASE,
            schema=settings.SNOWFLAKE_DATASETS_SCHEMA,
            stage_name=settings.SNOWFLAKE_DATASETS_STAGE,
            folder_path=folder_path,
        )

        try:
            cosmos_client.record_ingested_files(
                user_id=request.user_id,
                job_id=request.job_id,
                source_type="microdataset_created",
                filenames=[new_filename],
                source_path=written_path,
                metadata={
                    "microdataset_name": new_filename.replace(".csv", ""),
                    "source_datasets": [sel.dataset_name for sel in request.selections],
                    "rows": len(final_df),
                    "columns": list(final_df.columns),
                },
            )
        except Exception:
            logger.exception(f"Failed to record Cosmos tracking for microdataset '{new_filename}' (file still landed OK)")



        return {
            "status": "success",
            "message": "Microdataset created successfully",
            "details": {
                "user_id": request.user_id,
                "job_id": request.job_id,
                "microdataset_name": new_filename.replace(".csv", ""),
                "full_path": written_path,
                "rows": len(final_df),
                "columns": list(final_df.columns),
                "source_datasets": [sel.dataset_name for sel in request.selections],
                "timestamp": datetime.now().isoformat()
            }
        }

    except HTTPException as he:
        raise he
    except Exception as e:
        import traceback
        traceback.print_exc()
        raise HTTPException(status_code=500, detail=f"Error creating microdataset: {str(e)}")


from . import cosmos_client

from pydantic import BaseModel
from typing import Literal



FrequencyType = Literal["daily", "weekly", "monthly"]

class ScheduleDetails(BaseModel):
    frequency: FrequencyType
    time: str  # Format: "HH:MM" in 24-hour UTC, e.g., "02:30"

class ScheduleJobRequest(BaseModel):
    job_id: str
    job_name: str
    schedule_details: ScheduleDetails

@app.post("/schedule-job")
def schedule_job(request: ScheduleJobRequest, user_id: str):
    """
    Schedule a recurring export job with a custom name.
    Finds job_id inside this user's document (jobs[] array) and updates
    its schedule in place - same shape as the original Cosmos-based
    implementation, now routed through cosmos_client.
    """
    job_id = request.job_id
    job_name = request.job_name.strip()
    schedule = request.schedule_details

    if not job_name:
        raise HTTPException(status_code=400, detail="job_name cannot be empty")

    try:
        hour, minute = map(int, schedule.time.split(":"))
        if not (0 <= hour <= 23 and 0 <= minute <= 59):
            raise ValueError
    except ValueError:
        raise HTTPException(
            status_code=400,
            detail="Invalid time format. Use 'HH:MM' in 24-hour UTC (e.g., '09:30' or '14:00')"
        )

    try:
        saved_schedule = cosmos_client.schedule_job(
            user_id=user_id,
            job_id=job_id,
            job_name=job_name,
            frequency=schedule.frequency,
            time_utc=schedule.time,
        )

        return {
            "message": "Job scheduled successfully",
            "user_id": user_id,
            "job_id": job_id,
            "job_name": job_name,
            "schedule": saved_schedule
        }

    except ValueError as e:
        raise HTTPException(status_code=404, detail=str(e))
    except Exception as e:
        print(f"[ERROR] Failed to schedule job {job_id}: {str(e)}")
        # raise HTTPException(status_code=500, detail="Internal server error while scheduling job")
        import traceback
        traceback.print_exc()  # full traceback to console, more reliable than a single print
        raise HTTPException(status_code=500, detail=f"Internal server error: {type(e).__name__}: {str(e)}")  # TEMP

app.include_router(business_rules_router)
app.include_router(dq_snowflake_router)
app.include_router(entity_resolution_router)
app.include_router(powerbi_router)