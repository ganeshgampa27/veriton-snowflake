"""
Cosmos DB-backed metadata store for ingested files - replaces the old
Snowflake INGEST_JOB_FILES tracking table. Snowflake's internal stage has
no concept of file origin, so this is the only place that answers
"what ingested this file, from where, for which user/job".
 
ONE DOCUMENT PER user_id (not per file, not per job). Every job that
user has ever run lives inside that single document's "jobs" array, and
every file a job landed lives inside that job's "files" array. Shape:
 
{
    "id": "<user_id>",
    "user_id": "<user_id>",
    "jobs": [
        {
            "job_id": "...",
            "created_at": "2026-08-11T12:34:56.789+00:00",   # first file ever recorded for this job
            "updated_at": "2026-08-11T12:35:10.001+00:00",   # most recent write to this job
            "sources": ["s3", "sqlserver"],                  # every source_type that's landed a file here
            "files": [
                {
                    "filename": "...",
                    "file_type": "csv",                       # extension, no dot
                    "source_type": "s3",                      # connector that landed this file
                    "source_path": "s3://bucket/x",           # where it came from
                    "metadata": {...},                        # every other non-secret request field
                    "created_at": "..."
                },
                ...
            ]
        },
        ...
    ]
}
 
Partitioned on /user_id, and since the document id IS the user_id, every
read/write is a single-item point operation on one partition - no fan-out
queries needed for the common "get this user's stuff" case.
 
Re-ingesting the same filename under the same job replaces that file's
entry in place (matched by filename) rather than duplicating it - same
"most recent wins" behavior the old per-file-document design had.
 
Read-modify-write on the whole user document: each write reads the
user's current document, updates just the relevant job/file entries in
Python, then upserts the whole thing back. Under concurrent writes for
the SAME user (e.g. two ingest calls landing at once), the second write
can clobber the first - acceptable for this app's traffic pattern, but
worth knowing if you need real concurrency safety later (Cosmos supports
optimistic concurrency via ETags if that becomes necessary).
 
Never stores credentials - callers are expected to have already stripped
secret fields (see snowflake_client.extract_request_metadata /
_is_secret_field) before passing metadata in here.
"""
import datetime
import logging
from pathlib import PurePosixPath
from typing import List, Optional
 
from azure.cosmos import CosmosClient, PartitionKey, exceptions
 
from .config import settings
 
logger = logging.getLogger("veriton_ingest_api")
 
_client: Optional[CosmosClient] = None
_container = None


# Only these represent genuine data-ingestion connectors. Everything else
# (schema_materialized, dataset_created, dq_validated, ner_applied,
# business_rules_applied, etc.) is a downstream pipeline stage that
# operates on already-ingested data - it gets recorded on the file entry
# itself, but must never appear in job["sources"], which exists to answer
# "where did this job's raw data originally come from".
_INGESTION_SOURCE_TYPES = {
    "s3", "blob", "onelake", "sqlserver", "databricks",
    "snowflake", "sap", "local",
}
 
 
def _get_container():
    """
    Lazily creates the Cosmos client/database/container on first use -
    mirrors the CREATE TABLE IF NOT EXISTS pattern the Snowflake code used,
    so this works without a manual one-time setup step. Cached after the
    first call.
    """
    global _client, _container
    if _container is not None:
        return _container
 
    if not settings.cosmos_key:
        raise RuntimeError(
            "cosmos_key is not set. Add COSMOS_KEY=<your primary key> to .env "
            "(Azure Portal -> your Cosmos account -> Settings -> Keys)."
        )
 
    _client = CosmosClient(settings.cosmos_endpoint, credential=settings.cosmos_key)
    database = _client.create_database_if_not_exists(id=settings.cosmos_database)
    _container = database.create_container_if_not_exists(
        id=settings.cosmos_container,
        partition_key=PartitionKey(path="/user_id"),
    )
    return _container
 
 
def _file_type_from_name(filename: str) -> str:
    return PurePosixPath(filename).suffix.lstrip(".").lower() or "unknown"
 
 
def _get_user_document(container, user_id: str) -> dict:
    """
    Point-reads this user's single document. Returns a fresh skeleton
    {"id": user_id, "user_id": user_id, "jobs": []} if they don't have
    one yet - callers upsert afterward, so a user's first-ever ingest
    creates their document automatically.
    """
    try:
        return container.read_item(item=user_id, partition_key=user_id)
    except exceptions.CosmosResourceNotFoundError:
        return {"id": user_id, "user_id": user_id, "jobs": []}
 
 
def _find_or_create_job(doc: dict, job_id: str, now: str) -> dict:
    for job in doc["jobs"]:
        if job["job_id"] == job_id:
            return job
    job = {"job_id": job_id, "created_at": now, "updated_at": now, "sources": [], "files": []}
    doc["jobs"].append(job)
    return job
 
 
def record_ingested_files(
    user_id: str,
    job_id: str,
    source_type: str,
    filenames: List[str],
    source_path: str | None = None,
    metadata: dict | None = None,
) -> None:
    """
    Records that these filenames landed under {user_id}/{job_id} via
    source_type - read-modify-write on the user's single document. Called
    once per successful ingest call, right after the files actually land -
    never called speculatively before success. `metadata` should already
    have secrets stripped by the caller (extract_request_metadata).
    """
    if not filenames:
        return
 
    container = _get_container()
    extra = metadata or {}
    now = datetime.datetime.now(datetime.timezone.utc).isoformat()
 
    doc = _get_user_document(container, user_id)
    job = _find_or_create_job(doc, job_id, now)
    job["updated_at"] = now
    # Only true ingestion connectors populate job["sources"] - derived
    # pipeline stages (materialize, create-dataset, dq, ner, etc.) are
    # recorded on the file entry's own source_type but not surfaced here.
    if source_type in _INGESTION_SOURCE_TYPES and source_type not in job["sources"]:
        job["sources"].append(source_type)
 
    for filename in filenames:
        # Re-ingesting the same filename replaces its entry rather than
        # duplicating it.
        job["files"] = [f for f in job["files"] if f["filename"] != filename]
        job["files"].append({
            "filename": filename,
            "file_type": _file_type_from_name(filename),
            "source_type": source_type,
            "source_path": source_path,
            "metadata": extra,
            "created_at": now,
        })
 
    logger.info("record_ingested_files (cosmos) user=%s job=%s files=%s", user_id, job_id, filenames)
    container.upsert_item(doc)
 
 
def get_job_file_metadata(user_id: str, job_id: str) -> dict:
    """
    Returns {filename: {"source_type": ..., "source_path": ..., "file_type":
    ..., "metadata": {...}, "created_at": ...}} for every filename recorded
    under this job, plus the earliest created_at across all of them. Single
    point-read of the user's document (no query needed) - then filtered to
    the matching job_id in Python.
    """
    container = _get_container()
    doc = _get_user_document(container, user_id)
 
    job = next((j for j in doc["jobs"] if j["job_id"] == job_id), None)
    if job is None:
        return {"files": {}, "earliest_created_at": None}
 
    by_filename = {}
    earliest_created_at = None
    for f in job["files"]:
        by_filename[f["filename"]] = {
            "source_type": f.get("source_type"),
            "source_path": f.get("source_path"),
            "file_type": f.get("file_type"),
            "metadata": f.get("metadata") or {},
            "created_at": f.get("created_at"),
        }
        created_at = f.get("created_at")
        if earliest_created_at is None or (created_at and created_at < earliest_created_at):
            earliest_created_at = created_at
 
    return {"files": by_filename, "earliest_created_at": earliest_created_at}
 
 
def delete_file_metadata(user_id: str, job_id: str, filename: str) -> None:
    """
    Removes one file's entry from its job's "files" array, e.g. when the
    underlying file is removed from the stage via /delete-file.
    Best-effort - a missing user document or job (nothing was ever
    recorded) is not an error.
    """
    container = _get_container()
    try:
        doc = container.read_item(item=user_id, partition_key=user_id)
    except exceptions.CosmosResourceNotFoundError:
        return
 
    job = next((j for j in doc["jobs"] if j["job_id"] == job_id), None)
    if job is None:
        return
 
    before = len(job["files"])
    job["files"] = [f for f in job["files"] if f["filename"] != filename]
    if len(job["files"]) != before:
        job["updated_at"] = datetime.datetime.now(datetime.timezone.utc).isoformat()
        container.upsert_item(doc)

def record_job_event(
    user_id: str,
    job_id: str,
    event_type: str,
    metadata: dict | None = None,
) -> None:
    """
    Records a non-file job event (e.g. schema analysis) onto this job's
    entry - same read-modify-write pattern as record_ingested_files, but
    for actions that don't land a file. Stored under job["events"], keyed
    by event_type - re-running the same event_type replaces the previous
    entry rather than duplicating it (same "most recent wins" behavior as
    file re-ingestion).
    """
    container = _get_container()
    now = datetime.datetime.now(datetime.timezone.utc).isoformat()

    doc = _get_user_document(container, user_id)
    job = _find_or_create_job(doc, job_id, now)
    job["updated_at"] = now

    if "events" not in job:
        job["events"] = []

    job["events"] = [e for e in job["events"] if e["event_type"] != event_type]
    job["events"].append({
        "event_type": event_type,
        "metadata": metadata or {},
        "created_at": now,
    })

    logger.info("record_job_event (cosmos) user=%s job=%s event=%s", user_id, job_id, event_type)
    container.upsert_item(doc)        

def get_job_event_metadata(user_id: str, job_id: str, event_type: str | None = None) -> dict:
    """
    Returns event(s) recorded on this job via record_job_event. If
    event_type is given, returns just that one event's metadata (or None
    if it was never recorded). If omitted, returns every event on the job
    as {event_type: {...}}.
    """
    container = _get_container()
    doc = _get_user_document(container, user_id)

    job = next((j for j in doc["jobs"] if j["job_id"] == job_id), None)
    if job is None:
        return {} if event_type is None else None

    events = job.get("events", [])

    if event_type is not None:
        match = next((e for e in events if e["event_type"] == event_type), None)
        return match["metadata"] if match else None

    return {e["event_type"]: e["metadata"] for e in events} 

def record_file_operation(
    user_id: str,
    job_id: str,
    filename: str,
    operation_type: str,
    source_path: str | None = None,
    metadata: dict | None = None,
) -> None:
    """
    Appends an operation record to an EXISTING file entry instead of
    overwriting it - unlike record_ingested_files, this never replaces
    the file's original source_type/source_path/metadata (which reflect
    how the file was first created). Use this for anything that acts on
    an already-tracked file (DQ validation, NER apply, business rules,
    etc.) rather than record_ingested_files, which is for genuinely new
    files landing for the first time.

    If the filename isn't tracked yet (shouldn't normally happen - it
    means something operated on a file record_ingested_files never saw),
    falls back to creating a minimal entry so the operation isn't lost,
    logging a warning since this indicates a gap upstream.
    """
    container = _get_container()
    now = datetime.datetime.now(datetime.timezone.utc).isoformat()

    doc = _get_user_document(container, user_id)
    job = _find_or_create_job(doc, job_id, now)
    job["updated_at"] = now
    # Operations (dq_validated, ner_applied, business_rules_applied, etc.)
    # never belong in job["sources"] - same rule as record_ingested_files.
    if operation_type in _INGESTION_SOURCE_TYPES and operation_type not in job["sources"]:
        job["sources"].append(operation_type)

    file_entry = next((f for f in job["files"] if f["filename"] == filename), None)

    operation = {
        "operation_type": operation_type,
        "source_path": source_path,
        "metadata": metadata or {},
        "created_at": now,
    }

    if file_entry is None:
        logger.warning(
            "record_file_operation: '%s' not found under user=%s job=%s - "
            "creating a minimal entry (origin source_type will show as '%s')",
            filename, user_id, job_id, operation_type,
        )
        file_entry = {
            "filename": filename,
            "file_type": _file_type_from_name(filename),
            "source_type": operation_type,
            "source_path": source_path,
            "metadata": metadata or {},
            "created_at": now,
            "operations": [],
        }
        job["files"].append(file_entry)
    else:
        file_entry.setdefault("operations", [])
        file_entry["operations"].append(operation)

    logger.info(
        "record_file_operation (cosmos) user=%s job=%s file=%s op=%s",
        user_id, job_id, filename, operation_type,
    )
    container.upsert_item(doc)



def schedule_job(
    user_id: str,
    job_id: str,
    job_name: str,
    frequency: str,
    time_utc: str,
) -> dict:
    """
    Sets/updates the schedule + job_name on this job's entry inside the
    user's single document - same read-modify-write pattern as
    record_ingested_files. Creates the job entry via _find_or_create_job
    if it doesn't exist yet (consistent with how ingestion auto-creates
    job entries on first file landed).
    """
    container = _get_container()
    now = datetime.datetime.now(datetime.timezone.utc).isoformat()

    doc = _get_user_document(container, user_id)
    job = _find_or_create_job(doc, job_id, now)

    job["updated_at"] = now
    job["job_name"] = job_name
    job["schedule"] = {
        "frequency": frequency,
        "time_utc": time_utc,
        "scheduled_at": now,
        "active": True,
    }

    logger.info("schedule_job (cosmos) user=%s job=%s: %s", user_id, job_id, job["schedule"])
    container.upsert_item(doc)
    return job["schedule"]