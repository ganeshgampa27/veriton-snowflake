import uuid
import contextlib
import datetime
import base64
import os
import tempfile
import io
import json
import logging
from pathlib import PurePosixPath
from typing import List

import re

import pandas as pd
import pymssql
from databricks import sql as databricks_sql
import snowflake.connector
import pyarrow as pa
import pyarrow.parquet as pq
from azure.storage.blob import generate_container_sas, ContainerSasPermissions
from azure.storage.filedatalake import DataLakeServiceClient
from azure.identity import ClientSecretCredential
from deltalake import DeltaTable

# hdbcli is SAP's official HANA Python driver - plain pip install, no
# proprietary SDK required (unlike pyrfc/RFC, which this replaced).
from hdbcli import dbapi as hana_dbapi

from .config import settings

logger = logging.getLogger("veriton_ingest_api.snowflake_client")


def get_connection():
    return snowflake.connector.connect(
        user=settings.snowflake_user,
        password=settings.snowflake_password,
        account=settings.snowflake_account,
        warehouse=settings.snowflake_warehouse,
        role=settings.snowflake_role,
        database=settings.snowflake_database,
        schema=settings.snowflake_schema,
    )


def _temp_stage_name() -> str:
    return f"TEMP_STAGE_{uuid.uuid4().hex[:12]}"


@contextlib.contextmanager
def _temp_external_stage(conn, create_stage_sql: str, params: tuple, stage_name: str):
    """
    Creates a TEMPORARY external stage (auto-dropped at session end anyway,
    but we drop explicitly for clarity) so credentials never persist beyond
    this one request.
    """
    cur = conn.cursor()
    try:
        cur.execute(create_stage_sql, params)
        yield stage_name
    finally:
        cur.execute(f"DROP STAGE IF EXISTS {stage_name}")
        cur.close()


def _split_folder_and_filename(file_path: str) -> tuple[str, str]:
    """
    Splits 'a/b/c/file.csv' into ('a/b/c', 'file.csv'). Returns ('', 'file.csv')
    if the file sits at the root.
    """
    normalized = str(PurePosixPath(file_path.strip("/")))
    folder = str(PurePosixPath(normalized).parent)
    filename = PurePosixPath(normalized).name
    folder = "" if folder == "." else folder
    return folder, filename


def _copy_files(conn, stage_name: str, pattern: str | None, files: list[str] | None, destination_path: str) -> dict:
    cur = conn.cursor()

    # Strip any leading/trailing slashes so paths join cleanly regardless
    # of how the caller formatted destination_path.
    dest_folder = str(PurePosixPath(destination_path.strip("/")))

    if dest_folder and dest_folder != ".":
        # Ensure the destination is treated as a folder
        dest_target = f"@{settings.INTERNAL_STAGE_NAME}/{dest_folder}/"
    else:
        dest_target = f"@{settings.INTERNAL_STAGE_NAME}"

    copy_sql = f"COPY FILES INTO {dest_target} FROM @{stage_name}"
    if files:
        file_list = ", ".join(f"'{f}'" for f in files)
        copy_sql += f" FILES = ({file_list})"
    elif pattern:
        copy_sql += " PATTERN = %s"

    if pattern and not files:
        cur.execute(copy_sql, (pattern,))
    else:
        cur.execute(copy_sql)

    columns = [c[0].lower() for c in cur.description]
    rows = [dict(zip(columns, row)) for row in cur.fetchall()]
    cur.close()

    # COPY FILES result set typically includes a 'source' or 'file' column
    # per copied file - adjust key name here if your account's output
    # columns differ (check with DETAILED_OUTPUT = TRUE if unsure).
    file_list = [r.get("file") or r.get("source") or str(r) for r in rows]

    return {
        "files_copied": len(rows),
        "file_list": file_list,
        "errors": [],
    }


def _merge_copy_results(results: list[dict]) -> dict:
    """Combines several _copy_files() results (one per source folder group) into one."""
    file_list: list[str] = []
    errors: list[str] = []
    files_copied = 0
    for r in results:
        files_copied += r["files_copied"]
        file_list.extend(r["file_list"])
        errors.extend(r["errors"])
    return {"files_copied": files_copied, "file_list": file_list, "errors": errors}


_DEFAULT_AWS_S3_ENDPOINT = "https://s3.amazonaws.com"


def _parse_s3_uri(s3_uri: str) -> tuple[str, str, str]:
    """
    Parses 's3://bucket/prefix/file.csv' into (bucket, folder, filename).
    folder has no leading/trailing slash; '' if the object sits at the
    bucket root.
    """
    without_scheme = s3_uri.replace("s3://", "", 1).strip("/")
    bucket, _, key = without_scheme.partition("/")
    if not key:
        raise ValueError(f"s3path must include an object key, got: {s3_uri}")
    folder, filename = _split_folder_and_filename(key)
    return bucket, folder, filename


def ingest_from_s3(req) -> dict:
    # req.s3path may be a single string or a list - normalize to a list
    # of one or more full object paths, e.g.
    # ['s3://bucket/a/file1.csv', 's3://bucket/b/file2.csv']. They must
    # all live in the same bucket.
    s3paths = [req.s3path] if isinstance(req.s3path, str) else req.s3path
    parsed = [_parse_s3_uri(p) for p in s3paths]
    buckets = {b for b, _, _ in parsed}
    if len(buckets) > 1:
        raise ValueError(f"All s3path entries must share the same bucket, got: {sorted(buckets)}")
    bucket = buckets.pop()

    # Group by source folder and create one external stage PER FOLDER,
    # scoped to that exact folder (not the bucket root). COPY FILES INTO
    # recreates a copied file's path *relative to the FROM stage*
    # underneath the destination - so staging at the bucket root and
    # passing "prefix/file.csv" as the FILES value would make Snowflake
    # rebuild "prefix/" under destination_path too. If that source prefix
    # happens to look like "{user_id}/{job_id}" (e.g. local uploads staged
    # under the same folder shape used for destination_path), the result
    # is a duplicated path like "{dest}/{prefix}/file.csv" instead of
    # "{dest}/file.csv". Scoping the stage to the folder itself and
    # passing only the bare filename to FILES=(...) leaves nothing for
    # Snowflake to preserve, so files always land at exactly
    # "{destination_path}/{filename}".
    groups: dict[str, list[str]] = {}
    for _, folder, filename in parsed:
        groups.setdefault(folder, []).append(filename)

    # Only non-standard endpoints (MinIO, Wasabi, etc.) need Snowflake's
    # s3compat:// scheme + explicit ENDPOINT; a plain AWS bucket doesn't.
    endpoint = (req.s3ServiceUrl or "").rstrip("/")
    is_custom_endpoint = bool(endpoint) and endpoint != _DEFAULT_AWS_S3_ENDPOINT.rstrip("/")

    conn = get_connection()
    try:
        results = []
        for folder, filenames in groups.items():
            stage_name = _temp_stage_name()
            stage_url = f"s3://{bucket}/{folder}/" if folder else f"s3://{bucket}/"

            if is_custom_endpoint:
                compat_url = stage_url.replace("s3://", "s3compat://", 1)
                create_stage_sql = f"""
                    CREATE TEMPORARY STAGE {stage_name}
                    URL=%s
                    ENDPOINT=%s
                    CREDENTIALS=(AWS_KEY_ID=%s AWS_SECRET_KEY=%s)
                """
                params = (compat_url, req.s3ServiceUrl, req.s3AccessKey, req.s3SecretKey)
            else:
                create_stage_sql = f"""
                    CREATE TEMPORARY STAGE {stage_name}
                    URL=%s
                    CREDENTIALS=(AWS_KEY_ID=%s AWS_SECRET_KEY=%s)
                """
                params = (stage_url, req.s3AccessKey, req.s3SecretKey)

            with _temp_external_stage(conn, create_stage_sql, params, stage_name):
                results.append(_copy_files(conn, stage_name, None, filenames, req.destination_path))
        return _merge_copy_results(results)
    finally:
        conn.close()


def _generate_container_sas(account_name: str, account_key: str, container: str) -> str:
    """
    Mints a short-lived, read+list SAS token scoped to the container from
    the account key, since Snowflake's external-stage CREDENTIALS clause
    only accepts AZURE_SAS_TOKEN (not a raw account key).

    Must be container-scoped (sr=c), not blob-scoped (sr=b): Snowflake's
    stage operations (LIST, COPY FILES) issue container-level REST calls
    against the stage URL (list blobs, get properties). A blob-level SAS
    signature won't validate against those requests and Azure responds
    with a generic "signature not valid" auth failure.
    """
    expiry = datetime.datetime.utcnow() + datetime.timedelta(minutes=15)
    return generate_container_sas(
        account_name=account_name,
        container_name=container,
        account_key=account_key,
        permission=ContainerSasPermissions(read=True, list=True),
        expiry=expiry,
    )


def ingest_from_blob(req) -> dict:
    # req.blobpath may be a single string or a list. All entries must
    # share the same container.
    blobpaths = [req.blobpath] if isinstance(req.blobpath, str) else req.blobpath
    parsed = []
    containers = set()
    for bp in blobpaths:
        container, _, blob_file_path = bp.strip("/").partition("/")
        if not blob_file_path:
            raise ValueError(
                "blobpath must include both container and file path, e.g. 'my-container/folder/file.csv'"
            )
        containers.add(container)
        parsed.append(blob_file_path)
    if len(containers) > 1:
        raise ValueError(f"All blobpath entries must share the same container, got: {sorted(containers)}")
    container = containers.pop()

    # Group by source folder and create one external stage PER FOLDER,
    # scoped to that exact folder (not the container root). COPY FILES
    # INTO recreates a copied file's path *relative to the FROM stage*
    # underneath the destination - so staging at the container root and
    # passing "local-uploads/{user_id}/{job_id}/file.csv" as the FILES
    # value makes Snowflake rebuild that whole folder chain under
    # destination_path too. Since destination_path is already
    # "{user_id}/{job_id}", this duplicates it: files land at
    # "{user_id}/{job_id}/local-uploads/{user_id}/{job_id}/file.csv"
    # instead of "{user_id}/{job_id}/file.csv". Scoping the stage to the
    # folder itself and passing only the bare filename to FILES=(...)
    # leaves nothing for Snowflake to preserve, so files always land at
    # exactly "{destination_path}/{filename}".
    groups: dict[str, list[str]] = {}
    for p in parsed:
        folder, filename = _split_folder_and_filename(p)
        groups.setdefault(folder, []).append(filename)

    sas_token = _generate_container_sas(req.blobAccountName, req.blobAccountKey, container)

    conn = get_connection()
    try:
        results = []
        for folder, filenames in groups.items():
            stage_name = _temp_stage_name()
            base_url = f"azure://{req.blobAccountName}.blob.core.windows.net/{container}/"
            url = f"{base_url}{folder}/" if folder else base_url

            create_stage_sql = f"""
                CREATE TEMPORARY STAGE {stage_name}
                URL=%s
                CREDENTIALS=(AZURE_SAS_TOKEN=%s)
            """
            params = (url, sas_token)

            with _temp_external_stage(conn, create_stage_sql, params, stage_name):
                results.append(_copy_files(conn, stage_name, None, filenames, req.destination_path))
        return _merge_copy_results(results)
    finally:
        conn.close()


def _put_bytes_to_internal_stage(conn, filename: str, data: bytes, destination_path: str) -> dict:
    """
    Uploads in-memory bytes straight into the internal stage via PUT,
    without ever creating an external stage. Used for OneLake, since we
    fetch the bytes ourselves via the DataLake SDK rather than letting
    Snowflake pull from Azure directly.
    """
    dest_folder = str(PurePosixPath(destination_path.strip("/")))
    dest_target = f"@{settings.internal_stage_name}/{dest_folder}/" if dest_folder and dest_folder != "." else f"@{settings.internal_stage_name}"

    cur = conn.cursor()
    try:
        with tempfile.TemporaryDirectory() as tmpdir:
            local_path = os.path.join(tmpdir, filename)
            with open(local_path, "wb") as f:
                f.write(data)

            # Snowflake treats backslash as a SQL string-literal escape
            # character, so a raw Windows path (C:\Users\...) spliced into
            # the PUT SQL text gets its backslashes silently swallowed
            # during parsing, producing a garbled path that "doesn't
            # exist". Forward slashes sidestep this - Windows accepts them
            # in file paths just fine, and they aren't SQL escape chars.
            local_path_uri = local_path.replace("\\", "/")

            # AUTO_COMPRESS=FALSE so files land as-is, matching the
            # no-parsing/no-compression behavior of the COPY FILES path
            # used for S3/Blob.
            put_sql = f"PUT 'file://{local_path_uri}' {dest_target} AUTO_COMPRESS=FALSE OVERWRITE=TRUE"
            cur.execute(put_sql)
            columns = [c[0].lower() for c in cur.description]
            rows = [dict(zip(columns, row)) for row in cur.fetchall()]
    finally:
        cur.close()

    file_list = [r.get("target") or filename for r in rows]
    return {
        "files_copied": len(rows),
        "file_list": file_list,
        "errors": [],
    }


def ingest_from_onelake(req) -> dict:
    """
    Downloads the file(s) (or Delta table(s), as Parquet) from OneLake
    using the caller's service principal via the native DataLake SDK,
    then PUTs the bytes directly into Snowflake's internal stage.

    This sidesteps Snowflake's external-stage integration with OneLake
    entirely - OneLake doesn't support SAS-token auth (Snowflake's only
    external-stage credential option for azure:// URLs), and a full
    STORAGE INTEGRATION requires one-time Fabric admin consent. Talking to
    OneLake directly with azure-storage-file-datalake avoids both, and lets
    us use the client_id/client_secret/tenant_id the caller already sends.
    """
    credential = ClientSecretCredential(req.tenant_id, req.client_id, req.client_secret)
    service_client = DataLakeServiceClient(
        account_url="https://onelake.dfs.fabric.microsoft.com",
        credential=credential,
    )
    filesystem_client = service_client.get_file_system_client(f"{req.workspace_name}/{req.lakehouse_name}.Lakehouse")

    file_list: List[str] = []
    errors: List[str] = []

    conn = get_connection()
    try:
        if req.copy_type == "file":
            if not req.file_path:
                raise ValueError("file_path is required when copy_type == 'file'")
            file_paths = [req.file_path] if isinstance(req.file_path, str) else req.file_path

            for file_path in file_paths:
                try:
                    _, filename = _split_folder_and_filename(file_path)
                    file_client = filesystem_client.get_file_client(file_path)
                    if not file_client.exists():
                        raise ValueError(f"File not found in OneLake: {file_path}")

                    file_bytes = file_client.download_file().readall()
                    result = _put_bytes_to_internal_stage(conn, filename, file_bytes, req.destination_path)
                    file_list.extend(result["file_list"])
                    errors.extend(result["errors"])
                except Exception as exc:
                    errors.append(f"{file_path}: {exc}")

        elif req.copy_type == "table":
            if not req.table_name:
                raise ValueError("table_name is required when copy_type == 'table'")
            table_names = [req.table_name] if isinstance(req.table_name, str) else req.table_name

            for table_name in table_names:
                try:
                    delta_path = (
                        f"abfss://{req.workspace_name}@onelake.dfs.fabric.microsoft.com/"
                        f"{req.lakehouse_name}.Lakehouse/Tables/{table_name}"
                    )
                    dt = DeltaTable(
                        delta_path,
                        storage_options={
                            "account_name": "onelake",
                            "client_id": req.client_id,
                            "client_secret": req.client_secret,
                            "tenant_id": req.tenant_id,
                        },
                    )
                    table = pa.Table.from_pandas(dt.to_pandas())
                    buffer = pa.BufferOutputStream()
                    pq.write_table(table, buffer)
                    parquet_bytes = buffer.getvalue().to_pybytes()

                    filename = f"{table_name}.parquet"
                    result = _put_bytes_to_internal_stage(conn, filename, parquet_bytes, req.destination_path)
                    file_list.extend(result["file_list"])
                    errors.extend(result["errors"])
                except Exception as exc:
                    errors.append(f"{table_name}: {exc}")

        else:
            raise ValueError("copy_type must be 'file' or 'table'")
    finally:
        conn.close()

    return {"files_copied": len(file_list), "file_list": file_list, "errors": errors}


def _sanitize_table_name_for_filename(table: str) -> str:
    """
    Turns 'dbo.Customers' or '[dbo].[Customers]' into 'dbo_Customers' so it's
    safe to use as a filename.
    """
    cleaned = table.replace("[", "").replace("]", "")
    return re.sub(r"[^A-Za-z0-9_.-]+", "_", cleaned)


def ingest_from_sqlserver(req) -> dict:
    """
    Pulls one or more entire tables from SQL Server (e.g. Azure SQL) using
    pymssql, writes each to Parquet in memory, and PUTs the bytes directly
    into Snowflake's internal stage.

    Snowflake has no external-stage connector for SQL Server (unlike S3 or
    Azure Blob), so - mirroring the OneLake table path - we fetch the data
    ourselves and push it in, rather than trying to get Snowflake to pull
    from the source directly.
    """
    tables = [req.table] if isinstance(req.table, str) else req.table

    conn_sql = pymssql.connect(
        server=req.server,
        port="1433",
        database=req.database,
        user=req.username,
        password=req.password,
    )

    file_list: List[str] = []
    errors: List[str] = []

    try:
        conn = get_connection()
        try:
            for table in tables:
                try:
                    df = pd.read_sql(f"SELECT * FROM {table}", conn_sql)
                    table_arrow = pa.Table.from_pandas(df, preserve_index=False)
                    buffer = pa.BufferOutputStream()
                    pq.write_table(table_arrow, buffer)
                    parquet_bytes = buffer.getvalue().to_pybytes()

                    filename = f"{_sanitize_table_name_for_filename(table)}.parquet"
                    result = _put_bytes_to_internal_stage(conn, filename, parquet_bytes, req.destination_path)
                    file_list.extend(result["file_list"])
                    errors.extend(result["errors"])
                except Exception as exc:
                    errors.append(f"{table}: {exc}")
        finally:
            conn.close()
    finally:
        conn_sql.close()

    return {"files_copied": len(file_list), "file_list": file_list, "errors": errors}


def ingest_from_databricks(req) -> dict:
    """
    Pulls one or more entire tables from a Databricks SQL warehouse using
    the databricks-sql-connector, writes each to Parquet in memory, and
    PUTs the bytes directly into Snowflake's internal stage.

    Same rationale as SQL Server / OneLake tables: Snowflake has no
    external-stage connector for Databricks, so we fetch the data ourselves
    (via the warehouse's SQL endpoint) and push it in.
    """
    tables = [req.table] if isinstance(req.table, str) else req.table

    conn_dbx = databricks_sql.connect(
        server_hostname=req.databricks_host,
        http_path=f"/sql/1.0/warehouses/{req.warehouse_id}",
        access_token=req.access_token,
        catalog=req.catalog,
        schema=req.schema_,
    )

    file_list: List[str] = []
    errors: List[str] = []

    try:
        conn = get_connection()
        try:
            for table in tables:
                try:
                    cur = conn_dbx.cursor()
                    try:
                        cur.execute(f"SELECT * FROM {req.catalog}.{req.schema_}.{table}")
                        # fetchall_arrow() returns a pyarrow.Table directly,
                        # avoiding a pandas round-trip before writing Parquet.
                        table_arrow = cur.fetchall_arrow()
                    finally:
                        cur.close()

                    buffer = pa.BufferOutputStream()
                    pq.write_table(table_arrow, buffer)
                    parquet_bytes = buffer.getvalue().to_pybytes()

                    filename = f"{_sanitize_table_name_for_filename(table)}.parquet"
                    result = _put_bytes_to_internal_stage(conn, filename, parquet_bytes, req.destination_path)
                    file_list.extend(result["file_list"])
                    errors.extend(result["errors"])
                except Exception as exc:
                    errors.append(f"{table}: {exc}")
        finally:
            conn.close()
    finally:
        conn_dbx.close()

    return {"files_copied": len(file_list), "file_list": file_list, "errors": errors}


def ingest_from_snowflake(req) -> dict:
    """
    Pulls one or more entire tables from a *different* Snowflake account
    using the caller's credentials, writes each to Parquet in memory, and
    PUTs the bytes into our own internal stage.

    This is a separate account, not just a different database in our own
    account, so there's no cross-account SELECT without a data share or
    storage integration set up ahead of time. Pulling the data ourselves
    (same approach as SQL Server / Databricks) works regardless of how the
    two accounts are related.
    """
    tables = [req.snowflake_table] if isinstance(req.snowflake_table, str) else req.snowflake_table

    source_conn = snowflake.connector.connect(
        account=req.snowflakeAccount,
        user=req.snowflakeUser,
        password=req.snowflakePassword,
        warehouse=req.snowflakeWarehouse,
        database=req.snowflakeDatabase,
        schema=req.snowflake_schema,
    )

    file_list: List[str] = []
    errors: List[str] = []

    try:
        conn = get_connection()
        try:
            for table in tables:
                try:
                    cur = source_conn.cursor()
                    try:
                        qualified_table = f"{req.snowflakeDatabase}.{req.snowflake_schema}.{table}"
                        cur.execute(f"SELECT * FROM {qualified_table}")
                        # fetch_arrow_all() returns a pyarrow.Table
                        # directly, same as the Databricks path - no
                        # pandas round-trip needed. force_return_table=True:
                        # without it, fetch_arrow_all() returns None instead
                        # of an empty Table when there are zero rows, which
                        # crashes pq.write_table() downstream.
                        table_arrow = cur.fetch_arrow_all(force_return_table=True)
                    finally:
                        cur.close()

                    buffer = pa.BufferOutputStream()
                    pq.write_table(table_arrow, buffer)
                    parquet_bytes = buffer.getvalue().to_pybytes()

                    filename = f"{_sanitize_table_name_for_filename(table)}.parquet"
                    result = _put_bytes_to_internal_stage(conn, filename, parquet_bytes, req.destination_path)
                    file_list.extend(result["file_list"])
                    errors.extend(result["errors"])
                except Exception as exc:
                    errors.append(f"{table}: {exc}")
        finally:
            conn.close()
    finally:
        source_conn.close()

    return {"files_copied": len(file_list), "file_list": file_list, "errors": errors}


def ingest_from_sap(req) -> dict:
    """
    Pulls one or more entire tables from an SAP system via RFC
    (RFC_READ_TABLE, a standard function module present on most SAP
    NetWeaver systems), writes each to Parquet in memory, and PUTs the
    bytes directly into Snowflake's internal stage.

    Same rationale as SQL Server / Databricks / cross-account Snowflake:
    there's no Snowflake external-stage connector for SAP HANA, so we
    fetch the data ourselves and push it in.

    Connects via hdbcli, SAP's official HANA Python driver (plain `pip
    install hdbcli` - no separate SDK download needed, unlike the RFC
    route this replaced). Built for SAP HANA Cloud specifically: connects
    over SQL/TLS on the instance's SQL port (typically 443), not RFC/BAPI
    to a classic ABAP application server - those are a different protocol
    entirely and aren't handled by this function.
    """
    tables = [req.table] if isinstance(req.table, str) else req.table

    hana_conn = hana_dbapi.connect(
        address=req.sap_host,
        port=int(req.sap_port),
        user=req.username,
        password=req.password,
        encrypt=True,
        sslValidateCertificate=True,
    )

    file_list: List[str] = []
    errors: List[str] = []

    try:
        conn = get_connection()
        try:
            for table in tables:
                try:
                    qualified_table = f'"{req.schema_}"."{table}"' if req.schema_ else f'"{table}"'

                    # Plain SELECT * - callers who need filtering/column
                    # selection should use a source-specific extraction
                    # path instead (out of scope for this generic ingest
                    # endpoint).
                    cur = hana_conn.cursor()
                    cur.execute(f"SELECT * FROM {qualified_table}")
                    columns = [c[0] for c in cur.description]
                    rows = cur.fetchall()
                    cur.close()
                    df = pd.DataFrame(rows, columns=columns)

                    table_arrow = pa.Table.from_pandas(df, preserve_index=False)
                    buffer = pa.BufferOutputStream()
                    pq.write_table(table_arrow, buffer)
                    parquet_bytes = buffer.getvalue().to_pybytes()

                    filename = f"{_sanitize_table_name_for_filename(table)}.parquet"
                    result = _put_bytes_to_internal_stage(conn, filename, parquet_bytes, req.destination_path)
                    file_list.extend(result["file_list"])
                    errors.extend(result["errors"])
                except Exception as exc:
                    errors.append(f"{table}: {exc}")
        finally:
            conn.close()
    finally:
        hana_conn.close()

    return {"files_copied": len(file_list), "file_list": file_list, "errors": errors}


def list_internal_stage(pattern: str | None = None) -> list[dict]:
    
    conn = get_connection()
    try:
        cur = conn.cursor()
        sql = f"LIST @{settings.internal_stage_name}"
        if pattern:
            sql += f" PATTERN = '{pattern}'"
        cur.execute(sql)
        columns = [c[0].lower() for c in cur.description]
        rows = [dict(zip(columns, row)) for row in cur.fetchall()]
        cur.close()
        return rows
    finally:
        conn.close()


def _human_readable_size(num_bytes: int) -> str:
    size = float(num_bytes)
    for unit in ("B", "KB", "MB", "GB", "TB"):
        if size < 1024 or unit == "TB":
            return f"{size:.1f} {unit}" if unit != "B" else f"{int(size)} {unit}"
        size /= 1024
    return f"{size:.1f} TB"


# File/job metadata tracking now lives in Cosmos DB (see cosmos_client.py)
# instead of a Snowflake side table - Snowflake's internal stage itself
# has no concept of file origin, so *some* side store is still needed to
# answer "what ingested this file, from where, for which user/job", it's
# just no longer this one. extract_request_metadata/_is_secret_field stay
# here since cosmos_client.py's callers (main.py) still use them to strip
# credentials before handing metadata off to Cosmos.

# Field-name fragments that mark a request field as a credential rather
# than descriptive metadata - never persisted, on any source type.
# Matched case-insensitively against each field name, so this covers
# s3AccessKey/s3SecretKey, blobAccountKey, client_secret, snowflakePassword,
# access_token, etc. without needing a name-by-name list per source.
_SECRET_FIELD_MARKERS = ("password", "secret", "token", "accesskey", "accountkey")

# Fields already represented under their own key in the METADATA object
# (source, source_path, destination_path folded into user_id/job_id) -
# left out of the "all other request fields" dump to avoid duplicates.
_METADATA_EXCLUDED_FIELDS = {"source_type", "destination_path"}


def _is_secret_field(field_name: str) -> bool:
    lowered = field_name.lower()
    return any(marker in lowered for marker in _SECRET_FIELD_MARKERS)


def extract_request_metadata(req) -> dict:
    """
    Returns every field on an ingest request EXCEPT credentials/secrets
    and the fields already represented separately in the METADATA object
    (source_type, destination_path) - e.g. bucket/container name,
    server/host, workspace, catalog, table names, paths. Deliberately
    never includes anything that looks like a password/key/token/secret
    - see _SECRET_FIELD_MARKERS.
    """
    dumped = req.model_dump(exclude_none=True)
    return {
        key: value
        for key, value in dumped.items()
        if key not in _METADATA_EXCLUDED_FIELDS and not _is_secret_field(key)
    }


def list_ingested_files(destination_path: str | None = None) -> list[dict]:
    """
    Same underlying LIST @internal_stage as list_internal_stage(), but
    parsed into a shape a frontend can render directly - separate
    filename/folder, human-readable size, no raw stage-name prefix in the
    path. destination_path optionally scopes the listing to one job's
    subfolder instead of the whole stage.
    """
    raw_rows = list_internal_stage(pattern=None)

    if destination_path:
        wanted_prefix = str(PurePosixPath(destination_path.strip("/"))).lower()
    else:
        wanted_prefix = None

    stage_prefix = f"{settings.internal_stage_name.lower()}/"

    files = []
    for row in raw_rows:
        full_name = row.get("name", "")
        relative = full_name
        if relative.lower().startswith(stage_prefix):
            relative = relative[len(stage_prefix):]

        folder, filename = _split_folder_and_filename(relative)

        if wanted_prefix and folder.lower() != wanted_prefix:
            continue

        ext = PurePosixPath(filename).suffix.lstrip(".").lower()
        size_bytes = int(row.get("size", 0) or 0)
        last_modified = row.get("last_modified")

        files.append({
            "file_name": filename,
            "folder": folder,
            "relative_path": relative,
            "file_type": ext or "unknown",
            "size_bytes": size_bytes,
            "size_human": _human_readable_size(size_bytes),
            "last_modified": str(last_modified) if last_modified is not None else None,
            "md5": row.get("md5"),
        })

    # Most-recently-landed files first, since that's usually what a
    # frontend "recent uploads" view wants to show at the top.
    files.sort(key=lambda f: f["last_modified"] or "", reverse=True)
    return files


def ingest_from_local(local_paths: List[str], destination_path: str) -> dict:
    """
    Uploads one or more files that are already sitting on local disk
    (saved there by the API layer from a multipart upload) straight into
    the internal stage's {destination_path} folder via Snowflake's PUT
    command - AUTO_COMPRESS=FALSE so files land byte-for-byte, same as
    every other source. Unlike the cloud sources, there's no external
    stage involved - PUT talks to the internal stage directly.
    """
    dest_folder = destination_path.strip("/")
    dest = f"@{settings.internal_stage_name}/{dest_folder}/"

    file_list: List[str] = []
    errors: List[str] = []

    conn = get_connection()
    try:
        cur = conn.cursor()
        try:
            for local_path in local_paths:
                filename = os.path.basename(local_path)
                # Same backslash-escaping hazard as preview_file's GET -
                # forward slashes only inside the SQL string.
                sql_path = os.path.abspath(local_path).replace("\\", "/")
                try:
                    cur.execute(f"PUT 'file://{sql_path}' '{dest}' AUTO_COMPRESS=FALSE OVERWRITE=TRUE")
                    file_list.append(f"{dest_folder}/{filename}")
                except Exception as exc:
                    errors.append(f"{filename}: {exc}")
        finally:
            cur.close()
    finally:
        conn.close()

    return {"files_copied": len(file_list), "file_list": file_list, "errors": errors}


def preview_file(user_id: str, job_id: str, filename: str, preview_rows: int = 10, max_text_chars: int = 100_000) -> dict:
    """
    Downloads one file from the internal stage via Snowflake's GET
    command and returns a preview of it:
    - Tabular types (csv, tsv, parquet) are parsed with pandas and
      returned as columns + a list of row records, along with the total
      row count in the full file (not just the preview slice).
    - Other text-ish types (txt, json, xml, log, md, yaml/yml, sql) are
      decoded as UTF-8 and returned as plain text, truncated to
      max_text_chars if longer.
    - Everything else (images, PDFs, xlsx, etc.) is returned
      base64-encoded so a frontend can render/download it directly.
    """
    relative_path = f"{user_id}/{job_id}/{filename}"
    cleaned = str(PurePosixPath(relative_path.strip("/")))
    if cleaned in ("", ".") or ".." in PurePosixPath(cleaned).parts:
        raise ValueError(f"Invalid path: {relative_path!r}")

    ext = PurePosixPath(filename).suffix.lstrip(".").lower()
    stage_target = f"@{settings.internal_stage_name}/{cleaned}"

    tabular_extensions = {"csv", "tsv", "parquet"}
    text_extensions = {"txt", "json", "xml", "log", "md", "yaml", "yml", "sql"}

    conn = get_connection()
    try:
        cur = conn.cursor()
        # Let tempfile pick the OS-appropriate temp location (don't hardcode
        # "/tmp" - that's not a valid path on Windows). expanduser+abspath
        # is a defensive normalization in case TMPDIR/TEMP resolves to
        # something like an unexpanded "~/..." on some environments, which
        # Snowflake's GET command can't parse (literal "~" isn't valid).
        with tempfile.TemporaryDirectory() as raw_tmp_dir:
            tmp_dir = os.path.abspath(os.path.expanduser(raw_tmp_dir))
            # Inside a single-quoted Snowflake SQL string, backslashes are
            # escape characters - Windows paths (C:\Users\...) would get
            # silently mangled (backslash-letter pairs get eaten). Forward
            # slashes are accepted for local paths on both Windows and
            # Linux, so always use posix-style separators in the SQL text.
            sql_path = tmp_dir.replace("\\", "/")
            try:
                # Single-quoting both sides is the documented-safe form for
                # PUT/GET when the path could contain characters the SQL
                # parser might otherwise choke on.
                cur.execute(f"GET '{stage_target}' 'file://{sql_path}/'")
            finally:
                cur.close()

            downloaded = os.listdir(tmp_dir)
            if not downloaded:
                raise ValueError(f"File not found on stage: {relative_path!r}")
            local_path = os.path.join(tmp_dir, downloaded[0])

            size_bytes = os.path.getsize(local_path)
            with open(local_path, "rb") as f:
                raw = f.read()
    finally:
        conn.close()

    base = {
        "user_id": user_id,
        "job_id": job_id,
        "filename": filename,
        "blob_path": cleaned,
        "file_type": f".{ext}" if ext else "",
        "size_bytes": size_bytes,
    }

    if ext in tabular_extensions:
        if ext == "csv":
            df = pd.read_csv(io.BytesIO(raw))
        elif ext == "tsv":
            df = pd.read_csv(io.BytesIO(raw), sep="\t")
        else:  # parquet
            df = pd.read_parquet(io.BytesIO(raw))

        preview_df = df.head(preview_rows)
        # Round-tripping through pandas' own to_json converts NaN -> null,
        # Timestamps -> ISO strings, and numpy int64/float64 -> plain
        # Python types, all of which a hand-rolled to_dict(orient="records")
        # would otherwise choke on or serialize incorrectly.
        data = json.loads(preview_df.to_json(orient="records", date_format="iso"))

        return {
            **base,
            "is_tabular": True,
            "total_rows_in_file": len(df),
            "preview_rows": len(data),
            "columns": [str(c) for c in df.columns],
            "data": data,
        }

    if ext in text_extensions:
        text = raw.decode("utf-8", errors="replace")
        truncated = len(text) > max_text_chars
        return {
            **base,
            "is_tabular": False,
            "is_text": True,
            "content": text[:max_text_chars],
            "truncated": truncated,
        }

    return {
        **base,
        "is_tabular": False,
        "is_text": False,
        "content": base64.b64encode(raw).decode("ascii"),
        "truncated": False,
    }


def delete_files(relative_path: str | None = None, destination_path: str | None = None) -> dict:
    """
    Removes file(s) from the internal stage (the landing zone) via
    Snowflake's REMOVE command. Exactly one of:
    - relative_path: delete one specific file, e.g. 'test01/dbo.Customers.parquet'
      (the same value GET /files returns per file)
    - destination_path: delete every file under that folder at once,
      e.g. 'test01'
    must be given - not both, not neither.
    """
    if bool(relative_path) == bool(destination_path):
        raise ValueError(
            "Provide exactly one of relative_path (single file) or destination_path (whole folder), not both/neither"
        )

    raw_target = relative_path if relative_path else destination_path
    cleaned = str(PurePosixPath(raw_target.strip("/")))

    # Guard against '', '.', or '..'-based path traversal reaching outside
    # the stage - REMOVE has no built-in scoping the way a real filesystem
    # permission model would.
    if cleaned in ("", ".") or ".." in PurePosixPath(cleaned).parts:
        raise ValueError(f"Invalid path: {raw_target!r}")

    if destination_path:
        # Trailing slash makes REMOVE treat this as a folder prefix rather
        # than a single object name.
        cleaned += "/"

    stage_target = f"@{settings.internal_stage_name}/{cleaned}"

    conn = get_connection()
    try:
        cur = conn.cursor()
        try:
            cur.execute(f"REMOVE {stage_target}")
            columns = [c[0].lower() for c in cur.description]
            rows = [dict(zip(columns, row)) for row in cur.fetchall()]
        finally:
            cur.close()
    finally:
        conn.close()

    deleted_files = [r.get("name") or str(r) for r in rows]
    return {"deleted_count": len(deleted_files), "deleted_files": deleted_files}