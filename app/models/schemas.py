# from typing import Optional, List, Dict, Any, Literal, Union, Annotated
# from pydantic import BaseModel, Field


# class S3IngestRequest(BaseModel):
#     source_type: Literal["s3"] = "s3"
#     destination_path: Optional[str] = Field(
#         None,
#         description="Subfolder inside the internal stage to land files in, e.g. 'usr_101/job_502'. "
#                      "Set automatically on /ingest-now from user_id/job_id.",
#     )
#     s3path: Union[str, List[str]] = Field(
#         ...,
#         description="Full path to a single object, e.g. 's3://bucket/prefix/file.csv', "
#                      "or a list of paths to ingest several objects in one request.",
#     )
#     s3AccessKey: str
#     s3SecretKey: str
#     s3ServiceUrl: Optional[str] = Field(
#         None,
#         description="Custom/S3-compatible endpoint (e.g. MinIO, Wasabi). Omit or leave as the "
#                      "standard AWS endpoint for regular AWS S3 buckets.",
#     )


# class BlobIngestRequest(BaseModel):
#     source_type: Literal["blob"] = "blob"
#     destination_path: Optional[str] = Field(
#         None,
#         description="Subfolder inside the internal stage to land files in, e.g. 'usr_101/job_502'. "
#                      "Set automatically on /ingest-now from user_id/job_id.",
#     )
#     blobpath: Union[str, List[str]] = Field(
#         ...,
#         description="container/path/to/file.ext (first path segment is the container name), or a list of such "
#                      "paths to ingest several blobs in one request. All must share the same container.",
#     )
#     blobAccountName: str
#     blobAccountKey: str


# class OneLakeIngestRequest(BaseModel):
#     source_type: Literal["onelake"] = "onelake"
#     destination_path: Optional[str] = Field(
#         None,
#         description="Subfolder inside the internal stage to land files in, e.g. 'usr_101/job_502'. "
#                      "Set automatically on /ingest-now from user_id/job_id.",
#     )
#     workspace_name: str
#     lakehouse_name: str
#     copy_type: Literal["file", "table"] = "file"
#     file_path: Optional[Union[str, List[str]]] = Field(
#         None,
#         description="Required when copy_type == 'file', e.g. 'Files/usr_1/job_1/Book1.csv', or a list of "
#                      "such paths to ingest several files in one request.",
#     )
#     table_name: Optional[Union[str, List[str]]] = Field(
#         None, description="Required when copy_type == 'table' - one table name, or a list of table names."
#     )
#     client_id: str
#     client_secret: str
#     tenant_id: str


# class SQLServerIngestRequest(BaseModel):
#     source_type: Literal["sqlserver"] = "sqlserver"
#     destination_path: Optional[str] = Field(
#         None,
#         description="Subfolder inside the internal stage to land files in, e.g. 'usr_101/job_502'. "
#                      "Set automatically on /ingest-now from user_id/job_id.",
#     )
#     server: str = Field(..., description="Hostname, e.g. 'myserver.database.windows.net'")
#     database: str
#     username: str
#     password: str
#     table: Union[str, List[str]] = Field(
#         ..., description="Table to export, e.g. 'dbo.Customers' or 'Customers', or a list of tables"
#     )


# class DatabricksIngestRequest(BaseModel):
#     source_type: Literal["databricks"] = "databricks"
#     destination_path: Optional[str] = Field(
#         None,
#         description="Subfolder inside the internal stage to land files in, e.g. 'usr_101/job_502'. "
#                      "Set automatically on /ingest-now from user_id/job_id.",
#     )
#     databricks_host: str = Field(..., description="Workspace hostname, e.g. 'adb-xxxx.azuredatabricks.net'")
#     warehouse_id: str = Field(..., description="SQL warehouse ID (from the warehouse's connection details)")
#     access_token: str
#     catalog: str
#     schema_: str = Field(..., alias="schema")
#     table: Union[str, List[str]] = Field(..., description="Table to export, or a list of tables")

#     model_config = {"populate_by_name": True}


# class SnowflakeIngestRequest(BaseModel):
#     source_type: Literal["snowflake"] = "snowflake"
#     destination_path: Optional[str] = Field(
#         None,
#         description="Subfolder inside the internal stage to land files in, e.g. 'usr_101/job_502'. "
#                      "Set automatically on /ingest-now from user_id/job_id.",
#     )
#     snowflake_schema: str
#     snowflake_table: Union[str, List[str]] = Field(..., description="Table to export, or a list of tables")
#     snowflakeAccount: str
#     snowflakeDatabase: str
#     snowflakeWarehouse: str
#     snowflakeUser: str
#     snowflakePassword: str


# class IngestResponse(BaseModel):
#     status: str
#     files_copied: int
#     file_list: List[str] = []
#     errors: List[str] = []


# class StageListResponse(BaseModel):
#     files: List[dict]


# class BatchIngestResult(BaseModel):
#     source_type: str
#     destination_path: Optional[str] = None
#     status: str  # "success" or "error"
#     files_copied: int = 0
#     file_list: List[str] = []
#     errors: List[str] = []
#     error_detail: Optional[str] = None


# class BatchIngestResponse(BaseModel):
#     total: int
#     succeeded: int
#     failed: int
#     results: List[BatchIngestResult]


# class IngestedFile(BaseModel):
#     file_name: str = Field(..., description="Just the filename, e.g. 'dbo.Customers.parquet'")
#     folder: str = Field(..., description="destination_path this file landed under, e.g. 'test01'")
#     relative_path: str = Field(..., description="folder/file_name relative path within the stage")
#     file_type: str = Field(..., description="Lowercased extension without the dot, e.g. 'csv', 'parquet'")
#     size_bytes: int
#     size_human: str = Field(..., description="Human-readable size, e.g. '8.1 KB'")
#     last_modified: Optional[str] = None
#     md5: Optional[str] = None


# class FilesListResponse(BaseModel):
#     total: int
#     files: List[IngestedFile]


# class ListedDocument(BaseModel):
#     source: str = Field(..., description="Which connector ingested this file, e.g. 's3', 'blob', 'snowflake'")
#     source_path: Optional[str] = Field(
#         None, description="Where the file came from, e.g. an s3:// URI or source table name"
#     )
#     filename: str
#     file_type: str = Field(..., description="Extension with leading dot, e.g. '.csv'")
#     metadata: Optional[Dict[str, Any]] = Field(
#         None,
#         description="Every non-secret field from the originating ingest request (bucket/container/server/"
#                      "table names, paths, etc.) - never includes credentials like keys, passwords, or tokens.",
#     )


# class ListFilesResponse(BaseModel):
#     user_id: str
#     job_id: str
#     created_at: Optional[str] = Field(None, description="Timestamp of the earliest file landed under this job")
#     status: str = Field(..., description="'completed' if any files have landed, else 'not_found'")
#     documents: List[ListedDocument]


# class DeleteFilesResponse(BaseModel):
#     deleted_count: int
#     deleted_files: List[str]


# class PreviewFileResponse(BaseModel):
#     user_id: str
#     job_id: str
#     filename: str
#     blob_path: str
#     file_type: str = Field(..., description="Extension with leading dot, e.g. '.csv', '.parquet', '.png'")
#     size_bytes: int
#     is_tabular: bool = Field(..., description="True for csv/tsv/parquet - columns/data/total_rows_in_file are set")

#     # Populated when is_tabular is True (csv, tsv, parquet)
#     total_rows_in_file: Optional[int] = Field(None, description="Row count in the full file, not just the preview")
#     preview_rows: Optional[int] = Field(None, description="Number of rows actually returned in 'data'")
#     columns: Optional[List[str]] = None
#     data: Optional[List[Dict[str, Any]]] = None

#     # Populated when is_tabular is False
#     is_text: Optional[bool] = Field(None, description="True if 'content' is plain text; False if base64 binary")
#     content: Optional[str] = Field(None, description="Plain text, or base64-encoded bytes, for non-tabular files")
#     truncated: Optional[bool] = Field(None, description="True if text content was cut off at the preview size limit")


# class IngestStatusResponse(BaseModel):
#     user_id: str
#     job_id: str
#     status: str = Field(
#         ..., description="'completed' if any files have landed at {user_id}/{job_id} in the stage, else 'not_found'"
#     )
#     files_found: int
#     total_size_bytes: int
#     files: List[IngestedFile] = []


# # ---------------------------------------------------------------------------
# # Custom table / dataset creation schemas
# # ---------------------------------------------------------------------------

# class ColumnMapping(BaseModel):
#     table_name: str          # entity name, e.g. "fact_table", "dim_product"
#     columns: List[str]


# class CustomTableRequest(BaseModel):
#     user_id: str
#     job_id: str
#     column_mappings: List[ColumnMapping]
#     custom_table_name: str
#     join_type: str = "INNER"   # INNER, LEFT, RIGHT, OUTER — applied uniformly to all joins in the plan
#     drop_nulls: bool = False


# class DatasetCreationResult(BaseModel):
#     status: str
#     message: str
#     user_id: str
#     job_id: str
#     custom_table_name: str
#     stage_path: str
#     rows: int
#     columns: List[str]
#     timestamp: str


# # Tagged union of every ingest payload shape, keyed on "source_type".
# # FastAPI/Swagger uses this to pick the right schema to validate against
# # based on that field, and to show all six variants under one endpoint.
# IngestRequest = Annotated[
#     Union[
#         S3IngestRequest,
#         BlobIngestRequest,
#         OneLakeIngestRequest,
#         SQLServerIngestRequest,
#         DatabricksIngestRequest,
#         SnowflakeIngestRequest,
#     ],
#     Field(discriminator="source_type"),
# ]

from typing import Optional, List, Dict, Any, Literal, Union, Annotated
from pydantic import BaseModel, Field

class ColumnMapping(BaseModel):
    table_name: str          # entity name, e.g. "fact_table", "dim_product"
    columns: List[str]

class CustomTableRequest(BaseModel):
    user_id: str
    job_id: str
    column_mappings: List[ColumnMapping]
    custom_table_name: str
    join_type: str = "INNER"   # INNER, LEFT, RIGHT, OUTER — applied uniformly to all joins in the plan
    drop_nulls: bool = False

class DatasetCreationResult(BaseModel):
    status: str
    message: str
    user_id: str
    job_id: str
    custom_table_name: str
    stage_path: str
    rows: int
    columns: List[str]
    timestamp: str

class S3IngestRequest(BaseModel):
    source_type: Literal["s3"] = "s3"
    destination_path: Optional[str] = Field(
        None,
        description="Subfolder inside the internal stage to land files in, e.g. 'usr_101/job_502'. "
                     "Set automatically on /ingest-now from user_id/job_id.",
    )
    s3path: Union[str, List[str]] = Field(
        ...,
        description="Full path to a single object, e.g. 's3://bucket/prefix/file.csv', "
                     "or a list of paths to ingest several objects in one request.",
    )
    s3AccessKey: str
    s3SecretKey: str
    s3ServiceUrl: Optional[str] = Field(
        None,
        description="Custom/S3-compatible endpoint (e.g. MinIO, Wasabi). Omit or leave as the "
                     "standard AWS endpoint for regular AWS S3 buckets.",
    )


class BlobIngestRequest(BaseModel):
    source_type: Literal["blob"] = "blob"
    destination_path: Optional[str] = Field(
        None,
        description="Subfolder inside the internal stage to land files in, e.g. 'usr_101/job_502'. "
                     "Set automatically on /ingest-now from user_id/job_id.",
    )
    blobpath: Union[str, List[str]] = Field(
        ...,
        description="container/path/to/file.ext (first path segment is the container name), or a list of such "
                     "paths to ingest several blobs in one request. All must share the same container.",
    )
    blobAccountName: str
    blobAccountKey: str


class OneLakeIngestRequest(BaseModel):
    source_type: Literal["onelake"] = "onelake"
    destination_path: Optional[str] = Field(
        None,
        description="Subfolder inside the internal stage to land files in, e.g. 'usr_101/job_502'. "
                     "Set automatically on /ingest-now from user_id/job_id.",
    )
    workspace_name: str
    lakehouse_name: str
    copy_type: Literal["file", "table"] = "file"
    file_path: Optional[Union[str, List[str]]] = Field(
        None,
        description="Required when copy_type == 'file', e.g. 'Files/usr_1/job_1/Book1.csv', or a list of "
                     "such paths to ingest several files in one request.",
    )
    table_name: Optional[Union[str, List[str]]] = Field(
        None, description="Required when copy_type == 'table' - one table name, or a list of table names."
    )
    client_id: str
    client_secret: str
    tenant_id: str


class SQLServerIngestRequest(BaseModel):
    source_type: Literal["sqlserver"] = "sqlserver"
    destination_path: Optional[str] = Field(
        None,
        description="Subfolder inside the internal stage to land files in, e.g. 'usr_101/job_502'. "
                     "Set automatically on /ingest-now from user_id/job_id.",
    )
    server: str = Field(..., description="Hostname, e.g. 'myserver.database.windows.net'")
    database: str
    username: str
    password: str
    table: Union[str, List[str]] = Field(
        ..., description="Table to export, e.g. 'dbo.Customers' or 'Customers', or a list of tables"
    )


class DatabricksIngestRequest(BaseModel):
    source_type: Literal["databricks"] = "databricks"
    destination_path: Optional[str] = Field(
        None,
        description="Subfolder inside the internal stage to land files in, e.g. 'usr_101/job_502'. "
                     "Set automatically on /ingest-now from user_id/job_id.",
    )
    databricks_host: str = Field(..., description="Workspace hostname, e.g. 'adb-xxxx.azuredatabricks.net'")
    warehouse_id: str = Field(..., description="SQL warehouse ID (from the warehouse's connection details)")
    access_token: str
    catalog: str
    schema_: str = Field(..., alias="schema")
    table: Union[str, List[str]] = Field(..., description="Table to export, or a list of tables")

    model_config = {"populate_by_name": True}


class SnowflakeIngestRequest(BaseModel):
    source_type: Literal["snowflake"] = "snowflake"
    destination_path: Optional[str] = Field(
        None,
        description="Subfolder inside the internal stage to land files in, e.g. 'usr_101/job_502'. "
                     "Set automatically on /ingest-now from user_id/job_id.",
    )
    snowflake_schema: str
    snowflake_table: Union[str, List[str]] = Field(..., description="Table to export, or a list of tables")
    snowflakeAccount: str
    snowflakeDatabase: str
    snowflakeWarehouse: str
    snowflakeUser: str
    snowflakePassword: str


class SAPIngestRequest(BaseModel):
    source_type: Literal["sap"] = "sap"
    destination_path: Optional[str] = Field(
        None,
        description="Subfolder inside the internal stage to land files in, e.g. 'usr_101/job_502'. "
                     "Set automatically on /ingest-now from user_id/job_id.",
    )
    sap_host: str = Field(
        ..., description="SAP HANA Cloud instance hostname, e.g. "
                          "'xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx.hana.prod-<region>.hanacloud.ondemand.com'"
    )
    sap_port: str = Field("443", description="SAP HANA Cloud SQL port. 443 is the standard TLS SQL port.")
    schema_: Optional[str] = Field(
        None,
        alias="schema",
        description="HANA schema the table lives in, e.g. 'VERITON'. Required in practice for most HANA "
                     "Cloud instances since tables are rarely in the default schema - omit only if your "
                     "table name is unambiguous without one.",
    )
    username: str
    password: str
    table: Union[str, List[str]] = Field(
        ..., description="HANA table to export (e.g. 'Employees'), or a list of tables to export several "
                          "in one request. Read via a plain SELECT *."
    )

    model_config = {"populate_by_name": True}


class IngestResponse(BaseModel):
    status: str
    files_copied: int
    file_list: List[str] = []
    errors: List[str] = []


class StageListResponse(BaseModel):
    files: List[dict]


class BatchIngestResult(BaseModel):
    source_type: str
    destination_path: Optional[str] = None
    status: str  # "success" or "error"
    files_copied: int = 0
    file_list: List[str] = []
    errors: List[str] = []
    error_detail: Optional[str] = None


class BatchIngestResponse(BaseModel):
    total: int
    succeeded: int
    failed: int
    results: List[BatchIngestResult]


class IngestedFile(BaseModel):
    file_name: str = Field(..., description="Just the filename, e.g. 'dbo.Customers.parquet'")
    folder: str = Field(..., description="destination_path this file landed under, e.g. 'test01'")
    relative_path: str = Field(..., description="folder/file_name relative path within the stage")
    file_type: str = Field(..., description="Lowercased extension without the dot, e.g. 'csv', 'parquet'")
    size_bytes: int
    size_human: str = Field(..., description="Human-readable size, e.g. '8.1 KB'")
    last_modified: Optional[str] = None
    md5: Optional[str] = None


class FilesListResponse(BaseModel):
    total: int
    files: List[IngestedFile]


class ListedDocument(BaseModel):
    source: str = Field(..., description="Which connector ingested this file, e.g. 's3', 'blob', 'snowflake'")
    source_path: Optional[str] = Field(
        None, description="Where the file came from, e.g. an s3:// URI or source table name"
    )
    filename: str
    file_type: str = Field(..., description="Extension with leading dot, e.g. '.csv'")
    metadata: Optional[Dict[str, Any]] = Field(
        None,
        description="Every non-secret field from the originating ingest request (bucket/container/server/"
                     "table names, paths, etc.) - never includes credentials like keys, passwords, or tokens.",
    )


class ListFilesResponse(BaseModel):
    user_id: str
    job_id: str
    created_at: Optional[str] = Field(None, description="Timestamp of the earliest file landed under this job")
    status: str = Field(..., description="'completed' if any files have landed, else 'not_found'")
    documents: List[ListedDocument]


class DeleteFilesResponse(BaseModel):
    deleted_count: int
    deleted_files: List[str]


class PreviewFileResponse(BaseModel):
    user_id: str
    job_id: str
    filename: str
    blob_path: str
    file_type: str = Field(..., description="Extension with leading dot, e.g. '.csv', '.parquet', '.png'")
    size_bytes: int
    is_tabular: bool = Field(..., description="True for csv/tsv/parquet - columns/data/total_rows_in_file are set")

    # Populated when is_tabular is True (csv, tsv, parquet)
    total_rows_in_file: Optional[int] = Field(None, description="Row count in the full file, not just the preview")
    preview_rows: Optional[int] = Field(None, description="Number of rows actually returned in 'data'")
    columns: Optional[List[str]] = None
    data: Optional[List[Dict[str, Any]]] = None

    # Populated when is_tabular is False
    is_text: Optional[bool] = Field(None, description="True if 'content' is plain text; False if base64 binary")
    content: Optional[str] = Field(None, description="Plain text, or base64-encoded bytes, for non-tabular files")
    truncated: Optional[bool] = Field(None, description="True if text content was cut off at the preview size limit")


class IngestStatusResponse(BaseModel):
    user_id: str
    job_id: str
    status: str = Field(
        ..., description="'completed' if any files have landed at {user_id}/{job_id} in the stage, else 'not_found'"
    )
    files_found: int
    total_size_bytes: int
    files: List[IngestedFile] = []


# Tagged union of every ingest payload shape, keyed on "source_type".
# FastAPI/Swagger uses this to pick the right schema to validate against
# based on that field, and to show all six variants under one endpoint.
IngestRequest = Annotated[
    Union[
        S3IngestRequest,
        BlobIngestRequest,
        OneLakeIngestRequest,
        SQLServerIngestRequest,
        DatabricksIngestRequest,
        SnowflakeIngestRequest,
        SAPIngestRequest,
    ],
    Field(discriminator="source_type"),
]