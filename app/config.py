from functools import lru_cache

from pydantic_settings import BaseSettings, SettingsConfigDict
 
 
class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", env_file_encoding="utf-8", extra="ignore")
 
    snowflake_account: str ="qpxjsgb-ry62199"
    snowflake_user: str = "NAVANEETHHK"
    snowflake_password: str 
    snowflake_role: str = "ACCOUNTADMIN"
    snowflake_warehouse: str = "COMPUTE_WH"
    snowflake_database: str = "VERITON_DB"
    snowflake_schema: str = "INGESTION"
    internal_stage_name: str = "INTERNAL_STAGE"
    trigger_api_key: str = "mysecret123"
    INTERNAL_STAGE_NAME: str
    
 
    # Cosmos DB - stores ingest job/file metadata (replaces the old
    # Snowflake INGEST_JOB_FILES tracking table). Endpoint is not secret
    # (it's just the account URI), but cosmos_key must come from your
    # .env file - never hardcode it here. Get it from Azure Portal ->
    # your Cosmos account -> Settings -> Keys -> PRIMARY KEY.
    cosmos_endpoint: str = "https://veritons-snowflake.documents.azure.com:443/"
    cosmos_key: str 
    cosmos_database: str = "metadata_snowflake"
    cosmos_container: str = "ingest_job_files"


         # ---- Snowflake: source (real materialized fact/dim tables) ----
    SNOWFLAKE_SOURCE_DATABASE: str = "VERITON_DB"
    SNOWFLAKE_SOURCE_SCHEMA: str = "MATERIALIZED"

    # ---- Snowflake: relationships (per-job stage holding relationships.json) ----
    SNOWFLAKE_RELATIONSHIPS_SCHEMA: str = "RELATIONSHIPS"
    RELATIONSHIPS_FILENAME: str = "relationships.json"

    # ---- Snowflake: destination (created datasets land here) ----
    SNOWFLAKE_DATASETS_DATABASE : str="VERITON_DB"
    SNOWFLAKE_DATASETS_SCHEMA : str="DATASETS"
    SNOWFLAKE_DATASETS_STAGE : str="DATASETS_STAGE"


@lru_cache
def get_settings() -> Settings:
    return Settings()
 
settings = Settings()
 