from pydantic import BaseModel
from typing import Optional, List, Dict, Any


class SnowflakeRulesRequest(BaseModel):
    # Same convention as SnowflakeValidationRequest.snowflake_path below -
    # fully-qualified, partial, or bare table name, or a raw SQL SELECT
    # (read_snowflake_file supports all three; rules generation only reads,
    # never writes back, so the SQL-query restriction on write doesn't apply
    # here).
    snowflake_path: str


class SnowflakeValidationRequest(BaseModel):
    # Snowflake table reference for both read and write-back. Accepts a
    # fully-qualified "DATABASE.SCHEMA.TABLE", a partial "SCHEMA.TABLE" or
    # bare "TABLE" (falls back to SNOWFLAKE_DATABASE/SNOWFLAKE_SCHEMA env
    # vars for the missing parts), matching snowflake_service.py. Connection
    # credentials are resolved server-side from env vars - never part of
    # the request payload.
    snowflake_path: str
    rules: List[Dict[str, Any]]
    user_email: Optional[str] = None

