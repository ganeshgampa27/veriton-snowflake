from pydantic import BaseModel

from typing import Optional, List


class ProcessJobRequest(BaseModel):
    ingestion_stage_name: str
    user_id: str
    job_id: str


class RelationshipPayload(BaseModel):
    from_table: str
    from_column: str
    to_table: str
    to_column: str
    relationship_type: str = "one_to_many"
    description: Optional[str] = None


class DeleteRelationshipPayload(BaseModel):
    relationship_id: str


class MaterializeRequest(BaseModel):
    ingestion_stage_name: str


class ProcessJobResponse(BaseModel):
    status: str
    metadata: dict
    relationships: dict
    normalized_schema: dict


class ColumnPatch(BaseModel):
    name: str
    is_primary_key: Optional[bool] = None
    is_foreign_key: Optional[bool] = None
    data_type: Optional[str] = None
    references: Optional[str] = None


class EntityPatchPayload(BaseModel):
    primary_keys: Optional[List[str]] = None
    columns: Optional[List[ColumnPatch]] = None